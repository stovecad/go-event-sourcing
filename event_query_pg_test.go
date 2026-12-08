package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func eventQueryReadTx(t *testing.T, pool interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}) pgx.Tx {
	t.Helper()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	return tx
}

func TestESGO01h_TenantScopedStablePagesAndFilters(t *testing.T) {
	pool := poolForTest(t)
	a := fixtureKey("query-a")
	b := fixtureKey("query-b")
	otherType := AggregateKey{OrganizationID: "org_A", AggregateType: "ZOtherAggregate", AggregateID: "query-a"}
	foreign := AggregateKey{OrganizationID: "org_B", AggregateType: a.AggregateType, AggregateID: a.AggregateID}
	sourceA := commitFixture(t, pool, a, 0, "query-a-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)})
	sourceB := commitFixture(t, pool, b, 0, "query-b-commit", invite("editor"))
	sourceOther := commitFixture(t, pool, otherType, 0, "query-other-commit", invite("reader"))
	commitFixture(t, pool, foreign, 0, "query-foreign-commit", invite("secret"))

	store := fixtureStore()
	tx := eventQueryReadTx(t, pool)
	query := EventQueryFilter{OrganizationID: "org_A", Limit: 2}
	var received []EventEnvelope
	for i := 0; i < 4; i++ {
		page, err := store.QueryEventsPageWithinTx(ctx, tx, query)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Events) == 0 {
			t.Fatalf("empty page before last result on pass %d", i)
		}
		if page.Next == nil {
			t.Fatal("missing typed continuation cursor")
		}
		for _, ev := range page.Events {
			if ev.Key.OrganizationID != "org_A" {
				t.Fatalf("foreign tenant event leaked: %+v", ev.Key)
			}
			received = append(received, ev)
		}
		if !page.HasMore {
			break
		}
		query.After = page.Next
	}
	expected := []EventEnvelope{sourceA[0], sourceA[1], sourceA[2], sourceB[0], sourceOther[0]}
	if len(received) != len(expected) {
		t.Fatalf("expected 5 scoped events, got %d", len(received))
	}
	for i := range expected {
		if received[i].EventID != expected[i].EventID || received[i].StreamVersion != expected[i].StreamVersion ||
			received[i].Key != expected[i].Key || received[i].CommandID != expected[i].CommandID {
			t.Fatalf("out of tuple-key order or broken metadata at %d: got=%+v expected=%+v",
				i, received[i], expected[i])
		}
	}
	// An old cursor for a different filter set must fail, not silently
	// skip matching events from the newly selected event type.
	stale := EventQueryFilter{
		OrganizationID: "org_A", EventTypes: []string{"MembershipInvited"},
		After: query.After, Limit: 2,
	}
	if _, err := store.QueryEventsPageWithinTx(ctx, tx, stale); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("cursor from a different filter accepted: %v", err)
	}
	filtered, err := store.QueryEventsPageWithinTx(ctx, tx, EventQueryFilter{
		OrganizationID: "org_A", AggregateType: a.AggregateType,
		AggregateID: a.AggregateID, EventTypes: []string{"MembershipRoleChanged"},
		MinSchemaVersion: 1, MaxSchemaVersion: 1,
		MinStreamVersion: 2, MaxStreamVersion: 3, Limit: 10,
	})
	if err != nil || len(filtered.Events) != 1 || filtered.Events[0].EventID != sourceA[2].EventID ||
		filtered.HasMore {
		t.Fatalf("filtered type/stream/schema query failed: page=%+v err=%v", filtered, err)
	}
	none, err := store.QueryEventsPageWithinTx(ctx, tx, EventQueryFilter{
		OrganizationID: "org_A", AggregateType: a.AggregateType,
		AggregateID: a.AggregateID, EventTypes: []string{"NoSuchEventType"}, Limit: 10,
	})
	if err != nil || len(none.Events) != 0 || none.HasMore || none.Next != nil {
		t.Fatalf("empty filtered query failed: page=%+v err=%v", none, err)
	}
	foreignOnly, err := store.QueryEventsPageWithinTx(ctx, tx, EventQueryFilter{
		OrganizationID: "org_B", AggregateType: a.AggregateType, AggregateID: a.AggregateID, Limit: 10,
	})
	if err != nil || len(foreignOnly.Events) != 1 ||
		foreignOnly.Events[0].Key.OrganizationID != "org_B" {
		t.Fatalf("valid foreign organization scope not respected: page=%+v err=%v", foreignOnly, err)
	}
	// A logically identical EventTypes set in another order is allowed.
	multi := EventQueryFilter{OrganizationID: "org_A", EventTypes: []string{
		"MembershipRoleChanged", "MembershipInvited"}, Limit: 1}
	multiFirst, err := store.QueryEventsPageWithinTx(ctx, tx, multi)
	if err != nil || multiFirst.Next == nil || !multiFirst.HasMore {
		t.Fatalf("multi-type initial page: %+v err=%v", multiFirst, err)
	}
	multi.EventTypes = []string{"MembershipInvited", "MembershipRoleChanged"}
	multi.After = multiFirst.Next
	multiSecond, err := store.QueryEventsPageWithinTx(ctx, tx, multi)
	if err != nil || len(multiSecond.Events) != 1 {
		t.Fatalf("equivalent filter set rejected during continuation: %+v err=%v", multiSecond, err)
	}
	// Returned payload is an independent immutable copy of the database JSON.
	received[0].Payload[0] = '!'
	var persisted string
	if err := pool.QueryRow(ctx, "SELECT payload->>'role' FROM es_stored_events WHERE event_id=$1",
		sourceA[0].EventID).Scan(&persisted); err != nil || persisted != "reader" {
		t.Fatalf("query mutated source payload: role=%q err=%v", persisted, err)
	}
	var events, outbox, checkpoints int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints").Scan(&checkpoints); err != nil {
		t.Fatal(err)
	}
	if events != 6 || outbox != 6 || checkpoints != 0 {
		t.Fatalf("event history query produced persistent side effects: events=%d outbox=%d checkpoints=%d", events, outbox, checkpoints)
	}
}

func TestESGO01h_LateLowerEventIDAndRepeatableReadVisibility(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	a := fixtureKey("query-inverse-a")
	b := fixtureKey("query-inverse-b")

	// Sequence identities are allocated before commit; transaction A holds
	// a lower event_id but will commit AFTER transaction B.
	txA, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	envA, err := store.AppendWithinTx(ctx, txA, a, 0,
		EventMetadata{CommitID: "query-inverse-A", CommandID: "query-inverse-cmd-A", ActorID: "admin_A"},
		[]Event{invite("a")})
	if err != nil {
		t.Fatal(err)
	}
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txB.Rollback(ctx)
	envB, err := store.AppendWithinTx(ctx, txB, b, 0,
		EventMetadata{CommitID: "query-inverse-B", CommandID: "query-inverse-cmd-B", ActorID: "admin_A"},
		[]Event{invite("b")})
	if err != nil {
		t.Fatal(err)
	}
	if envA[0].EventID >= envB[0].EventID {
		t.Fatal("inverted commit fixture did not allocate lower A event ID")
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	reader := eventQueryReadTx(t, pool)
	query := EventQueryFilter{OrganizationID: "org_A", AggregateType: a.AggregateType, Limit: 1}
	before, err := store.QueryEventsPageWithinTx(ctx, reader, query)
	if err != nil || len(before.Events) != 1 || before.Events[0].EventID != envB[0].EventID ||
		before.HasMore {
		t.Fatalf("uncommitted lower ID visible to snapshot reader: page=%+v err=%v", before, err)
	}
	if err := txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := store.QueryEventsPageWithinTx(ctx, reader, query)
	if err != nil || len(after.Events) != 1 || after.Events[0].EventID != envB[0].EventID ||
		after.HasMore {
		t.Fatalf("REPEATABLE READ leaked late commit: page=%+v err=%v", after, err)
	}
	_ = reader.Rollback(ctx)

	// A NEW browsing snapshot sees both, sorted by aggregate key rather than
	// pretending event_id is PostgreSQL commit order.
	fresh := eventQueryReadTx(t, pool)
	first, err := store.QueryEventsPageWithinTx(ctx, fresh, query)
	if err != nil || len(first.Events) != 1 || first.Events[0].EventID != envA[0].EventID ||
		!first.HasMore || first.Next == nil {
		t.Fatalf("late lower ID not discoverable in new snapshot: page=%+v err=%v", first, err)
	}
	query.After = first.Next
	second, err := store.QueryEventsPageWithinTx(ctx, fresh, query)
	if err != nil || len(second.Events) != 1 || second.Events[0].EventID != envB[0].EventID ||
		second.HasMore {
		t.Fatalf("tuple cursor skipped higher ID or duplicate: page=%+v err=%v", second, err)
	}
}

func TestESGO01h_SchemaRangeAndUnknownStoredVersionFailClosed(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("query-versioned")
	registry := fixtureRegistry()
	if err := registry.Register("MembershipInvited", 2, func(value json.RawMessage) error {
		if !json.Valid(value) {
			return ErrInvalidEvent
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	store := Store{Registry: registry}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	events, err := store.AppendWithinTx(ctx, tx, key, 0,
		EventMetadata{CommitID: "query-versioned", CommandID: "query-versioned-command", ActorID: "admin_A"},
		[]Event{invite("one"), {Type: "MembershipInvited", SchemaVersion: 2, Payload: json.RawMessage(`{"role":"two"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	reader := eventQueryReadTx(t, pool)
	onlyV2, err := store.QueryEventsPageWithinTx(ctx, reader, EventQueryFilter{
		OrganizationID: "org_A", AggregateType: key.AggregateType,
		AggregateID: key.AggregateID, MinSchemaVersion: 2, MaxSchemaVersion: 2, Limit: 10,
	})
	if err != nil || len(onlyV2.Events) != 1 || onlyV2.Events[0].EventID != events[1].EventID {
		t.Fatalf("schema v2 filtered incorrectly: %+v err=%v", onlyV2, err)
	}
	onlyV1, err := store.QueryEventsPageWithinTx(ctx, reader, EventQueryFilter{
		OrganizationID: "org_A", AggregateType: key.AggregateType,
		AggregateID: key.AggregateID, MinSchemaVersion: 1, MaxSchemaVersion: 1, Limit: 10,
	})
	if err != nil || len(onlyV1.Events) != 1 || onlyV1.Events[0].EventID != events[0].EventID {
		t.Fatalf("schema v1 filtered incorrectly: %+v err=%v", onlyV1, err)
	}
	_ = reader.Rollback(ctx)

	// Simulate a corrupt row in the guarded disposable database. The query
	// MUST NOT return the first valid row alongside an unsupported second.
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=999 "+
		"WHERE event_id=$1", events[1].EventID); err != nil {
		t.Fatal(err)
	}
	readAgain := eventQueryReadTx(t, pool)
	result, err := store.QueryEventsPageWithinTx(ctx, readAgain, EventQueryFilter{
		OrganizationID: "org_A", AggregateType: key.AggregateType, Limit: 10,
	})
	if !errors.Is(err, ErrUnsupportedSchema) || len(result.Events) != 0 ||
		result.Next != nil || result.HasMore {
		t.Fatalf("unknown stored schema leaked partial result: page=%+v err=%v", result, err)
	}
}

func TestESGO01h_RejectMalformedFilterAndCursorScope(t *testing.T) {
	store := fixtureStore()
	good := EventQueryFilter{OrganizationID: "org_A", Limit: 10}
	invalid := []EventQueryFilter{
		{OrganizationID: "", Limit: 1},
		{OrganizationID: "org_A", AggregateID: "orphan-aggregate-id", Limit: 1},
		{OrganizationID: "org_A", Limit: 0},
		{OrganizationID: "org_A", Limit: MaxEventQueryPageEvents + 1},
		{OrganizationID: "org_A", MinSchemaVersion: -1, Limit: 1},
		{OrganizationID: "org_A", MaxSchemaVersion: -1, Limit: 1},
		{OrganizationID: "org_A", MinSchemaVersion: 3, MaxSchemaVersion: 2, Limit: 1},
		{OrganizationID: "org_A", MinStreamVersion: -1, Limit: 1},
		{OrganizationID: "org_A", MinStreamVersion: 5, MaxStreamVersion: 3, Limit: 1},
		{OrganizationID: "org_A", EventTypes: []string{""}, Limit: 1},
		{OrganizationID: "org_A", EventTypes: make([]string, 33), Limit: 1},
		{OrganizationID: "org_A", Limit: 1, After: &EventQueryCursor{
			OrganizationID: "org_B", AggregateType: "OrganizationMembership",
			AggregateID: "k", StreamVersion: 1}},
		{OrganizationID: "org_A", AggregateType: "OrganizationMembership", Limit: 1,
			After: &EventQueryCursor{OrganizationID: "org_A", AggregateType: "ZOtherAggregate",
				AggregateID: "k", StreamVersion: 1}},
		{OrganizationID: "org_A", Limit: 1,
			After: &EventQueryCursor{OrganizationID: "org_A", AggregateType: "OrganizationMembership",
				AggregateID: "k", StreamVersion: 0}},
	}
	for i, q := range invalid {
		if _, err := store.QueryEventsPageWithinTx(ctx, nil, q); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid query %d accepted: %v", i, err)
		}
	}
	pool := poolForTest(t)
	read := eventQueryReadTx(t, pool)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.QueryEventsPageWithinTx(canceled, read, good); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query did not stop: %v", err)
	}
	// User-controlled fragments are VALUES, never executable SQL.
	none, err := store.QueryEventsPageWithinTx(ctx, read, EventQueryFilter{
		OrganizationID: "org_A' OR TRUE--", Limit: 1,
	})
	if err != nil || len(none.Events) != 0 {
		t.Fatalf("injected organization filter returned data: page=%+v err=%v", none, err)
	}
}
