package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

// A version-aware consumer owns one immutable registry and one pinned
// conversion chain. Every persisted v1 record remains v1 in PostgreSQL.
func fixtureHandlerUpcasters(t *testing.T, registerStep bool) (Store, *Upcasters) {
	t.Helper()
	registry := fixtureRegistry()
	if err := registry.Register("MembershipInvited", 2, func(data json.RawMessage) error {
		var value struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(data, &value); err != nil {
			return err
		}
		if value.Role == "" {
			return errors.New("missing versioned role")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	upcasters := NewUpcasters(registry)
	if err := upcasters.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if registerStep {
		err := upcasters.Register("MembershipInvited", 1, 2, func(raw json.RawMessage) (json.RawMessage, error) {
			var value struct {
				Role string `json:"role"`
			}
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, err
			}
			return json.Marshal(struct {
				Role string `json:"role"`
			}{Role: "current-" + value.Role})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return Store{Registry: registry}, upcasters
}

func verifyCurrentHandlerEnvelope(t *testing.T, got EventEnvelope, key AggregateKey, expected EventEnvelope) {
	t.Helper()
	var payload struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(got.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if got.Key != key || got.Type != "MembershipInvited" || got.SchemaVersion != 2 ||
		got.EventID != expected.EventID || got.StreamVersion != expected.StreamVersion ||
		got.CommitID != expected.CommitID || got.CommandID != expected.CommandID ||
		got.ActorID != expected.ActorID || got.CorrelationID != expected.CorrelationID ||
		got.CausationID != expected.CausationID || got.ServerOccurredAt != expected.ServerOccurredAt ||
		payload.Role != "current-reader" {
		t.Fatalf("decoded envelope lost identity or current schema: got=%+v expected=%+v role=%s",
			got, expected, payload.Role)
	}
}

func TestESGO01g_ProjectorPageAndLegacyApplyUpcastHistory(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("upcast-projector-both-paths")
	original := commitFixture(t, pool, key, 0, "upcast-projector-commit", invite("reader"))[0]
	store, upcasters := fixtureHandlerUpcasters(t, true)
	callbackCount := 0
	p := Projector{
		Name: "projector-upcast-pages", Generation: 1, AggregateType: key.AggregateType,
		Store: store, Upcasters: upcasters,
		Apply: func(ctx context.Context, tx pgx.Tx, received AggregateKey, events []EventEnvelope) error {
			callbackCount++
			if len(events) != 1 {
				t.Fatalf("expected one transformed event; got %d", len(events))
			}
			verifyCurrentHandlerEnvelope(t, events[0], key, original)
			return projectMembership(ctx, tx, received, events)
		},
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("paged projector failed: n=%d err=%v", n, err)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 0 {
		t.Fatalf("paged projector processed duplicate: n=%d err=%v", n, err)
	}
	p.Name = "projector-upcast-legacy"
	p.Generation = 2
	if n, err := p.ProjectStream(ctx, pool, key); err != nil || n != 1 {
		t.Fatalf("legacy projector failed: n=%d err=%v", n, err)
	}
	if callbackCount != 2 {
		t.Fatalf("projector callback count=%d, expected 2", callbackCount)
	}
	var status, role string
	if err := pool.QueryRow(ctx, "SELECT status,role FROM es_test_member_view WHERE "+
		"org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&status, &role); err != nil {
		t.Fatal(err)
	}
	if status != "invited" || role != "current-reader" {
		t.Fatalf("projector used unconverted stored payload: status=%s role=%s", status, role)
	}
	var version, events, outbox int
	var storedPayload json.RawMessage
	if err := pool.QueryRow(ctx, "SELECT event_schema_version,payload FROM es_stored_events "+
		"WHERE event_id=$1", original.EventID).Scan(&version, &storedPayload); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	var stored struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(storedPayload, &stored); err != nil {
		t.Fatal(err)
	}
	if version != 1 || stored.Role != "reader" || events != 1 || outbox != 1 {
		t.Fatalf("upcast modified stored event: version=%d payload=%+v events=%d outbox=%d",
			version, stored, events, outbox)
	}
}

func TestESGO01g_ProjectorBrokenUpcastRollsBackCheckpointAndReadModel(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("upcast-projector-gap")
	commitFixture(t, pool, key, 0, "upcast-projector-gap-commit", invite("reader"))
	store, missing := fixtureHandlerUpcasters(t, false)
	callbackCalls := 0
	p := Projector{
		Name: "projector-upcast-missing", Generation: 1, AggregateType: key.AggregateType,
		Store: store, Upcasters: missing,
		Apply: func(context.Context, pgx.Tx, AggregateKey, []EventEnvelope) error {
			callbackCalls++
			return nil
		},
	}
	for _, usePage := range []bool{true, false} {
		if !usePage {
			p.Generation = 2
		}
		var err error
		if usePage {
			_, err = p.ProjectStreamPage(ctx, pool, key, 1)
		} else {
			_, err = p.ProjectStream(ctx, pool, key)
		}
		if !errors.Is(err, ErrUpcastGap) {
			t.Fatalf("missing upcast accepted: paged=%v err=%v", usePage, err)
		}
	}
	var checks, views int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints").Scan(&checks); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_member_view").Scan(&views); err != nil {
		t.Fatal(err)
	}
	if checks != 0 || views != 0 || callbackCalls != 0 {
		t.Fatalf("failed upcast mutated projection: checkpoints=%d views=%d callback=%d",
			checks, views, callbackCalls)
	}
	// A mismatched registry cannot smuggle a different version policy.
	p.Upcasters = NewUpcasters(fixtureRegistry())
	if _, err := p.ProjectStreamPage(ctx, pool, key, 1); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("cross-registry upcasters accepted: %v", err)
	}
}

func TestESGO01g_ReactorUpcastBeforeLeaseCommitAndHandler(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("upcast-reactor")
	original := commitFixture(t, pool, key, 0, "upcast-reactor-commit", invite("reader"))[0]
	store, upcasters := fixtureHandlerUpcasters(t, true)
	calls := 0
	worker := fixtureReactor("upcast-reactor-worker", func(_ context.Context, got EventEnvelope) error {
		calls++
		verifyCurrentHandlerEnvelope(t, got, key, original)
		return nil
	})
	worker.Store = store
	worker.Upcasters = upcasters
	report, err := worker.TickOnce(ctx, pool)
	if err != nil || !report.Delivered || !report.Claimed || report.Attempt != 1 || calls != 1 {
		t.Fatalf("reactor versioned delivery failed: report=%+v err=%v calls=%d", report, err, calls)
	}
	if again, err := worker.TickOnce(ctx, pool); err != nil || again.Claimed || calls != 1 {
		t.Fatalf("reactor delivered duplicate: report=%+v err=%v calls=%d", again, err, calls)
	}
	var version, attempts int
	var status string
	if err := pool.QueryRow(ctx, "SELECT status,attempts FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, original.EventID).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT event_schema_version FROM es_stored_events WHERE event_id=$1",
		original.EventID).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" || attempts != 1 || version != 1 {
		t.Fatalf("reactor mutated history/receipt: status=%s attempts=%d version=%d", status, attempts, version)
	}
}

func TestESGO01g_ReactorUpcastGapDoesNotLeaseOrDispatch(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("upcast-reactor-gap")
	commitFixture(t, pool, key, 0, "upcast-reactor-gap-commit", invite("reader"))
	store, missing := fixtureHandlerUpcasters(t, false)
	calls := 0
	worker := fixtureReactor("upcast-reactor-missing", func(context.Context, EventEnvelope) error {
		calls++
		return nil
	})
	worker.Store = store
	worker.Upcasters = missing
	report, err := worker.TickOnce(ctx, pool)
	if !errors.Is(err, ErrUpcastGap) || report.Claimed || calls != 0 {
		t.Fatalf("missing upcast leased/dispatched: report=%+v err=%v calls=%d", report, err, calls)
	}
	var receipts int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries").Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if receipts != 0 {
		t.Fatalf("upcast failure persisted delivery claim/attempt: %d", receipts)
	}
	// Configuration is repaired by swapping in a complete pinned chain.
	// Chain must share the worker's registry; build from that same registry.
	fixed := NewUpcasters(store.Registry)
	if err := fixed.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if err := fixed.Register("MembershipInvited", 1, 2, func(data json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"role":"current-reader"}`), nil
	}); err != nil {
		t.Fatal(err)
	}
	worker.Upcasters = fixed
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || !report.Delivered || report.Attempt != 1 || calls != 1 {
		t.Fatalf("fixed upcast worker did not recover: report=%+v err=%v calls=%d", report, err, calls)
	}
	worker.Upcasters = NewUpcasters(fixtureRegistry())
	if _, err := worker.TickOnce(ctx, pool); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("reactor accepted mismatched registry: %v", err)
	}
}
