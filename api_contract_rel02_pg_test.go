package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Embedded nil interface intentionally panics if any SQL method is called.
type rel02NoSQLTx struct{ pgx.Tx }

func TestESREL02_NilRegistryBeforeSQL(t *testing.T) {
	got, err := (Store{}).AppendWithinTx(context.Background(), rel02NoSQLTx{}, fixtureKey("nil-registry"), 0,
		EventMetadata{CommitID: "nil-reg", CommandID: "nil-reg", ActorID: "admin_A"}, []Event{invite("reader")})
	if got != nil || err != ErrUnsupportedSchema {
		t.Fatalf("nil Registry contract: %v", err)
	}
}

func TestESREL02_EventTypeEntryBound(t *testing.T) {
	q := EventQueryFilter{OrganizationID: "org_A", Limit: 1}
	if MaxEventQueryEventTypes != 32 {
		t.Fatal("public limit drift")
	}
	for i := 0; i < MaxEventQueryEventTypes; i++ {
		q.EventTypes = append(q.EventTypes, "MembershipInvited")
	}
	if !validEventQueryFilter(q) {
		t.Fatal("32 entries rejected")
	}
	q.EventTypes = append(q.EventTypes, "MembershipInvited")
	if validEventQueryFilter(q) {
		t.Fatal("33 entries accepted")
	}
	store := fixtureStore()
	page, err := store.QueryEventsPageWithinTx(ctx, rel02NoSQLTx{}, q)
	if err != ErrInvalidEvent || page.Events != nil || page.Next != nil || page.HasMore {
		t.Fatalf("invalid filter reached SQL: %v", err)
	}
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, rel02NoSQLTx{}, q, AggregateReplayBudget{})
	if err != ErrInvalidEvent || page.Events != nil || page.Next != nil || page.HasMore {
		t.Fatalf("invalid budgeted filter reached SQL: %v", err)
	}
	q.EventTypes = []string{strings.Repeat("x", 128)}
	if !validEventQueryFilter(q) {
		t.Fatal("128 bytes rejected")
	}
	q.EventTypes[0] += "x"
	if validEventQueryFilter(q) {
		t.Fatal("129 bytes accepted")
	}
}

func TestESREL02_ExactAppendAcknowledgmentAndJSONBReplay(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	if err := registry.Register("Representation", 1, func(p json.RawMessage) error {
		if !json.Valid(p) {
			return ErrInvalidEvent
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	store := Store{Registry: registry}
	key := fixtureKey("rel02-jsonb")
	// Deliberately representation-sensitive reducer, to demonstrate why
	// user callbacks must not depend on raw JSON syntax across JSONB.
	factory := func() *AggregateRoot[string] {
		t.Helper()
		root, err := NewAggregateRoot(key, "", func(s string) (string, error) { return s, nil }, registry)
		if err != nil {
			t.Fatal(err)
		}
		err = root.AddPartial(AggregatePartial[string]{
			Name: "representation", Handlers: map[EventSignature]AggregateReducer[string]{
				{Type: "Representation", SchemaVersion: 1}: func(s *string, p json.RawMessage) error {
					b, err := compact(p)
					*s += string(b)
					return err
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return root
	}
	root := factory()
	event := Event{Type: "Representation", SchemaVersion: 1,
		Payload: json.RawMessage(`{"long_key":1e2,"a":9007199254740993,"duplicate":1,"duplicate":2}`)}
	if err := root.Record(event); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	saved, err := store.AppendWithinTx(ctx, tx, key, 0,
		EventMetadata{CommitID: "rel02-commit", CommandID: "rel02-cmd", ActorID: "admin_A"}, root.PendingEvents())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, Receipt{Key: key, CommandID: "rel02-cmd", ActorID: "admin_A",
		CanonicalDigest: "rel02-synthetic", OriginalExpectedVersion: 0, Outcome: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	read, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	reloaded, err := store.LoadStreamWithinTx(ctx, read, key, 0)
	if err != nil || len(reloaded) != 1 || len(saved) != 1 {
		t.Fatalf("load: %v", err)
	}
	if err := root.AcceptCommitted(reloaded); !errors.Is(err, ErrCommitMismatch) || root.Version() != 0 || len(root.PendingEvents()) != 1 {
		t.Fatalf("JSONB reload incorrectly acknowledged: %v", err)
	}
	if err := root.AcceptCommitted(saved); err != nil || root.Version() != 1 || len(root.PendingEvents()) != 0 {
		t.Fatalf("exact append acknowledgment: %v", err)
	}
	// Exact number decoding, never generic float64.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(reloaded[0].Payload, &fields); err != nil ||
		string(fields["a"]) != "9007199254740993" || string(fields["duplicate"]) != "2" || string(fields["long_key"]) != "100" {
		t.Fatalf("unexpected PG JSONB representation: %v", err)
	}
	replayed := factory()
	if err := replayed.Rehydrate(reloaded); err != nil {
		t.Fatal(err)
	}
	working, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	replayState, err := replayed.State()
	if err != nil || replayState == working || replayed.Version() != 1 || len(replayed.PendingEvents()) != 0 {
		t.Fatalf("representation-sensitive callback difference not observed: %v", err)
	}
	t.Logf("ES_REL_02_JSONB_CONTRACT PASS exact_ack=true reload_rejected=true duplicate_last=true exponent_normalized=true large_int_exact=true sensitive_reducer_differs=true")
	// 32 and 33 entries via real public SQL query, including duplicates.
	q := EventQueryFilter{OrganizationID: key.OrganizationID, Limit: 1}
	for i := 0; i < MaxEventQueryEventTypes; i++ {
		q.EventTypes = append(q.EventTypes, "Representation")
	}
	page, err := store.QueryEventsPageWithinTx(ctx, read, q)
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("32 entries: %v", err)
	}
	q.EventTypes = append(q.EventTypes, "Representation")
	if _, err := store.QueryEventsPageWithinTx(ctx, read, q); err != ErrInvalidEvent {
		t.Fatal(fmt.Errorf("33 entries: %w", err))
	}
}
