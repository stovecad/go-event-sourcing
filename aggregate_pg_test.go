package eventsourcing

import (
	"encoding/json"
	"reflect"
	"testing"
)

// This test uses the existing ES-GO-01a real PostgreSQL fixture. The command
// persists once; loading/replaying its stream never creates new outbox rows.
func TestESGO01b_RealPostgresHistoryToAggregateRoot(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("aggregate-root-pg")
	commitFixture(t, pool, key, 0, "history-one", invite("reader"), Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})

	var before int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := fixtureStore().LoadStreamWithinTx(ctx, tx, key, 0)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 2 {
		t.Fatalf("expected two PG events; got %d", len(stored))
	}

	type memberState struct {
		Role   string
		Active bool
	}
	root, err := NewAggregateRoot(key, memberState{}, func(s memberState) (memberState, error) { return s, nil }, fixtureRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[memberState]{Name: "membership", Handlers: map[EventSignature]AggregateReducer[memberState]{
		{Type: "MembershipInvited", SchemaVersion: 1}: func(s *memberState, payload json.RawMessage) error {
			var input struct {
				Role string `json:"role"`
			}
			if err := json.Unmarshal(payload, &input); err != nil {
				return err
			}
			s.Role = input.Role
			return nil
		},
		{Type: "MembershipActivated", SchemaVersion: 1}: func(s *memberState, _ json.RawMessage) error {
			s.Active = true
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := root.Rehydrate(stored); err != nil {
		t.Fatal(err)
	}
	state, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	if root.Version() != 2 || state.Role != "reader" || !state.Active {
		t.Fatalf("incorrect persisted reconstruction: version=%d state=%+v", root.Version(), state)
	}
	if err := root.Rehydrate(stored); err != nil {
		t.Fatal(err)
	}
	again, err := root.State()
	if err != nil || !reflect.DeepEqual(state, again) {
		t.Fatal("repeated history reconstruction differed")
	}
	var after int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after || len(root.PendingEvents()) != 0 {
		t.Fatalf("replay created external work or pending events: %d to %d", before, after)
	}
}
