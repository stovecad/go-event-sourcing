package eventsourcing

import (
	"encoding/json"
	"reflect"
	"testing"
)

// Real PostgreSQL: the canonical v1 event is stored only once. Replay through
// the upcaster chain is pure; neither historic schema_version/payload nor the
// atomic outbox is rewritten and the AggregateRoot sees only current v2.
func TestESGO01b2_RealPostgresLegacySchemaRehydrateNoMutation(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("upcast-pg-member")
	commitFixture(t, pool, key, 0, "upcast-first", invite("reader"))

	var beforeCount int
	var storedVersion int
	var storedPayload []byte
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&beforeCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT event_schema_version,payload FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&storedVersion, &storedPayload); err != nil {
		t.Fatal(err)
	}
	if storedVersion != 1 {
		t.Fatal("unexpected legacy storage version")
	}

	registry := fixtureRegistry()
	if err := registry.Register("MembershipInvited", 2, func(payload json.RawMessage) error {
		var v struct {
			RoleName string `json:"roleName"`
		}
		if err := json.Unmarshal(payload, &v); err != nil || v.RoleName == "" {
			return ErrInvalidEvent
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	upcasters := NewUpcasters(registry)
	if err := upcasters.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if err := upcasters.Register("MembershipInvited", 1, 2, func(payload json.RawMessage) (json.RawMessage, error) {
		var old struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(payload, &old); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			RoleName string `json:"roleName"`
		}{old.Role})
	}); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	history, err := (Store{Registry: registry}).LoadStreamWithinTx(ctx, tx, key, 0)
	if err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].SchemaVersion != 1 {
		t.Fatal("load must return stored schema, not rewritten history")
	}
	type state struct {
		Role    string
		Applied int
	}
	root, err := NewAggregateRoot(key, state{}, func(s state) (state, error) { return s, nil }, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[state]{Name: "membership-current", Handlers: map[EventSignature]AggregateReducer[state]{
		{Type: "MembershipInvited", SchemaVersion: 2}: func(s *state, payload json.RawMessage) error {
			var v struct {
				RoleName string `json:"roleName"`
			}
			if err := json.Unmarshal(payload, &v); err != nil {
				return err
			}
			s.Role = v.RoleName
			s.Applied++
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := root.RehydrateUpcast(history, upcasters); err != nil {
		t.Fatal(err)
	}
	first, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	if first.Role != "reader" || first.Applied != 1 || root.Version() != 1 || len(root.PendingEvents()) != 0 {
		t.Fatalf("incorrect replay result: %+v", first)
	}
	if err := root.RehydrateUpcast(history, upcasters); err != nil {
		t.Fatal(err)
	}
	second, _ := root.State()
	if !reflect.DeepEqual(first, second) {
		t.Fatal("replay is not deterministic")
	}

	var afterCount, afterVersion int
	var afterPayload []byte
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&afterCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT event_schema_version,payload FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&afterVersion, &afterPayload); err != nil {
		t.Fatal(err)
	}
	if beforeCount != afterCount || afterVersion != storedVersion || string(storedPayload) != string(afterPayload) || history[0].SchemaVersion != 1 {
		t.Fatal("upcast replay rewrote durable event or emitted outbox effects")
	}
}
