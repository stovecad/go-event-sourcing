package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

// #162/#170/#171 combined: quarantine poison without consuming a lease-aware
// handler call; allow the next committed event; authorized repair resumes v2.
func TestESGOCombined_QuarantinePreservesLeaseDeliveryAndResume(t *testing.T) {
	pool := poolForTest(t)
	poison := fixtureKey("combined-quarantine-poison")
	valid := fixtureKey("combined-quarantine-good")
	old := commitFixture(t, pool, poison, 0, "combined-quarantine-old", invite("reader"))[0]
	good := commitFixture(t, pool, valid, 0, "combined-quarantine-good-event", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})[0]
	worker, store := schemaQuarantineWorker(t, "combined-quarantine-effect-worker", false)
	worker.Handle = nil
	worker.EventTypes = []string{"MembershipInvited", "MembershipActivated"}
	calls := make(map[int64]int)
	worker.HandleDelivery = func(c context.Context, e EventEnvelope, d ReactorDelivery) error {
		calls[e.EventID]++
		expected, err := ReactorIdempotencyKey(e.Key.OrganizationID, worker.Name, e.EventID)
		if err != nil || d.IdempotencyKey != expected {
			return fmt.Errorf("unstable tenant-scoped effect key")
		}
		if e.EventID == old.EventID && (e.SchemaVersion != 2 || e.Type != "MembershipInvited") {
			return fmt.Errorf("poison delivered without v2 upcast")
		}
		if e.EventID == good.EventID && (e.SchemaVersion != 1 || e.Type != "MembershipActivated") {
			return fmt.Errorf("good event has wrong schema")
		}
		return d.Renew(c)
	}
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || first.Claimed || !first.SchemaQuarantined || first.EventID != old.EventID || len(calls) != 0 {
		t.Fatalf("first poison not quarantined: %+v err=%v calls=%d", first, err, len(calls))
	}
	next, err := worker.TickOnce(ctx, pool)
	if err != nil || !next.Delivered || next.EventID != good.EventID || calls[good.EventID] != 1 {
		t.Fatalf("good event starved by poison: %+v err=%v", next, err)
	}
	idle, err := worker.TickOnce(ctx, pool)
	if err != nil || idle.Claimed || calls[old.EventID] != 0 {
		t.Fatalf("quarantined poison redispatched without repair: %+v err=%v", idle, err)
	}

	repaired := NewUpcasters(store.Registry)
	if err := repaired.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if err := repaired.SetCurrent("MembershipActivated", 1); err != nil {
		t.Fatal(err)
	}
	if err := repaired.Register("MembershipInvited", 1, 2, func(raw json.RawMessage) (json.RawMessage, error) {
		var value struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			Role string `json:"role"`
		}{Role: "current-" + value.Role})
	}); err != nil {
		t.Fatal(err)
	}
	worker.Upcasters = repaired
	denied, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, denied, "foreign_org", worker.Name, old.EventID); err == nil {
		_ = denied.Rollback(ctx)
		t.Fatal("foreign tenant resumed quarantined delivery")
	}
	if err := denied.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, poison.OrganizationID, worker.Name, old.EventID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	resumed, err := worker.TickOnce(ctx, pool)
	if err != nil || !resumed.Delivered || resumed.EventID != old.EventID || calls[old.EventID] != 1 {
		t.Fatalf("resumed poison failed lease-aware v2 dispatch: %+v err=%v", resumed, err)
	}
	var sourceSchema int
	if err := pool.QueryRow(ctx, "SELECT event_schema_version FROM es_stored_events WHERE event_id=$1", old.EventID).Scan(&sourceSchema); err != nil {
		t.Fatal(err)
	}
	if sourceSchema != 1 {
		t.Fatalf("upcast rewrote immutable source schema: %d", sourceSchema)
	}
}
