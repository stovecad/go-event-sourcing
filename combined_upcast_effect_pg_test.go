package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

// A named Reactor must carry #162's pinned upcast into #170's lease-aware
// handler without changing the committed source event or delivery identity.
func TestESGOCombined_ReactorUpcastAndTokenBoundEffectDelivery(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("combined-upcaster-effect")
	original := commitFixture(t, pool, key, 0, "combined-upcaster-effect-invite", invite("reader"))[0]
	store, upcasters := fixtureHandlerUpcasters(t, true)
	worker := fixtureReactor("combined-upcaster-effect-reactor", nil)
	worker.Store = store
	worker.Upcasters = upcasters
	worker.Handle = nil
	worker.EventTypes = []string{"MembershipInvited"}
	var gotCalls int
	worker.HandleDelivery = func(c context.Context, env EventEnvelope, d ReactorDelivery) error {
		gotCalls++
		if env.Key != key || env.EventID != original.EventID || env.SchemaVersion != 2 || d.Attempt != 1 {
			return fmt.Errorf("lease handler lost pinned source identity/version")
		}
		var payload struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(env.Payload, &payload); err != nil {
			return err
		}
		if payload.Role != "current-reader" {
			return fmt.Errorf("handler saw stale payload: %s", payload.Role)
		}
		expected, err := ReactorIdempotencyKey(key.OrganizationID, worker.Name, original.EventID)
		if err != nil || d.IdempotencyKey != expected {
			return fmt.Errorf("effect delivery key mismatch")
		}
		return d.Renew(c)
	}
	report, err := worker.TickOnce(ctx, pool)
	if err != nil || !report.Claimed || !report.Delivered || report.Attempt != 1 || gotCalls != 1 {
		t.Fatalf("combined upcast/effect dispatch failed: %+v err=%v calls=%d", report, err, gotCalls)
	}
	var schemaVersion int
	if err := pool.QueryRow(ctx, "SELECT event_schema_version FROM es_stored_events WHERE event_id=$1", original.EventID).Scan(&schemaVersion); err != nil {
		t.Fatal(err)
	}
	if schemaVersion != 1 {
		t.Fatalf("handler upcast rewrote canonical event schema: %d", schemaVersion)
	}
	again, err := worker.TickOnce(ctx, pool)
	if err != nil || again.Claimed || gotCalls != 1 {
		t.Fatalf("already ACKed event redelivered: %+v %v", again, err)
	}
}
