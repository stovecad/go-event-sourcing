package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"
)

// Independent SEC oracles for the ES-owned package. PLT remains the actor and
// resource authorizer; these tests only verify the event persistence boundary.
func TestSEC_ESRejectsInvalidSecondEventWithoutPartialAppend(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("sec-invalid-tail")
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = (testStore{}).AppendWithinTx(ctx, tx, key, 0, "sec-batch", "sec-command", "admin_A",
		[]Event{
			invite("reader"),
			{Type: "MembershipActivated", SchemaVersion: 999, Payload: json.RawMessage("{}")},
		})
	if !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("second event schema must reject whole batch: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	head, events, outbox, _ := state(t, p, key)
	if head != 0 || events != 0 || outbox != 0 {
		t.Fatalf("rejected batch persisted state: head=%d events=%d outbox=%d", head, events, outbox)
	}
}

func TestSEC_ESEqualAggregateIDsStayIsolatedAcrossTenants(t *testing.T) {
	p := poolForTest(t)
	sharedID := "sec-shared-member"
	orgA := fixtureKey(sharedID)
	orgB := AggregateKey{
		OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: sharedID,
	}
	commitFixture(t, p, orgA, 0, "sec-org-a", invite("reader"))
	commitFixture(t, p, orgB, 0, "sec-org-b", invite("teacher"))
	applied, err := tick(ctx, p, false)
	if err != nil || applied != 2 {
		t.Fatalf("expected two separate streams: applied=%d err=%v", applied, err)
	}
	for _, tc := range []struct {
		key  AggregateKey
		role string
	}{{orgA, "reader"}, {orgB, "teacher"}} {
		var got string
		err := p.QueryRow(ctx,
			"SELECT role FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
			tc.key.OrganizationID, tc.key.AggregateType, tc.key.AggregateID,
		).Scan(&got)
		if err != nil || got != tc.role {
			t.Fatalf("tenant projection mismatch: org=%s role=%q err=%v", tc.key.OrganizationID, got, err)
		}
	}
	applied, err = tick(ctx, p, false)
	if err != nil || applied != 0 {
		t.Fatalf("replay must not reapply tenant events: applied=%d err=%v", applied, err)
	}
	_, events, outbox, _ := state(t, p, orgA)
	if events != 2 || outbox != 2 {
		t.Fatalf("replay caused extra durable effects: events=%d outbox=%d", events, outbox)
	}
}

func TestSEC_ESEventBodyCannotForgeTrustedEnvelope(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("sec-forged-metadata")
	commitFixture(t, p, key, 0, "sec-meta",
		Event{
			Type: "MembershipInvited", SchemaVersion: 1,
			Payload: json.RawMessage(`{"role":"reader","actor_id":"outsider_B","org_id":"org_B","is_admin":true}`),
		})
	var actor, organization string
	err := p.QueryRow(ctx,
		"SELECT actor_id,org_id FROM es_stored_events WHERE aggregate_id=$1",
		key.AggregateID,
	).Scan(&actor, &organization)
	if err != nil {
		t.Fatal(err)
	}
	if actor != "admin_A" || organization != "org_A" {
		t.Fatalf("payload forged metadata: actor=%q org=%q", actor, organization)
	}
	applied, err := tick(ctx, p, false)
	if err != nil || applied != 1 {
		t.Fatalf("valid membership role did not project: applied=%d err=%v", applied, err)
	}
}
