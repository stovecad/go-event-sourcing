package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func schemaQuarantineWorker(t *testing.T, name string, includeStep bool) (Reactor, Store) {
	t.Helper()
	store, upcasters := fixtureHandlerUpcasters(t, includeStep)
	if err := upcasters.SetCurrent("MembershipActivated", 1); err != nil {
		t.Fatal(err)
	}
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error { return nil })
	worker.Store = store
	worker.EventTypes = []string{"MembershipInvited", "MembershipActivated"}
	worker.Upcasters = upcasters
	worker.QuarantineOnSchemaError = true
	return worker, store
}

func TestESGO01m_PoisonSchemaQuarantineDoesNotStarveValidEventAndRepairs(t *testing.T) {
	pool := poolForTest(t)
	poison := fixtureKey("schema-quarantine-poison")
	valid := fixtureKey("schema-quarantine-valid")
	original := commitFixture(t, pool, poison, 0, "schema-quarantine-old-invite", invite("reader"))[0]
	other := commitFixture(t, pool, valid, 0, "schema-quarantine-good-activated",
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})[0]

	worker, store := schemaQuarantineWorker(t, "schema-poison-and-valid", false)
	calls := 0
	var delivered []EventEnvelope
	worker.Handle = func(_ context.Context, e EventEnvelope) error {
		calls++
		delivered = append(delivered, e)
		return nil
	}
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || first.Claimed || !first.SchemaQuarantined ||
		first.SchemaErrorCode != ReactorSchemaCodeGap || first.EventID != original.EventID ||
		first.Delivered || first.RetryScheduled || first.DeadLettered || calls != 0 {
		t.Fatalf("poison must quarantine without effect/attempt: %+v err=%v calls=%d",
			first, err, calls)
	}
	var status, lastCode string
	var attempts int
	var quarantined bool
	if err := pool.QueryRow(ctx, "SELECT status,attempts,last_error_code,"+
		"next_attempt_at='infinity'::timestamptz FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, original.EventID).
		Scan(&status, &attempts, &lastCode, &quarantined); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 0 || lastCode != ReactorSchemaCodeGap || !quarantined {
		t.Fatalf("bad quarantined row: status=%s attempts=%d code=%s infinite=%v",
			status, attempts, lastCode, quarantined)
	}
	second, err := worker.TickOnce(ctx, pool)
	if err != nil || !second.Claimed || !second.Delivered || second.EventID != other.EventID ||
		second.Attempt != 1 || second.SchemaQuarantined || calls != 1 ||
		delivered[0].Type != "MembershipActivated" || delivered[0].SchemaVersion != 1 {
		t.Fatalf("valid event starved by poison: %+v err=%v calls=%d payload=%+v",
			second, err, calls, delivered)
	}
	// Old poison remains non-due indefinitely, not a tight loop of
	// SELECT/ROLLBACK/ErrUpcastGap with zero durable evidence.
	for i := 0; i < 12; i++ {
		idle, err := worker.TickOnce(ctx, pool)
		if err != nil || idle.Claimed || idle.SchemaQuarantined || calls != 1 {
			t.Fatalf("poison retried before operator repair at tick %d: %+v err=%v",
				i, idle, err)
		}
	}
	if err := pool.QueryRow(ctx, "SELECT status,attempts,"+
		"next_attempt_at='infinity'::timestamptz FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, original.EventID).
		Scan(&status, &attempts, &quarantined); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 0 || !quarantined {
		t.Fatalf("quarantine changed during idle polling: %s %d %v", status, attempts, quarantined)
	}

	// Repair pinned upcast chain from the SAME registry. Without authorized
	// resume the quarantined row cannot be selected even by fixed config.
	repaired := NewUpcasters(store.Registry)
	if err := repaired.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if err := repaired.SetCurrent("MembershipActivated", 1); err != nil {
		t.Fatal(err)
	}
	if err := repaired.Register("MembershipInvited", 1, 2, func(raw json.RawMessage) (json.RawMessage, error) {
		var old struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(raw, &old); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			Role string `json:"role"`
		}{Role: "current-" + old.Role})
	}); err != nil {
		t.Fatal(err)
	}
	worker.Upcasters = repaired
	stillIdle, err := worker.TickOnce(ctx, pool)
	if err != nil || stillIdle.Claimed || calls != 1 {
		t.Fatalf("reconfigured worker silently bypassed quarantine: %+v err=%v", stillIdle, err)
	}

	// A manual operator resume in a rolled-back tx cannot leak.
	rolled, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, rolled, poison.OrganizationID, worker.Name, original.EventID); err != nil {
		t.Fatal(err)
	}
	if err := rolled.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if again, err := worker.TickOnce(ctx, pool); err != nil || again.Claimed {
		t.Fatalf("rolled back quarantine resume leaked: %+v err=%v", again, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, poison.OrganizationID, worker.Name, original.EventID); err != nil {
		t.Fatal(err)
	}
	// In production PLT writes protected operator audit in this same tx.
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	resumed, err := worker.TickOnce(ctx, pool)
	if err != nil || !resumed.Delivered || resumed.Attempt != 1 ||
		resumed.EventID != original.EventID || calls != 2 ||
		delivered[1].SchemaVersion != 2 {
		t.Fatalf("repaired poison was not replayed once: %+v err=%v calls=%d",
			resumed, err, calls)
	}
	var payload struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(delivered[1].Payload, &payload); err != nil || payload.Role != "current-reader" {
		t.Fatalf("repair failed to upcast payload: %+v err=%v", payload, err)
	}
	if _, err := worker.TickOnce(ctx, pool); err != nil || calls != 2 {
		t.Fatalf("successful delivery replayed again: calls=%d err=%v", calls, err)
	}
	var originals, outbox, receipts int
	var storedVersion int
	if err := pool.QueryRow(ctx, "SELECT event_schema_version FROM es_stored_events WHERE event_id=$1",
		original.EventID).Scan(&storedVersion); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&originals); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_receipts").Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if storedVersion != 1 || originals != 2 || outbox != 2 || receipts != 0 {
		t.Fatalf("quarantine modified authoritative history: stored_v=%d events=%d outbox=%d receipts=%d",
			storedVersion, originals, outbox, receipts)
	}
}

func TestESGO01m_QuarantineRedactsBrokenTransformerAndUnknownStoredSchema(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("schema-failed-transform")
	event := commitFixture(t, pool, key, 0, "schema-failed-commit", invite("reader"))[0]
	worker, store := schemaQuarantineWorker(t, "schema-transform-error", false)
	if err := worker.Upcasters.Register("MembershipInvited", 1, 2, func(json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("top-secret-provider-key; user payload")
	}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	worker.Handle = func(context.Context, EventEnvelope) error {
		calls++
		return nil
	}
	got, err := worker.TickOnce(ctx, pool)
	if err != nil || !got.SchemaQuarantined || got.SchemaErrorCode != ReactorSchemaCodeFailed ||
		got.EventID != event.EventID || calls != 0 {
		t.Fatalf("failed transform was not quarantined: %+v err=%v", got, err)
	}
	var errorCode string
	if err := pool.QueryRow(ctx, "SELECT last_error_code FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, event.EventID).Scan(&errorCode); err != nil {
		t.Fatal(err)
	}
	if errorCode != ReactorSchemaCodeFailed || strings.Contains(errorCode, "secret") ||
		strings.Contains(got.SchemaErrorCode, "secret") {
		t.Fatalf("untrusted transformer error leaked to operator state: %q", errorCode)
	}
	_ = store

	// Simulate an unsupported persisted version in disposable test DB only.
	// This must be quarantined too, not repeatedly poison the worker tick.
	key2 := fixtureKey("schema-unrecognized")
	other := commitFixture(t, pool, key2, 0, "schema-unknown-commit", invite("reader"))[0]
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=99 "+
		"WHERE event_id=$1", other.EventID); err != nil {
		t.Fatal(err)
	}
	unknown, err := worker.TickOnce(ctx, pool)
	if err != nil || !unknown.SchemaQuarantined ||
		unknown.SchemaErrorCode != ReactorSchemaCodeUnsupported ||
		unknown.EventID != other.EventID || calls != 0 {
		t.Fatalf("unknown stored version not quarantined: %+v err=%v", unknown, err)
	}
}

func TestESGO01m_ResumeRejectsForeignDeliveredAndDoubleRequests(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("schema-resume-deny")
	event := commitFixture(t, pool, key, 0, "schema-resume-deny-commit", invite("reader"))[0]
	worker, _ := schemaQuarantineWorker(t, "schema-resume-deny", false)
	if report, err := worker.TickOnce(ctx, pool); err != nil || !report.SchemaQuarantined {
		t.Fatalf("no quarantined fixture: %+v err=%v", report, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, tc := range []struct {
		org, reactor string
		id           int64
	}{
		{"org_B", worker.Name, event.EventID},
		{key.OrganizationID, "other-reactor", event.EventID},
		{key.OrganizationID, worker.Name, 9223372036854775807},
	} {
		if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, tc.org, tc.reactor, tc.id); !errors.Is(err, ErrReactorNotSchemaQuarantined) {
			t.Fatalf("foreign/unknown quarantine release succeeded: %+v err=%v", tc, err)
		}
	}
	for _, tc := range []struct {
		org, reactor string
		id           int64
	}{
		{"", worker.Name, event.EventID},
		{key.OrganizationID, "", event.EventID},
		{key.OrganizationID, worker.Name, 0},
	} {
		if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, tc.org, tc.reactor, tc.id); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid release accepted: %+v err=%v", tc, err)
		}
	}
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, nil, key.OrganizationID, worker.Name, event.EventID); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil tx accepted: %v", err)
	}
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, key.OrganizationID, worker.Name, event.EventID); err != nil {
		t.Fatal(err)
	}
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, tx, key.OrganizationID, worker.Name, event.EventID); !errors.Is(err, ErrReactorNotSchemaQuarantined) {
		t.Fatalf("double resume accepted in same transaction: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	reject, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reject.Rollback(ctx)
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, reject, key.OrganizationID, worker.Name, event.EventID); !errors.Is(err, ErrReactorNotSchemaQuarantined) {
		t.Fatalf("stale resume accepted after commit: %v", err)
	}
}

func TestESGO01m_LegacyFailClosedStillAvailableAndOptInRequiresUpcasters(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("schema-optin")
	commitFixture(t, pool, key, 0, "schema-optin-commit", invite("reader"))
	store, broken := fixtureHandlerUpcasters(t, false)
	worker := fixtureReactor("schema-legacy-path", func(context.Context, EventEnvelope) error { return nil })
	worker.Store = store
	worker.Upcasters = broken
	// The existing PR #162 path remains source-compatible unless the
	// caller explicitly chooses non-lossy quarantine handling.
	if report, err := worker.TickOnce(ctx, pool); !errors.Is(err, ErrUpcastGap) || report.SchemaQuarantined || report.Claimed {
		t.Fatalf("legacy upcast failure changed: %+v err=%v", report, err)
	}
	var deliveries int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries").Scan(&deliveries); err != nil || deliveries != 0 {
		t.Fatalf("legacy failed claim unexpectedly persisted: count=%d err=%v", deliveries, err)
	}
	worker.Upcasters = nil
	worker.QuarantineOnSchemaError = true
	if _, err := worker.TickOnce(ctx, pool); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("schema quarantine without explicit registry/upcasters accepted: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries").Scan(&deliveries); err != nil || deliveries != 0 {
		t.Fatalf("invalid configuration unexpectedly persisted: count=%d err=%v", deliveries, err)
	}
}
