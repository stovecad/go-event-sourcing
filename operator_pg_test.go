package eventsourcing

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func readOnlyOperatorTx(t *testing.T, pool interface {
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

func TestESGO01e1_HistoryInspectionAndStreamStructure(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("operator-history")
	commitFixture(t, pool, key, 0, "operator-history-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: []byte("{}")},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: []byte(`{"role":"teacher"}`)},
	)
	tx := readOnlyOperatorTx(t, pool)
	page, err := InspectHistoryPageWithinTx(ctx, tx, key, 0, 2)
	if err != nil || page.HeadVersion != 3 || page.NextAfterVersion != 2 ||
		len(page.Events) != 2 || page.Complete || page.Events[0].Type != "MembershipInvited" {
		t.Fatalf("first inspection page: %+v err=%v", page, err)
	}
	last, err := InspectHistoryPageWithinTx(ctx, tx, key, page.NextAfterVersion, 2)
	if err != nil || !last.Complete || len(last.Events) != 1 || last.Events[0].StreamVersion != 3 {
		t.Fatalf("second inspection page: %+v err=%v", last, err)
	}
	integrity, err := CheckStreamStructureWithinTx(ctx, tx, key)
	if err != nil || !integrity.Contiguous || integrity.HeadVersion != 3 ||
		integrity.StoredEvents != 3 || integrity.FirstVersion != 1 || integrity.LastVersion != 3 {
		t.Fatalf("unexpected structure: %+v err=%v", integrity, err)
	}
	if _, err := InspectHistoryPageWithinTx(ctx, tx, key, 4, 2); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("future cursor accepted: %v", err)
	}
	missing := key
	missing.AggregateID = "not-a-stream"
	if _, err := CheckStreamStructureWithinTx(ctx, tx, missing); !errors.Is(err, ErrStreamNotFound) {
		t.Fatalf("unknown stream accepted: %v", err)
	}
	if _, err := InspectHistoryPageWithinTx(ctx, tx, missing, 0, 2); !errors.Is(err, ErrStreamNotFound) {
		t.Fatalf("unknown stream history accepted: %v", err)
	}
}

// Run a writer immediately after the diagnostic's first completed SQL read.
// A diagnostic issuing a second statement would see the new commit.
type structureTestTx struct {
	pgx.Tx
	afterRead func()
}

func (tx structureTestTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return structureTestRow{Row: tx.Tx.QueryRow(ctx, sql, args...), afterRead: tx.afterRead}
}

type structureTestRow struct {
	pgx.Row
	afterRead func()
}

func (r structureTestRow) Scan(dest ...any) error {
	if err := r.Row.Scan(dest...); err != nil {
		return err
	}
	r.afterRead()
	return nil
}

func TestCheckStreamStructureObservesOneReadCommittedSnapshot(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("operator-structure-concurrent-append")
	commitFixture(t, pool, key, 0, "operator-structure-before", invite("reader"))
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	committed := false
	reader := structureTestTx{Tx: tx, afterRead: func() {
		if !committed {
			commitFixture(t, pool, key, 1, "operator-structure-after",
				Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: []byte(`{}`)})
			committed = true
		}
	}}
	structure, err := CheckStreamStructureWithinTx(ctx, reader, key)
	if err != nil || structure != (StreamStructure{HeadVersion: 1, StoredEvents: 1, FirstVersion: 1, LastVersion: 1, Contiguous: true}) {
		t.Fatalf("first diagnostic mixed snapshots: %+v err=%v", structure, err)
	}
	structure, err = CheckStreamStructureWithinTx(ctx, tx, key)
	if err != nil || structure != (StreamStructure{HeadVersion: 2, StoredEvents: 2, FirstVersion: 1, LastVersion: 2, Contiguous: true}) {
		t.Fatalf("second diagnostic missed the concurrent append: %+v err=%v", structure, err)
	}
}

func TestESGO01e1_DetectMissingStoredEventAndMissingTail(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("operator-corrupt")
	commitFixture(t, pool, key, 0, "operator-corrupt-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: []byte("{}")},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: []byte(`{"role":"teacher"}`)},
	)
	// Deliberately tamper with the disposable fixture AFTER inserting valid
	// history. This checks diagnostics only; production never deletes events.
	_, err := pool.Exec(ctx, "DELETE FROM es_outbox WHERE event_id IN "+
		"(SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2)",
		key.OrganizationID, key.AggregateType, key.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, "DELETE FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2",
		key.OrganizationID, key.AggregateType, key.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	tx := readOnlyOperatorTx(t, pool)
	structure, err := CheckStreamStructureWithinTx(ctx, tx, key)
	if !errors.Is(err, ErrEventGap) || structure.Contiguous {
		t.Fatalf("deleted middle event not detected: %+v err=%v", structure, err)
	}
	if _, err := InspectHistoryPageWithinTx(ctx, tx, key, 0, 10); !errors.Is(err, ErrEventGap) {
		t.Fatalf("history gap undetected: %v", err)
	}
}

func TestESGO01e1_ProjectionLagAndBoundedDomainRebuild(t *testing.T) {
	pool := poolForTest(t)
	keys := []AggregateKey{fixtureKey("operator-a"), fixtureKey("operator-b"), fixtureKey("operator-c")}
	for _, key := range keys {
		commitFixture(t, pool, key, 0, "operator-commit-"+key.AggregateID,
			invite("reader"),
			Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: []byte("{}")})
	}
	scope := ProjectionScope{
		Projector:      "membership-generation",
		OrganizationID: keys[0].OrganizationID,
		AggregateType:  keys[0].AggregateType,
	}
	live := fixtureGenerationProjector(1)
	for _, key := range keys {
		if n, err := live.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
			t.Fatalf("live projection failed: n=%d err=%v", n, err)
		}
	}
	if err := fixtureActivate(t, pool, scope, 0, 1); err != nil {
		t.Fatal(err)
	}
	shadow := fixtureGenerationProjector(2)
	tx := readOnlyOperatorTx(t, pool)
	lag, err := InspectProjectionLagWithinTx(ctx, tx, scope, 2)
	if err != nil || lag.Streams != 3 || lag.LaggingStreams != 3 || lag.PendingEvents != 6 {
		t.Fatalf("shadow initial lag: %+v err=%v", lag, err)
	}
	if _, err := live.RebuildShadow(ctx, pool, scope, 1, 1, 4); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("active generation rebuild was accepted: %v", err)
	}
	partial, err := shadow.RebuildShadow(ctx, pool, scope, 2, 1, 1)
	if err != nil || partial.Completed || partial.Pages != 1 || partial.AppliedEvents != 2 {
		t.Fatalf("unexpected limited rebuild: %+v err=%v", partial, err)
	}
	done, err := shadow.RebuildShadow(ctx, pool, scope, 2, 1, 16)
	if err != nil || !done.Completed || done.RemainingEvents != 0 {
		t.Fatalf("shadow rebuild did not complete: %+v err=%v", done, err)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 1 {
		t.Fatalf("rebuild changed active pointer: active=%d err=%v", active, err)
	}
	checkTx := readOnlyOperatorTx(t, pool)
	liveLag, err := InspectProjectionLagWithinTx(ctx, checkTx, scope, 1)
	if err != nil || liveLag.LaggingStreams != 0 {
		t.Fatalf("live read model changed: %+v err=%v", liveLag, err)
	}
	shadowLag, err := InspectProjectionLagWithinTx(ctx, checkTx, scope, 2)
	if err != nil || shadowLag.LaggingStreams != 0 || shadowLag.PendingEvents != 0 {
		t.Fatalf("shadow read model remains behind: %+v err=%v", shadowLag, err)
	}
	for _, key := range keys {
		var role, status string
		var version int64
		if err := pool.QueryRow(ctx, "SELECT role,status,last_version FROM es_test_gen_view "+
			"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=2",
			key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&role, &status, &version); err != nil ||
			role != "reader" || status != "active" || version != 2 {
			t.Fatalf("invalid domain shadow state: role=%s status=%s version=%d err=%v", role, status, version, err)
		}
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 6 || outbox != 6 {
		t.Fatalf("rebuild emitted domain events/outbox: %d/%d", events, outbox)
	}
}

func TestESGO01e1_DeadLetterInspectorIsTenantScopedAndPayloadFree(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("operator-dead")
	commitFixture(t, pool, key, 0, "operator-dead-commit", invite("reader"))
	reactor := fixtureReactor("operator-failing-reactor", func(_ context.Context, _ EventEnvelope) error {
		return errors.New("domain secret that must not be stored")
	})
	reactor.MaxAttempts = 1
	report, err := reactor.TickOnce(ctx, pool)
	if err != nil || !report.DeadLettered {
		t.Fatalf("failed to create DLQ fixture: %+v err=%v", report, err)
	}
	tx := readOnlyOperatorTx(t, pool)
	items, err := ListDeadLettersWithinTx(ctx, tx, key.OrganizationID, reactor.Name, 0, 5)
	if err != nil || len(items) != 1 || items[0].EventID != report.EventID ||
		items[0].Key != key || items[0].Attempts != 1 || items[0].ErrorCode != "handler_failure" {
		t.Fatalf("wrong dead-letter listing: %+v err=%v", items, err)
	}
	foreign, err := ListDeadLettersWithinTx(ctx, tx, "org_B", reactor.Name, 0, 5)
	if err != nil || len(foreign) != 0 {
		t.Fatalf("foreign tenant DLQ leaked: %+v err=%v", foreign, err)
	}
	next, err := ListDeadLettersWithinTx(ctx, tx, key.OrganizationID, reactor.Name, report.EventID, 5)
	if err != nil || len(next) != 0 {
		t.Fatalf("DLQ cursor not applied: %+v err=%v", next, err)
	}
}

func TestESGO01e1_RejectInvalidDiagnosticInputs(t *testing.T) {
	key := fixtureKey("operator-invalid")
	if _, err := InspectHistoryPageWithinTx(ctx, nil, key, 0, 1); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil diagnostic tx accepted: %v", err)
	}
	if _, err := CheckStreamStructureWithinTx(ctx, nil, key); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil structure tx accepted: %v", err)
	}
	if _, err := ListDeadLettersWithinTx(ctx, nil, "org_A", "reactor", 0, 1); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil DLQ tx accepted: %v", err)
	}
}
