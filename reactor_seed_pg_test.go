package eventsourcing

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Each test uses the existing disposable guarded PG16 fixture. Source rows
// are inserted set-wise, not through a handler or untrusted migration.
func seedDeliveredHistory(t *testing.T, pool *pgxpool.Pool, name, reactor string, count int) {
	t.Helper()
	org := "org_A"
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) "+
		"VALUES($1,'OrganizationMembership',$2,$3)", org, name, count); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_stored_events("+
		"org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,"+
		"payload,commit_id,event_ordinal,command_id,actor_id) "+
		"SELECT $1,'OrganizationMembership',$2,n,'MembershipInvited',1,"+
		"'{\"role\":\"reader\"}'::jsonb,$3,n,'history-fixture','admin_A' "+
		"FROM generate_series(1,$4::integer) AS n", org, name, "seed-commit-"+name, count); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_outbox(event_id) "+
		"SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_id=$2",
		org, name); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts) "+
		"SELECT $1,e.event_id,'delivered',1 FROM es_stored_events e "+
		"WHERE e.org_id=$2 AND e.aggregate_id=$3", reactor, org, name); err != nil {
		t.Fatal(err)
	}
}

func TestESGO01n_BoundedTenThousandHistoryAndFreshDelivery(t *testing.T) {
	pool := poolForTest(t)
	reactor := "seed-scale-10k"
	seedDeliveredHistory(t, pool, "seed-scale-historical", reactor, 10000)
	// Foreign-tenant records must not be scanned or seeded by org_A.
	foreign := AggregateKey{OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: "seed-scale-foreign"}
	commitFixture(t, pool, foreign, 0, "seed-scale-foreign-commit", invite("teacher"))
	key := fixtureKey("seed-scale-fresh")
	newest := commitFixture(t, pool, key, 0, "seed-scale-fresh-commit", invite("writer"))[0]

	calls := 0
	worker := fixtureReactor(reactor, func(_ context.Context, event EventEnvelope) error {
		calls++
		if event.EventID != newest.EventID || event.Key != key {
			return errors.New("historical or foreign event unexpectedly redelivered")
		}
		return nil
	})
	var totalScanned int
	delivered := false
	for i := 0; i < 12; i++ {
		report, err := worker.TickOnce(ctx, pool)
		if err != nil {
			t.Fatalf("bounded sweep tick %d: %v", i, err)
		}
		if report.Seed.Scanned > maxReactorSeedScanEvents ||
			report.Seed.Inserted > maxReactorSeedBatch {
			t.Fatalf("scan/write unbounded: tick=%d report=%+v", i, report.Seed)
		}
		totalScanned += report.Seed.Scanned
		if report.Delivered {
			delivered = true
			if report.EventID != newest.EventID || calls != 1 {
				t.Fatalf("wrong fresh delivery after old rows: %+v", report)
			}
			break
		}
		if report.Claimed {
			t.Fatalf("old delivery incorrectly reclaimed: %+v", report)
		}
	}
	if !delivered || calls != 1 || totalScanned < 10001 ||
		totalScanned > 12*maxReactorSeedScanEvents {
		t.Fatalf("bounded history never discovered fresh event: delivered=%v calls=%d scanned=%d",
			delivered, calls, totalScanned)
	}
	idle, err := worker.TickOnce(ctx, pool)
	if err != nil || idle.Claimed || calls != 1 ||
		idle.Seed.Scanned > maxReactorSeedScanEvents {
		t.Fatalf("bad idle after catchup: report=%+v err=%v calls=%d", idle, err, calls)
	}
	var foreignCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries d "+
		"JOIN es_stored_events e ON e.event_id=d.event_id "+
		"WHERE d.reactor=$1 AND e.org_id=$2", reactor, foreign.OrganizationID).
		Scan(&foreignCount); err != nil || foreignCount != 0 {
		t.Fatalf("foreign delivery seeded: count=%d err=%v", foreignCount, err)
	}
	var afterID int64
	if err := pool.QueryRow(ctx, "SELECT after_event_id FROM es_reactor_seed_cursors "+
		"WHERE org_id=$1 AND reactor=$2", key.OrganizationID, reactor).Scan(&afterID); err != nil || afterID < 0 {
		t.Fatalf("cursor missing or invalid: after=%d err=%v", afterID, err)
	}
}

func TestESGO01n_LateLowerIDCommitAfterHigherIDAndCircularSweep(t *testing.T) {
	pool := poolForTest(t)
	name := "seed-late-commit"
	seedDeliveredHistory(t, pool, "seed-late-history", name, 2800)
	keyA := fixtureKey("seed-late-a")
	keyB := fixtureKey("seed-late-b")
	store := fixtureStore()
	txA, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	low, err := store.AppendWithinTx(ctx, txA, keyA, 0,
		EventMetadata{CommitID: "seed-late-commit-a", CommandID: "seed-late-cmd-a", ActorID: "admin_A"},
		[]Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txB.Rollback(ctx)
	high, err := store.AppendWithinTx(ctx, txB, keyB, 0,
		EventMetadata{CommitID: "seed-late-commit-b", CommandID: "seed-late-cmd-b", ActorID: "admin_A"},
		[]Event{invite("teacher")})
	if err != nil {
		t.Fatal(err)
	}
	if high[0].EventID <= low[0].EventID {
		t.Fatal("fixture did not allocate higher ID to faster commit")
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var got []int64
	worker := fixtureReactor(name, func(_ context.Context, event EventEnvelope) error {
		got = append(got, event.EventID)
		return nil
	})
	foundB := false
	for i := 0; i < 6; i++ {
		report, err := worker.TickOnce(ctx, pool)
		if err != nil || report.Seed.Scanned > maxReactorSeedScanEvents {
			t.Fatalf("pre-late-commit tick %d: %+v err=%v", i, report, err)
		}
		if report.Delivered {
			if report.EventID != high[0].EventID {
				t.Fatalf("uncommitted lower ID leaked: %+v", report)
			}
			foundB = true
			break
		}
	}
	if !foundB {
		t.Fatal("committed higher ID stranded behind old delivered source")
	}
	if err := txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	foundA := false
	for i := 0; i < 8; i++ {
		report, err := worker.TickOnce(ctx, pool)
		if err != nil || report.Seed.Scanned > maxReactorSeedScanEvents {
			t.Fatalf("post-late-commit tick %d: %+v err=%v", i, report, err)
		}
		if report.Delivered {
			if report.EventID != low[0].EventID {
				t.Fatalf("wrong replay after keyset wrap: %+v", report)
			}
			foundA = true
			break
		}
	}
	if !foundA || len(got) != 2 || got[0] != high[0].EventID || got[1] != low[0].EventID {
		t.Fatalf("inverted commit lost during sweep: got=%v wanted=%d,%d", got, high[0].EventID, low[0].EventID)
	}
}

func TestESGO01n_SeedAndCursorRollBackTogetherAfterInvalidEvent(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("seed-rollback")
	event := commitFixture(t, pool, key, 0, "seed-rollback-original", invite("reader"))[0]
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=999 WHERE event_id=$1", event.EventID); err != nil {
		t.Fatal(err)
	}
	worker := fixtureReactor("seed-rollback-reactor", func(context.Context, EventEnvelope) error {
		return errors.New("unexpected handler invocation")
	})
	report, err := worker.TickOnce(ctx, pool)
	if !errors.Is(err, ErrUnsupportedSchema) || report.Claimed {
		t.Fatalf("invalid source dispatched: report=%+v err=%v", report, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rollback left ghost delivery: count=%d err=%v", count, err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_seed_cursors").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rollback left cursor skipping source: count=%d err=%v", count, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=1 WHERE event_id=$1", event.EventID); err != nil {
		t.Fatal(err)
	}
	worker.Handle = func(_ context.Context, received EventEnvelope) error {
		if received.EventID != event.EventID {
			return errors.New("wrong restored event")
		}
		return nil
	}
	recovered, err := worker.TickOnce(ctx, pool)
	if err != nil || !recovered.Delivered || recovered.EventID != event.EventID ||
		recovered.Seed.Inserted != 1 {
		t.Fatalf("rolled back scan lost recovery: %+v err=%v", recovered, err)
	}
}

func TestESGO01n_ConcurrentCursorLockSkipsWithoutBlockingAndResumes(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("seed-cursor-concurrent")
	name := "seed-lock-subscriber"
	// Seed the empty cursor first, then hold a row lock with another PG tx.
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error { return nil })
	if report, err := worker.TickOnce(ctx, pool); err != nil || report.Claimed {
		t.Fatalf("unexpected empty setup tick: %+v err=%v", report, err)
	}
	commitFixture(t, pool, key, 0, "seed-cursor-new-event", invite("reader"))
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var after int64
	if err := tx.QueryRow(ctx, "SELECT after_event_id FROM es_reactor_seed_cursors "+
		"WHERE org_id=$1 AND reactor=$2 FOR UPDATE", key.OrganizationID, name).Scan(&after); err != nil {
		t.Fatal(err)
	}
	otherCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	before := time.Now()
	blockedReport, err := worker.TickOnce(otherCtx, pool)
	if err != nil || blockedReport.Claimed || !blockedReport.Seed.Deferred ||
		time.Since(before) > 1000*time.Millisecond {
		t.Fatalf("SKIP LOCKED failed on competing seed worker: %+v err=%v", blockedReport, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	success, err := worker.TickOnce(ctx, pool)
	if err != nil || !success.Delivered || success.Seed.Inserted != 1 {
		t.Fatalf("fresh event stranded after cursor unlock: %+v err=%v", success, err)
	}
}

func TestESGO01n_TrustedEmergencyStopCanStillClaimExistingDelivery(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("seed-emergency")
	newEvent := commitFixture(t, pool, key, 0, "seed-emergency-event", invite("reader"))[0]
	worker := fixtureReactor("seed-emergency-stop", func(context.Context, EventEnvelope) error { return nil })
	worker.DisableHistoricalSeeding = true
	idle, err := worker.TickOnce(ctx, pool)
	if err != nil || idle.Claimed || !idle.Seed.Disabled {
		t.Fatalf("emergency stop still scanned/claimed: %+v err=%v", idle, err)
	}
	var seeded int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries").Scan(&seeded); err != nil || seeded != 0 {
		t.Fatalf("emergency-stop seeded source: %d err=%v", seeded, err)
	}
	worker.DisableHistoricalSeeding = false
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || !first.Delivered || first.EventID != newEvent.EventID {
		t.Fatalf("reactivated historical source did not deliver: %+v err=%v", first, err)
	}

	// Even with seed paused, a previously seeded due retry is still eligible.
	retryKey := fixtureKey("seed-emergency-retry")
	commitFixture(t, pool, retryKey, 0, "seed-emergency-retry-event", invite("teacher"))
	worker.Handle = func(context.Context, EventEnvelope) error {
		return errors.New("provider unavailable")
	}
	pending, err := worker.TickOnce(ctx, pool)
	if err != nil || !pending.RetryScheduled {
		t.Fatalf("could not create due retry fixture: %+v err=%v", pending, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, pending.EventID); err != nil {
		t.Fatal(err)
	}
	worker.DisableHistoricalSeeding = true
	worker.Handle = func(context.Context, EventEnvelope) error { return nil }
	result, err := worker.TickOnce(ctx, pool)
	if err != nil || !result.Delivered || !result.Seed.Disabled ||
		result.EventID != pending.EventID {
		t.Fatalf("emergency stop wrongly halted already-seeded retry: %+v err=%v", result, err)
	}
}

func TestESGO01n_OptionalLargeExplainAnalyzeBenchmarks(t *testing.T) {
	if os.Getenv("ES105_REACTOR_SEED_BENCH") != "1" {
		t.Skip("set ES105_REACTOR_SEED_BENCH=1 only on disposable PG16 for 100k/1m EXPLAIN ANALYZE")
	}
	pool := poolForTest(t)
	for _, count := range []int{100000, 1000000} {
		name := fmt.Sprintf("seed-explain-%d", count)
		seedDeliveredHistory(t, pool, name, "seed-bench-worker", count)
		var explain strings.Builder
		rows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+
			"WITH source_page AS MATERIALIZED ("+
			"SELECT event_id,event_type FROM es_stored_events "+
			"WHERE org_id=$1 AND event_id>$2 ORDER BY event_id LIMIT $3) "+
			"SELECT s.event_id,s.event_type,(d.event_id IS NULL) FROM source_page s "+
			"LEFT JOIN es_reactor_deliveries d ON d.reactor=$4 AND d.event_id=s.event_id "+
			"ORDER BY s.event_id",
			"org_A", int64(count/2), maxReactorSeedScanEvents, "seed-bench-worker")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			explain.WriteString(line + "\n")
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("PG16 EXPLAIN (ANALYZE,BUFFERS) %d delivered history:\n%s",
			count, explain.String())
		// All operations above use the disposable fixture; clean between
		// scales so size is meaningful and no previous-run rows leak.
		if err := resetTestTables(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
}
