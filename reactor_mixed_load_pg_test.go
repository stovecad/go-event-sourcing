package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Capture the exact statements sent by the real claim helpers. The probe
// executes them in a disposable transaction that is rolled back. EXPLAIN
// ANALYZE of the UPDATE is also rolled back: never use this on live data.
type mixedLoadCaptureTx struct {
	pgx.Tx
	expireSQL  string
	expireArgs []any
	dueSQL     string
	dueArgs    []any
}

func (tx *mixedLoadCaptureTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.expireSQL == "" {
		tx.expireSQL = sql
		tx.expireArgs = append([]any(nil), args...)
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *mixedLoadCaptureTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.dueSQL == "" {
		tx.dueSQL = sql
		tx.dueArgs = append([]any(nil), args...)
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

const mixedLoadReactor = "mixed-load-worker"

func explainMixedLoadClaim(t *testing.T, pool *pgxpool.Pool, worker Reactor, size int) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	capture := &mixedLoadCaptureTx{Tx: tx}
	if err := worker.expireExhaustedReactorLeasesWithinTx(ctx, capture); err != nil {
		t.Fatal(err)
	}
	if _, _, err := worker.claimDueReactorDeliveryWithinTx(ctx, capture, "probe-rollback-token"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if capture.expireSQL == "" || capture.dueSQL == "" ||
		!reflect.DeepEqual(capture.expireArgs, []any{mixedLoadReactor, 3, "org_A", maxReactorSeedBatch}) ||
		!reflect.DeepEqual(capture.dueArgs, []any{mixedLoadReactor, 3, "org_A"}) {
		t.Fatal("claim SQL capture or exact fixture binding mismatch")
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	// Fixed fixture-only parameters match the actual helper arguments.
	// PREPARE explicitly exercises PostgreSQL custom/generic planning.
	queries := []struct {
		name    string
		prepare string
		execute string
	}{
		{"expired_sweep", "PREPARE es_mix_expire(text,integer,text,integer) AS " + capture.expireSQL,
			"EXECUTE es_mix_expire('mixed-load-worker',3,'org_A',64)"},
		{"due_claim", "PREPARE es_mix_due(text,integer,text) AS " + capture.dueSQL,
			"EXECUTE es_mix_due('mixed-load-worker',3,'org_A')"},
	}
	for _, q := range queries {
		if _, err := conn.Exec(ctx, q.prepare); err != nil {
			t.Fatal(err)
		}
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			func() {
				tx, err := conn.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				if _, err := tx.Exec(ctx, "SET LOCAL plan_cache_mode = "+mode); err != nil {
					t.Fatal(err)
				}
				var raw []byte
				if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+q.execute).Scan(&raw); err != nil {
					t.Fatal(err)
				}
				// UPDATE has zero root output rows; use the full JSON plan,
				// not the seed-page parser's nonempty-result constraint.
				var doc []esSeedExplainDoc
				if err := json.Unmarshal(raw, &doc); err != nil || len(doc) != 1 {
					t.Fatalf("invalid %s EXPLAIN: %v", q.name, err)
				}
				var tree bytes.Buffer
				if err := json.Compact(&tree, raw); err != nil {
					t.Fatal(err)
				}
				t.Logf("MIXED_PLAN SCALE=%d QUERY=%s MODE=%s SQL_MS=%.3f PLAN_MS=%.3f TREE=%s",
					size, q.name, mode, doc[0].ExecutionTime, doc[0].PlanningTime, tree.String())
				if err := tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			}()
		}
	}
	if _, err := conn.Exec(ctx, "DEALLOCATE es_mix_expire"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "DEALLOCATE es_mix_due"); err != nil {
		t.Fatal(err)
	}
}

type mixedLoadExpectation struct {
	kind    string
	dueFrom time.Time
}

func mixedLoadIDs(t *testing.T, pool *pgxpool.Pool, name string) []int64 {
	t.Helper()
	rows, err := pool.Query(ctx, "SELECT event_id FROM es_stored_events WHERE org_id='org_A' AND aggregate_id=$1 ORDER BY stream_version", name)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func mixedLoadExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func mixedLoadCount(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, sql, args...).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestESGO01s_OptionalMixedReactorLoad(t *testing.T) {
	if os.Getenv("ES105_REACTOR_MIXED_LOAD") != "1" {
		t.Skip("opt-in mixed history and live queue diagnostic on guarded disposable PG16 only")
	}
	pool := poolForTest(t)
	for _, size := range []int{1000000, 100000, 10000} {
		t.Run(fmt.Sprintf("history_%d", size), func(t *testing.T) {
			runMixedReactorLoad(t, pool, size)
		})
		if err := resetTestTables(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	for _, size := range []int{10000, 100000} {
		t.Run(fmt.Sprintf("dense_due_%d", size), func(t *testing.T) {
			runDenseDueClaimPlan(t, pool, size)
		})
		if err := resetTestTables(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
}

func runMixedReactorLoad(t *testing.T, pool *pgxpool.Pool, size int) {
	t.Helper()
	const (
		exhaustedCount = 80
		pendingCount   = 16
		recoverCount   = 16
		freshCount     = 16
		workers        = 4
	)
	seedDeliveredHistory(t, pool, "mixed-history", mixedLoadReactor, size)
	var historyEnd int64
	if err := pool.QueryRow(ctx, "SELECT max(event_id) FROM es_stored_events WHERE org_id='org_A' AND aggregate_id='mixed-history'").Scan(&historyEnd); err != nil {
		t.Fatal(err)
	}
	seedDeliveredHistory(t, pool, "mixed-tail", mixedLoadReactor, exhaustedCount+pendingCount+recoverCount+freshCount+2)
	ids := mixedLoadIDs(t, pool, "mixed-tail")
	if len(ids) != exhaustedCount+pendingCount+recoverCount+freshCount+2 {
		t.Fatal("unexpected mixed fixture cardinality")
	}
	exhausted := ids[:exhaustedCount]
	pending := ids[exhaustedCount : exhaustedCount+pendingCount]
	recoverable := ids[exhaustedCount+pendingCount : exhaustedCount+pendingCount+recoverCount]
	fresh := ids[exhaustedCount+pendingCount+recoverCount : len(ids)-2]
	future, active := ids[len(ids)-2], ids[len(ids)-1]
	// Insert a shared-reactor foreign pending receipt to prove claims stay
	// tenant-scoped even when event IDs and status ordering are interleaved.
	foreignKey := AggregateKey{OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: "mixed-foreign"}
	foreignEvents := commitFixture(t, pool, foreignKey, 0, "mixed-foreign-commit", invite("reader"), invite("teacher"))
	foreign, foreignExpired := foreignEvents[0].EventID, foreignEvents[1].EventID
	mixedLoadExec(t, pool, "INSERT INTO es_reactor_deliveries(reactor,event_id) VALUES($1,$2),($1,$3)", mixedLoadReactor, foreign, foreignExpired)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='foreign-expired',lease_until=clock_timestamp()-interval '5 seconds' WHERE reactor=$1 AND event_id=$2", mixedLoadReactor, foreignExpired)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='fixture-expired',lease_until=clock_timestamp()-interval '5 seconds' WHERE reactor=$1 AND event_id=ANY($2::bigint[])", mixedLoadReactor, exhausted)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='pending',attempts=0,next_attempt_at=clock_timestamp()-interval '5 seconds' WHERE reactor=$1 AND event_id=ANY($2::bigint[])", mixedLoadReactor, pending)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=1,lease_token='fixture-recover',lease_until=clock_timestamp()-interval '5 seconds' WHERE reactor=$1 AND event_id=ANY($2::bigint[])", mixedLoadReactor, recoverable)
	mixedLoadExec(t, pool, "DELETE FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=ANY($2::bigint[])", mixedLoadReactor, fresh)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='pending',attempts=0,next_attempt_at=clock_timestamp()+interval '1 hour' WHERE reactor=$1 AND event_id=$2", mixedLoadReactor, future)
	mixedLoadExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=1,lease_token='fixture-active',lease_until=clock_timestamp()+interval '1 hour' WHERE reactor=$1 AND event_id=$2", mixedLoadReactor, active)
	// The mixed-load test starts at a legitimate near-tail scan position.
	// The existing full cyclic planner benchmark covers complete history
	// traversal separately; this is not a claim of discovery from cursor 0.
	mixedLoadExec(t, pool, "INSERT INTO es_reactor_seed_cursors(org_id,reactor,after_event_id,pass_ceiling) VALUES('org_A',$1,$2,$3)", mixedLoadReactor, historyEnd, active)
	for _, table := range []string{"es_stored_events", "es_reactor_deliveries"} {
		mixedLoadExec(t, pool, "ANALYZE "+table)
	}
	expected := make(map[int64]mixedLoadExpectation, pendingCount+recoverCount+freshCount)
	for _, group := range []struct {
		kind string
		ids  []int64
		sql  string
	}{
		{"pending", pending, "SELECT next_attempt_at FROM es_reactor_deliveries WHERE reactor='mixed-load-worker' AND event_id=$1"},
		{"recovered_lease", recoverable, "SELECT lease_until FROM es_reactor_deliveries WHERE reactor='mixed-load-worker' AND event_id=$1"},
		{"fresh", fresh, "SELECT server_occurred_at FROM es_stored_events WHERE event_id=$1"},
	} {
		for _, id := range group.ids {
			var due time.Time
			if err := pool.QueryRow(ctx, group.sql, id).Scan(&due); err != nil {
				t.Fatal(err)
			}
			expected[id] = mixedLoadExpectation{kind: group.kind, dueFrom: due}
		}
	}
	var mu sync.Mutex
	calls := make(map[int64]int, len(expected))
	ages := make(map[string][]time.Duration)
	activeHandlers, peakHandlers := 0, 0
	var invalid int
	worker := fixtureReactor(mixedLoadReactor, func(handlerCtx context.Context, event EventEnvelope) error {
		mu.Lock()
		want, ok := expected[event.EventID]
		if !ok || event.Key.OrganizationID != "org_A" {
			invalid++
			mu.Unlock()
			return fmt.Errorf("unexpected mixed-load dispatch")
		}
		calls[event.EventID]++
		ages[want.kind] = append(ages[want.kind], time.Since(want.dueFrom))
		activeHandlers++
		if activeHandlers > peakHandlers {
			peakHandlers = activeHandlers
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			activeHandlers--
			mu.Unlock()
		}()
		// Small synthetic callback delay permits real overlapping handlers,
		// without any external network/provider effects.
		timer := time.NewTimer(5 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-handlerCtx.Done():
			return handlerCtx.Err()
		}
	})
	explainMixedLoadClaim(t, pool, worker, size)
	// Hold one exhausted lease and one due receipt in a separate transaction.
	// SKIP LOCKED must process other rows and leave these exact rows intact.
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	lockedIDs := []int64{exhausted[0], pending[0]}
	rows, err := lock.Query(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=ANY($2::bigint[]) FOR UPDATE", mixedLoadReactor, lockedIDs)
	if err != nil {
		t.Fatal(err)
	}
	lockedCount := 0
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		lockedCount++
	}
	rowErr := rows.Err()
	rows.Close()
	if rowErr != nil || lockedCount != 2 {
		t.Fatalf("failed to lock two fixture rows: count=%d err=%v", lockedCount, rowErr)
	}
	// Isolate the first lease sweep and leave fresh discovery for the four
	// concurrent workers; the production emergency-stop path still claims
	// already seeded due work.
	initial := worker
	initial.DisableHistoricalSeeding = true
	oneCtx, cancelOne := context.WithTimeout(ctx, 10*time.Second)
	one, err := initial.TickOnce(oneCtx, pool)
	cancelOne()
	if err != nil || !one.Delivered || !one.Seed.Disabled || one.EventID == pending[0] {
		t.Fatalf("first tick did not skip held row: %+v err=%v", one, err)
	}
	if dead := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead' AND last_error_code='lease_exhausted'", mixedLoadReactor); dead != maxReactorSeedBatch {
		t.Fatalf("single tick expired %d leases, expected cap %d", dead, maxReactorSeedBatch)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	tickErrs := make(chan error, workers)
	var times []time.Duration
	var claimed, seeded, scanned, deferred int
	wall := time.Now()
	loadCtx, cancelLoad := context.WithTimeout(ctx, 90*time.Second)
	defer cancelLoad()
	for n := 0; n < workers; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 80; i++ {
				mu.Lock()
				done := len(calls) >= len(expected)-1
				mu.Unlock()
				if done {
					return
				}
				tickCtx, cancel := context.WithTimeout(loadCtx, 10*time.Second)
				before := time.Now()
				report, err := worker.TickOnce(tickCtx, pool)
				elapsed := time.Since(before)
				cancel()
				if err != nil {
					tickErrs <- err
					return
				}
				if report.Seed.Scanned > maxReactorSeedScanEvents || report.Seed.Inserted > maxReactorSeedBatch ||
					report.EventID == pending[0] || (report.Claimed && !report.Delivered) {
					tickErrs <- fmt.Errorf("mixed concurrent tick invariant: %+v", report)
					return
				}
				mu.Lock()
				times = append(times, elapsed)
				scanned += report.Seed.Scanned
				seeded += report.Seed.Inserted
				if report.Seed.Deferred {
					deferred++
				}
				if report.Claimed {
					claimed++
				}
				mu.Unlock()
			}
			tickErrs <- fmt.Errorf("mixed queue did not drain within per-worker tick budget")
		}()
	}
	close(start)
	wg.Wait()
	cancelLoad()
	close(tickErrs)
	for err := range tickErrs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	wallElapsed := time.Since(wall)
	if len(calls) != len(expected)-1 || calls[pending[0]] != 0 || invalid != 0 || seeded != freshCount {
		t.Fatalf("unexpected drain before unlock: seen=%d expected=%d invalid=%d seeded=%d", len(calls), len(expected)-1, invalid, seeded)
	}
	for id, n := range calls {
		if n != 1 {
			t.Fatalf("duplicate fixture dispatch: %d x%d", id, n)
		}
	}
	if dead := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead' AND last_error_code='lease_exhausted'", mixedLoadReactor); dead != exhaustedCount-1 {
		t.Fatalf("held exhausted lease was not skipped: dead=%d", dead)
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	finalCtx, cancelFinal := context.WithTimeout(ctx, 10*time.Second)
	final, err := worker.TickOnce(finalCtx, pool)
	cancelFinal()
	if err != nil || !final.Delivered || final.EventID != pending[0] {
		t.Fatalf("locked pending did not recover: %+v err=%v", final, err)
	}
	if dead := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead' AND last_error_code='lease_exhausted'", mixedLoadReactor); dead != exhaustedCount {
		t.Fatalf("unlocked exhausted lease not swept: dead=%d", dead)
	}
	if len(calls) != len(expected) || invalid != 0 {
		t.Fatalf("missing or foreign callback: delivered=%d expected=%d invalid=%d", len(calls), len(expected), invalid)
	}
	for id := range expected {
		if calls[id] != 1 {
			t.Fatalf("expected one delivery for fixture event %d", id)
		}
	}
	// Verify durable attempt count and all untouched categories, not just
	// in-memory callback reports.
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='delivered' AND attempts=1 AND event_id=ANY($2::bigint[])", mixedLoadReactor, append(append([]int64{}, pending...), fresh...)); n != pendingCount+freshCount {
		t.Fatalf("fresh/pending attempt receipts: %d", n)
	}
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='delivered' AND attempts=2 AND event_id=ANY($2::bigint[])", mixedLoadReactor, recoverable); n != recoverCount {
		t.Fatalf("expired recoverable attempt receipts: %d", n)
	}
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='pending' AND event_id=ANY($2::bigint[])", mixedLoadReactor, []int64{future, foreign}); n != 2 {
		t.Fatalf("future/foreign pending state changed: %d", n)
	}
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='inflight' AND attempts=3 AND event_id=$2 AND lease_token='foreign-expired'", mixedLoadReactor, foreignExpired); n != 1 {
		t.Fatal("foreign exhausted lease changed")
	}
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='inflight' AND event_id=$2 AND lease_token='fixture-active'", mixedLoadReactor, active); n != 1 {
		t.Fatal("active lease overwritten")
	}
	if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND event_id<=$2 AND status='delivered' AND attempts=1", mixedLoadReactor, historyEnd); n != size {
		t.Fatalf("old delivered history changed: %d", n)
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	t.Logf("MIXED_LOAD SCALE=%d WORKERS=%d TICKS=%d CLAIMED=%d SEEDED=%d SCANNED=%d DEFERRED=%d PEAK_HANDLERS=%d WALL=%v P50=%v P95=%v P99=%v",
		size, workers, len(times), claimed, seeded, scanned, deferred, peakHandlers, wallElapsed,
		esSeedPercentile(times, 50), esSeedPercentile(times, 95), esSeedPercentile(times, 99))
	for _, kind := range []string{"pending", "recovered_lease", "fresh"} {
		samples := ages[kind]
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		t.Logf("MIXED_DUE_AGE SCALE=%d KIND=%s COUNT=%d P50=%v P95=%v MAX=%v", size, kind, len(samples),
			esSeedPercentile(samples, 50), esSeedPercentile(samples, 95), esSeedPercentile(samples, 100))
	}

	// Force an actual database statement wait, then cancel. Check rollback
	// of the existing seed cursor and ensure the next tick still succeeds.
	var cursorBefore, cursorAfter int64
	if err := pool.QueryRow(ctx, "SELECT after_event_id FROM es_reactor_seed_cursors WHERE org_id='org_A' AND reactor=$1", mixedLoadReactor).Scan(&cursorBefore); err != nil {
		t.Fatal(err)
	}
	block, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback(ctx)
	if _, err := block.Exec(ctx, "LOCK TABLE es_reactor_deliveries IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancelTick := context.WithTimeout(ctx, 300*time.Millisecond)
	canceled, tickErr := worker.TickOnce(cancelCtx, pool)
	deadline := cancelCtx.Err()
	cancelTick()
	if err := block.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if deadline != context.DeadlineExceeded || tickErr == nil || canceled.Claimed {
		t.Fatalf("cancellation did not fail closed: report=%+v err=%v deadline=%v", canceled, tickErr, deadline)
	}
	if err := pool.QueryRow(ctx, "SELECT after_event_id FROM es_reactor_seed_cursors WHERE org_id='org_A' AND reactor=$1", mixedLoadReactor).Scan(&cursorAfter); err != nil || cursorBefore != cursorAfter {
		t.Fatalf("canceled tick changed cursor: before=%d after=%d err=%v", cursorBefore, cursorAfter, err)
	}
	resumeCtx, cancelResume := context.WithTimeout(ctx, 10*time.Second)
	resumed, err := worker.TickOnce(resumeCtx, pool)
	cancelResume()
	if err != nil || resumed.Claimed || invalid != 0 {
		t.Fatalf("post-cancel recovery failed: report=%+v err=%v", resumed, err)
	}
	t.Logf("MIXED_CANCEL SCALE=%d cursor_rollback=true resumed=true", size)
}

// runDenseDueClaimPlan diagnoses actual current claim SQL with dense non-due
// and foreign queues. It deliberately does not assert a particular plan or
// wall-time SLO. Correct ordering, tenant scope and rollback are hard checks.
func runDenseDueClaimPlan(t *testing.T, pool *pgxpool.Pool, size int) {
	t.Helper()
	const name = "dense-due-worker"
	seedDeliveredHistory(t, pool, "dense-due-local", name, size)
	// Half the local history is future pending, half active inflight. Both
	// sets have valid attempts but must not be claimed or expired.
	mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries d SET status='pending',attempts=0,next_attempt_at='infinity'
FROM es_stored_events e WHERE d.reactor=$1 AND d.event_id=e.event_id AND e.org_id='org_A'
AND e.aggregate_id='dense-due-local' AND e.stream_version%2=0`, name)
	mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries d SET status='inflight',attempts=1,
next_attempt_at='2000-01-01',lease_token='dense-active',lease_until='infinity'
FROM es_stored_events e WHERE d.reactor=$1 AND d.event_id=e.event_id AND e.org_id='org_A'
AND e.aggregate_id='dense-due-local' AND e.stream_version%2=1`, name)

	// Same reactor, another organization, a dense queue that sorts before
	// the local eligible rows. The source records and outbox remain valid.
	mixedLoadExec(t, pool, `INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version)
VALUES('org_B','OrganizationMembership','dense-due-foreign',$1)`, size)
	mixedLoadExec(t, pool, `INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,
event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id)
SELECT 'org_B','OrganizationMembership','dense-due-foreign',n,'MembershipInvited',1,
'{"role":"reader"}'::jsonb,'dense-due-foreign-commit',n,'dense-due-fixture','admin_B'
FROM generate_series(1,$1::integer) n`, size)
	mixedLoadExec(t, pool, `INSERT INTO es_outbox(event_id)
SELECT event_id FROM es_stored_events WHERE org_id='org_B' AND aggregate_id='dense-due-foreign'`)
	mixedLoadExec(t, pool, `INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts,next_attempt_at)
SELECT $1,event_id,'pending',0,'2000-01-01' FROM es_stored_events
WHERE org_id='org_B' AND aggregate_id='dense-due-foreign'`, name)

	key := fixtureKey("dense-due-tail")
	tail := commitFixture(t, pool, key, 0, "dense-due-tail-commit", invite("first"), invite("second"), invite("third"))
	mixedLoadExec(t, pool, `INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts,next_attempt_at)
VALUES($1,$2,'pending',0,'2001-01-01'),($1,$3,'pending',0,'2001-01-02'),($1,$4,'pending',0,'2001-01-03')`,
		name, tail[0].EventID, tail[1].EventID, tail[2].EventID)
	// Make the middle row a recoverable expired lease. It must sort ahead
	// of the third pending row once the first eligible row is locked.
	mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET status='inflight',attempts=1,
lease_token='dense-expired',lease_until='2001-01-01' WHERE reactor=$1 AND event_id=$2`, name, tail[1].EventID)
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error {
		return fmt.Errorf("claim diagnostic must not execute handler")
	})
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	var held int64
	if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2 FOR UPDATE", name, tail[0].EventID).Scan(&held); err != nil {
		t.Fatal(err)
	}
	probe, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Rollback(ctx)
	capture := &mixedLoadCaptureTx{Tx: probe}
	id, attempts, err := worker.claimDueReactorDeliveryWithinTx(ctx, capture, "dense-probe")
	if err != nil || id != tail[1].EventID || attempts != 1 ||
		!reflect.DeepEqual(capture.dueArgs, []any{name, 3, "org_A"}) {
		t.Fatalf("runtime due claim changed ordering/scope: id=%d attempts=%d err=%v", id, attempts, err)
	}
	if err := probe.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	compareDenseDuePlans(t, pool, conn, capture.dueSQL, size, tail[1].EventID)
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Exact runtime claim again after release must select the earliest row.
	probe, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Rollback(ctx)
	id, attempts, err = worker.claimDueReactorDeliveryWithinTx(ctx, probe, "dense-retry")
	if err != nil || id != tail[0].EventID || attempts != 0 {
		t.Fatalf("released earliest row was skipped: id=%d attempts=%d err=%v", id, attempts, err)
	}
	if err := probe.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND lease_token IN ('dense-probe','dense-retry')", name); got != 0 {
		t.Fatal("diagnostic claim survived rollback")
	}
	t.Logf("DENSE_DUE_FENCES SCALE=%d tenant=true ordering=true skip_locked=true rollback=true", size)
	compareTenantDueIndexes(t, pool, capture.dueSQL, size, tail[0].EventID, tail[1].EventID)
}
