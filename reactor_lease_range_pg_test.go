package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type leaseRangePlanNode struct {
	Type      string               `json:"Node Type"`
	Relation  string               `json:"Relation Name"`
	Index     string               `json:"Index Name"`
	IndexCond string               `json:"Index Cond"`
	Rows      float64              `json:"Actual Rows"`
	Loops     float64              `json:"Actual Loops"`
	Filtered  float64              `json:"Rows Removed by Filter"`
	Rechecked float64              `json:"Rows Removed by Index Recheck"`
	Plans     []leaseRangePlanNode `json:"Plans"`
}

func leaseRangePlanStats(node leaseRangePlanNode) (visits float64, rangeIndex bool) {
	if node.Relation == "es_reactor_deliveries" && strings.Contains(node.Type, "Scan") {
		visits += (node.Rows + node.Filtered + node.Rechecked) * node.Loops
	}
	rangeIndex = node.Index == "es_reactor_deliveries_inflight_lease_idx" && strings.Contains(node.IndexCond, "lease_until")
	for _, child := range node.Plans {
		n, used := leaseRangePlanStats(child)
		visits += n
		rangeIndex = rangeIndex || used
	}
	return
}

func leaseRangeExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

type leaseRangeQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func leaseRangeAssertDead(t *testing.T, db leaseRangeQuerier, name string, want []int64) {
	t.Helper()
	rows, err := db.Query(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead' AND last_error_code='lease_exhausted' ORDER BY event_id", name)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wrong exhausted receipt IDs: got=%v want=%v", got, want)
	}
}

func leaseRangeExplain(t *testing.T, pool *pgxpool.Pool, name string, count int, want []int64) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "PREPARE es_lease_range(text,integer,text,integer) AS "+reactorExpireExhaustedLeasesQuery); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_lease_range")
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
			if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '10s'"); err != nil {
				t.Fatal(err)
			}
			// Names come only from fixed fixture constants, never user data.
			if name != "seed-plan-worker" && name != "lease-range-worker" {
				t.Fatal("unexpected fixture reactor")
			}
			var raw []byte
			if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_lease_range('"+name+"',3,'org_A',64)").Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var docs []struct {
				Plan          leaseRangePlanNode `json:"Plan"`
				ExecutionTime float64            `json:"Execution Time"`
			}
			if err := json.Unmarshal(raw, &docs); err != nil || len(docs) != 1 {
				t.Fatalf("invalid expired sweep EXPLAIN: %v", err)
			}
			visits, rangeIndex := leaseRangePlanStats(docs[0].Plan)
			t.Logf("LEASE_RANGE SCALE=%d MODE=%s SQL_MS=%.3f DELIVERY_VISITS=%.0f RANGE_INDEX=%v", count, mode, docs[0].ExecutionTime, visits, rangeIndex)
			var full any
			if err := json.Unmarshal(raw, &full); err != nil {
				t.Fatal(err)
			}
			tree, err := json.Marshal(full)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("LEASE_RANGE_TREE SCALE=%d MODE=%s %s", count, mode, tree)
			// Fixture-specific plan regression, not a universal physical bound.
			if !rangeIndex || visits > 512 {
				t.Fatalf("lease range plan regressed: index=%v visits=%.0f", rangeIndex, visits)
			}
			leaseRangeAssertDead(t, tx, name, want)
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}()
	}
}

func TestESGO01u_ExpiredLeaseRangeAndFences(t *testing.T) {
	pool := poolForTest(t)
	seedDeliveredHistory(t, pool, "lease-range-history", "lease-range-worker", 10000)
	testExpiredLeaseRangeWithHistory(t, pool, "lease-range-worker", 10000)
}

// Reused by the normal 10k test and existing opt-in 100k/1m planner suite.
func testExpiredLeaseRangeWithHistory(t *testing.T, pool *pgxpool.Pool, name string, count int) {
	t.Helper()
	const exhausted = 80
	const future = 4096
	foreignKey := AggregateKey{OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: "range-foreign"}
	foreign := commitFixture(t, pool, foreignKey, 0, "range-foreign-commit", invite("reader"))[0].EventID
	leaseRangeExec(t, pool, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts,lease_token,lease_until) VALUES($1,$2,'inflight',3,'range-foreign',clock_timestamp()-interval '1 hour')", name, foreign)
	seedDeliveredHistory(t, pool, "lease-range-tail", name, exhausted+future+16)
	var first int64
	if err := pool.QueryRow(ctx, "SELECT min(event_id) FROM es_stored_events WHERE org_id='org_A' AND aggregate_id='lease-range-tail'").Scan(&first); err != nil {
		t.Fatal(err)
	}
	leaseRangeExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='range-expired',lease_until=clock_timestamp()-interval '1 hour' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", name, first, first+exhausted)
	leaseRangeExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='range-active',lease_until=clock_timestamp()+interval '10 minutes' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", name, first+exhausted, first+exhausted+future)
	leaseRangeExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=1,lease_token='range-recoverable',lease_until=clock_timestamp()-interval '1 hour' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", name, first+exhausted+future, first+exhausted+future+16)
	leaseRangeExec(t, pool, "ANALYZE es_stored_events")
	leaseRangeExec(t, pool, "ANALYZE es_reactor_deliveries")
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error {
		return errors.New("expired sweep must not execute a handler")
	})
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	var held int64
	if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2 FOR UPDATE", name, first).Scan(&held); err != nil {
		t.Fatal(err)
	}
	want := make([]int64, maxReactorSeedBatch)
	for i := range want {
		want[i] = first + int64(i) + 1
	}
	leaseRangeExplain(t, pool, name, count, want)
	leaseRangeAssertDead(t, pool, name, nil)
	sweep, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sweep.Rollback(ctx)
	sweepCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := worker.expireExhaustedReactorLeasesWithinTx(sweepCtx, sweep); err != nil {
		t.Fatal(err)
	}
	leaseRangeAssertDead(t, sweep, name, want)
	if err := sweep.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	leaseRangeAssertDead(t, pool, name, nil)

	sweep, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sweep.Rollback(ctx)
	if err := worker.expireExhaustedReactorLeasesWithinTx(sweepCtx, sweep); err != nil {
		t.Fatal(err)
	}
	// Renew an active final-attempt lease on a different connection while
	// the sweep holds exhausted rows.
	active := ReactorDelivery{pool: pool, organizationID: "org_A", reactor: name,
		eventID: first + exhausted, token: "range-active", duration: time.Hour}
	if err := active.Renew(sweepCtx); err != nil {
		t.Fatalf("concurrent active lease renewal failed: %v", err)
	}
	if err := sweep.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	leaseRangeAssertDead(t, pool, name, want)
	var renewed bool
	if err := pool.QueryRow(ctx, "SELECT status='inflight' AND lease_token='range-active' AND lease_until>clock_timestamp()+interval '30 minutes' FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2", name, active.eventID).Scan(&renewed); err != nil || !renewed {
		t.Fatalf("renewed final-attempt lease lost: renewed=%v err=%v", renewed, err)
	}

	// Force a real SQL wait. Cancellation must leave committed receipts
	// intact and the rest eligible for another sweep.
	block, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback(ctx)
	if _, err := block.Exec(ctx, "LOCK TABLE es_reactor_deliveries IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	cancelTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelTx.Rollback(ctx)
	// pgx may close a canceled connection asynchronously. Record the
	// backend PID so recovery waits for the canceled transaction to end,
	// rather than mistaking SKIP LOCKED on a still-unwinding connection
	// for permanent loss of a delivery.
	var canceledPID int
	if err := cancelTx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&canceledPID); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancelWait := context.WithTimeout(ctx, 300*time.Millisecond)
	err = worker.expireExhaustedReactorLeasesWithinTx(cancelCtx, cancelTx)
	waitErr := cancelCtx.Err()
	cancelWait()
	if err == nil || !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("expected canceled SQL wait: err=%v ctx=%v", err, waitErr)
	}
	rollbackErr := cancelTx.Rollback(ctx)
	if err := block.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// A canceled client's rollback can fail because the connection is
	// closed while its server-side transaction is still unwinding. Wait
	// until the backend is gone or its transaction has ended. The
	// deadline is a test failure, not permission to skip a lost receipt.
	drainCtx, cancelDrain := context.WithTimeout(ctx, 10*time.Second)
	defer cancelDrain()
	for {
		var running bool
		if err := pool.QueryRow(drainCtx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND pid<>pg_backend_pid() AND xact_start IS NOT NULL)", canceledPID).Scan(&running); err != nil {
			t.Fatalf("canceled backend did not drain: rollback=%v err=%v", rollbackErr, err)
		}
		if !running {
			break
		}
		select {
		case <-drainCtx.Done():
			t.Fatalf("canceled backend transaction still active: rollback=%v", rollbackErr)
		case <-time.After(10 * time.Millisecond):
		}
	}
	leaseRangeAssertDead(t, pool, name, want)
	retry, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Rollback(ctx)
	retryCtx, cancelRetry := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRetry()
	if err := worker.expireExhaustedReactorLeasesWithinTx(retryCtx, retry); err != nil {
		t.Fatal(err)
	}
	if err := retry.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	all := make([]int64, exhausted)
	for i := range all {
		all[i] = first + int64(i)
	}
	leaseRangeAssertDead(t, pool, name, all)
	var unchanged int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='inflight' AND event_id >= $2 AND event_id < $3", name, first+exhausted, first+exhausted+future+16).Scan(&unchanged); err != nil || unchanged != future+16 {
		t.Fatalf("future/recoverable receipts changed: count=%d err=%v", unchanged, err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2 AND status='inflight' AND attempts=3 AND lease_token='range-foreign'", name, foreign).Scan(&unchanged); err != nil || unchanged != 1 {
		t.Fatalf("foreign lease changed: count=%d err=%v", unchanged, err)
	}
	t.Logf("LEASE_RANGE_FENCES SCALE=%d ordered=true cap=64 rollback=true renewed=true cancellation=true resumed=true", count)
}
