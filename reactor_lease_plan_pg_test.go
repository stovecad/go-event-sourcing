package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Capture the actual post-0006 production statement and its bindings.
type leasePlanCaptureTx struct {
	pgx.Tx
	sql  string
	args []any
}

func (tx *leasePlanCaptureTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.sql = sql
	tx.args = append([]any(nil), args...)
	return tx.Tx.Exec(ctx, sql, args...)
}

const leasePlanReactor = "lease-plan-worker"

// Historical PRE-0006 sweep from master 3f86063ff313 / #212.
// Keep this frozen comparison separate from the canonical runtime query.
// The historical baseline intentionally uses the old volatile cutoff and
// numeric PK ordering. It is not invoked by production code.
const leasePlanHistoricalSweep = `WITH expired AS (SELECT d.reactor,d.event_id FROM es_reactor_deliveries d JOIN es_stored_events e ON e.event_id=d.event_id WHERE e.org_id=$3 AND d.reactor=$1 AND d.status='inflight' AND d.attempts >= $2 AND d.lease_until <= clock_timestamp() ORDER BY d.event_id LIMIT $4 FOR UPDATE OF d SKIP LOCKED) UPDATE es_reactor_deliveries d SET status='dead',lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp(),last_error_code='lease_exhausted' FROM expired x WHERE d.reactor=x.reactor AND d.event_id=x.event_id`

// Isolate the old schema within the guarded disposable fixture. Restore
// the actual embedded 0006 migration, not a second copy of its index DDL.
func leasePlanSetRangeIndex(t *testing.T, pool *pgxpool.Pool, enabled bool) {
	t.Helper()
	if err := guardDisposable(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if enabled {
		migration, err := schemaFS.ReadFile("migrations/0006_reactor_inflight_lease_idx.sql")
		if err != nil {
			t.Fatal(err)
		}
		leasePlanExec(t, pool, string(migration))
	} else {
		leasePlanExec(t, pool, "DROP INDEX es_reactor_deliveries_inflight_lease_idx")
	}
	var present bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('es_reactor_deliveries_inflight_lease_idx') IS NOT NULL").Scan(&present); err != nil || present != enabled {
		t.Fatalf("diagnostic schema mismatch: index=%v expected=%v err=%v", present, enabled, err)
	}
}

func leasePlanExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func leasePlanCapture(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	capture := &leasePlanCaptureTx{Tx: tx}
	worker := fixtureReactor(leasePlanReactor, func(context.Context, EventEnvelope) error { return nil })
	if err := worker.expireExhaustedReactorLeasesWithinTx(ctx, capture); err != nil {
		t.Fatal(err)
	}
	if capture.sql != reactorExpireExhaustedLeasesQuery || !reflect.DeepEqual(capture.args, []any{leasePlanReactor, 3, "org_A", maxReactorSeedBatch}) {
		t.Fatal("unexpected production sweep statement or bindings")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	return capture.sql
}

func leasePlanChangedIDs(t *testing.T, tx pgx.Tx) []int64 {
	t.Helper()
	rows, err := tx.Query(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead' AND last_error_code='lease_exhausted' ORDER BY event_id", leasePlanReactor)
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

type leasePlanNode struct {
	Type        string          `json:"Node Type"`
	Relation    string          `json:"Relation Name"`
	Index       string          `json:"Index Name"`
	Rows        float64         `json:"Actual Rows"`
	Loops       float64         `json:"Actual Loops"`
	Filtered    float64         `json:"Rows Removed by Filter"`
	Rechecked   float64         `json:"Rows Removed by Index Recheck"`
	SharedHits  float64         `json:"Shared Hit Blocks"`
	SharedReads float64         `json:"Shared Read Blocks"`
	Plans       []leasePlanNode `json:"Plans"`
}

// Includes both candidate-selection and update-target scans. Counts are
// approximate EXPLAIN tuple visits, not unique rows or physical page reads.
func leasePlanScanStats(node leasePlanNode) (visited, filtered float64, indexes []string) {
	if node.Relation == "es_reactor_deliveries" && strings.Contains(node.Type, "Scan") {
		visited += (node.Rows + node.Filtered + node.Rechecked) * node.Loops
		filtered += node.Filtered * node.Loops
		if node.Index != "" {
			indexes = append(indexes, node.Index)
		}
	}
	for _, child := range node.Plans {
		v, f, i := leasePlanScanStats(child)
		visited += v
		filtered += f
		indexes = append(indexes, i...)
	}
	return
}

// EXPLAIN ANALYZE executes the UPDATE. Every probe checks exact selected IDs
// and rolls back, including the attempts, lease token and status changes.
func leasePlanProbe(t *testing.T, pool *pgxpool.Pool, sql, label, density string, scale int, want []int64) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "PREPARE es_lease_plan(text,integer,text,integer) AS "+sql); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_lease_plan")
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
			var raw []byte
			if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_lease_plan('lease-plan-worker',3,'org_A',64)").Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var doc []struct {
				Plan          leasePlanNode `json:"Plan"`
				ExecutionTime float64       `json:"Execution Time"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil || len(doc) != 1 {
				t.Fatalf("invalid sweep plan: %v", err)
			}
			if got := leasePlanChangedIDs(t, tx); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s %s selected different IDs: got=%v want=%v", label, mode, got, want)
			}
			visited, filtered, indexes := leasePlanScanStats(doc[0].Plan)
			t.Logf("LEASE_PLAN SCALE=%d DENSITY=%s VARIANT=%s MODE=%s SQL_MS=%.3f VISITED=%.0f FILTERED=%.0f HITS=%.0f READS=%.0f INDEXES=%s",
				scale, density, label, mode, doc[0].ExecutionTime, visited, filtered, doc[0].Plan.SharedHits, doc[0].Plan.SharedReads, strings.Join(indexes, ","))
			var compact any
			if err := json.Unmarshal(raw, &compact); err != nil {
				t.Fatal(err)
			}
			tree, err := json.Marshal(compact)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("LEASE_TREE SCALE=%d DENSITY=%s VARIANT=%s MODE=%s %s", scale, density, label, mode, tree)
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}()
	}
}

func leasePlanLockedComparison(t *testing.T, pool *pgxpool.Pool, firstID int64, scale int, density string, variants ...struct{ label, sql string }) {
	t.Helper()
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	var held int64
	if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2 FOR UPDATE", leasePlanReactor, firstID).Scan(&held); err != nil {
		t.Fatal(err)
	}
	want := make([]int64, maxReactorSeedBatch)
	for i := range want {
		want[i] = firstID + int64(i) + 1
	}
	for _, variant := range variants {
		leasePlanProbe(t, pool, variant.sql, variant.label, density, scale, want)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestESGO01t_ExpiredLeasePlanAlternatives(t *testing.T) {
	for _, scale := range []int{10000, 100000} {
		t.Run(fmt.Sprintf("history_%d", scale), func(t *testing.T) {
			pool := poolForTest(t)
			const exhausted = 80
			const future = 4096
			seedDeliveredHistory(t, pool, "lease-plan-history", leasePlanReactor, scale)
			seedDeliveredHistory(t, pool, "lease-plan-tail", leasePlanReactor, exhausted+future+16)
			var firstID int64
			if err := pool.QueryRow(ctx, "SELECT min(event_id) FROM es_stored_events WHERE aggregate_id='lease-plan-tail' AND org_id='org_A'").Scan(&firstID); err != nil {
				t.Fatal(err)
			}
			// Leases are far from the time boundary throughout the experiment.
			leasePlanExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='expired-fixture',lease_until=clock_timestamp()-interval '1 hour' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", leasePlanReactor, firstID, firstID+exhausted)
			leasePlanExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=1,lease_token='recover-fixture',lease_until=clock_timestamp()-interval '1 hour' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", leasePlanReactor, firstID+exhausted+future, firstID+exhausted+future+16)
			foreignKey := AggregateKey{OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: "lease-plan-foreign"}
			foreign := commitFixture(t, pool, foreignKey, 0, "lease-plan-foreign-commit", invite("reader"))[0].EventID
			leasePlanExec(t, pool, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts,lease_token,lease_until) VALUES($1,$2,'inflight',3,'foreign-fixture',clock_timestamp()-interval '1 hour')", leasePlanReactor, foreign)
			runtimeQuery := leasePlanCapture(t, pool)
			baseline := leasePlanHistoricalSweep
			// Reconstruct the historical sort-only alternative from the
			// frozen old SQL. Verify the combined alternative still matches
			// the exact production statement, apart from whitespace.
			sortCandidate := strings.Replace(baseline, "ORDER BY d.event_id LIMIT", "ORDER BY (d.event_id + 0) LIMIT", 1)
			combined := strings.Replace(sortCandidate, "lease_until <= clock_timestamp()", "lease_until <= statement_timestamp()", 1)
			normalize := func(sql string) string {
				// Ignore the formatting-only whitespace around the CTE
				// parentheses when comparing the old string and raw SQL.
				return strings.Join(strings.Fields(sql), "")
			}
			if normalize(combined) != normalize(runtimeQuery) {
				t.Fatal("historical combined candidate no longer matches current runtime; update comparison explicitly")
			}
			for _, density := range []string{"sparse", "dense_future"} {
				if density == "dense_future" {
					leasePlanExec(t, pool, "UPDATE es_reactor_deliveries SET status='inflight',attempts=3,lease_token='future-fixture',lease_until=clock_timestamp()+interval '1 hour' WHERE reactor=$1 AND event_id >= $2 AND event_id < $3", leasePlanReactor, firstID+exhausted, firstID+exhausted+future)
				}
				// Start each density at the historical pre-0006 schema.
				leasePlanSetRangeIndex(t, pool, false)
				leasePlanExec(t, pool, "ANALYZE es_stored_events")
				leasePlanExec(t, pool, "ANALYZE es_reactor_deliveries")
				leasePlanLockedComparison(t, pool, firstID, scale, density,
					struct{ label, sql string }{"historical_baseline_pre0006", baseline},
					struct{ label, sql string }{"historical_sort_only_pre0006", sortCandidate})
				// Restore the real 0006 index outside any held-row tx.
				// Both index-enabled probes run on the same schema.
				leasePlanSetRangeIndex(t, pool, true)
				leasePlanLockedComparison(t, pool, firstID, scale, density,
					struct{ label, sql string }{"historical_sql_with_0006", baseline},
					struct{ label, sql string }{"runtime_sql_with_0006", runtimeQuery})
			}
			var dead int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='dead'", leasePlanReactor).Scan(&dead); err != nil || dead != 0 {
				t.Fatalf("diagnostic sweep did not roll back: dead=%d err=%v", dead, err)
			}
		})
	}
}
