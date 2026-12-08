package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Diagnostic only: explicit status predicate permits a partial priority
// index, while one LockRows still protects only the winning delivery.
const tenantDueOrderedOR = `SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 WHERE d.org_id=$3 AND d.reactor=$1 AND d.attempts<$2
 AND d.status IN ('pending','inflight')
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// Each disjoint branch yields its earliest unlocked candidate. The final
// merge preserves the original priority, NOT lease_until order. This may
// lock the losing branch's candidate too; measure that explicitly rather
// than silently treating this as equivalent worker concurrency.
const tenantDueSplitPriority = `WITH pending AS MATERIALIZED (
 SELECT d.event_id,d.attempts,d.next_attempt_at FROM es_reactor_deliveries d
 WHERE d.org_id=$3 AND d.reactor=$1 AND d.attempts<$2 AND d.status='pending'
 AND d.next_attempt_at<=statement_timestamp()
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED
), expired AS MATERIALIZED (
 SELECT d.event_id,d.attempts,d.next_attempt_at FROM es_reactor_deliveries d
 WHERE d.org_id=$3 AND d.reactor=$1 AND d.attempts<$2 AND d.status='inflight'
 AND d.lease_until<=statement_timestamp()
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED
)
SELECT event_id,attempts FROM (
 SELECT event_id,attempts,next_attempt_at FROM pending
 UNION ALL
 SELECT event_id,attempts,next_attempt_at FROM expired
) candidates ORDER BY next_attempt_at,event_id LIMIT 1`

// The preceding #286 experiment leaves all local rows non-due and foreign
// rows expired. Reuse its validated tenant FK and fixture, not runtime DDL.
// Both competing range and priority indexes are available to the planner;
// no enable_seqscan/bitmapscan overrides are used.
func compareTenantDuePriorityPlans(t *testing.T, pool *pgxpool.Pool, size int, first, second int64) {
	t.Helper()
	if err := guardDisposable(ctx, pool); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE INDEX es_test_tenant_priority_idx ON es_reactor_deliveries(org_id,reactor,next_attempt_at,event_id) WHERE status IN ('pending','inflight')",
		"CREATE INDEX es_test_tenant_inflight_priority_idx ON es_reactor_deliveries(org_id,reactor,next_attempt_at,event_id) WHERE status='inflight'",
	} {
		mixedLoadExec(t, pool, sql)
	}
	// Both indexes are removed by the enclosing augmented-schema cleanup.
	var third int64
	if err := pool.QueryRow(ctx, `SELECT event_id FROM es_stored_events
 WHERE org_id='org_A' AND aggregate_id='dense-due-tail' AND stream_version=3`).Scan(&third); err != nil {
		t.Fatal(err)
	}
	variants := []struct {
		name string
		sql  string
	}{
		{"fk_only", tenantDueFKOnly},
		{"ordered_or", tenantDueOrderedOR},
		{"split_priority", tenantDueSplitPriority},
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, scenario := range []string{"sparse_due", "dense_local_due", "active_early_priority", "exhausted_early_priority", "no_local_due"} {
		// Restore the three tail rows with equal first/second priority:
		// event_id must break the tie, not status or lease_until.
		mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries
 SET next_attempt_at=CASE WHEN event_id=$3 THEN '2001-01-02'::timestamptz ELSE '2001-01-01'::timestamptz END,
 attempts=CASE WHEN event_id=$2 THEN 1 ELSE 0 END,
 lease_until=CASE WHEN status='inflight' THEN '2000-12-31'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id IN ($1,$2,$3)`, first, second, third)
		// Keep the historical local statuses and lease tokens unchanged.
		mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries
 SET attempts=CASE WHEN status='inflight' THEN 1 ELSE 0 END,
 next_attempt_at='infinity',lease_until=CASE WHEN status='inflight' THEN 'infinity'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		switch scenario {
		case "dense_local_due":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries
 SET next_attempt_at='2002-01-01',
 lease_until=CASE WHEN status='inflight' THEN '2002-01-01'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		case "active_early_priority":
			// A priority-ordered scan must skip many active leases even
			// though their next_attempt_at precedes the eligible tail.
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='2000-01-01'
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND status='inflight' AND event_id<$1`, first)
		case "exhausted_early_priority":
			// Pre-sweep adversarial rows: eligible time but exhausted
			// attempts. The claim must exclude them independently.
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET attempts=3,next_attempt_at='2000-01-01',
 lease_until=CASE WHEN status='inflight' THEN '2000-01-01'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		case "no_local_due":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='infinity',
 lease_until=CASE WHEN status='inflight' THEN 'infinity'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker'`)
		}
		mixedLoadExec(t, pool, "ANALYZE es_reactor_deliveries")
		func() {
			lock, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Rollback(ctx)
			var held int64
			if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor='dense-due-worker' AND event_id=$1 FOR UPDATE", first).Scan(&held); err != nil || held != first {
				t.Fatalf("failed to hold earliest row: %d %v", held, err)
			}
			for _, variant := range variants {
				func() {
					if _, err := conn.Exec(ctx, "PREPARE es_tenant_priority(text,integer,text) AS "+variant.sql); err != nil {
						t.Fatal(err)
					}
					defer conn.Exec(ctx, "DEALLOCATE es_tenant_priority")
					for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
						// EXPLAIN ANALYZE takes real row locks. Roll back
						// before the separate behavioral claim probe.
						const execute = "EXECUTE es_tenant_priority('dense-due-worker',3,'org_A')"
						func() {
							tx, err := conn.Begin(ctx)
							if err != nil {
								t.Fatal(err)
							}
							defer tx.Rollback(ctx)
							setTenantPriorityPlanMode(t, tx, mode)
							var raw []byte
							if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+execute).Scan(&raw); err != nil {
								t.Fatal(err)
							}
							var docs []struct {
								Plan          leasePlanNode `json:"Plan"`
								ExecutionTime float64       `json:"Execution Time"`
							}
							if err := json.Unmarshal(raw, &docs); err != nil || len(docs) != 1 {
								t.Fatalf("invalid priority plan: %v", err)
							}
							p := docs[0].Plan
							s := tenantSourceStats(p)
							t.Logf("TENANT_PRIORITY SCALE=%d SCENARIO=%s VARIANT=%s MODE=%s SQL_MS=%.3f DELIVERY_VISITS=%.0f SOURCE_VISITS=%.0f BITMAP_ENTRIES=%.0f HITS=%.0f READS=%.0f", size, scenario, variant.name, mode, docs[0].ExecutionTime, s.delivery, s.source, s.bitmapEntries, p.SharedHits, p.SharedReads)
							t.Logf("TENANT_PRIORITY_TREE %s", raw)
							if err := tx.Rollback(ctx); err != nil {
								t.Fatal(err)
							}
						}()
						func() {
							tx, err := conn.Begin(ctx)
							if err != nil {
								t.Fatal(err)
							}
							defer tx.Rollback(ctx)
							setTenantPriorityPlanMode(t, tx, mode)
							var id int64
							var attempts int
							err = tx.QueryRow(ctx, execute).Scan(&id, &attempts)
							if scenario == "no_local_due" {
								if !errors.Is(err, pgx.ErrNoRows) {
									t.Fatalf("%s claimed non-due/foreign row: %d %v", variant.name, id, err)
								}
							} else if err != nil || id != second || attempts != 1 {
								t.Fatalf("%s/%s changed priority or attempt scope: %d %d %v", scenario, variant.name, id, attempts, err)
							}
							// A third independent transaction checks the
							// nonwinning pending candidate's lock footprint.
							// It must not be blocked by a single-winner query.
							free := tenantPriorityRowFree(t, pool, third)
							if (variant.name != "split_priority" || scenario == "no_local_due") && !free {
								t.Fatalf("%s unexpectedly locked losing candidate", variant.name)
							}
							t.Logf("TENANT_PRIORITY_LOCK SCALE=%d SCENARIO=%s VARIANT=%s MODE=%s LOSER_FREE=%t", size, scenario, variant.name, mode, free)
							if err := tx.Rollback(ctx); err != nil {
								t.Fatal(err)
							}
							if !tenantPriorityRowFree(t, pool, third) || !tenantPriorityRowFree(t, pool, second) {
								t.Fatal("diagnostic lock survived rollback")
							}
						}()
					}
				}()
			}
			if err := lock.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if scenario != "no_local_due" {
				for _, variant := range variants {
					tx, err := conn.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					var id int64
					var attempts int
					err = tx.QueryRow(ctx, variant.sql, "dense-due-worker", 3, "org_A").Scan(&id, &attempts)
					rollbackErr := tx.Rollback(ctx)
					if err != nil || rollbackErr != nil || id != first || attempts != 0 {
						t.Fatalf("%s/%s lost released earliest row or tie-break: %d %d %v %v", scenario, variant.name, id, attempts, err, rollbackErr)
					}
				}
			}
		}()
		t.Logf("TENANT_PRIORITY_FENCES SCALE=%d SCENARIO=%s tenant=true priority=true skip_locked=true rollback=true", size, scenario)
	}
}

func setTenantPriorityPlanMode(t *testing.T, tx pgx.Tx, mode string) {
	t.Helper()
	if _, err := tx.Exec(ctx, "SET LOCAL plan_cache_mode = "+mode); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '30s'"); err != nil {
		t.Fatal(err)
	}
}

func tenantPriorityRowFree(t *testing.T, pool *pgxpool.Pool, id int64) bool {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var got int64
	err = tx.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id=$1 FOR UPDATE SKIP LOCKED", id).Scan(&got)
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if err != nil || got != id {
		t.Fatalf("unexpected lock probe: %d %v", got, err)
	}
	return true
}
