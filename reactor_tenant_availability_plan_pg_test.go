package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The generated value is eligibility, not the existing priority. Inflight
// rows keep their original next_attempt_at even when lease_until differs.
// No wall clock is embedded in the generated column or partial indexes.
const tenantAvailabilityPredicate = `d.org_id=$3 AND d.reactor=$1
 AND d.attempts<$2 AND d.status IN ('pending','inflight')
 AND d.es_test_available_at<=statement_timestamp()`

const tenantAvailabilityRange = `SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 WHERE ` + tenantAvailabilityPredicate + `
 ORDER BY d.next_attempt_at + interval '0 seconds',d.event_id
 LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// MaxAttempts is validated in Reactor as 1..32. Equality on each attempt
// bucket permits a two-sided tenant/attempt/time index range. This gate
// deliberately does NOT lock a candidate and does NOT cap the final claim.
// Both gate and claim observe one statement snapshot and stable cutoff.
const tenantAvailabilityGate = `WITH ready AS MATERIALIZED (
 SELECT 1 FROM generate_series(0,$2-1) AS a(attempt)
 CROSS JOIN LATERAL (
 SELECT 1 FROM es_reactor_deliveries q
 WHERE q.org_id=$3 AND q.reactor=$1 AND q.attempts=a.attempt
 AND q.status IN ('pending','inflight')
 AND q.es_test_available_at<=statement_timestamp()
 LIMIT 1
 ) hit LIMIT 1
)
SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 WHERE EXISTS (SELECT 1 FROM ready) AND ` + tenantAvailabilityPredicate

const tenantAvailabilityGatedPriority = tenantAvailabilityGate + `
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// Alternative policy ONLY: sorting by eligibility can reorder expired
// inflight vs pending deliveries. This is not a compatible replacement.
const tenantAvailabilityGatedTime = tenantAvailabilityGate + `
 ORDER BY d.es_test_available_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// An unordered LIMIT 1 let PostgreSQL choose a repeated sequential scan
// for each attempt bucket (#562 initial measurement). Request the minimum
// eligible timestamp in index order, then test the cutoff outside the
// limited subquery. This is logically exact, even with all candidates
// locked: it is still only a nonlocking existence gate.
const tenantAvailabilityOrderedGate = `WITH ready AS MATERIALIZED (
 SELECT 1 FROM generate_series(0,$2-1) AS a(attempt)
 CROSS JOIN LATERAL (
 SELECT q.es_test_available_at FROM es_reactor_deliveries q
 WHERE q.org_id=$3 AND q.reactor=$1 AND q.attempts=a.attempt
 AND q.status IN ('pending','inflight')
 ORDER BY q.es_test_available_at,q.event_id LIMIT 1
 ) hit WHERE hit.es_test_available_at<=statement_timestamp() LIMIT 1
)
SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 WHERE EXISTS (SELECT 1 FROM ready) AND ` + tenantAvailabilityPredicate

const tenantAvailabilityOrderedGatePriority = tenantAvailabilityOrderedGate + `
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

const tenantAvailabilityOrderedGateTime = tenantAvailabilityOrderedGate + `
 ORDER BY d.es_test_available_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

func compareTenantAvailabilityPlans(t *testing.T, pool *pgxpool.Pool, size int, first, second int64) {
	t.Helper()
	if err := guardDisposable(ctx, pool); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"ALTER TABLE es_reactor_deliveries ADD COLUMN es_test_available_at timestamptz GENERATED ALWAYS AS (CASE WHEN status='pending' THEN next_attempt_at WHEN status='inflight' THEN lease_until ELSE NULL END) STORED",
		"CREATE INDEX es_test_tenant_available_idx ON es_reactor_deliveries(org_id,reactor,es_test_available_at,event_id) WHERE status IN ('pending','inflight')",
		"CREATE INDEX es_test_tenant_attempt_available_idx ON es_reactor_deliveries(org_id,reactor,attempts,es_test_available_at,event_id) WHERE status IN ('pending','inflight')",
	} {
		mixedLoadExec(t, pool, sql)
	}
	defer mixedLoadExec(t, pool, "ALTER TABLE es_reactor_deliveries DROP COLUMN es_test_available_at")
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
		{"range_priority", tenantAvailabilityRange},
		{"gated_priority", tenantAvailabilityGatedPriority},
		{"gated_time", tenantAvailabilityGatedTime},
		{"ordered_gate_priority", tenantAvailabilityOrderedGatePriority},
		{"ordered_gate_time", tenantAvailabilityOrderedGateTime},
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, scenario := range []string{"sparse_due", "dense_local_due", "active_early_priority", "exhausted_early_priority", "exhausted_only", "no_local_due"} {
		// Earlier lease expiry for the second row intentionally disagrees
		// with original priority. With first locked, both policies pick
		// second; after release only the old priority must pick first.
		mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries
 SET next_attempt_at=CASE WHEN event_id=$3 THEN '2001-01-02'::timestamptz ELSE '2001-01-01'::timestamptz END,
 attempts=CASE WHEN event_id=$2 THEN 1 ELSE 0 END,
 lease_until=CASE WHEN status='inflight' THEN '2000-12-31'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id IN ($1,$2,$3)`, first, second, third)
		mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries
 SET attempts=CASE WHEN status='inflight' THEN 1 ELSE 0 END,
 next_attempt_at='infinity',lease_until=CASE WHEN status='inflight' THEN 'infinity'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		switch scenario {
		case "dense_local_due":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='2002-01-01',
 lease_until=CASE WHEN status='inflight' THEN '2002-01-01'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		case "active_early_priority":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='2000-01-01'
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND status='inflight' AND event_id<$1`, first)
		case "exhausted_early_priority", "exhausted_only":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET attempts=3,next_attempt_at='2000-01-01',
 lease_until=CASE WHEN status='inflight' THEN '2000-01-01'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
			if scenario == "exhausted_only" {
				mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET attempts=3
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id IN ($1,$2,$3)`, first, second, third)
			}
		case "no_local_due":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='infinity',
 lease_until=CASE WHEN status='inflight' THEN 'infinity'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker'`)
		}
		empty := scenario == "exhausted_only" || scenario == "no_local_due"
		mixedLoadExec(t, pool, "ANALYZE es_reactor_deliveries")
		func() {
			lock, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Rollback(ctx)
			var held int64
			if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor='dense-due-worker' AND event_id=$1 FOR UPDATE", first).Scan(&held); err != nil || held != first {
				t.Fatalf("failed to hold earliest delivery: %d %v", held, err)
			}
			for _, variant := range variants {
				func() {
					if _, err := conn.Exec(ctx, "PREPARE es_availability(text,integer,text) AS "+variant.sql); err != nil {
						t.Fatal(err)
					}
					defer conn.Exec(ctx, "DEALLOCATE es_availability")
					for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
						const execute = "EXECUTE es_availability('dense-due-worker',3,'org_A')"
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
								t.Fatalf("invalid availability plan: %v", err)
							}
							p := docs[0].Plan
							s := tenantSourceStats(p)
							t.Logf("TENANT_AVAILABLE SCALE=%d SCENARIO=%s VARIANT=%s MODE=%s SQL_MS=%.3f DELIVERY_VISITS=%.0f SOURCE_VISITS=%.0f BITMAP_ENTRIES=%.0f HITS=%.0f READS=%.0f", size, scenario, variant.name, mode, docs[0].ExecutionTime, s.delivery, s.source, s.bitmapEntries, p.SharedHits, p.SharedReads)
							t.Logf("TENANT_AVAILABLE_TREE %s", raw)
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
							if empty {
								if !errors.Is(err, pgx.ErrNoRows) {
									t.Fatalf("%s/%s claimed ineligible event %d: %v", variant.name, scenario, id, err)
								}
							} else if err != nil || id != second || attempts != 1 {
								t.Fatalf("%s/%s wrong selected row: %d %d %v", variant.name, scenario, id, attempts, err)
							}
							if !tenantPriorityRowFree(t, pool, third) {
								t.Fatal("losing candidate locked")
							}
							if !empty && tenantPriorityRowFree(t, pool, second) {
								t.Fatal("winner not locked")
							}
							if err := tx.Rollback(ctx); err != nil {
								t.Fatal(err)
							}
							if !tenantPriorityRowFree(t, pool, second) {
								t.Fatal("winner lock survived rollback")
							}
						}()
						t.Logf("TENANT_AVAILABLE_LOCK SCALE=%d SCENARIO=%s VARIANT=%s MODE=%s loser_free=true rollback=true", size, scenario, variant.name, mode)
					}
				}()
			}
			if err := lock.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if !empty {
				for _, variant := range variants {
					tx, err := conn.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					var id int64
					var attempts int
					err = tx.QueryRow(ctx, variant.sql, "dense-due-worker", 3, "org_A").Scan(&id, &attempts)
					rollbackErr := tx.Rollback(ctx)
					want, wantAttempts := first, 0
					if variant.name == "gated_time" || variant.name == "ordered_gate_time" {
						want, wantAttempts = second, 1
					}
					if err != nil || rollbackErr != nil || id != want || attempts != wantAttempts {
						t.Fatalf("%s/%s priority contract mismatch: %d %d %v %v", variant.name, scenario, id, attempts, err, rollbackErr)
					}
					t.Logf("TENANT_AVAILABLE_ORDER SCALE=%d SCENARIO=%s VARIANT=%s preserves_original=%t", size, scenario, variant.name, variant.name != "gated_time" && variant.name != "ordered_gate_time")
				}
			}
			if scenario == "sparse_due" {
				testTenantAvailabilityLockedAndAttempts(t, pool, conn, first, second, third)
			}
		}()
		t.Logf("TENANT_AVAILABLE_FENCES SCALE=%d SCENARIO=%s scope=true attempts=true skip_locked=true rollback=true", size, scenario)
	}
}

// A true gate is only proof of visible eligible work, not an unlocked row.
// Hold ALL eligible rows: the actual claim must return empty, without a
// wait or false claim. Release them and vary the runtime attempt threshold.
func testTenantAvailabilityLockedAndAttempts(t *testing.T, pool *pgxpool.Pool, conn *pgxpool.Conn, first, second, third int64) {
	t.Helper()
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	rows, err := lock.Query(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor='dense-due-worker' AND event_id=ANY($1::bigint[]) FOR UPDATE", []int64{first, second, third})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	rows.Close()
	if rows.Err() != nil || n != 3 {
		t.Fatalf("failed to hold all eligible rows: %d %v", n, rows.Err())
	}
	for _, sql := range []string{tenantAvailabilityRange, tenantAvailabilityGatedPriority, tenantAvailabilityGatedTime, tenantAvailabilityOrderedGatePriority, tenantAvailabilityOrderedGateTime} {
		func() {
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			setTenantPriorityPlanMode(t, tx, "force_generic_plan")
			var id int64
			var attempts int
			if err := tx.QueryRow(ctx, sql, "dense-due-worker", 3, "org_A").Scan(&id, &attempts); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("all-locked claim: %d %v", id, err)
			}
		}()
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{1, 2, 3, 32} {
		for _, sql := range []string{tenantAvailabilityRange, tenantAvailabilityGatedPriority, tenantAvailabilityGatedTime, tenantAvailabilityOrderedGatePriority, tenantAvailabilityOrderedGateTime} {
			func() {
				tx, err := conn.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				setTenantPriorityPlanMode(t, tx, "force_generic_plan")
				var id int64
				var attempts int
				want := first
				if (sql == tenantAvailabilityGatedTime || sql == tenantAvailabilityOrderedGateTime) && limit > 1 {
					want = second
				}
				if err := tx.QueryRow(ctx, sql, "dense-due-worker", limit, "org_A").Scan(&id, &attempts); err != nil || id != want || attempts >= limit {
					t.Fatalf("attempt threshold %d: %d %d %v", limit, id, attempts, err)
				}
			}()
		}
	}
	t.Log("TENANT_AVAILABLE_EXTRA all_locked=true attempt_limits=1,2,3,32")
}
