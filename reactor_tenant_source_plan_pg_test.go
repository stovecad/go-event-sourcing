package eventsourcing

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// FK-backed selection is only valid once the composite tenant FK is
// validated and NOT NULL. The runtime still independently checks source
// tenant when loading the claimed envelope. This is diagnostic-only SQL.
const tenantDueFKOnly = `SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 WHERE d.org_id=$3 AND d.reactor=$1 AND d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

const tenantDueLateralSource = `SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 JOIN LATERAL (
 SELECT e.event_id FROM es_stored_events e
 WHERE e.event_id=d.event_id AND e.org_id=$3 LIMIT 1
 ) source ON true
 WHERE d.org_id=$3 AND d.reactor=$1 AND d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// Track relation tuple visits separately from index output entries.
// Neither is a count of physical disk reads; root buffers are reported
// independently and the full plan is retained for interpretation.
type tenantSourcePlanStats struct {
	delivery, source, bitmapEntries float64
}

func tenantSourceStats(node leasePlanNode) tenantSourcePlanStats {
	var s tenantSourcePlanStats
	if strings.Contains(node.Type, "Scan") {
		visits := (node.Rows + node.Filtered + node.Rechecked) * node.Loops
		switch node.Relation {
		case "es_reactor_deliveries":
			s.delivery += visits
		case "es_stored_events":
			s.source += visits
		}
		if node.Type == "Bitmap Index Scan" {
			s.bitmapEntries += node.Rows * node.Loops
		}
	}
	for _, child := range node.Plans {
		c := tenantSourceStats(child)
		s.delivery += c.delivery
		s.source += c.source
		s.bitmapEntries += c.bitmapEntries
	}
	return s
}

// Called only after the preceding experiment released its row locks, on
// the guarded augmented disposable schema. The fixture contains the same
// three local eligible tail deliveries, with the earliest held separately.
func compareTenantDueSourceProbes(t *testing.T, pool *pgxpool.Pool, size int, first, second int64) {
	t.Helper()
	if err := guardDisposable(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
 SELECT 1 FROM pg_constraint
 WHERE conrelid='es_reactor_deliveries'::regclass
 AND conname='es_test_delivery_tenant_fk' AND contype='f' AND convalidated
 ) AND EXISTS (
 SELECT 1 FROM pg_attribute WHERE attrelid='es_reactor_deliveries'::regclass
 AND attname='org_id' AND attnotnull AND NOT attisdropped
 )`).Scan(&valid); err != nil || !valid {
		t.Fatalf("missing validated tenant provenance: %v %v", valid, err)
	}
	variants := []struct {
		name string
		sql  string
	}{
		{"joined", tenantDueDirect},
		{"fk_only", tenantDueFKOnly},
		{"lateral_source", tenantDueLateralSource},
	}
	worker := fixtureReactor("dense-due-worker", nil)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, scenario := range []string{"foreign_pending", "foreign_expired", "dense_local_due", "no_local_due"} {
		switch scenario {
		case "foreign_expired":
			// Foreign rows now include both recoverable and exhausted
			// expired leases, all older than local candidates.
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET status='inflight',
 attempts=CASE WHEN event_id%2=0 THEN 1 ELSE 3 END,
 lease_token='foreign-expired',lease_until='2000-01-01'
 WHERE org_id='org_B' AND reactor='dense-due-worker'`)
		case "dense_local_due":
			// Both local pending and inflight ranges are dense, but
			// their original priority is later than the three tail rows.
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='2002-01-01',
 lease_until=CASE WHEN status='inflight' THEN '2002-01-01'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker' AND event_id<$1`, first)
		case "no_local_due":
			mixedLoadExec(t, pool, `UPDATE es_reactor_deliveries SET next_attempt_at='infinity',
 lease_until=CASE WHEN status='inflight' THEN 'infinity'::timestamptz ELSE NULL END
 WHERE org_id='org_A' AND reactor='dense-due-worker'`)
		}
		mixedLoadExec(t, pool, "ANALYZE es_stored_events")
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
					if _, err := conn.Exec(ctx, "PREPARE es_tenant_source(text,integer,text) AS "+variant.sql); err != nil {
						t.Fatal(err)
					}
					defer conn.Exec(ctx, "DEALLOCATE es_tenant_source")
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
							if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '30s'"); err != nil {
								t.Fatal(err)
							}
							const execute = "EXECUTE es_tenant_source('dense-due-worker',3,'org_A')"
							var raw []byte
							if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+execute).Scan(&raw); err != nil {
								t.Fatal(err)
							}
							var docs []struct {
								Plan          leasePlanNode `json:"Plan"`
								ExecutionTime float64       `json:"Execution Time"`
							}
							if err := json.Unmarshal(raw, &docs); err != nil || len(docs) != 1 {
								t.Fatalf("invalid tenant-source plan: %v", err)
							}
							p := docs[0].Plan
							s := tenantSourceStats(p)
							t.Logf("TENANT_SOURCE SCALE=%d SCENARIO=%s VARIANT=%s MODE=%s SQL_MS=%.3f DELIVERY_VISITS=%.0f SOURCE_VISITS=%.0f BITMAP_ENTRIES=%.0f HITS=%.0f READS=%.0f", size, scenario, variant.name, mode, docs[0].ExecutionTime, s.delivery, s.source, s.bitmapEntries, p.SharedHits, p.SharedReads)
							t.Logf("TENANT_SOURCE_TREE %s", raw)
							var id int64
							var attempts int
							err = tx.QueryRow(ctx, execute).Scan(&id, &attempts)
							if scenario == "no_local_due" {
								if !errors.Is(err, pgx.ErrNoRows) {
									t.Fatalf("%s claimed foreign or non-due event: id=%d err=%v", variant.name, id, err)
								}
							} else {
								if err != nil || id != second || attempts != 1 {
									t.Fatalf("%s/%s changed priority or tenant: id=%d attempts=%d err=%v", scenario, variant.name, id, attempts, err)
								}
								// The actual canonical envelope loader independently
								// confirms tenant, even in the FK-only experiment.
								e, err := worker.loadClaimedReactorEnvelopeWithinTx(ctx, tx, id)
								if err != nil || e.Key.OrganizationID != "org_A" || e.EventID != id {
									t.Fatalf("canonical tenant check failed: id=%d err=%v", id, err)
								}
							}
							if err := tx.Rollback(ctx); err != nil {
								t.Fatal(err)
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
						t.Fatalf("%s/%s lost earliest row: id=%d attempts=%d err=%v rollback=%v", scenario, variant.name, id, attempts, err, rollbackErr)
					}
				}
			}
		}()
		t.Logf("TENANT_SOURCE_FENCES SCALE=%d SCENARIO=%s scope=true priority=true skip_locked=true rollback=true", size, scenario)
	}
}
