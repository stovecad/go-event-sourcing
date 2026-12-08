package eventsourcing

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Experimental schema and statements: never used by the runtime or a migration.
// The composite FK ties the denormalized tenant to the immutable event source.
const tenantDueDirect = `SELECT d.event_id,d.attempts FROM es_reactor_deliveries d
 JOIN es_stored_events e ON e.event_id=d.event_id
 WHERE d.org_id=$3 AND e.org_id=$3 AND d.reactor=$1 AND d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

const tenantDueUnion = `WITH eligible AS MATERIALIZED (
 SELECT event_id FROM es_reactor_deliveries
 WHERE org_id=$3 AND reactor=$1 AND attempts<$2 AND status='pending'
 AND next_attempt_at<=statement_timestamp()
 UNION ALL
 SELECT event_id FROM es_reactor_deliveries
 WHERE org_id=$3 AND reactor=$1 AND attempts<$2 AND status='inflight'
 AND lease_until<=statement_timestamp()
)
SELECT d.event_id,d.attempts FROM eligible x
 JOIN es_reactor_deliveries d ON d.reactor=$1 AND d.event_id=x.event_id
 JOIN es_stored_events e ON e.event_id=d.event_id
 WHERE d.org_id=$3 AND e.org_id=$3 AND d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

func compareTenantDueIndexes(t *testing.T, pool *pgxpool.Pool, baseline string, size int, first, second int64) {
	t.Helper()
	if err := guardDisposable(ctx, pool); err != nil {
		t.Fatal(err)
	}
	// No delivery locks remain from the earlier baseline comparison.
	// Commit test-only DDL so independent connections can exercise SKIP LOCKED.
	for _, sql := range []string{
		"CREATE UNIQUE INDEX es_test_event_tenant_idx ON es_stored_events(org_id,event_id)",
		"ALTER TABLE es_reactor_deliveries ADD COLUMN org_id text",
		"UPDATE es_reactor_deliveries d SET org_id=e.org_id FROM es_stored_events e WHERE e.event_id=d.event_id",
		"ALTER TABLE es_reactor_deliveries ALTER COLUMN org_id SET NOT NULL",
		"ALTER TABLE es_reactor_deliveries ADD CONSTRAINT es_test_delivery_tenant_fk FOREIGN KEY(org_id,event_id) REFERENCES es_stored_events(org_id,event_id)",
		"CREATE INDEX es_test_tenant_pending_idx ON es_reactor_deliveries(org_id,reactor,next_attempt_at,event_id) WHERE status='pending'",
		"CREATE INDEX es_test_tenant_inflight_idx ON es_reactor_deliveries(org_id,reactor,lease_until,event_id) WHERE status='inflight'",
	} {
		mixedLoadExec(t, pool, sql)
	}
	defer func() {
		// Dropping the experimental column also drops its indexes and FK.
		mixedLoadExec(t, pool, "ALTER TABLE es_reactor_deliveries DROP COLUMN org_id")
		mixedLoadExec(t, pool, "DROP INDEX es_test_event_tenant_idx")
	}()

	// A wrong tenant label must be rejected by the database, not just the
	// diagnostic SELECT. Roll back the failed transaction before measuring.
	bad, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Rollback(ctx)
	_, err = bad.Exec(ctx, "UPDATE es_reactor_deliveries SET org_id='org_B' WHERE reactor='dense-due-worker' AND event_id=$1", first)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("mismatched delivery tenant accepted: %v", err)
	}
	if err := bad.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	var held int64
	if err := lock.QueryRow(ctx, "SELECT event_id FROM es_reactor_deliveries WHERE reactor='dense-due-worker' AND event_id=$1 FOR UPDATE", first).Scan(&held); err != nil || held != first {
		t.Fatalf("failed to hold first delivery: %d %v", held, err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	variants := []struct {
		name string
		sql  string
	}{
		{"runtime_on_augmented_schema", baseline},
		{"tenant_direct", tenantDueDirect},
		{"tenant_union", tenantDueUnion},
	}
	for _, phase := range []string{"after_backfill", "after_analyze"} {
		if phase == "after_analyze" {
			mixedLoadExec(t, pool, "ANALYZE es_stored_events")
			mixedLoadExec(t, pool, "ANALYZE es_reactor_deliveries")
		}
		for _, variant := range variants {
			func() {
				if _, err := conn.Exec(ctx, "PREPARE es_tenant_due(text,integer,text) AS "+variant.sql); err != nil {
					t.Fatal(err)
				}
				defer conn.Exec(ctx, "DEALLOCATE es_tenant_due")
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
						const execute = "EXECUTE es_tenant_due('dense-due-worker',3,'org_A')"
						var raw []byte
						if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+execute).Scan(&raw); err != nil {
							t.Fatal(err)
						}
						var docs []struct {
							Plan          leasePlanNode `json:"Plan"`
							ExecutionTime float64       `json:"Execution Time"`
						}
						if err := json.Unmarshal(raw, &docs); err != nil || len(docs) != 1 {
							t.Fatalf("invalid tenant due plan: %v", err)
						}
						visits, filtered, indexes := leasePlanScanStats(docs[0].Plan)
						t.Logf("TENANT_DUE SCALE=%d PHASE=%s VARIANT=%s MODE=%s SQL_MS=%.3f VISITS=%.0f FILTERED=%.0f HITS=%.0f READS=%.0f INDEXES=%s", size, phase, variant.name, mode, docs[0].ExecutionTime, visits, filtered, docs[0].Plan.SharedHits, docs[0].Plan.SharedReads, strings.Join(indexes, ","))
						t.Logf("TENANT_DUE_TREE %s", raw)
						var id int64
						var attempts int
						if err := tx.QueryRow(ctx, execute).Scan(&id, &attempts); err != nil || id != second || attempts != 1 {
							t.Fatalf("%s changed tenant/order/skip locked: id=%d attempts=%d err=%v", variant.name, id, attempts, err)
						}
						if err := tx.Rollback(ctx); err != nil {
							t.Fatal(err)
						}
					}()
				}
			}()
		}
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The locked earliest delivery is still available after release.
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
			t.Fatalf("%s lost earliest delivery: id=%d attempts=%d err=%v rollback=%v", variant.name, id, attempts, err, rollbackErr)
		}
	}
	t.Logf("TENANT_DUE_FENCES SCALE=%d composite_fk=true tenant=true ordering=true skip_locked=true rollback=true", size)
	compareTenantDueSourceProbes(t, pool, size, first, second)
	compareTenantDuePriorityPlans(t, pool, size, first, second)
	compareTenantAvailabilityPlans(t, pool, size, first, second)
}
