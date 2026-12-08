package eventsourcing

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Alternatives are diagnostic-only. All use identical tenant/attempt/order
// predicates and acquire at most one delivery row lock. A stable cutoff can
// defer a row becoming due during the statement to the next tick.
const denseDueEligibleCTE = `WITH eligible AS MATERIALIZED (
 SELECT d.event_id FROM es_reactor_deliveries d
 WHERE d.reactor=$1 AND d.attempts<$2 AND d.status='pending'
 AND d.next_attempt_at<=statement_timestamp()
 UNION ALL
 SELECT d.event_id FROM es_reactor_deliveries d
 WHERE d.reactor=$1 AND d.attempts<$2 AND d.status='inflight'
 AND d.lease_until<=statement_timestamp()
)
SELECT d.event_id,d.attempts FROM eligible x
 JOIN es_reactor_deliveries d ON d.reactor=$1 AND d.event_id=x.event_id
 JOIN es_stored_events e ON e.event_id=d.event_id
 WHERE e.org_id=$3 AND d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

// Source-first probes only this organization's event IDs. No schema change,
// but the materialized source may itself be large: measure the tradeoff.
const denseDueSourceFirst = `WITH local_events AS MATERIALIZED (
 SELECT event_id FROM es_stored_events WHERE org_id=$3
)
SELECT d.event_id,d.attempts FROM local_events e
 JOIN es_reactor_deliveries d ON d.event_id=e.event_id AND d.reactor=$1
 WHERE d.attempts<$2
 AND ((d.status='pending' AND d.next_attempt_at<=statement_timestamp())
 OR (d.status='inflight' AND d.lease_until<=statement_timestamp()))
 ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED`

func compareDenseDuePlans(t *testing.T, pool *pgxpool.Pool, conn *pgxpool.Conn, baseline string, size int, expected int64) {
	t.Helper()
	if strings.Count(baseline, "clock_timestamp()") != 2 {
		t.Fatal("baseline eligibility drift; refresh comparison")
	}
	variants := []struct {
		name string
		sql  string
	}{
		{"baseline", baseline},
		{"stable_cutoff", strings.ReplaceAll(baseline, "clock_timestamp()", "statement_timestamp()")},
		{"eligible_union", denseDueEligibleCTE},
		{"source_first", denseDueSourceFirst},
	}
	for _, phase := range []string{"after_bulk_load", "after_analyze"} {
		if phase == "after_analyze" {
			mixedLoadExec(t, pool, "ANALYZE es_stored_events")
			mixedLoadExec(t, pool, "ANALYZE es_reactor_deliveries")
		}
		for _, variant := range variants {
			func() {
				if _, err := conn.Exec(ctx, "PREPARE es_dense_due(text,integer,text) AS "+variant.sql); err != nil {
					t.Fatal(err)
				}
				defer conn.Exec(ctx, "DEALLOCATE es_dense_due")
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
						const execute = "EXECUTE es_dense_due('dense-due-worker',3,'org_A')"
						var raw []byte
						if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+execute).Scan(&raw); err != nil {
							t.Fatal(err)
						}
						var docs []struct {
							Plan          leaseRangePlanNode `json:"Plan"`
							ExecutionTime float64            `json:"Execution Time"`
						}
						if err := json.Unmarshal(raw, &docs); err != nil || len(docs) != 1 {
							t.Fatalf("invalid due plan: %v", err)
						}
						visits, _ := leaseRangePlanStats(docs[0].Plan)
						t.Logf("DUE_COMPARE SCALE=%d PHASE=%s VARIANT=%s MODE=%s SQL_MS=%.3f DELIVERY_VISITS=%.0f", size, phase, variant.name, mode, docs[0].ExecutionTime, visits)
						var compact bytes.Buffer
						if err := json.Compact(&compact, raw); err != nil {
							t.Fatal(err)
						}
						t.Logf("DUE_COMPARE_TREE SCALE=%d PHASE=%s VARIANT=%s MODE=%s %s", size, phase, variant.name, mode, compact.String())
						var got int64
						var previous int
						if err := tx.QueryRow(ctx, execute).Scan(&got, &previous); err != nil || got != expected || previous != 1 {
							t.Fatalf("%s selected wrong delivery: id=%d attempts=%d err=%v", variant.name, got, previous, err)
						}
						if err := tx.Rollback(ctx); err != nil {
							t.Fatal(err)
						}
					}()
				}
			}()
		}
	}
}
