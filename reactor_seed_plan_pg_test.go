package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// These diagnostics are opt-in ONLY on the existing guarded disposable PG16
// fixture. They neither use customer data nor alter production SQL/planner
// settings. Unlike the short 10k CI regression, they intentionally perform
// bulk 100k/1m inserts, ANALYZE, VACUUM and a full cyclic Reactor sweep.
// Historical PRE-#195 query. Intentionally duplicated only as a measured
// comparison baseline; it is NOT the current Reactor SQL.
const esReactorSeedHistoricalPlainJoinSQL = `WITH source_page AS MATERIALIZED (
 SELECT e.event_id,e.event_type
 FROM es_stored_events e
 WHERE e.org_id=$1 AND e.event_id>$2
 ORDER BY e.event_id
 LIMIT $3
)
SELECT s.event_id,s.event_type,(d.event_id IS NULL)
FROM source_page s
LEFT JOIN es_reactor_deliveries d ON d.reactor=$4 AND d.event_id=s.event_id
ORDER BY s.event_id`

type esSeedExplainNode struct {
	NodeType     string              `json:"Node Type"`
	RelationName string              `json:"Relation Name"`
	IndexName    string              `json:"Index Name"`
	ActualRows   float64             `json:"Actual Rows"`
	ActualLoops  float64             `json:"Actual Loops"`
	HeapFetches  float64             `json:"Heap Fetches"`
	SharedHits   float64             `json:"Shared Hit Blocks"`
	SharedReads  float64             `json:"Shared Read Blocks"`
	SharedWrites float64             `json:"Shared Written Blocks"`
	RowsFiltered float64             `json:"Rows Removed by Filter"`
	Plans        []esSeedExplainNode `json:"Plans"`
}
type esSeedExplainDoc struct {
	Plan          esSeedExplainNode `json:"Plan"`
	PlanningTime  float64           `json:"Planning Time"`
	ExecutionTime float64           `json:"Execution Time"`
}

func esSeedParsePlan(raw []byte) (esSeedExplainDoc, error) {
	var rows []esSeedExplainDoc
	if err := json.Unmarshal(raw, &rows); err != nil {
		return esSeedExplainDoc{}, err
	}
	if len(rows) != 1 || rows[0].Plan.ActualRows < 1 {
		return esSeedExplainDoc{}, ErrEventGap
	}
	return rows[0], nil
}

func esSeedRelationPlan(plan esSeedExplainNode, relation string) (esSeedExplainNode, bool) {
	if plan.RelationName == relation {
		return plan, true
	}
	for _, child := range plan.Plans {
		if got, ok := esSeedRelationPlan(child, relation); ok {
			return got, true
		}
	}
	return esSeedExplainNode{}, false
}
func esSeedDescribe(t *testing.T, size int, phase, mode string, plan esSeedExplainDoc) {
	t.Helper()
	source, ok := esSeedRelationPlan(plan.Plan, "es_stored_events")
	if !ok {
		t.Fatalf("%d %s %s: missing source table in plan: %+v", size, phase, mode, plan.Plan)
	}
	t.Logf("SCALE=%d PHASE=%s MODE=%s SQL_MS=%.3f PLAN_MS=%.3f RETURNED=%.0f SOURCE_NODE=%s SOURCE_INDEX=%s SOURCE_ROWS=%.0f SOURCE_LOOPS=%.0f SOURCE_HEAP_FETCHES=%.0f BUFFERS_HIT=%.0f BUFFERS_READ=%.0f BUFFERS_WRITTEN=%.0f",
		size, phase, mode, plan.ExecutionTime, plan.PlanningTime,
		plan.Plan.ActualRows, source.NodeType, source.IndexName,
		source.ActualRows, source.ActualLoops, source.HeapFetches,
		plan.Plan.SharedHits, plan.Plan.SharedReads, plan.Plan.SharedWrites)
	delivery, ok := esSeedRelationPlan(plan.Plan, "es_reactor_deliveries")
	if !ok {
		t.Fatalf("%d %s %s: missing delivery table in plan", size, phase, mode)
	}
	t.Logf("SCALE=%d PHASE=%s MODE=%s DELIVERY_NODE=%s DELIVERY_INDEX=%s DELIVERY_ROWS=%.0f DELIVERY_LOOPS=%.0f DELIVERY_HEAP_FETCHES=%.0f DELIVERY_BUFFERS_HIT=%.0f DELIVERY_BUFFERS_READ=%.0f",
		size, phase, mode, delivery.NodeType, delivery.IndexName, delivery.ActualRows,
		delivery.ActualLoops, delivery.HeapFetches, delivery.SharedHits, delivery.SharedReads)
	if strings.HasSuffix(mode, "force_generic_plan") {
		tree, err := json.Marshal(plan.Plan)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("SCALE=%d PHASE=%s GENERIC_PLAN_TREE=%s", size, phase, string(tree))
	}
	if plan.Plan.ActualRows != float64(maxReactorSeedScanEvents) {
		t.Fatalf("%d %s %s: source page yielded %.0f rows, expected %d",
			size, phase, mode, plan.Plan.ActualRows, maxReactorSeedScanEvents)
	}
	// Once statistics have been refreshed, the canonical runtime query must
	// remain bounded on BOTH sides. A 2048-row materialized output alone
	// cannot rule out the historical million-row delivery-side Hash Join.
	if strings.HasPrefix(mode, "runtime/") && phase != "before_analyze" {
		if source.ActualRows*source.ActualLoops != float64(maxReactorSeedScanEvents) ||
			delivery.ActualLoops != float64(maxReactorSeedScanEvents) ||
			(delivery.NodeType != "Index Scan" && delivery.NodeType != "Index Only Scan") {
			tree, _ := json.Marshal(plan.Plan)
			t.Fatalf("%d %s %s: current runtime SQL lost bounded index probes: %s",
				size, phase, mode, string(tree))
		}
	}
}

// The runtime query comes from reactor_seed.go. The only separate SQL
// literal in this diagnostic is the explicitly historical plain-join baseline.
func esSeedExplainDirect(t *testing.T, pool *pgxpool.Pool, count int, phase, sqlKind, query string) {
	t.Helper()
	var raw []byte
	args := []any{"org_A", int64(count / 2), maxReactorSeedScanEvents, "seed-plan-worker"}
	if query == reactorSeedPageQuery {
		args = append(args, int64(count))
	}
	err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+query, args...).Scan(&raw)
	if err != nil {
		t.Fatal(err)
	}
	p, err := esSeedParsePlan(raw)
	if err != nil {
		t.Fatal(err)
	}
	esSeedDescribe(t, count, phase, sqlKind+"/direct", p)
}

// EXPLAIN EXECUTE against a PostgreSQL PREPARE tests plan stability under
// repeatedly prepared/generic vs custom parameters. Changes to
// plan_cache_mode are SESSION-LOCAL diagnostic settings on a disposable
// connection and are reset before returning it to the pool.
func esSeedExplainPrepared(t *testing.T, pool *pgxpool.Pool, count int, phase, sqlKind, query string) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	signature := "text,bigint,integer,text"
	if query == reactorSeedPageQuery {
		signature += ",bigint"
	}
	_, err = conn.Exec(ctx, "PREPARE es_seed_diag("+signature+") AS "+query)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_seed_diag")
	defer conn.Exec(ctx, "RESET plan_cache_mode")
	for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
		// mode strings are hardcoded diagnostics, never supplied by users.
		if _, err := conn.Exec(ctx, "SET plan_cache_mode = "+mode); err != nil {
			t.Fatal(err)
		}
		args := fmt.Sprintf("'org_A',%d,%d,'seed-plan-worker'", count/2, maxReactorSeedScanEvents)
		if query == reactorSeedPageQuery {
			args += fmt.Sprintf(",%d", count)
		}
		sql := "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_seed_diag(" + args + ")"
		var raw []byte
		if err := conn.QueryRow(ctx, sql).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		plan, err := esSeedParsePlan(raw)
		if err != nil {
			t.Fatal(err)
		}
		esSeedDescribe(t, count, phase, sqlKind+"/"+mode, plan)
	}
}

func esSeedPercentile(sorted []time.Duration, pct int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	pos := (len(sorted)*pct+99)/100 - 1
	if pos < 0 {
		pos = 0
	}
	if pos >= len(sorted) {
		pos = len(sorted) - 1
	}
	return sorted[pos]
}

func esSeedFullSweep(t *testing.T, pool *pgxpool.Pool, count int) {
	t.Helper()
	worker := fixtureReactor("seed-plan-worker", func(_ctx context.Context, _event EventEnvelope) error {
		return fmt.Errorf("already delivered history must not dispatch")
	})
	durations := make([]time.Duration, 0, count/maxReactorSeedScanEvents+2)
	total := 0
	wrapped := false
	for i := 0; i <= count/maxReactorSeedScanEvents+2; i++ {
		started := time.Now()
		report, err := worker.TickOnce(ctx, pool)
		durations = append(durations, time.Since(started))
		if err != nil {
			t.Fatalf("tick %d after %d source IDs: %v", i, total, err)
		}
		if report.Claimed || report.Seed.Inserted != 0 ||
			report.Seed.Scanned > maxReactorSeedScanEvents ||
			report.Seed.Deferred {
			t.Fatalf("unexpected previously-ACKed history processed at tick %d: %+v", i, report)
		}
		total += report.Seed.Scanned
		if report.Seed.Wrapped {
			wrapped = true
			break
		}
	}
	if !wrapped || total != count {
		t.Fatalf("cyclic sweep incomplete: count=%d scanned=%d ticks=%d wrapped=%v",
			count, total, len(durations), wrapped)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	t.Logf("SCALE=%d PHASE=post_vacuum MODE=FULL_TICK_ONCE TICKS=%d TOTAL_SOURCE_IDS=%d P50=%v P95=%v P99=%v MAX=%v",
		count, len(durations), total,
		esSeedPercentile(durations, 50), esSeedPercentile(durations, 95),
		esSeedPercentile(durations, 99), durations[len(durations)-1])
}

func TestESGO01p_OptionalReactorPlannerStatsAndFullCyclicSweep(t *testing.T) {
	if os.Getenv("ES105_REACTOR_SEED_PLAN") != "1" {
		t.Skip("opt-in diagnostic only on guarded es105_test PG16 with ES105_REACTOR_SEED_PLAN=1")
	}
	pool := poolForTest(t)
	for _, count := range []int{1000000, 100000} {
		name := fmt.Sprintf("seed-plan-history-%d", count)
		seedDeliveredHistory(t, pool, name, "seed-plan-worker", count)
		// First EXPLAIN reproduces the same immediate-after-bulk-load
		// setup as OPS #184. Autovacuum may race; no statistical outcome is
		// assumed from one run.
		esSeedExplainDirect(t, pool, count, "before_analyze", "runtime", reactorSeedPageQuery)
		esSeedExplainDirect(t, pool, count, "before_analyze", "historical_plain_join", esReactorSeedHistoricalPlainJoinSQL)
		if _, err := pool.Exec(ctx, "ANALYZE es_stored_events"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "ANALYZE es_reactor_deliveries"); err != nil {
			t.Fatal(err)
		}
		esSeedExplainDirect(t, pool, count, "post_analyze", "runtime", reactorSeedPageQuery)
		esSeedExplainPrepared(t, pool, count, "post_analyze", "runtime", reactorSeedPageQuery)
		esSeedExplainPrepared(t, pool, count, "post_analyze", "historical_plain_join", esReactorSeedHistoricalPlainJoinSQL)
		// An index-only scan additionally depends on visibility-map pages;
		// VACUUM (ANALYZE) is used as a controlled comparison, NOT a
		// substitute for actual production autovacuum/retention policy.
		for _, table := range []string{"es_stored_events", "es_reactor_deliveries"} {
			if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) "+table); err != nil {
				t.Fatal(err)
			}
		}
		esSeedExplainDirect(t, pool, count, "post_vacuum", "runtime", reactorSeedPageQuery)
		esSeedExplainPrepared(t, pool, count, "post_vacuum", "runtime", reactorSeedPageQuery)
		esSeedExplainPrepared(t, pool, count, "post_vacuum", "historical_plain_join", esReactorSeedHistoricalPlainJoinSQL)
		// This is a REAL Reactor.TickOnce loop, not only EXPLAIN of a
		// simplified query. No events can be redelivered because fixture
		// receipts are already durable DELIVERED.
		esSeedFullSweep(t, pool, count)
		// Reuse the already loaded history for the exact runtime expired
		// lease regression. No second million-row fixture or workflow.
		testExpiredLeaseRangeWithHistory(t, pool, "seed-plan-worker", count)
		if err := resetTestTables(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
}
