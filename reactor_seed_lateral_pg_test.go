package eventsourcing

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestESGO01r_LateralDeliveryProbePreservesMissingAndTenantIsolation(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("lateral-functional")
	got := commitFixture(t, pool, key, 0, "lateral-functional-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)})
	foreign := AggregateKey{
		OrganizationID: "org_B", AggregateType: key.AggregateType,
		AggregateID: "lateral-foreign",
	}
	commitFixture(t, pool, foreign, 0, "lateral-foreign-commit", invite("member"))
	const reactor = "lateral-functional-reactor"
	if _, err := pool.Exec(ctx, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts) "+
		"VALUES($1,$2,'delivered',1)", reactor, got[0].EventID); err != nil {
		t.Fatal(err)
	}
	// Another reactor's ACK must not hide this reactor's missing delivery.
	if _, err := pool.Exec(ctx, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts) "+
		"VALUES($1,$2,'delivered',1)", "lateral-other-reactor", got[1].EventID); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, reactorSeedPageQuery,
		key.OrganizationID, int64(0), maxReactorSeedScanEvents, reactor, got[len(got)-1].EventID)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	var missing []bool
	for rows.Next() {
		var id int64
		var kind string
		var notSeeded bool
		if err := rows.Scan(&id, &kind, &notSeeded); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if kind == "" {
			rows.Close()
			t.Fatal("lost event type in source-page query")
		}
		ids = append(ids, id)
		missing = append(missing, notSeeded)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != len(got) || len(missing) != len(got) {
		t.Fatalf("wrong bounded tenant-scoped row count: ids=%v missing=%v", ids, missing)
	}
	for i, event := range got {
		if ids[i] != event.EventID || missing[i] != (i != 0) {
			t.Fatalf("wrong PK lateral join: index=%d got id=%d missing=%v want id=%d missing=%v",
				i, ids[i], missing[i], event.EventID, i != 0)
		}
	}
}

type esReactorLateralPlanNode struct {
	NodeType     string                     `json:"Node Type"`
	RelationName string                     `json:"Relation Name"`
	IndexName    string                     `json:"Index Name"`
	ActualRows   float64                    `json:"Actual Rows"`
	ActualLoops  float64                    `json:"Actual Loops"`
	Plans        []esReactorLateralPlanNode `json:"Plans"`
}
type esReactorLateralPlanDocument struct {
	Plan          esReactorLateralPlanNode `json:"Plan"`
	ExecutionTime float64                  `json:"Execution Time"`
}

func esReactorLateralFind(node esReactorLateralPlanNode, relation string) (esReactorLateralPlanNode, bool) {
	if node.RelationName == relation {
		return node, true
	}
	for _, child := range node.Plans {
		if match, ok := esReactorLateralFind(child, relation); ok {
			return match, true
		}
	}
	return esReactorLateralPlanNode{}, false
}

// Optional PG16 plan-quality gate. Normal CI includes the functional test
// above; only guarded opt-in CI seeds 100k+1m previously delivered rows.
// The SQL is EXACTLY the runtime constant reactorSeedPageQuery, preventing
// diagnostic-only SQL drift. Plans are observations, not production p95.
func TestESGO01r_OptionalGenericAndCustomPlanBoundedAtScale(t *testing.T) {
	if os.Getenv("ES105_REACTOR_LATERAL_PROOF") != "1" {
		t.Skip("guarded opt-in: 100k/1m PG16 generic-plan benchmark")
	}
	pool := poolForTest(t)
	for _, count := range []int{1000000, 100000} {
		name := fmt.Sprintf("lateral-scaled-%d", count)
		seedDeliveredHistory(t, pool, name, "lateral-scaled-worker", count)
		for _, table := range []string{"es_stored_events", "es_reactor_deliveries"} {
			if _, err := pool.Exec(ctx, "ANALYZE "+table); err != nil {
				t.Fatal(err)
			}
		}
		esReactorLateralExplainModes(t, pool, count, "post_analyze")
		for _, table := range []string{"es_stored_events", "es_reactor_deliveries"} {
			if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) "+table); err != nil {
				t.Fatal(err)
			}
		}
		esReactorLateralExplainModes(t, pool, count, "post_vacuum")
		if err := resetTestTables(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
}

func esReactorLateralExplainModes(t *testing.T, pool *pgxpool.Pool, count int, phase string) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "PREPARE es_lateral_runtime_probe(text,bigint,integer,text,bigint) AS "+
		reactorSeedPageQuery); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_lateral_runtime_probe")
	defer conn.Exec(ctx, "RESET plan_cache_mode")
	for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
		if _, err := conn.Exec(ctx, "SET plan_cache_mode="+mode); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		statement := fmt.Sprintf(
			"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_lateral_runtime_probe('org_A',%d,%d,'lateral-scaled-worker',%d)",
			count/2, maxReactorSeedScanEvents, count)
		if err := conn.QueryRow(ctx, statement).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var plan []esReactorLateralPlanDocument
		if err := json.Unmarshal(raw, &plan); err != nil {
			t.Fatal(err)
		}
		if len(plan) != 1 {
			t.Fatal("expected one PG16 plan document")
		}
		source, sourceFound := esReactorLateralFind(plan[0].Plan, "es_stored_events")
		delivery, deliveryFound := esReactorLateralFind(plan[0].Plan, "es_reactor_deliveries")
		t.Logf("SCALE=%d PHASE=%s MODE=%s SQL_MS=%.3f SOURCE_NODE=%s SOURCE_INDEX=%s SOURCE_ROWS=%.0f SOURCE_LOOPS=%.0f DELIVERY_NODE=%s DELIVERY_INDEX=%s DELIVERY_ROWS=%.0f DELIVERY_LOOPS=%.0f",
			count, phase, mode, plan[0].ExecutionTime, source.NodeType,
			source.IndexName, source.ActualRows, source.ActualLoops,
			delivery.NodeType, delivery.IndexName, delivery.ActualRows, delivery.ActualLoops)
		if !sourceFound || !deliveryFound ||
			source.ActualRows*source.ActualLoops != float64(maxReactorSeedScanEvents) ||
			delivery.ActualLoops != float64(maxReactorSeedScanEvents) ||
			delivery.ActualRows != 1 ||
			(delivery.NodeType != "Index Only Scan" && delivery.NodeType != "Index Scan") {
			tree, _ := json.Marshal(plan[0].Plan)
			t.Fatalf("runtime source page or delivery probe scans history: %s", tree)
		}
	}
}
