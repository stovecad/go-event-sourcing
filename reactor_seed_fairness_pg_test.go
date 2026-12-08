package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// Simulate expand on an actual 0006-shaped cursor table in the disposable DB.
// No historical SQL bytes are modified.
func TestESREL01_MigrationAndExactPage(t *testing.T) {
	pool := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	name := "rel01-upgrade"
	seedDeliveredHistory(t, pool, "rel01-exact-page", name, maxReactorSeedScanEvents)
	var high int64
	if err := pool.QueryRow(c, reactorSeedCeilingQuery, "org_A").Scan(&high); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(c, "ALTER TABLE es_reactor_seed_cursors DROP COLUMN pass_ceiling"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(c, "INSERT INTO es_reactor_seed_cursors(org_id,reactor,after_event_id) VALUES('org_A',$1,$2)", name, high); err != nil {
		t.Fatal(err)
	}
	migration, err := MigrationSQL("0007_reactor_seed_pass_ceiling.sql")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, string(migration)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(c); err != nil {
		t.Fatal(err)
	}
	checkCursor := func(want int64, wantNull bool) {
		t.Helper()
		var after int64
		var h *int64
		if err := pool.QueryRow(c, "SELECT after_event_id,pass_ceiling FROM es_reactor_seed_cursors WHERE org_id='org_A' AND reactor=$1", name).Scan(&after, &h); err != nil || after != want || (h == nil) != wantNull {
			t.Fatalf("cursor=%d ceiling=%v err=%v", after, h, err)
		}
	}
	checkCursor(high, true)
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error {
		t.Fatal("delivered history dispatched")
		return nil
	})
	// A rollback must preserve the old NULL ceiling and nonzero cursor.
	tx, err = pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	report, err := seedReactorDeliveriesWithinTx(c, tx, worker)
	if err != nil || report.Scanned != maxReactorSeedScanEvents || !report.Wrapped || report.Inserted != 0 {
		t.Fatalf("exact page: %+v err=%v", report, err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	checkCursor(high, true)
	tick, err := worker.TickOnce(c, pool)
	if err != nil || tick.Claimed || !tick.Seed.Wrapped || tick.Seed.Scanned != maxReactorSeedScanEvents {
		t.Fatalf("legacy cursor restart: %+v err=%v", tick, err)
	}
	checkCursor(0, true)
	var delivered int
	if err := pool.QueryRow(c, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND status='delivered' AND attempts=1", name).Scan(&delivered); err != nil || delivered != maxReactorSeedScanEvents {
		t.Fatalf("upgrade modified deliveries: %d err=%v", delivered, err)
	}
	if _, err := pool.Exec(c, "UPDATE es_reactor_seed_cursors SET after_event_id=2,pass_ceiling=1 WHERE org_id='org_A' AND reactor=$1", name); err == nil {
		t.Fatal("invalid ceiling accepted")
	}
	// Downlevel SQL is valid after the documented quiesce/reset protocol.
	if _, err := pool.Exec(c, "UPDATE es_reactor_seed_cursors SET after_event_id=$2 WHERE org_id='org_A' AND reactor=$1", name, high); err != nil {
		t.Fatal(err)
	}
	checkCursor(high, true)
	t.Log("ES_REL_01_MIGRATION_EXACT_PAGE PASS")
}

func TestESREL01_EmptyAndPoisonRollback(t *testing.T) {
	pool := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	worker := fixtureReactor("rel01-poison", func(context.Context, EventEnvelope) error {
		t.Fatal("poison must not reach handler")
		return nil
	})
	report, err := worker.TickOnce(c, pool)
	if err != nil || !report.Seed.Wrapped || report.Seed.Scanned != 0 {
		t.Fatalf("empty pass: %+v err=%v", report, err)
	}
	e := commitFixture(t, pool, fixtureKey("rel01-poison"), 0, "rel01-poison", invite("reader"))[0]
	if _, err := pool.Exec(c, "UPDATE es_stored_events SET event_schema_version=999 WHERE event_id=$1", e.EventID); err != nil {
		t.Fatal(err)
	}
	report, err = worker.TickOnce(c, pool)
	if !errors.Is(err, ErrUnsupportedSchema) || report.Claimed {
		t.Fatalf("poison claim: %+v err=%v", report, err)
	}
	var after int64
	var h *int64
	var n int
	if err := pool.QueryRow(c, "SELECT after_event_id,pass_ceiling,(SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1) FROM es_reactor_seed_cursors WHERE org_id='org_A' AND reactor=$1", worker.Name).Scan(&after, &h, &n); err != nil || after != 0 || h != nil || n != 0 {
		t.Fatalf("poison rollback: %d/%v/%d err=%v", after, h, n, err)
	}
	worker.DisableHistoricalSeeding = true
	report, err = worker.TickOnce(c, pool)
	if err != nil || !report.Seed.Disabled || report.Claimed {
		t.Fatalf("disabled seed: %+v err=%v", report, err)
	}
}

func TestESREL01_RepresentativeBoundedPlans(t *testing.T) {
	pool := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	const count = 10000
	seedDeliveredHistory(t, pool, "rel01-plan", "rel01-plan", count)
	// Foreign high IDs make the tenant-specific ceiling lookup meaningful.
	// No outbox is needed for these source-only fixture rows.
	if _, err := pool.Exec(c, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES('org_B','OrganizationMembership','rel01-plan-foreign',20000)"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(c, "INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id) "+
		"SELECT 'org_B','OrganizationMembership','rel01-plan-foreign',n,'MembershipInvited',1,'{}'::jsonb,'rel01-plan-foreign',n,'rel01-plan-foreign','admin_B' FROM generate_series(1,20000) n"); err != nil {
		t.Fatal(err)
	}
	var ceiling int64
	if err := pool.QueryRow(c, reactorSeedCeilingQuery, "org_A").Scan(&ceiling); err != nil || ceiling != count {
		t.Fatalf("tenant ceiling=%d err=%v", ceiling, err)
	}
	for _, table := range []string{"es_stored_events", "es_reactor_deliveries"} {
		if _, err := pool.Exec(c, "ANALYZE "+table); err != nil {
			t.Fatal(err)
		}
	}
	conn, err := pool.Acquire(c)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(c, "PREPARE rel01_h(text) AS "+reactorSeedCeilingQuery); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(c, "PREPARE rel01_page(text,bigint,integer,text,bigint) AS "+reactorSeedPageQuery); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(c, "DEALLOCATE ALL")
	defer conn.Exec(c, "RESET plan_cache_mode")
	for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
		if _, err := conn.Exec(c, "SET plan_cache_mode="+mode); err != nil {
			t.Fatal(err)
		}
		for _, query := range []string{"rel01_h('org_A')", "rel01_page('org_A',100,2048,'rel01-plan',9000)"} {
			var raw []byte
			if err := conn.QueryRow(c, "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE "+query).Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var plan []esReactorLateralPlanDocument
			if err := json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
				t.Fatalf("plan parse: %v", err)
			}
			source, ok := esReactorLateralFind(plan[0].Plan, "es_stored_events")
			if !ok || (source.NodeType != "Index Scan" && source.NodeType != "Index Only Scan") {
				t.Fatalf("nonindexed source: %s", raw)
			}
			if query == "rel01_h('org_A')" {
				if source.ActualRows*source.ActualLoops != 1 || source.IndexName != "es_reactor_seed_scan_idx" {
					t.Fatalf("ceiling scan not one row: %s", raw)
				}
			} else {
				delivery, ok := esReactorLateralFind(plan[0].Plan, "es_reactor_deliveries")
				if source.ActualRows*source.ActualLoops != maxReactorSeedScanEvents || !ok ||
					delivery.ActualLoops != maxReactorSeedScanEvents || delivery.ActualRows != 1 ||
					(delivery.NodeType != "Index Scan" && delivery.NodeType != "Index Only Scan") {
					t.Fatalf("page/probe resource bound: %s", raw)
				}
			}
			t.Logf("ES_REL_01_PLAN PASS %s %s source=%s rows=%.0f loops=%.0f", mode, query, source.IndexName, source.ActualRows, source.ActualLoops)
		}
	}
}
