package eventsourcing

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Real PG16 diagnostic: the actual canonical budgeted SELECT, not a
// rewritten query. Direct SQL builds only the guarded disposable fixture.
// No production index, query, or authorization change is implied.
func TestESGO166_SparseHistoricalQueryPlans(t *testing.T) {
	for _, size := range []int{10000, 100000} {
		t.Run(fmt.Sprintf("history_%d", size), func(t *testing.T) {
			pool := poolForTest(t)
			if err := guardDisposable(ctx, pool); err != nil {
				t.Fatal(err)
			}
			// Local rare matches are at the very end of tuple order; the
			// foreign organization has the same keys and all rare events.
			mixedLoadExec(t, pool, `INSERT INTO es_stored_events
 (org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id)
 SELECT org,'OrganizationMembership',lpad(((i-1)/100)::text,8,'0'),(i-1)%100+1,
 CASE WHEN org='org_B' OR i>$1-3 THEN 'MembershipRoleChanged' ELSE 'MembershipInvited' END,
 CASE WHEN i>$1-2 THEN 2 ELSE 1 END,
 jsonb_build_object('role','reader','padding',repeat('x',CASE WHEN i>$1-3 THEN 2048 ELSE 256 END)),
 'q166-'||org||'-'||i,0,'q166-'||org||'-'||i,'fixture-actor'
 FROM generate_series(1,$1::integer) i CROSS JOIN (VALUES ('org_A'),('org_B')) o(org)`, size)
			mixedLoadExec(t, pool, `INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version)
 SELECT org_id,aggregate_type,aggregate_id,max(stream_version) FROM es_stored_events GROUP BY 1,2,3`)
			mixedLoadExec(t, pool, "INSERT INTO es_outbox(event_id) SELECT event_id FROM es_stored_events")
			store := fixtureStore()
			if err := store.Registry.Register("MembershipRoleChanged", 2, func(p json.RawMessage) error {
				if !json.Valid(p) {
					return ErrInvalidEvent
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for _, phase := range []string{"baseline", "candidate_index"} {
				if phase == "candidate_index" {
					mixedLoadExec(t, pool, "CREATE INDEX es_test_query166_type_idx ON es_stored_events(org_id,event_type,aggregate_type,aggregate_id,stream_version) INCLUDE (event_schema_version)")
				}
				mixedLoadExec(t, pool, "ANALYZE es_stored_events")
				query166Plans(t, pool, size, phase)
				query166SpecializedPlans(t, pool, size, phase)
				query166Parity(t, pool, store, size)
				if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_stored_events"); n != size*2 {
					t.Fatalf("history query changed source: %d", n)
				}
				if n := mixedLoadCount(t, pool, "SELECT count(*) FROM es_outbox"); n != size*2 {
					t.Fatalf("history query changed outbox: %d", n)
				}
				t.Logf("QUERY166_FENCES SCALE=%d PHASE=%s tenant=true cursor=true schema=true budget=true source_unchanged=true", size, phase)
			}
		})
	}
}

func query166Plans(t *testing.T, pool *pgxpool.Pool, size int, phase string) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "PREPARE es_query166(text,text,text,boolean,text[],integer,integer,bigint,bigint,boolean,text,text,bigint,integer,bigint,bigint) AS "+eventQueryBudgetedSelection); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_query166")
	// All SQL arguments below are fixed diagnostic literals, never input
	// from a transport or an arbitrary filter string.
	cases := []struct {
		name string
		args string
	}{
		{"dense", "'org_A','','',false,ARRAY['MembershipInvited']::text[],0,0,0,0,false,'','',0,129,4096,65536"},
		{"rare_tail", "'org_A','','',false,ARRAY['MembershipRoleChanged']::text[],0,0,0,0,false,'','',0,3,4096,8192"},
		{"rare_schema", "'org_A','','',false,ARRAY['MembershipRoleChanged']::text[],2,2,0,0,false,'','',0,3,4096,8192"},
		{"absent", "'org_A','','',false,ARRAY['MembershipRevoked']::text[],0,0,0,0,false,'','',0,3,4096,8192"},
	}
	for _, scenario := range cases {
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			func() {
				tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
				if err != nil {
					t.Fatal(err)
				}
				defer rollbackOwnedTx(ctx, tx)
				setTenantPriorityPlanMode(t, tx, mode)
				var raw []byte
				if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_query166("+scenario.args+")").Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var doc []struct {
					Plan          leasePlanNode `json:"Plan"`
					ExecutionTime float64       `json:"Execution Time"`
				}
				if err := json.Unmarshal(raw, &doc); err != nil || len(doc) != 1 {
					t.Fatalf("invalid history plan: %v", err)
				}
				p := doc[0].Plan
				visits, indexes := query166ScanStats(p)
				t.Logf("QUERY166_PLAN SCALE=%d PHASE=%s SCENARIO=%s MODE=%s SQL_MS=%.3f EVENT_VISITS=%.0f HITS=%.0f READS=%.0f INDEXES=%s", size, phase, scenario.name, mode, doc[0].ExecutionTime, visits, p.SharedHits, p.SharedReads, strings.Join(indexes, ","))
				t.Logf("QUERY166_TREE %s", raw)
				if err := tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			}()
		}
	}
}

func query166ScanStats(p leasePlanNode) (visits float64, indexes []string) {
	if p.Relation == "es_stored_events" && strings.Contains(p.Type, "Scan") {
		visits += (p.Rows + p.Filtered + p.Rechecked) * p.Loops
	}
	if p.Index != "" {
		indexes = append(indexes, p.Index)
	}
	for _, child := range p.Plans {
		v, i := query166ScanStats(child)
		visits += v
		indexes = append(indexes, i...)
	}
	return
}

func query166Parity(t *testing.T, pool *pgxpool.Pool, store Store, size int) {
	t.Helper()
	tx := eventQueryReadTx(t, pool)
	defer rollbackOwnedTx(ctx, tx)
	q := EventQueryFilter{OrganizationID: "org_A", EventTypes: []string{"MembershipRoleChanged"}, Limit: 2}
	budget := replayBudget(2, 4096, 8192)
	first, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(first.Events) != 2 || !first.HasMore || first.Next == nil {
		t.Fatalf("first rare page: count=%d more=%t err=%v", len(first.Events), first.HasMore, err)
	}
	q.After = first.Next
	second, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(second.Events) != 1 || second.HasMore || second.Next == nil {
		t.Fatalf("second rare page: count=%d more=%t err=%v", len(second.Events), second.HasMore, err)
	}
	events := append(first.Events, second.Events...)
	for i, event := range events {
		want := size - 2 + i
		if event.Key.OrganizationID != "org_A" || event.Key.AggregateID != fmt.Sprintf("%08d", (want-1)/100) ||
			event.StreamVersion != int64((want-1)%100+1) || event.Type != "MembershipRoleChanged" ||
			event.CommandID != fmt.Sprintf("q166-org_A-%d", want) {
			t.Fatalf("rare tuple/tenant/metadata mismatch at %d", i)
		}
	}
	q.After = nil
	q.MinSchemaVersion, q.MaxSchemaVersion = 2, 2
	page, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(page.Events) != 2 || page.HasMore || page.Events[0].EventID != events[1].EventID || page.Events[1].EventID != events[2].EventID {
		t.Fatalf("rare schema range: count=%d err=%v", len(page.Events), err)
	}
	q.MinSchemaVersion, q.MaxSchemaVersion = 0, 0
	small := budget
	small.MaxEventBytes = 1024
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, small)
	if !errors.Is(err, ErrReplayBudgetExceeded) || len(page.Events) != 0 || page.Next != nil || page.HasMore {
		t.Fatalf("budget error published cursor: count=%d err=%v", len(page.Events), err)
	}
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(page.Events) != 2 || page.Next == nil || !page.HasMore {
		t.Fatalf("budget retry: count=%d err=%v", len(page.Events), err)
	}
	q.EventTypes = []string{"MembershipRevoked"}
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(page.Events) != 0 || page.HasMore || page.Next != nil {
		t.Fatalf("absent filter: count=%d err=%v", len(page.Events), err)
	}
}

// Compare fixed query shapes using the same budgeted outer SELECT, original
// parameter types and exact filter semantics. These are diagnostic only:
// one event type, no aggregate or stream-version restriction, optional
// schema range and tuple cursor. Do not infer general builder correctness.
func query166SpecializedPlans(t *testing.T, pool *pgxpool.Pool, size int, phase string) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	const params = "(text,text,text,boolean,text[],integer,integer,bigint,bigint,boolean,text,text,bigint,integer,bigint,bigint) AS "
	if _, err := conn.Exec(ctx, "PREPARE es_query166_reference"+params+eventQueryBudgetedSelection); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE es_query166_reference")
	cases := []struct {
		name   string
		args   string
		schema bool
		cursor bool
	}{
		{"dense", "'org_A','','',false,ARRAY['MembershipInvited']::text[],0,0,0,0,false,'','',0,129,4096,65536", false, false},
		{"rare_tail", "'org_A','','',false,ARRAY['MembershipRoleChanged']::text[],0,0,0,0,false,'','',0,3,4096,8192", false, false},
		{"rare_schema", "'org_A','','',false,ARRAY['MembershipRoleChanged']::text[],2,2,0,0,false,'','',0,3,4096,8192", true, false},
		{"absent", "'org_A','','',false,ARRAY['MembershipRevoked']::text[],0,0,0,0,false,'','',0,3,4096,8192", false, false},
		{"rare_after", fmt.Sprintf("'org_A','','',false,ARRAY['MembershipRoleChanged']::text[],0,0,0,0,true,'OrganizationMembership','%08d',98,3,4096,8192", size/100-1), false, true},
	}
	for _, scenario := range cases {
		func() {
			sql := eventQueryBudgetedSelection
			for _, fragment := range []string{
				"  AND ($2::text='' OR e.aggregate_type=$2)\n",
				"  AND ($3::text='' OR e.aggregate_id=$3)\n",
				"  AND ($8::bigint=0 OR e.stream_version >= $8)\n",
				"  AND ($9::bigint=0 OR e.stream_version <= $9)\n",
			} {
				if !strings.Contains(sql, fragment) {
					t.Fatal("canonical selection changed; re-audit specialized diagnostic")
				}
				sql = strings.Replace(sql, fragment, "", 1)
			}
			sql = strings.Replace(sql, "($4::boolean OR e.event_type=ANY($5::text[]))", "e.event_type=($5::text[])[1]", 1)
			for _, pair := range [][2]string{
				{"  AND ($6::integer=0 OR e.event_schema_version >= $6)\n", "  AND e.event_schema_version >= $6\n"},
				{"  AND ($7::integer=0 OR e.event_schema_version <= $7)\n", "  AND e.event_schema_version <= $7\n"},
			} {
				replacement := ""
				if scenario.schema {
					replacement = pair[1]
				}
				sql = strings.Replace(sql, pair[0], replacement, 1)
			}
			cursor := "  AND (NOT $10::boolean OR (e.aggregate_type,e.aggregate_id,e.stream_version) >\n       ($11::text,$12::text,$13::bigint))\n"
			replacement := ""
			if scenario.cursor {
				replacement = "  AND (e.aggregate_type,e.aggregate_id,e.stream_version) > ($11::text,$12::text,$13::bigint)\n"
			}
			sql = strings.Replace(sql, cursor, replacement, 1)
			if _, err := conn.Exec(ctx, "PREPARE es_query166_specialized"+params+sql); err != nil {
				t.Fatal(err)
			}
			defer conn.Exec(ctx, "DEALLOCATE es_query166_specialized")
			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				func() {
					tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
					if err != nil {
						t.Fatal(err)
					}
					defer rollbackOwnedTx(ctx, tx)
					setTenantPriorityPlanMode(t, tx, mode)
					var raw []byte
					if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE es_query166_specialized("+scenario.args+")").Scan(&raw); err != nil {
						t.Fatal(err)
					}
					var doc []struct {
						Plan          leasePlanNode `json:"Plan"`
						ExecutionTime float64       `json:"Execution Time"`
					}
					if err := json.Unmarshal(raw, &doc); err != nil || len(doc) != 1 {
						t.Fatalf("invalid specialized plan: %v", err)
					}
					p := doc[0].Plan
					visits, indexes := query166ScanStats(p)
					t.Logf("QUERY166_SPECIALIZED SCALE=%d PHASE=%s SCENARIO=%s MODE=%s SQL_MS=%.3f EVENT_VISITS=%.0f HITS=%.0f READS=%.0f INDEXES=%s", size, phase, scenario.name, mode, doc[0].ExecutionTime, visits, p.SharedHits, p.SharedReads, strings.Join(indexes, ","))
					t.Logf("QUERY166_SPECIALIZED_TREE %s", raw)
					want := query166RawRows(t, tx, "EXECUTE es_query166_reference("+scenario.args+")")
					got := query166RawRows(t, tx, "EXECUTE es_query166_specialized("+scenario.args+")")
					if !reflect.DeepEqual(want, got) {
						t.Fatalf("specialized raw row parity failed: %s/%s/%s rows=%d/%d", phase, scenario.name, mode, len(want), len(got))
					}
					t.Logf("QUERY166_SPECIALIZED_PARITY SCALE=%d PHASE=%s SCENARIO=%s MODE=%s rows=%d exact=true", size, phase, scenario.name, mode, len(got))
					if err := tx.Rollback(ctx); err != nil {
						t.Fatal(err)
					}
				}()
			}
		}()
	}
}

func query166RawRows(t *testing.T, tx pgx.Tx, sql string) [][]any {
	t.Helper()
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result [][]any
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		result = append(result, values)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}
