//go:build linux

package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The observer uses the existing independently acquired connection. Statistics
// are raw snapshots, not reset or exact per-transaction counters. PostgreSQL
// cumulative statistics may lag; retain the timestamps and reset epochs.
func disc02Snapshot(c context.Context, reader *pgxpool.Conn, schema string) (map[string]any, error) {
	start := time.Now()
	one, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	var raw json.RawMessage
	err := reader.QueryRow(one, `SELECT jsonb_build_object(
 'server_time',clock_timestamp(),
 'wal',(SELECT to_jsonb(w) FROM pg_stat_wal w),
 'database',(SELECT to_jsonb(d) FROM pg_stat_database d WHERE datname=current_database()),
 'tables',(SELECT COALESCE(jsonb_agg(to_jsonb(t) || jsonb_build_object(
  'heap_bytes',pg_relation_size(t.relid),'index_bytes',pg_indexes_size(t.relid),
  'total_bytes',pg_total_relation_size(t.relid)) ORDER BY t.relname),'[]'::jsonb)
  FROM pg_stat_user_tables t WHERE t.schemaname=$1),
 'activity',(SELECT COALESCE(jsonb_agg(jsonb_build_object('state',state,
  'wait_event_type',wait_event_type,'wait_event',wait_event)),'[]'::jsonb)
  FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1),
 'locks',(SELECT COALESCE(jsonb_agg(to_jsonb(x)),'[]'::jsonb) FROM
  (SELECT l.locktype,l.mode,l.granted,count(*) AS count FROM pg_locks l
   JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.datname=current_database()
   AND a.application_name=$1 GROUP BY l.locktype,l.mode,l.granted) x)
 )`, schema).Scan(&raw)
	if err != nil {
		return nil, err
	}
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return nil, err
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return map[string]any{
		"postgres": raw, "snapshot_ns": time.Since(start).Nanoseconds(),
		"driver_peak_rss_kib": usage.Maxrss, "driver_user_cpu_us": usage.Utime.Nano() / 1000,
		"driver_system_cpu_us": usage.Stime.Nano() / 1000, "driver_heap_alloc_bytes": mem.HeapAlloc,
		"driver_total_alloc_bytes": mem.TotalAlloc, "driver_gc_count": mem.NumGC,
	}, nil
}

type disc02Observations struct {
	history, live, subs int
	names               map[string]int
	committed           []int64
	first, lower        []int64
	eventTenant         []int
	logicalIDs          []string
	serial              bool
	lastPollStart       int64
	polls               int
}

func newDisc02Observations(cell disc02Cell, names []string, commits []disc02Commit) *disc02Observations {
	o := &disc02Observations{
		history: cell.History, live: cell.Live, subs: cell.Subs,
		names: make(map[string]int), committed: make([]int64, cell.Live),
		first: make([]int64, cell.Live*cell.Subs), lower: make([]int64, cell.Live*cell.Subs),
	}
	for i, name := range names {
		o.names[name] = i
	}
	o.eventTenant = make([]int, cell.Live)
	if cell.Tenants > 1 {
		_, live := disc02TenantPlan(cell)
		for _, b := range live {
			for i := b.first; i < b.first+b.count; i++ {
				o.eventTenant[i-cell.History] = b.tenant
			}
		}
	}
	o.serial = disc02Serial(cell)
	o.addCommits(commits)
	return o
}

func (o *disc02Observations) addCommits(commits []disc02Commit) {
	for _, sample := range commits {
		o.logicalIDs = append(o.logicalIDs, fmt.Sprintf("disc02-%d", sample.First))
		for i := sample.First; i < sample.First+sample.Count; i++ {
			o.committed[i-o.history] = sample.CompletedNS
		}
	}
}

// Only serial cells use the high-water filter. Concurrent, late-commit and
// churn cells use explicit logical commit identities. Observe durable pair existence,
// not handler completion or the exact instant of insertion. Read at most the
// bounded live pair set; use the previous poll start as a conservative lower
// bound and current full query completion as an upper bound.
func (o *disc02Observations) poll(c context.Context, reader *pgxpool.Conn, high int64, start time.Time) error {
	began := time.Since(start).Nanoseconds()
	one, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	query := `SELECT (e.payload->>'event')::int,d.reactor
 FROM es_reactor_deliveries d JOIN es_stored_events e USING(event_id)
 WHERE e.commit_id=ANY($1::text[]) LIMIT $2`
	var filter any = o.logicalIDs
	if o.serial {
		query = `SELECT (e.payload->>'event')::int,d.reactor
 FROM es_reactor_deliveries d JOIN es_stored_events e USING(event_id)
 WHERE e.event_id>$1 LIMIT $2`
		filter = high
	}
	rows, err := reader.Query(one, query, filter, len(o.first)+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	newPairs := make([]int, 0)
	n := 0
	for rows.Next() {
		var event int
		var name string
		if err := rows.Scan(&event, &name); err != nil {
			return err
		}
		sub, ok := o.names[name]
		n++
		if !ok || event < o.history || event >= o.history+o.live || n > len(o.first) {
			return errors.New("unexpected live pair")
		}
		if o.eventTenant[event-o.history] != sub/o.subs {
			return errors.New("cross-tenant pair")
		}
		index := (event-o.history)*o.subs + sub%o.subs
		if o.first[index] == 0 {
			newPairs = append(newPairs, index)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	observed := time.Since(start).Nanoseconds()
	for _, index := range newPairs {
		commit := o.committed[index/o.subs]
		if commit <= 0 || observed < commit || o.first[index] != 0 {
			return errors.New("invalid observation or duplicate pair")
		}
		o.first[index] = observed - commit
		o.lower[index] = max(0, o.lastPollStart-commit)
	}
	o.lastPollStart = began
	o.polls++
	return nil
}

func disc02Distribution(values []int64) map[string]int64 {
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	out := map[string]int64{"count": int64(len(values))}
	if len(values) == 0 {
		return out
	}
	for _, q := range []struct {
		name string
		p    int
	}{{"p50_ns", 50}, {"p95_ns", 95}, {"p99_ns", 99}, {"max_ns", 100}} {
		out[q.name] = values[(len(values)*q.p+99)/100-1]
	}
	return out
}

func (o *disc02Observations) summary(cell disc02Cell) (map[string]any, error) {
	upper, lower := make([]int64, 0), make([]int64, 0)
	for i := 0; i < o.live; i++ {
		eligible := cell.Match == 100 || (o.history+i)%10 == 0
		for sub := 0; sub < o.subs; sub++ {
			index := i*o.subs + sub
			if eligible != (o.first[index] > 0) {
				return nil, errors.New("live pair observation coverage mismatch")
			}
			if eligible {
				upper = append(upper, o.first[index])
				lower = append(lower, o.lower[index])
			}
		}
	}
	return map[string]any{
		"polls": o.polls, "upper_bounds": disc02Distribution(upper),
		"lower_bounds": disc02Distribution(lower), "method": "independent post-commit polling; conservative interval bounds, not exact insertion times",
	}, nil
}

func TestDisc02ObservationSummary(t *testing.T) {
	cell := disc02Cell{History: 10, Live: 11, Subs: 2, Match: 10}
	o := newDisc02Observations(cell, disc02Names(2), []disc02Commit{{First: 10, Count: 11, CompletedNS: 5}})
	o.first[0], o.first[1], o.first[20], o.first[21] = 10, 20, 30, 40
	o.lower[0], o.lower[1], o.lower[20], o.lower[21] = 0, 0, 10, 20
	v, err := o.summary(cell)
	if err != nil || v["upper_bounds"].(map[string]int64)["p95_ns"] != 40 ||
		v["lower_bounds"].(map[string]int64)["count"] != 4 {
		t.Fatal("unexpected interval distribution", v, err)
	}
	o.first[2] = 1
	if _, err := o.summary(cell); err == nil {
		t.Fatal("unexpected excluded pair was accepted")
	}
	o.first[2], o.first[0] = 0, 0
	if _, err := o.summary(cell); err == nil {
		t.Fatal("missing pair was accepted")
	}
}
