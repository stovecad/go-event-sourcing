//go:build linux

package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const disc02C0Interval = 100 * time.Millisecond

var disc02ControlsOnly = flag.Bool("disc02-controls-only", false, "untimed C0 correctness controls")

// Context-scoped logical pgx calls, not physical wire round trips.
type disc02TraceKey struct{}
type disc02Trace struct{ Queries, Prepares int64 }
type disc02Tracer struct{}

func (disc02Tracer) TraceQueryStart(c context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	if v, ok := c.Value(disc02TraceKey{}).(*disc02Trace); ok {
		v.Queries++
	}
	return c
}

func (disc02Tracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (disc02Tracer) TracePrepareStart(c context.Context, _ *pgx.Conn, _ pgx.TracePrepareStartData) context.Context {
	if v, ok := c.Value(disc02TraceKey{}).(*disc02Trace); ok {
		v.Prepares++
	}
	return c
}

func (disc02Tracer) TracePrepareEnd(context.Context, *pgx.Conn, pgx.TracePrepareEndData) {}

type disc02C0Timing struct {
	Transactions, BeginNS, BodyNS, CommitNS, TailNS, TotalNS int64
	Trace                                                    disc02Trace
}

type disc02C0Report struct {
	Scanned, Inserted, Attempts, Consumed int
	Wrapped, Empty, Completed             bool
}

// Native SQL and transaction boundaries are unchanged. Prototype hooks
// are already present in the pinned implementation.
func disc02C0Step(c context.Context, f *disc02Fixture, r Reactor, timing *disc02C0Timing) (out disc02C0Report, err error) {
	start := time.Now()
	one, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	var begun, committing, committed time.Time
	if timing != nil {
		one = context.WithValue(one, disc02TraceKey{}, &timing.Trace)
		defer func() {
			if err == nil && !begun.IsZero() && !committing.IsZero() && !committed.IsZero() {
				end := time.Now()
				timing.Transactions++
				timing.BeginNS += begun.Sub(start).Nanoseconds()
				timing.BodyNS += committing.Sub(begun).Nanoseconds()
				timing.CommitNS += committed.Sub(committing).Nanoseconds()
				timing.TailNS += end.Sub(committed).Nanoseconds()
				timing.TotalNS += end.Sub(start).Nanoseconds()
			}
		}()
	}
	commit := func(ctx context.Context, tx pgx.Tx) error {
		committing = time.Now()
		err := tx.Commit(ctx)
		committed = time.Now()
		return err
	}
	if f.research {
		rep, err := protoDiscoverOneStep(one, f.pool, r.OrganizationID, protoFanOutBudget{
			MaxSubscriptions: 64, MaxDeliveries: 64, TxTimeout: 5 * time.Second,
			AfterBegin: func(context.Context, pgx.Tx) error { begun = time.Now(); return nil },
			CommitFunc: commit,
		})
		return disc02C0Report{Scanned: rep.ScannedSubs, Inserted: rep.InsertedDeliveries, Attempts: rep.CandidateAttempts, Consumed: rep.ConsumedPrefixSubs, Empty: rep.QueueEmpty, Completed: rep.EventCompleted}, err
	}
	tx, err := f.pool.Begin(one)
	if err != nil {
		return out, err
	}
	begun = time.Now()
	defer rollbackOwnedTx(one, tx)
	rep, err := seedReactorDeliveriesWithinTx(one, tx, r)
	if err != nil || rep.Deferred || rep.Disabled {
		return out, errors.New("baseline seed refused or deferred")
	}
	if err := commit(one, tx); err != nil {
		return out, err
	}
	return disc02C0Report{Scanned: rep.Scanned, Inserted: rep.Inserted, Wrapped: rep.Wrapped}, nil
}

func disc02C0Cursor(c context.Context, reader *pgxpool.Conn, r Reactor) (int64, *int64, error) {
	var after int64
	var high *int64
	err := reader.QueryRow(c, "SELECT after_event_id,pass_ceiling FROM es_reactor_seed_cursors WHERE org_id=$1 AND reactor=$2", r.OrganizationID, r.Name).Scan(&after, &high)
	return after, high, err
}

// Full baseline pass on the actual precovered history. Prototype has an
// empty queue, not a cyclic historical scan; backfill is tested separately.
func disc02C0Idle(c context.Context, f *disc02Fixture, reader *pgxpool.Conn, r Reactor, history int) (map[string]any, error) {
	var high int64
	if err := reader.QueryRow(c, "SELECT max(event_id) FROM es_stored_events").Scan(&high); err != nil {
		return nil, err
	}
	var timing disc02C0Timing
	if f.research {
		rep, err := disc02C0Step(c, f, r, &timing)
		if err != nil || !rep.Empty || rep.Inserted != 0 {
			return nil, errors.New("prototype idle queue")
		}
		return map[string]any{"kind": "native_empty_queue", "history_high": high, "timing": timing}, nil
	}
	var prior int64
	scanned := 0
	var points []map[string]any
	for {
		if c.Err() != nil || disc02DiskCaps() != nil || len(points) >= history+1 {
			return nil, errors.New("idle pass cap")
		}
		rep, err := disc02C0Step(c, f, r, &timing)
		if err != nil || rep.Inserted != 0 {
			return nil, errors.New("idle pass seed")
		}
		scanned += rep.Scanned
		after, ceiling, err := disc02C0Cursor(c, reader, r)
		if err != nil {
			return nil, err
		}
		points = append(points, map[string]any{"after": after, "ceiling": ceiling, "scanned": rep.Scanned, "wrapped": rep.Wrapped})
		if rep.Wrapped {
			if after != 0 || ceiling != nil || scanned != history {
				return nil, errors.New("idle pass wrap or coverage")
			}
			break
		}
		if ceiling == nil || *ceiling != high || after <= prior || after >= high {
			return nil, errors.New("idle fixed H drift")
		}
		prior = after
	}
	return map[string]any{"kind": "complete_fixed_h_idle_pass", "history_high": high, "scanned": scanned, "points": points, "timing": timing}, nil
}

// Wall-clock grid at committed boundaries. No catch-up polling or sleeps.
func disc02C0NextPoll(elapsed, next time.Duration) (time.Duration, int) {
	if elapsed < next {
		return next, 0
	}
	n := int((elapsed-next)/disc02C0Interval) + 1
	return next + time.Duration(n)*disc02C0Interval, n
}

func TestDisc02C0PollSchedule(t *testing.T) {
	for i := 0; i < 10000; i++ {
		got, n := disc02C0NextPoll(99*time.Millisecond, disc02C0Interval)
		if got != disc02C0Interval || n != 0 {
			t.Fatal("cycle-dependent poll")
		}
	}
	got, n := disc02C0NextPoll(350*time.Millisecond, disc02C0Interval)
	if got != 400*time.Millisecond || n != 3 {
		t.Fatal("grid or missed-slot accounting")
	}
}

// Serial C0 only: retrieve unseen live IDs, not historical pairs. Do not
// advance a watermark over missing lower IDs.
func disc02C0Poll(c context.Context, reader *pgxpool.Conn, o *disc02Observations, high int64, name string, start time.Time, seen *[]int64) error {
	began := time.Since(start).Nanoseconds()
	one, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	rows, err := reader.Query(one, `SELECT d.event_id,(e.payload->>'event')::int
 FROM es_reactor_deliveries d JOIN es_stored_events e USING(event_id)
 WHERE d.reactor=$1 AND d.event_id>$2 AND NOT(d.event_id=ANY($3::bigint[]))
 ORDER BY d.event_id LIMIT $4`, name, high, *seen, len(o.first)+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	type pair struct {
		id    int64
		index int
	}
	var pairs []pair
	for rows.Next() {
		var id int64
		var event int
		if err := rows.Scan(&id, &event); err != nil {
			return err
		}
		if event < o.history || event >= o.history+o.live || len(*seen)+len(pairs) >= len(o.first) {
			return errors.New("unexpected live identity")
		}
		pairs = append(pairs, pair{id, event - o.history})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	end := time.Since(start).Nanoseconds()
	for _, p := range pairs {
		commit := o.committed[p.index]
		if commit <= 0 || o.first[p.index] != 0 || end < commit {
			return errors.New("invalid live observation")
		}
		o.first[p.index] = end - commit
		o.lower[p.index] = max(0, o.lastPollStart-commit)
		*seen = append(*seen, p.id)
	}
	o.lastPollStart = began
	o.polls++
	return nil
}

type disc02C0DrainResult struct {
	Scanned, Inserted, Cycles, ObserverNS, DrainNS, TerminalPollNS, OracleNS int64
	PeriodicPolls, MissedSlots                                               int
	Timing                                                                   disc02C0Timing
	Coverage                                                                 disc02Coverage
	Counters                                                                 disc02NativeCounters
	PollOffsetsNS                                                            []int64
}

func disc02C0Drain(c context.Context, f *disc02Fixture, reader *pgxpool.Conn, r Reactor, cell disc02Cell, o *disc02Observations, high int64, start time.Time) (v disc02C0DrainResult, err error) {
	if cell.ID != "C0" || cell.Subs != 1 || cell.Match != 100 || !o.serial {
		return v, errors.New("C0 scope")
	}
	began := time.Now()
	next := disc02C0Interval
	seen := make([]int64, 0, cell.Live)
	for {
		if c.Err() != nil || disc02DiskCaps() != nil || v.Cycles > int64(cell.History+cell.Live) {
			return v, errors.New("C0 deadline or cap")
		}
		rep, err := disc02C0Step(c, f, r, &v.Timing)
		if err != nil {
			return v, err
		}
		v.Scanned += int64(rep.Scanned)
		v.Inserted += int64(rep.Inserted)
		v.Cycles++
		if f.research {
			v.Counters.PrototypeTicks++
			v.Counters.PrototypeCandidateAttempts += int64(rep.Attempts)
			v.Counters.PrototypeConsumedPrefix += int64(rep.Consumed)
			if rep.Completed {
				v.Counters.PrototypeCompleted++
			}
		} else {
			v.Counters.ReactorTicks++
			if rep.Wrapped {
				v.Counters.BaselineWraps++
			}
		}
		if v.Inserted > int64(cell.Live) || rep.Empty || rep.Wrapped && v.Inserted != int64(cell.Live) {
			return v, errors.New("native completion disagrees with target")
		}
		// Native reports nominate completion only. The exact oracle below
		// independently determines success, not these counts.
		if v.Inserted == int64(cell.Live) && (f.research && rep.Completed || !f.research && rep.Wrapped) {
			v.DrainNS = time.Since(began).Nanoseconds()
			break
		}
		if elapsed := time.Since(began); elapsed >= next {
			at := time.Now()
			v.PollOffsetsNS = append(v.PollOffsetsNS, elapsed.Nanoseconds())
			if err := disc02C0Poll(c, reader, o, high, r.Name, start, &seen); err != nil {
				return v, err
			}
			v.ObserverNS += time.Since(at).Nanoseconds()
			v.PeriodicPolls++
			var slots int
			next, slots = disc02C0NextPoll(time.Since(began), next)
			v.MissedSlots += slots - 1
			if v.PeriodicPolls > 1200 {
				return v, errors.New("poll cap")
			}
		}
	}
	at := time.Now()
	if err := disc02C0Poll(c, reader, o, high, r.Name, start, &seen); err != nil || len(seen) != cell.Live {
		return v, errors.New("terminal live observation")
	}
	v.TerminalPollNS = time.Since(at).Nanoseconds()
	at = time.Now()
	v.Coverage, err = disc02Check(c, reader, []string{r.Name}, []string{r.OrganizationID})
	if err != nil || v.Coverage != (disc02Coverage{Expected: int64(cell.History + cell.Live), Actual: int64(cell.History + cell.Live)}) {
		return v, errors.New("terminal exact set oracle")
	}
	if f.research {
		var queued int
		if err := reader.QueryRow(c, "SELECT count(*) FROM es_proto_discovery_queue").Scan(&queued); err != nil || queued != 0 {
			return v, errors.New("terminal queue")
		}
		if n, err := checkPrototypeCompletenessInvariant(c, f.pool, r.OrganizationID); err != nil || n != 0 {
			return v, errors.New("terminal completeness")
		}
	}
	v.OracleNS = time.Since(at).Nanoseconds()
	if v.Timing.Transactions != v.Cycles || v.Timing.TotalNS+v.ObserverNS > v.DrainNS || v.Timing.TotalNS != v.Timing.BeginNS+v.Timing.BodyNS+v.Timing.CommitNS+v.Timing.TailNS {
		return v, errors.New("phase accounting")
	}
	return v, nil
}

func TestDisc02C0Controls(t *testing.T) {
	if !*disc02ControlsOnly {
		t.Log("ES_DISC_02_C0_CONTROLS NOT_RUN")
		return
	}
	if *disc02Run || *disc02PreflightOnly || disc02LocalCaps() != nil || os.Getenv("ES_DISC02_PREFLIGHT") != "PASS" {
		t.Fatal("control safety gate")
	}
	for _, research := range []bool{false, true} {
		name := "baseline"
		if research {
			name = "prototype"
		}
		t.Run(name, func(t *testing.T) { disc02C0Control(t, research) })
	}
}

func disc02C0Control(t *testing.T, research bool) {
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f, err := disc02New(c, research, 4)
	if f != nil {
		t.Cleanup(func() {
			if err := f.cleanup(); err != nil {
				t.Error("control cleanup refused")
				return
			}
			t.Log("ES_DISC_02_C0_CONTROL_CLEANUP PASS")
		})
	}
	if err != nil {
		t.Fatal("control setup")
	}
	s := Store{Registry: NewRegistry()}
	if err := s.Registry.Register("Eligible", 1, func(p json.RawMessage) error {
		if !json.Valid(p) {
			return ErrInvalidEvent
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := Reactor{Name: "disc02-control", OrganizationID: disc02Org, EventTypes: []string{"Eligible"}, Store: s, DisableHistoricalSeeding: research}
	pf := protoFixture{pool: f.pool, schema: f.schema, rawSchema: f.raw, marker: f.marker}
	if research && pf.dropCaptureTrigger(c) != nil {
		t.Fatal("control capture disable")
	}
	const history = 2050
	cell := disc02Cell{ID: "C0", History: history, Live: 1, Subs: 1, Match: 100, Tenants: 1, Writers: 1, Workers: 1}
	var versions [256]int64
	start := time.Now()
	if _, err := disc02Append(c, f.pool, s, cell, 0, history, &versions, start); err != nil {
		t.Fatal("control history")
	}
	reader, err := f.pool.Acquire(c)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	var high int64
	if err := reader.QueryRow(c, "SELECT max(event_id) FROM es_stored_events").Scan(&high); err != nil {
		t.Fatal(err)
	}
	if research {
		sub, err := protoRegisterSubscription(c, f.pool, r.OrganizationID, r.Name, r.EventTypes)
		if err != nil || sub.BackfillEnd != high || pf.installCaptureTrigger(c) != nil {
			t.Fatal("control fixed H registration")
		}
	} else {
		tx, err := f.pool.Begin(c)
		if err != nil {
			t.Fatal(err)
		}
		defer rollbackOwnedTx(c, tx)
		rep, err := seedReactorDeliveriesWithinTx(c, tx, r)
		var n, cursor int
		if err != nil || rep.Inserted != 64 || tx.QueryRow(c, "SELECT count(*) FROM es_reactor_deliveries").Scan(&n) != nil || n != 64 || tx.QueryRow(c, "SELECT count(*) FROM es_reactor_seed_cursors").Scan(&cursor) != nil || cursor != 1 {
			t.Fatal("baseline tentative progress")
		}
		if err := tx.Rollback(c); err != nil {
			t.Fatal("baseline rollback")
		}
		if err := reader.QueryRow(c, "SELECT (SELECT count(*) FROM es_reactor_deliveries),(SELECT count(*) FROM es_reactor_seed_cursors)").Scan(&n, &cursor); err != nil || n != 0 || cursor != 0 {
			t.Fatal("baseline rollback leaked progress")
		}
		t.Log("ES_DISC_02_C0_BASELINE_ROLLBACK PASS tentative=64 durable=0 cursor_rows=0")
	}
	var scanned, steps int
	var prior int64
	for {
		if c.Err() != nil || disc02DiskCaps() != nil || steps > history {
			t.Fatal("control pass cap")
		}
		var done bool
		if research {
			rep, err := protoBackfillStep(c, f.pool, r.OrganizationID, r.Name, protoBackfillBudget{MaxScanRows: 512, MaxDeliveries: 64, TxTimeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			scanned += rep.ConsumedPrefixRows
			done = rep.Completed
			var cursor, end int64
			if err := reader.QueryRow(c, "SELECT backfill_cursor,backfill_end FROM es_proto_subscriptions WHERE org_id=$1 AND reactor=$2", r.OrganizationID, r.Name).Scan(&cursor, &end); err != nil || done && (cursor != 0 || end != 0) || !done && (end != high || cursor <= prior || cursor >= high) {
				t.Fatal("prototype fixed H drift")
			}
			prior = cursor
		} else {
			rep, err := disc02C0Step(c, f, r, nil)
			if err != nil || steps == 0 && rep.Inserted != 64 {
				t.Fatal("baseline retry")
			}
			scanned += rep.Scanned
			done = rep.Wrapped
			cursor, end, err := disc02C0Cursor(c, reader, r)
			if err != nil || done && (cursor != 0 || end != nil) || !done && (end == nil || *end != high || cursor <= prior || cursor >= high) {
				t.Fatal("baseline fixed H drift")
			}
			prior = cursor
		}
		steps++
		if steps == 1 {
			if done {
				t.Fatal("pass completed before tail")
			}
			if _, err := disc02Append(c, f.pool, s, cell, history, history+1, &versions, start); err != nil {
				t.Fatal("tail append")
			}
		}
		if done {
			break
		}
	}
	var historical, tail int
	if err := reader.QueryRow(c, "SELECT count(*) FILTER (WHERE event_id<=$1),count(*) FILTER (WHERE event_id>$1) FROM es_reactor_deliveries", high).Scan(&historical, &tail); err != nil || historical != history || tail != 0 || scanned != history {
		t.Fatal("fixed H coverage or tail leak")
	}
	t.Logf("ES_DISC_02_C0_FIXED_H PASS prototype=%t H=%d scanned=%d steps=%d history_pairs=%d tail_pairs=%d", research, high, scanned, steps, historical, tail)
	if research {
		injected := errors.New("control precommit rollback")
		rep, err := protoDiscoverOneStep(c, f.pool, r.OrganizationID, protoFanOutBudget{
			MaxSubscriptions: 64, MaxDeliveries: 64, TxTimeout: 5 * time.Second,
			BeforeCommit: func(ctx context.Context, tx pgx.Tx) error {
				var q, d int
				if err := tx.QueryRow(ctx, "SELECT (SELECT count(*) FROM es_proto_discovery_queue),(SELECT count(*) FROM es_reactor_deliveries WHERE event_id>$1)", high).Scan(&q, &d); err != nil || q != 0 || d != 1 {
					return errors.New("prototype tentative progress absent")
				}
				return injected
			},
		})
		if !errors.Is(err, injected) || rep != (protoFanOutReport{}) {
			t.Fatal("prototype rollback injection")
		}
		var q, d int
		if err := reader.QueryRow(c, "SELECT (SELECT count(*) FROM es_proto_discovery_queue),(SELECT count(*) FROM es_reactor_deliveries WHERE event_id>$1)", high).Scan(&q, &d); err != nil || q != 1 || d != 0 {
			t.Fatal("prototype rollback leaked durable progress")
		}
		rep, err = protoDiscoverOneStep(c, f.pool, r.OrganizationID, protoFanOutBudget{MaxSubscriptions: 64, MaxDeliveries: 64, TxTimeout: 5 * time.Second})
		if err != nil || rep.InsertedDeliveries != 1 || !rep.EventCompleted {
			t.Fatal("prototype retry")
		}
		if err := reader.QueryRow(c, "SELECT count(*) FROM es_proto_discovery_queue").Scan(&q); err != nil || q != 0 {
			t.Fatal("prototype retry queue")
		}
		if n, err := checkPrototypeCompletenessInvariant(c, f.pool, r.OrganizationID); err != nil || n != 0 {
			t.Fatal("prototype retry invariant")
		}
		t.Log("ES_DISC_02_C0_PROTOTYPE_ROLLBACK_RETRY PASS tentative=1 rolled_back=0 retry=1 queue=0")
	} else {
		for i := 0; i < history+1; i++ {
			rep, err := disc02C0Step(c, f, r, nil)
			if err != nil {
				t.Fatal(err)
			}
			if rep.Wrapped {
				break
			}
		}
		t.Log("ES_DISC_02_C0_BASELINE_RETRY PASS")
	}
	coverage, err := disc02Check(c, reader, []string{r.Name}, []string{r.OrganizationID})
	if err != nil || coverage != (disc02Coverage{Expected: history + 1, Actual: history + 1}) {
		t.Fatal("control final exact set")
	}
	t.Logf("ES_DISC_02_C0_CONTROL_EXACT PASS prototype=%t coverage=%+v", research, coverage)
}
