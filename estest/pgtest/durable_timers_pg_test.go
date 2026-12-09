package pgtest_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func pmKey(id string) es.TimerKey {
	return es.TimerKey{ProducerContext: "pm-context", OrganizationID: key.OrganizationID, TimerID: id}
}

func pmCommand(due time.Time, attempts int) es.ScheduledCommand {
	return es.ScheduledCommand{Target: key, Type: "AddLabel", SchemaVersion: 1, Payload: json.RawMessage(` {"label": "timer"} `), DueAt: due, MaxAttempts: attempts}
}

var pmPast = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
var pmFuture = time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)

func pmWorker() es.TimerWorker {
	return es.TimerWorker{ProducerContext: "pm-context", OrganizationID: key.OrganizationID, LeaseDuration: time.Minute, RetryBase: time.Hour, RetryMax: time.Hour}
}

func pmSchedule(t *testing.T, c context.Context, p *pgxpool.Pool, k es.TimerKey, cmd es.ScheduledCommand) es.TimerRef {
	t.Helper()
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	ref, err := es.ScheduleTimerWithinTx(c, tx, k, cmd)
	if err != nil || tx.Commit(c) != nil {
		t.Fatal("schedule", err)
	}
	return ref
}

func pmClaim(t *testing.T, c context.Context, p *pgxpool.Pool, w es.TimerWorker) *es.TimerClaim {
	t.Helper()
	cl, err := w.ClaimDue(c, p)
	if err != nil || cl == nil {
		t.Fatal("claim", err)
	}
	return cl
}

func pmNoClaim(t *testing.T, c context.Context, p *pgxpool.Pool, w es.TimerWorker) {
	t.Helper()
	if cl, err := w.ClaimDue(c, p); err != nil || cl != nil {
		t.Fatal("unexpected claim", err)
	}
}

func pmExec(t *testing.T, c context.Context, p *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := p.Exec(c, sql, args...); err != nil {
		t.Fatal("fixture SQL", err)
	}
}

func pmAuthority(t *testing.T, c context.Context, p *pgxpool.Pool) {
	t.Helper()
	pmExec(t, c, p, "CREATE TABLE pm_authority(id text PRIMARY KEY)")
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := p.Exec(cc, "DROP TABLE pm_authority RESTRICT"); err != nil {
			t.Error("fixture authority cleanup", err)
		}
	})
}

func pmDigest(ref es.TimerRef, cmd es.ScheduledCommand) string {
	h := sha256.New()
	for _, field := range []string{"timer-command-fixture/v1", ref.Key.ProducerContext, ref.Key.OrganizationID, ref.Key.TimerID, strconv.FormatInt(ref.Generation, 10), cmd.Target.AggregateType, cmd.Target.AggregateID, cmd.Type, strconv.Itoa(cmd.SchemaVersion), cmd.DueAt.UTC().Format(time.RFC3339Nano), strconv.Itoa(cmd.MaxAttempts), string(cmd.Payload)} {
		fmt.Fprintf(h, "%d:%s", len(field), field)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

type pmOutcome struct {
	Ref       es.TimerRef
	Target    es.AggregateKey
	CommandID string
	Digest    string
	Result    string
}

func pmReceipt(cl *es.TimerClaim, expected int64) es.Receipt {
	cmd, ref := cl.Command(), cl.Ref()
	digest := pmDigest(ref, cmd)
	outcome, _ := json.Marshal(pmOutcome{Ref: ref, Target: cmd.Target, CommandID: cl.CommandID(), Digest: digest, Result: "ok"})
	return es.Receipt{Key: cmd.Target, CommandID: cl.CommandID(), ActorID: "timer-actor", CanonicalDigest: digest, OriginalExpectedVersion: es.ExpectedVersion(expected), Outcome: outcome}
}

func pmWrite(t *testing.T, c context.Context, tx pgx.Tx, s es.Store, cl *es.TimerClaim, expected int64) {
	t.Helper()
	r := pmReceipt(cl, expected)
	event, err := codec.Encode(label{Name: "timer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendWithinTx(c, tx, r.Key, r.OriginalExpectedVersion, es.EventMetadata{CommitID: r.CommandID, CommandID: r.CommandID, ActorID: r.ActorID}, []es.Event{event}); err != nil {
		t.Fatal("tentative command", err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES($1)", r.CommandID); err != nil {
		t.Fatal("tentative authority", err)
	}
	if err := s.InsertReceiptWithinTx(c, tx, r); err != nil {
		t.Fatal("tentative receipt", err)
	}
}

func pmAssertWrites(t *testing.T, c context.Context, reader *pgxpool.Conn, want int) {
	t.Helper()
	for _, table := range []string{"es_stored_events", "es_stream_heads", "es_outbox", "es_receipts", "pm_authority"} {
		if n := count(t, c, reader, "SELECT count(*) FROM "+table); n != want {
			t.Fatalf("%s: %d != %d", table, n, want)
		}
	}
}

func TestPM01AAtomicScheduleRollbackReplay(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	reader := readConn(t, c, p)
	s := storeFor(t)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 0, "schedule", "scheduled"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES('schedule')"); err != nil {
		t.Fatal(err)
	}
	ref, err := es.ScheduleTimerWithinTx(c, tx, pmKey("atomic"), pmCommand(pmFuture, 0))
	if err != nil || ref.Generation != 1 || count(t, c, reader, "SELECT count(*) FROM es_timers") != 0 {
		t.Fatal("tentative schedule", err)
	}
	pmAssertWrites(t, c, reader, 0)
	if tx.Rollback(c) != nil {
		t.Fatal("rollback")
	}
	pmAssertWrites(t, c, reader, 0)
	if count(t, c, reader, "SELECT count(*) FROM es_timers") != 0 {
		t.Fatal("timer leaked")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 0, "schedule", "scheduled"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES('schedule')"); err != nil {
		t.Fatal(err)
	}
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey("atomic"), pmCommand(pmFuture, 0)); err != nil || tx.Commit(c) != nil {
		t.Fatal("physical schedule commit", err)
	}
	pmAssertWrites(t, c, reader, 1)
	var beforeReplay, afterReplay string
	if err := reader.QueryRow(c, "SELECT row_to_json(t)::text FROM es_timers t WHERE timer_id='atomic'").Scan(&beforeReplay); err != nil {
		t.Fatal(err)
	}
	bc01History(t, c, s, p, "scheduled")
	replayTx := bc01Begin(t, c, p)
	defer replayTx.Rollback(c)
	history, err := s.LoadStreamWithinTx(c, replayTx, key, 0)
	root := bc02Root(t, s)
	if err != nil || root.Rehydrate(history) != nil || root.Version() != 1 || len(root.PendingEvents()) != 0 || replayTx.Commit(c) != nil {
		t.Fatal("aggregate replay", err)
	}
	snapshotCodec := es.SnapshotCodec[[]string]{SchemaVersion: 1, Encode: func(v []string) (json.RawMessage, error) {
		return json.Marshal(v)
	}, Decode: func(raw json.RawMessage) ([]string, error) {
		var v []string
		err := json.Unmarshal(raw, &v)
		return v, err
	}}
	save := bc01Begin(t, c, p)
	defer save.Rollback(c)
	if err := es.SaveAggregateSnapshotWithinTx(c, save, root, snapshotCodec); err != nil || save.Commit(c) != nil {
		t.Fatal("snapshot save", err)
	}
	restore := bc01Begin(t, c, p)
	defer restore.Rollback(c)
	restored := bc02Root(t, s)
	report, err := es.RestoreAggregateWithinTx(c, restore, s, restored, snapshotCodec, nil)
	if err != nil || !report.UsedSnapshot || restored.Version() != 1 || len(restored.PendingEvents()) != 0 || restore.Commit(c) != nil {
		t.Fatal("snapshot restore", err)
	}
	pr := es.Projector{Name: "pm-replay", Generation: 1, AggregateType: key.AggregateType, Store: s, Apply: func(_ context.Context, _ pgx.Tx, _ es.AggregateKey, page []es.EventEnvelope) error {
		if len(page) != 1 {
			return es.ErrEventGap
		}
		return nil
	}}
	if n, err := pr.ProjectStreamPage(c, p, key, 1); err != nil || n != 1 {
		t.Fatal("projection", err)
	}
	reactor := es.Reactor{Name: "pm-replay", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, Handle: func(context.Context, es.EventEnvelope) error { return nil }}
	if report, err := reactor.TickOnce(c, p); err != nil || !report.Delivered {
		t.Fatal("legacy reactor", err)
	}
	if err := reader.QueryRow(c, "SELECT row_to_json(t)::text FROM es_timers t WHERE timer_id='atomic'").Scan(&afterReplay); err != nil || beforeReplay != afterReplay {
		t.Fatal("replay mutated original timer", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers") != 1 || count(t, c, reader, "SELECT count(*) FROM es_timers WHERE status='pending' AND generation=1 AND max_attempts=5 AND due_at=next_attempt_at") != 1 {
		t.Fatal("durable timer or replay side effect")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey("atomic"), pmCommand(pmPast, 1)); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
		t.Fatal("strict duplicate", err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 1, "invalid", "bad"); err != nil {
		t.Fatal(err)
	}
	bad := pmCommand(pmFuture, 0)
	bad.Payload = nil
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey("bad"), bad); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("Go validation", err)
	}
	var healthy int
	if err := tx.QueryRow(c, "SELECT 1").Scan(&healthy); err != nil || healthy != 1 || tx.Rollback(c) != nil {
		t.Fatal("healthy SQL full rollback", err)
	}
	pmAssertWrites(t, c, reader, 1)
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey("receipt-conflict"), pmCommand(pmPast, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertReceiptWithinTx(c, tx, es.Receipt{Key: key, CommandID: "schedule", ActorID: "actor", CanonicalDigest: "schedule", Outcome: json.RawMessage("{}")}); !bc01SQLState(err, "23505") || tx.Rollback(c) != nil {
		t.Fatal("receipt conflict", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers") != 1 {
		t.Fatal("receipt-conflicted timer leaked")
	}
	t.Log("PM01A_ATOMIC_SCHEDULE_ROLLBACK_REPLAY PASS")
}

func TestPM01AClaimLeaseRetry(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	reader := readConn(t, c, p)
	w := pmWorker()
	ref := pmSchedule(t, c, p, pmKey("retry"), pmCommand(pmFuture, 3))
	pmNoClaim(t, c, p, w)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	next, err := es.RescheduleTimerWithinTx(c, tx, ref, pmCommand(pmPast, 3))
	if err != nil || next.Generation != 2 || tx.Commit(c) != nil {
		t.Fatal("reschedule", err)
	}
	foreign := w
	foreign.ProducerContext = "foreign"
	pmNoClaim(t, c, p, foreign)
	foreign = w
	foreign.OrganizationID = "foreign"
	pmNoClaim(t, c, p, foreign)
	// Simultaneous workers; one durable candidate and one valid token.
	type result struct {
		claim *es.TimerClaim
		err   error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			cl, err := w.ClaimDue(c, p)
			results <- result{cl, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || (a.claim == nil) == (b.claim == nil) {
		t.Fatal("concurrent claim", a.err, b.err)
	}
	cl := a.claim
	if cl == nil {
		cl = b.claim
	}
	if cl.Ref() != next || cl.Attempt() != 1 || string(cl.Command().Payload) != string(pmCommand(pmPast, 3).Payload) {
		t.Fatal("claim identity")
	}
	id := cl.CommandID()
	if err := cl.Renew(c); err != nil {
		t.Fatal("renew", err)
	}
	if dead, err := cl.Fail(c); err != nil || dead {
		t.Fatal("retry", err)
	}
	pmNoClaim(t, c, p, w)
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE generation=2 AND due_at=$1 AND next_attempt_at>clock_timestamp() AND status='pending' AND attempts=1", pmPast) != 1 {
		t.Fatal("retry rewrote business due")
	}
	pmExec(t, c, p, "UPDATE es_timers SET next_attempt_at=due_at WHERE generation=2")
	second := pmClaim(t, c, p, w)
	if second.Attempt() != 2 || second.CommandID() != id {
		t.Fatal("retry identity")
	}
	if err := cl.Renew(c); !errors.Is(err, es.ErrTimerLeaseLost) {
		t.Fatal("old token renewed", err)
	}
	pmExec(t, c, p, "UPDATE es_timers SET lease_until=clock_timestamp()-interval '1 second' WHERE generation=2")
	if _, err := second.Fail(c); !errors.Is(err, es.ErrTimerLeaseLost) {
		t.Fatal("expired token before reclaim", err)
	}
	third := pmClaim(t, c, p, w)
	if third.Attempt() != 3 || third.CommandID() != id {
		t.Fatal("restart/reclaim")
	}
	pmExec(t, c, p, "UPDATE es_timers SET lease_until=clock_timestamp()-interval '1 second' WHERE generation=2")
	pmNoClaim(t, c, p, w)
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE generation=2 AND status='dead' AND attempts=3 AND last_error_code='lease_exhausted' AND lease_token IS NULL") != 1 {
		t.Fatal("final expired lease not dead")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	pmAuthority(t, c, p)
	s := storeFor(t)
	operatorOutcome, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	operatorReceipt := es.Receipt{Key: key, CommandID: "operator-redrive", ActorID: "operator", CanonicalDigest: "authorized-redrive", OriginalExpectedVersion: 0, Outcome: operatorOutcome}
	redrive := func(tx pgx.Tx) error {
		if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES('operator-redrive')"); err != nil {
			return err
		}
		if err := s.InsertReceiptWithinTx(c, tx, operatorReceipt); err != nil {
			return err
		}
		return es.RequeueDeadTimerWithinTx(c, tx, next)
	}
	if err := redrive(tx); err != nil {
		t.Fatal("tentative redrive", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM pm_authority") != 0 || count(t, c, reader, "SELECT count(*) FROM es_receipts") != 0 || count(t, c, reader, "SELECT count(*) FROM es_timers WHERE generation=2 AND status='dead'") != 1 || tx.Rollback(c) != nil {
		t.Fatal("redrive rollback or visibility")
	}
	pmNoClaim(t, c, p, w)
	if count(t, c, reader, "SELECT count(*) FROM pm_authority") != 0 || count(t, c, reader, "SELECT count(*) FROM es_receipts") != 0 {
		t.Fatal("redrive rollback leaked")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if err := redrive(tx); err != nil || tx.Commit(c) != nil {
		t.Fatal("redrive", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM pm_authority WHERE id='operator-redrive'") != 1 || count(t, c, reader, "SELECT count(*) FROM es_receipts WHERE command_id='operator-redrive' AND actor_id='operator' AND digest='authorized-redrive' AND outcome=$1::jsonb", string(operatorOutcome)) != 1 {
		t.Fatal("redrive audit and original ref")
	}
	again := pmClaim(t, c, p, w)
	if again.CommandID() != id || again.Attempt() != 1 {
		t.Fatal("redrive identity")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if err := es.CancelTimerWithinTx(c, tx, next); err != nil || tx.Commit(c) != nil {
		t.Fatal("cancel", err)
	}
	if err := again.Renew(c); !errors.Is(err, es.ErrTimerLeaseLost) {
		t.Fatal("cancelled token", err)
	}
	pmNoClaim(t, c, p, w)
	// Fixture-only deterministic population of exhausted leases; independent
	// scope and one valid due command. No host-clock changes.
	pmExec(t, c, p, `INSERT INTO es_timers(producer_context,org_id,timer_id,generation,aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,next_attempt_at,status,attempts,max_attempts,lease_token,lease_until)
 SELECT 'bulk','tenant','expired-'||n,1,'labels','one','AddLabel',1,convert_to('{}','UTF8'),$1,$1,'inflight',1,1,repeat('a',32),clock_timestamp()-interval '1 second' FROM generate_series(1,65) n`, pmPast)
	bulk := w
	bulk.ProducerContext = "bulk"
	bulkKey := pmKey("due")
	bulkKey.ProducerContext = "bulk"
	pmSchedule(t, c, p, bulkKey, pmCommand(pmPast, 1))
	one := pmClaim(t, c, p, bulk)
	if one.Ref().Key != bulkKey || count(t, c, reader, "SELECT count(*) FROM es_timers WHERE producer_context='bulk' AND status='dead'") != 64 {
		t.Fatal("64+1 touched-row bound")
	}
	pmNoClaim(t, c, p, bulk)
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE producer_context='bulk' AND status='dead'") != 65 {
		t.Fatal("remaining expiry")
	}
	if dead, err := one.Fail(c); err != nil || !dead {
		t.Fatal("max-attempt failure", err)
	}
	t.Log("PM01A_CLAIM_LEASE_RETRY_REDRIVE PASS")
}

func pmBlocked(t *testing.T, c context.Context, reader *pgxpool.Conn, pid uint32) {
	t.Helper()
	until := time.NewTimer(1500 * time.Millisecond)
	defer until.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var blocked bool
		if err := reader.QueryRow(c, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1::integer=ANY(pg_blocking_pids(pid)))", int32(pid)).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			return
		}
		select {
		case <-until.C:
			t.Fatal("no observed row lock wait")
		case <-c.Done():
			t.Fatal(c.Err())
		case <-tick.C:
		}
	}
}

func pmWaitExpiry(t *testing.T, c context.Context, reader *pgxpool.Conn, id string) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var expired bool
		if err := reader.QueryRow(c, "SELECT lease_until<=clock_timestamp() FROM es_timers WHERE timer_id=$1", id).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		if expired {
			return
		}
		select {
		case <-c.Done():
			t.Fatal(c.Err())
		case <-tick.C:
		}
	}
}

func TestPM01AFenceRaces(t *testing.T) {
	for _, op := range []string{"cancel", "reschedule"} {
		for _, executionFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/execution-first-%t", op, executionFirst), func(t *testing.T) {
				p := pgtest.Open(t)
				c := contextFor(t)
				pmAuthority(t, c, p)
				reader := readConn(t, c, p)
				s := storeFor(t)
				ref := pmSchedule(t, c, p, pmKey("race"), pmCommand(pmPast, 5))
				cl := pmClaim(t, c, p, pmWorker())
				execution := bc01Begin(t, c, p)
				defer execution.Rollback(c)
				pmWrite(t, c, execution, s, cl, 0)
				change := bc01Begin(t, c, p)
				defer change.Rollback(c)
				mutate := func() error {
					if op == "cancel" {
						return es.CancelTimerWithinTx(c, change, ref)
					}
					_, err := es.RescheduleTimerWithinTx(c, change, ref, pmCommand(pmFuture, 5))
					return err
				}
				result := make(chan error, 1)
				if executionFirst {
					if err := cl.CompleteWithinTx(c, execution); err != nil {
						t.Fatal(err)
					}
					go func() { result <- mutate() }()
					pmBlocked(t, c, reader, execution.Conn().PgConn().PID())
					if err := execution.Commit(c); err != nil {
						t.Fatal(err)
					}
					if err := <-result; !errors.Is(err, es.ErrTimerConflict) || change.Rollback(c) != nil {
						t.Fatal("completion winner", err)
					}
					pmAssertWrites(t, c, reader, 1)
					if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE status='completed'") != 1 {
						t.Fatal("completed row missing")
					}
				} else {
					if err := mutate(); err != nil {
						t.Fatal(err)
					}
					go func() { result <- cl.CompleteWithinTx(c, execution) }()
					pmBlocked(t, c, reader, change.Conn().PgConn().PID())
					if err := change.Commit(c); err != nil {
						t.Fatal(err)
					}
					if err := <-result; !errors.Is(err, es.ErrTimerLeaseLost) {
						t.Fatal("change winner", err)
					}
					var healthy int
					if err := execution.QueryRow(c, "SELECT 1").Scan(&healthy); err != nil || healthy != 1 || execution.Rollback(c) != nil {
						t.Fatal("stale SQL-healthy rollback", err)
					}
					pmAssertWrites(t, c, reader, 0)
					if op == "reschedule" && count(t, c, reader, "SELECT count(*) FROM es_timers WHERE generation=1 AND status='superseded' OR generation=2 AND status='pending'") != 2 {
						t.Fatal("generation history")
					}
					if op == "cancel" && count(t, c, reader, "SELECT count(*) FROM es_timers WHERE status='cancelled' AND lease_token IS NULL") != 1 {
						t.Fatal("cancelled generation")
					}
				}
			})
		}
	}
	for _, op := range []string{"renew", "fail", "complete"} {
		t.Run("post-lock-expiry/"+op, func(t *testing.T) {
			p := pgtest.Open(t)
			c := contextFor(t)
			pmAuthority(t, c, p)
			reader := readConn(t, c, p)
			s := storeFor(t)
			pmSchedule(t, c, p, pmKey("wait"), pmCommand(pmPast, 5))
			cl := pmClaim(t, c, p, pmWorker())
			var execution pgx.Tx
			if op == "complete" {
				execution = bc01Begin(t, c, p)
				defer execution.Rollback(c)
				pmWrite(t, c, execution, s, cl, 0)
			}
			pmExec(t, c, p, "UPDATE es_timers SET lease_until=clock_timestamp()+interval '700 milliseconds' WHERE timer_id='wait'")
			holder := bc01Begin(t, c, p)
			defer holder.Rollback(c)
			var one int
			if err := holder.QueryRow(c, "SELECT 1 FROM es_timers WHERE timer_id='wait' FOR UPDATE").Scan(&one); err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				switch op {
				case "renew":
					result <- cl.Renew(c)
				case "fail":
					_, err := cl.Fail(c)
					result <- err
				default:
					result <- cl.CompleteWithinTx(c, execution)
				}
			}()
			pmBlocked(t, c, reader, holder.Conn().PgConn().PID())
			pmWaitExpiry(t, c, reader, "wait")
			if err := holder.Commit(c); err != nil {
				t.Fatal(err)
			}
			if err := <-result; !errors.Is(err, es.ErrTimerLeaseLost) {
				t.Fatal("post-lock expiry not rejected", err)
			}
			if execution != nil {
				var healthy int
				if err := execution.QueryRow(c, "SELECT 1").Scan(&healthy); err != nil || healthy != 1 || execution.Rollback(c) != nil {
					t.Fatal("expired fence SQL-healthy full rollback", err)
				}
			}
			pmAssertWrites(t, c, reader, 0)
		})
	}
	t.Log("PM01A_ACTUAL_FENCE_RACES_AND_LOCK_WAIT_EXPIRY PASS")
}

// Application-owned fixture recovery: caller already has fresh authority
// and the original command serialization fence before locking the timer.
func pmRecover(c context.Context, tx pgx.Tx, cl *es.TimerClaim, want es.Receipt) (*pmOutcome, error) {
	ref := cl.Ref()
	cmd := cl.Command()
	if want.Key != cmd.Target || want.CommandID != cl.CommandID() || want.CanonicalDigest != pmDigest(ref, cmd) {
		return nil, es.ErrTimerConflict
	}
	// Fixture's existing application serialization fence, not a library API.
	if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
		return nil, err
	}
	var status, typ, id, commandType string
	var version, maxAttempts int
	var payload []byte
	var due time.Time
	err := tx.QueryRow(c, `SELECT status,aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,max_attempts FROM es_timers
 WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 FOR UPDATE`, ref.Key.ProducerContext, ref.Key.OrganizationID, ref.Key.TimerID, ref.Generation).Scan(&status, &typ, &id, &commandType, &version, &payload, &due, &maxAttempts)
	if err != nil || typ != cmd.Target.AggregateType || id != cmd.Target.AggregateID || commandType != cmd.Type || version != cmd.SchemaVersion || string(payload) != string(cmd.Payload) || !due.Equal(cmd.DueAt) || maxAttempts != cmd.MaxAttempts {
		return nil, es.ErrTimerConflict
	}
	var actor, digest string
	var expected int64
	var outcome []byte
	err = tx.QueryRow(c, "SELECT actor_id,digest,original_expected_version,outcome FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4", want.Key.OrganizationID, want.Key.AggregateType, want.Key.AggregateID, want.CommandID).Scan(&actor, &digest, &expected, &outcome)
	if errors.Is(err, pgx.ErrNoRows) && (status == "pending" || status == "inflight") {
		return nil, nil
	}
	var actual pmOutcome
	if err != nil || status != "completed" || actor != want.ActorID || digest != want.CanonicalDigest || expected != int64(want.OriginalExpectedVersion) || json.Unmarshal(outcome, &actual) != nil || actual.Ref != ref || actual.Target != cmd.Target || actual.CommandID != cl.CommandID() || actual.Digest != want.CanonicalDigest || actual.Result == "" {
		return nil, es.ErrTimerConflict
	}
	return &actual, nil
}

func TestPM01AReceiptRecovery(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	reader := readConn(t, c, p)
	s := storeFor(t)
	pmSchedule(t, c, p, pmKey("receipt"), pmCommand(pmPast, 5))
	cl := pmClaim(t, c, p, pmWorker())
	want := pmReceipt(cl, 0)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
		t.Fatal(err)
	}
	pmWrite(t, c, tx, s, cl, 0)
	if err := cl.CompleteWithinTx(c, tx); err != nil {
		t.Fatal(err)
	}
	recovery := bc01Begin(t, c, p)
	defer recovery.Rollback(c)
	result := make(chan error, 1)
	go func() {
		if _, err := recovery.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
			result <- err
			return
		}
		request := want
		request.Outcome = nil // recovery must return stored data, not reconstruct it
		outcome, err := pmRecover(c, recovery, cl, request)
		if err == nil && (outcome == nil || outcome.Result != "ok" || outcome.Ref != cl.Ref() || outcome.Target != cl.Command().Target || outcome.CommandID != cl.CommandID()) {
			err = errors.New("missing original outcome")
		}
		result <- err
	}()
	pmBlocked(t, c, reader, tx.Conn().PgConn().PID())
	injected := errors.New("synthetic lost command acknowledgment")
	commitWithLostACK := func() error {
		if err := tx.Commit(c); err != nil {
			return err
		}
		return injected
	}
	if err := commitWithLostACK(); !errors.Is(err, injected) {
		t.Fatal("physical commit", err)
	}
	if err := <-result; err != nil || recovery.Commit(c) != nil {
		t.Fatal("fenced receipt recovery", err)
	}
	pmAssertWrites(t, c, reader, 1)
	for _, modify := range []func(*es.Receipt){
		func(r *es.Receipt) { r.ActorID = "foreign" },
		func(r *es.Receipt) { r.CanonicalDigest = "wrong" },
		func(r *es.Receipt) { r.OriginalExpectedVersion++ },
		func(r *es.Receipt) { r.Key.AggregateID = "foreign" },
		func(r *es.Receipt) { r.CommandID = "substitute" },
	} {
		bad := want
		modify(&bad)
		tx = bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if outcome, err := pmRecover(c, tx, cl, bad); outcome != nil || !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
			t.Fatal("receipt mismatch", err)
		}
	}
	// Inject only within rolled-back fixture transactions, never a repair.
	for _, sql := range []string{
		"DELETE FROM es_receipts WHERE command_id=$1",
		"UPDATE es_receipts SET outcome=jsonb_set(outcome,'{CommandID}',to_jsonb('foreign'::text)) WHERE command_id=$1",
		"UPDATE es_receipts SET outcome=jsonb_set(outcome,'{Ref,Generation}','2'::jsonb) WHERE command_id=$1",
		"UPDATE es_receipts SET outcome=jsonb_set(outcome,'{Target,AggregateID}',to_jsonb('foreign'::text)) WHERE command_id=$1",
		"UPDATE es_receipts SET outcome=jsonb_set(outcome,'{Digest}',to_jsonb('foreign'::text)) WHERE command_id=$1",
	} {
		tx = bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
			t.Fatal(err)
		}
		if tag, err := tx.Exec(c, sql, want.CommandID); err != nil || tag.RowsAffected() != 1 {
			t.Fatal("fixture inconsistent completed receipt", err)
		}
		if outcome, err := pmRecover(c, tx, cl, want); outcome != nil || !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
			t.Fatal("inconsistent completed receipt accepted", err)
		}
	}
	pmAssertWrites(t, c, reader, 1)
	pmNoClaim(t, c, p, pmWorker())
	pmSchedule(t, c, p, pmKey("noop"), pmCommand(pmPast, 5))
	noop := pmClaim(t, c, p, pmWorker())
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if err := s.InsertReceiptWithinTx(c, tx, pmReceipt(noop, 1)); err != nil || noop.CompleteWithinTx(c, tx) != nil || tx.Commit(c) != nil {
		t.Fatal("receipt-only completion", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE status='completed'") != 2 || count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 1 {
		t.Fatal("no-op completion")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	noopWant := pmReceipt(noop, 1)
	noopWant.Outcome = nil
	if outcome, err := pmRecover(c, tx, noop, noopWant); err != nil || outcome == nil || outcome.Result != "ok" || tx.Commit(c) != nil {
		t.Fatal("fenced no-op receipt recovery", err)
	}
	pmSchedule(t, c, p, pmKey("inconsistent"), pmCommand(pmPast, 5))
	badClaim := pmClaim(t, c, p, pmWorker())
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if err := s.InsertReceiptWithinTx(c, tx, pmReceipt(badClaim, 1)); err != nil || tx.Commit(c) != nil {
		t.Fatal("fixture inconsistent receipt", err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if outcome, err := pmRecover(c, tx, badClaim, pmReceipt(badClaim, 1)); outcome != nil || !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
		t.Fatal("active receipt accepted", err)
	}
	t.Log("PM01A_PHYSICAL_COMMAND_COMMIT_SYNTHETIC_LOST_ACK PASS")
}

func pmDropEmpty(c context.Context, p *pgxpool.Pool) error {
	tx, err := p.Begin(c)
	if err != nil {
		return err
	}
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "LOCK TABLE es_timers IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	var n int
	if err := tx.QueryRow(c, "SELECT count(*) FROM es_timers").Scan(&n); err != nil {
		return err
	}
	if n != 0 {
		return es.ErrTimerConflict
	}
	if _, err := tx.Exec(c, "DROP TABLE es_timers RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(c)
}

func TestPM01AUpgradeCompatibility(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	schema := bc01Schema(t, c, p)
	reader := readConn(t, c, p)
	migration, err := es.MigrationSQL("0009_durable_timers.sql")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var exists bool
		if err := p.QueryRow(cc, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{schema, "es_timers"}.Sanitize()).Scan(&exists); err != nil {
			t.Error(err)
			return
		}
		if !exists {
			if _, err := p.Exec(cc, string(migration)); err != nil {
				t.Error("restore fixture migration", err)
			}
		}
	})
	if err := pmDropEmpty(c, p); err != nil {
		t.Fatal("empty reverse", err)
	}
	pre := commit(t, c, p, s, key, 0, "pre", "pre")[0]
	reactor := es.Reactor{Name: "pm-upgrade", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, Handle: func(context.Context, es.EventEnvelope) error { return nil }}
	if report, err := reactor.TickOnce(c, p); err != nil || !report.Delivered || report.EventID != pre.EventID {
		t.Fatal("legacy reactor before upgrade", err)
	}
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	calls := 0
	_, mapped, err := s.AppendWithIntegrationWithinTx(c, tx, key, 1, bc02Meta("one"), bc02Events(t, "one"), bc02Map("context", &calls))
	if err != nil || len(mapped) != 1 || bc02Receipt(c, tx, s, "one", 1) != nil || tx.Commit(c) != nil {
		t.Fatal("populated 0008", err)
	}
	if cl, err := pmWorker().ClaimDue(c, p); cl != nil || !bc01SQLState(err, "42P01") {
		t.Fatal("missing migration empty claim", err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey("missing"), pmCommand(pmPast, 1)); !bc01SQLState(err, "42P01") || tx.Rollback(c) != nil {
		t.Fatal("missing migration schedule", err)
	}
	refMissing := es.TimerRef{Key: pmKey("missing"), Generation: 1}
	for _, mutate := range []func(pgx.Tx) error{
		func(tx pgx.Tx) error { return es.CancelTimerWithinTx(c, tx, refMissing) },
		func(tx pgx.Tx) error {
			_, err := es.RescheduleTimerWithinTx(c, tx, refMissing, pmCommand(pmPast, 1))
			return err
		},
		func(tx pgx.Tx) error { return es.RequeueDeadTimerWithinTx(c, tx, refMissing) },
	} {
		tx = bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if err := mutate(tx); !bc01SQLState(err, "42P01") || tx.Rollback(c) != nil {
			t.Fatal("missing migration valid mutator", err)
		}
	}
	var before string
	if err := reader.QueryRow(c, "SELECT row_to_json(d)::text FROM es_reactor_deliveries d WHERE reactor='pm-upgrade' AND event_id=$1", pre.EventID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, string(migration)); err != nil || tx.Commit(c) != nil {
		t.Fatal("additive upgrade", err)
	}
	var after string
	if err := reader.QueryRow(c, "SELECT row_to_json(d)::text FROM es_reactor_deliveries d WHERE reactor='pm-upgrade' AND event_id=$1", pre.EventID).Scan(&after); err != nil || before != after {
		t.Fatal("legacy delivery changed", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers") != 0 {
		t.Fatal("unexpected backfill")
	}
	ref := pmSchedule(t, c, p, pmKey("retained"), pmCommand(pmFuture, 1))
	if bin := os.Getenv("ES_PM01A_LEGACY_BIN"); bin != "" {
		var marker string
		if err := reader.QueryRow(c, "SELECT obj_description(current_schema()::regnamespace,'pg_namespace')").Scan(&marker); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(c, bin, schema, marker).Output()
		if err != nil || string(out) != "PM01A_PINNED_V040_WRITER_READER PASS\n" {
			t.Fatal("actual pinned v0.4.0 executable", err)
		}
		t.Log(string(out))
	} else {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("required v0.4.0 consumer missing")
		}
		tx = bc01Begin(t, c, p)
		defer tx.Rollback(c)
		_, _, err := s.AppendWithIntegrationWithinTx(c, tx, key, 2, bc02Meta("legacy-after"), bc02Events(t, "legacy"), es.IntegrationMapping{ProducerContext: "legacy-context", Map: func(es.EventEnvelope) ([]es.IntegrationEvent, error) {
			return []es.IntegrationEvent{{Type: "legacy-message", SchemaVersion: 1, Payload: json.RawMessage(`{"legacy": true}`)}}, nil
		}})
		if err != nil || bc02Receipt(c, tx, s, "legacy-after", 2) != nil || tx.Commit(c) != nil {
			t.Fatal(err)
		}
		t.Log("PM01A_PINNED_V040_WRITER_READER NOT_RUN (optional local fixture)")
	}
	bc02CheckCounts(t, c, reader, 3, 3, 2)
	bc01History(t, c, s, p, "pre", "one", "legacy")
	var originalPayload []byte
	if err := reader.QueryRow(c, "SELECT payload FROM es_integration_events WHERE source_event_id=$1 AND integration_ordinal=0", mapped[0].SourceEventID).Scan(&originalPayload); err != nil || string(originalPayload) != string(mapped[0].Payload) {
		t.Fatal("old integration bytes changed", err)
	}
	for i := 0; i < 2; i++ {
		if report, err := reactor.TickOnce(c, p); err != nil || !report.Delivered {
			t.Fatal("legacy reactor after 0009", err)
		}
	}
	if err := pmDropEmpty(c, p); !errors.Is(err, es.ErrTimerConflict) {
		t.Fatal("populated reverse not refused", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE timer_id=$1 AND generation=$2 AND status='pending'", ref.Key.TimerID, ref.Generation) != 1 {
		t.Fatal("retention")
	}
	// Test-only construction of an overflow generation, no production mutation.
	pmExec(t, c, p, "UPDATE es_timers SET generation=$1 WHERE timer_id='retained'", int64(math.MaxInt64))
	ref.Generation = math.MaxInt64
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := es.RescheduleTimerWithinTx(c, tx, ref, pmCommand(pmPast, 1)); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
		t.Fatal("generation overflow", err)
	}
	if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE generation=$1 AND status='pending'", int64(math.MaxInt64)) != 1 {
		t.Fatal("overflow mutation")
	}
	t.Log("PM01A_UPGRADE_RETENTION PASS")
}

func TestPM01AGenerationCASAndCommitAfterExpiry(t *testing.T) {
	t.Run("replacement-conflict", func(t *testing.T) {
		p := pgtest.Open(t)
		c := contextFor(t)
		reader := readConn(t, c, p)
		ref := pmSchedule(t, c, p, pmKey("replace"), pmCommand(pmPast, 5))
		// A retained terminal generation is a fixture-only conflict injection.
		pmExec(t, c, p, `INSERT INTO es_timers(producer_context,org_id,timer_id,generation,aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,next_attempt_at,status,max_attempts)
 SELECT producer_context,org_id,timer_id,2,aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,next_attempt_at,'cancelled',max_attempts
 FROM es_timers WHERE timer_id='replace' AND generation=1`)
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if _, err := es.RescheduleTimerWithinTx(c, tx, ref, pmCommand(pmFuture, 5)); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
			t.Fatal("replacement insert conflict", err)
		}
		if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE timer_id='replace' AND generation=1 AND status='pending'") != 1 {
			t.Fatal("supersede not rolled back")
		}
	})
	t.Run("same-generation-cas", func(t *testing.T) {
		p := pgtest.Open(t)
		c := contextFor(t)
		reader := readConn(t, c, p)
		ref := pmSchedule(t, c, p, pmKey("cas"), pmCommand(pmPast, 5))
		first := bc01Begin(t, c, p)
		defer first.Rollback(c)
		next, err := es.RescheduleTimerWithinTx(c, first, ref, pmCommand(pmFuture, 5))
		if err != nil || next.Generation != 2 {
			t.Fatal("first reschedule", err)
		}
		second := bc01Begin(t, c, p)
		defer second.Rollback(c)
		result := make(chan error, 1)
		go func() {
			_, err := es.RescheduleTimerWithinTx(c, second, ref, pmCommand(pmPast, 5))
			result <- err
		}()
		pmBlocked(t, c, reader, first.Conn().PgConn().PID())
		if first.Commit(c) != nil {
			t.Fatal("first commit")
		}
		if err := <-result; !errors.Is(err, es.ErrTimerConflict) || second.Rollback(c) != nil {
			t.Fatal("concurrent generation CAS", err)
		}
		if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE timer_id='cas'") != 2 {
			t.Fatal("duplicate generation")
		}
		pmNoClaim(t, c, p, pmWorker())
		foreign := next
		foreign.Key.OrganizationID = "foreign"
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if err := es.CancelTimerWithinTx(c, tx, foreign); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
			t.Fatal("foreign mutation", err)
		}
	})
	for _, commitWinner := range []bool{false, true} {
		t.Run(fmt.Sprintf("locked-fence-commit-%t", commitWinner), func(t *testing.T) {
			p := pgtest.Open(t)
			c := contextFor(t)
			pmAuthority(t, c, p)
			reader := readConn(t, c, p)
			s := storeFor(t)
			pmSchedule(t, c, p, pmKey("locked"), pmCommand(pmPast, 5))
			cl := pmClaim(t, c, p, pmWorker())
			tx := bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
				t.Fatal(err)
			}
			pmWrite(t, c, tx, s, cl, 0)
			pmExec(t, c, p, "UPDATE es_timers SET lease_until=clock_timestamp()+interval '700 milliseconds' WHERE timer_id='locked'")
			if err := cl.CompleteWithinTx(c, tx); err != nil {
				t.Fatal("final locked fence", err)
			}
			// The independent reader sees the original inflight version.
			// This test-only pause is deliberately NOT application practice.
			pmWaitExpiry(t, c, reader, "locked")
			pmNoClaim(t, c, p, pmWorker())
			if commitWinner {
				if tx.Commit(c) != nil {
					t.Fatal("commit after locked fence")
				}
				pmAssertWrites(t, c, reader, 1)
				pmNoClaim(t, c, p, pmWorker())
			} else {
				recovery := bc01Begin(t, c, p)
				defer recovery.Rollback(c)
				result := make(chan error, 1)
				go func() {
					outcome, err := pmRecover(c, recovery, cl, pmReceipt(cl, 0))
					if outcome != nil && err == nil {
						err = errors.New("unexpected committed receipt")
					}
					result <- err
				}()
				pmBlocked(t, c, reader, tx.Conn().PgConn().PID())
				if tx.Rollback(c) != nil {
					t.Fatal("definitive rollback")
				}
				if err := <-result; err != nil || recovery.Commit(c) != nil {
					t.Fatal("serialized absence after rollback", err)
				}
				pmAssertWrites(t, c, reader, 0)
				fresh := pmClaim(t, c, p, pmWorker())
				if fresh.CommandID() != cl.CommandID() || fresh.Attempt() != 2 {
					t.Fatal("fresh reclaim identity")
				}
				tx = bc01Begin(t, c, p)
				defer tx.Rollback(c)
				if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
					t.Fatal(err)
				}
				pmWrite(t, c, tx, s, fresh, 0)
				if err := fresh.CompleteWithinTx(c, tx); err != nil || tx.Commit(c) != nil {
					t.Fatal("fresh command commit", err)
				}
				pmAssertWrites(t, c, reader, 1)
			}
		})
	}
	t.Log("PM01A_GENERATION_CAS_AND_LOCKED_FENCE_COMMIT PASS")
}

func TestPM01ATypedCommandAcknowledgment(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	reader := readConn(t, c, p)
	s := storeFor(t)
	ref := pmSchedule(t, c, p, pmKey("typed"), pmCommand(pmPast, 5))
	cl := pmClaim(t, c, p, pmWorker())
	root := bc02Root(t, s)
	event, err := codec.Encode(label{Name: "timer"})
	if err != nil || root.Record(event) != nil {
		t.Fatal("record", err)
	}
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
		t.Fatal(err)
	}
	want := pmReceipt(cl, 0)
	meta := es.EventMetadata{CommitID: want.CommandID, CommandID: want.CommandID, ActorID: want.ActorID}
	stored, err := es.AppendAggregatePendingWithinTx(c, tx, s, root, meta)
	if err != nil || len(stored) != 1 || root.Version() != 0 || len(root.PendingEvents()) != 1 {
		t.Fatal("tentative typed append", err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES($1)", want.CommandID); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertReceiptWithinTx(c, tx, want); err != nil {
		t.Fatal(err)
	}
	// Prove a stale typed root cannot be acknowledged as committed.
	cancel := bc01Begin(t, c, p)
	defer cancel.Rollback(c)
	if err := es.CancelTimerWithinTx(c, cancel, ref); err != nil || cancel.Commit(c) != nil {
		t.Fatal("cancel winner", err)
	}
	if err := cl.CompleteWithinTx(c, tx); !errors.Is(err, es.ErrTimerLeaseLost) || tx.Rollback(c) != nil {
		t.Fatal("typed rollback", err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 0 || len(root.PendingEvents()) != 0 {
		t.Fatal("discard after lost lease")
	}
	pmAssertWrites(t, c, reader, 0)

	pmSchedule(t, c, p, pmKey("typed-committed"), pmCommand(pmPast, 5))
	fresh := pmClaim(t, c, p, pmWorker())
	root = bc02Root(t, s)
	if err := root.Record(event); err != nil {
		t.Fatal(err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
		t.Fatal(err)
	}
	want = pmReceipt(fresh, 0)
	meta = es.EventMetadata{CommitID: want.CommandID, CommandID: want.CommandID, ActorID: want.ActorID}
	stored, err = es.AppendAggregatePendingWithinTx(c, tx, s, root, meta)
	if err != nil || len(stored) != 1 {
		t.Fatal("typed append", err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES($1)", want.CommandID); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertReceiptWithinTx(c, tx, want); err != nil || fresh.CompleteWithinTx(c, tx) != nil {
		t.Fatal("typed completion", err)
	}
	if root.Version() != 0 || len(root.PendingEvents()) != 1 {
		t.Fatal("premature aggregate acknowledgment")
	}
	pmAssertWrites(t, c, reader, 0)
	if err := tx.Commit(c); err != nil {
		t.Fatal("physical commit", err)
	}
	if err := root.AcceptCommitted(stored); err != nil || root.Version() != 1 || len(root.PendingEvents()) != 0 {
		t.Fatal("acknowledge original envelopes only after commit", err)
	}
	pmAssertWrites(t, c, reader, 1)
	t.Log("PM01A_TYPED_COMMIT_ACK_AND_LOST_LEASE_DISCARD PASS")
}

func TestPM01AOperationReceiptAtomicity(t *testing.T) {
	for _, op := range []string{"cancel", "reschedule", "redrive"} {
		t.Run(op, func(t *testing.T) {
			p := pgtest.Open(t)
			c := contextFor(t)
			pmAuthority(t, c, p)
			reader := readConn(t, c, p)
			s := storeFor(t)
			ref := pmSchedule(t, c, p, pmKey("operation"), pmCommand(pmPast, 1))
			initial := "pending"
			if op == "redrive" {
				cl := pmClaim(t, c, p, pmWorker())
				if dead, err := cl.Fail(c); err != nil || !dead {
					t.Fatal("initial dead", err)
				}
				initial = "dead"
			}
			original := ref
			if op == "reschedule" {
				original.Generation++
			}
			payload, err := json.Marshal(original)
			if err != nil {
				t.Fatal(err)
			}
			receipt := func(id string) es.Receipt {
				return es.Receipt{Key: key, CommandID: id, ActorID: "operator", CanonicalDigest: "authorized-" + op, OriginalExpectedVersion: 0, Outcome: payload}
			}
			mutate := func(tx pgx.Tx) error {
				switch op {
				case "cancel":
					return es.CancelTimerWithinTx(c, tx, ref)
				case "redrive":
					return es.RequeueDeadTimerWithinTx(c, tx, ref)
				default:
					got, err := es.RescheduleTimerWithinTx(c, tx, ref, pmCommand(pmFuture, 2))
					if err == nil && got != original {
						return es.ErrTimerConflict
					}
					return err
				}
			}
			audit := func(tx pgx.Tx, id string) error {
				_, err := tx.Exec(c, "INSERT INTO pm_authority VALUES($1)", id)
				return err
			}
			checkInitial := func() {
				t.Helper()
				if count(t, c, reader, "SELECT count(*) FROM es_timers WHERE timer_id='operation' AND generation=1 AND status=$1", initial) != 1 || count(t, c, reader, "SELECT count(*) FROM es_timers") != 1 || count(t, c, reader, "SELECT count(*) FROM pm_authority") != 0 {
					t.Fatal("operation rollback/visibility")
				}
			}
			tx := bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if err := audit(tx, "rollback"); err != nil {
				t.Fatal(err)
			}
			if err := s.InsertReceiptWithinTx(c, tx, receipt("rollback")); err != nil || mutate(tx) != nil {
				t.Fatal("tentative operation", err)
			}
			checkInitial()
			if count(t, c, reader, "SELECT count(*) FROM es_receipts") != 0 || tx.Rollback(c) != nil {
				t.Fatal("uncommitted receipt visible")
			}
			checkInitial()
			if count(t, c, reader, "SELECT count(*) FROM es_receipts") != 0 {
				t.Fatal("rollback receipt leaked")
			}
			// Fault injection only: a strict receipt conflict after the
			// tentative mutation. Production callers resolve receipts first.
			tx = bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if err := s.InsertReceiptWithinTx(c, tx, receipt("collision")); err != nil || tx.Commit(c) != nil {
				t.Fatal("fixture receipt", err)
			}
			tx = bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if err := audit(tx, "collision"); err != nil || mutate(tx) != nil {
				t.Fatal("tentative mutation before injected conflict", err)
			}
			if err := s.InsertReceiptWithinTx(c, tx, receipt("collision")); !bc01SQLState(err, "23505") || tx.Rollback(c) != nil {
				t.Fatal("receipt conflict rollback", err)
			}
			checkInitial()
			if count(t, c, reader, "SELECT count(*) FROM es_receipts") != 1 {
				t.Fatal("original receipt changed")
			}
			tx = bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
				t.Fatal(err)
			}
			if err := audit(tx, "operation"); err != nil {
				t.Fatal(err)
			}
			if err := s.InsertReceiptWithinTx(c, tx, receipt("operation")); err != nil || mutate(tx) != nil || tx.Commit(c) != nil {
				t.Fatal("atomic operation commit", err)
			}
			if count(t, c, reader, "SELECT count(*) FROM pm_authority WHERE id='operation'") != 1 || count(t, c, reader, "SELECT count(*) FROM es_receipts WHERE command_id='operation' AND actor_id='operator' AND digest=$1 AND outcome=$2::jsonb", "authorized-"+op, string(payload)) != 1 {
				t.Fatal("committed operation audit/receipt")
			}
			if op != "cancel" {
				tx = bc01Begin(t, c, p)
				defer tx.Rollback(c)
				next, err := es.RescheduleTimerWithinTx(c, tx, original, pmCommand(pmFuture, 2))
				if err != nil || next.Generation != original.Generation+1 || tx.Commit(c) != nil {
					t.Fatal("later generation", err)
				}
				tx = bc01Begin(t, c, p)
				defer tx.Rollback(c)
				if err := es.RequeueDeadTimerWithinTx(c, tx, next); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
					t.Fatal("non-dead redrive", err)
				}
			}
			tx = bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if _, err := tx.Exec(c, "SELECT pg_advisory_xact_lock(9230101)"); err != nil {
				t.Fatal(err)
			}
			var actor, digest string
			var expected int64
			var saved []byte
			var got es.TimerRef
			if err := tx.QueryRow(c, "SELECT actor_id,digest,original_expected_version,outcome FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id='operation'", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&actor, &digest, &expected, &saved); err != nil || actor != "operator" || digest != "authorized-"+op || expected != 0 || json.Unmarshal(saved, &got) != nil || got != original || tx.Commit(c) != nil {
				t.Fatal("duplicate original operation result", err)
			}
			foreign := original
			foreign.Key.OrganizationID = "foreign"
			for _, target := range []es.TimerRef{original, foreign} {
				tx = bc01Begin(t, c, p)
				defer tx.Rollback(c)
				if err := es.RequeueDeadTimerWithinTx(c, tx, target); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
					t.Fatal("stale/foreign/terminal redrive", err)
				}
			}
			tx = bc01Begin(t, c, p)
			defer tx.Rollback(c)
			if _, err := es.RescheduleTimerWithinTx(c, tx, ref, pmCommand(pmPast, 1)); !errors.Is(err, es.ErrTimerConflict) || tx.Rollback(c) != nil {
				t.Fatal("terminal resurrection", err)
			}
		})
	}
	t.Log("PM01A_OPERATION_RECEIPT_AUDIT_ATOMICITY PASS")
}
