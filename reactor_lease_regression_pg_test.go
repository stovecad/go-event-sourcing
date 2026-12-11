package eventsourcing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestReactorLeaseMutationsRejectExpiryDuringRowLockWait(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-lease-lock-expiry")
	events := commitFixture(t, pool, key, 0, "reactor-lease-lock-expiry", invite("reader"), invite("reader"))
	const name = "reactor-lease-lock-expiry"
	const token = "lease-under-test"
	operationCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := pool.Exec(operationCtx, `INSERT INTO es_reactor_deliveries
 (reactor,event_id,status,attempts,lease_token,lease_until)
 SELECT $1,event_id,'inflight',1,$4,statement_timestamp()+interval '3 seconds'
 FROM es_stored_events WHERE event_id IN ($2,$3)`, name, events[0].EventID, events[1].EventID, token); err != nil {
		t.Fatal(err)
	}
	lock, err := pool.Begin(operationCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	var locked int
	if err := lock.QueryRow(operationCtx, `SELECT count(*) FROM (
 SELECT event_id FROM es_reactor_deliveries WHERE reactor=$1 FOR UPDATE
) AS locked`, name).Scan(&locked); err != nil || locked != 2 {
		t.Fatalf("lock both deliveries: locked=%d err=%v", locked, err)
	}

	delivery := ReactorDelivery{pool: pool, organizationID: key.OrganizationID, reactor: name,
		eventID: events[0].EventID, token: token, duration: 30 * time.Second}
	renewed, finished := make(chan error, 1), make(chan error, 1)
	go func() { renewed <- delivery.Renew(operationCtx) }()
	go func() {
		finished <- finishReactorDelivery(operationCtx, pool, name, key.OrganizationID, events[1].EventID, token, true, false, 0)
	}()

	// Both statements must reach the contested row lock while the unmodified
	// lease deadlines are live. Only time passes before the locks are released.
	for {
		var blocked int
		var live bool
		if err := pool.QueryRow(operationCtx, `SELECT
 (SELECT count(*) FROM pg_stat_activity WHERE $1::integer=ANY(pg_blocking_pids(pid))),
 (SELECT bool_and(lease_until>clock_timestamp()) FROM es_reactor_deliveries WHERE reactor=$2)`,
			int32(lock.Conn().PgConn().PID()), name).Scan(&blocked, &live); err != nil {
			t.Fatal(err)
		}
		if !live {
			t.Fatal("test leases expired before observing both row-lock waits")
		}
		if blocked == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := lock.Exec(operationCtx, `SELECT pg_sleep(GREATEST(0,
 EXTRACT(EPOCH FROM (max(lease_until)-clock_timestamp()))+0.01)::double precision)
 FROM es_reactor_deliveries WHERE reactor=$1`, name); err != nil {
		t.Fatal(err)
	}
	if err := lock.Rollback(operationCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-renewed; !errors.Is(err, ErrReactorLeaseLost) {
		t.Errorf("renew accepted expired lease: %v", err)
	}
	if err := <-finished; !errors.Is(err, ErrReactorLeaseLost) {
		t.Errorf("finish accepted expired lease: %v", err)
	}
	var unchanged int
	if err := pool.QueryRow(operationCtx, `SELECT count(*) FROM es_reactor_deliveries
 WHERE reactor=$1 AND status='inflight' AND attempts=1 AND lease_token=$2
 AND lease_until<=clock_timestamp()`, name, token).Scan(&unchanged); err != nil || unchanged != 2 {
		t.Fatalf("expired deliveries changed: unchanged=%d err=%v", unchanged, err)
	}
}

func TestReactorDoesNotDispatchExpiredCommittedClaim(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-pre-dispatch-expiry")
	event := commitFixture(t, pool, key, 0, "reactor-pre-dispatch-expiry", invite("reader"))[0]
	calls := 0
	worker := fixtureReactor("reactor-pre-dispatch-expiry", func(context.Context, EventEnvelope) error {
		calls++
		return nil
	})
	report, err := worker.tickOnce(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		// Stage the durable state seen when a process pauses after claim COMMIT
		// and resumes after expiry, without relying on a short real-time lease.
		tag, err := pool.Exec(ctx, `UPDATE es_reactor_deliveries
 SET lease_until=clock_timestamp()-interval '1 second'
 WHERE reactor=$1 AND event_id=$2 AND status='inflight'`, worker.Name, event.EventID)
		if err == nil && tag.RowsAffected() != 1 {
			t.Fatal("claim was not present after COMMIT")
		}
		return err
	})
	if !errors.Is(err, ErrReactorLeaseLost) || !report.Claimed || report.EventID != event.EventID ||
		report.Attempt != 1 || report.Delivered || report.RetryScheduled || report.DeadLettered || calls != 0 {
		t.Fatalf("expired claim dispatched or lost committed progress: report=%+v calls=%d err=%v", report, calls, err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || !report.Delivered || report.Attempt != 2 || calls != 1 {
		t.Fatalf("next worker did not recover the expired claim: report=%+v calls=%d err=%v", report, calls, err)
	}
}

func TestReactorLowerMaxAttemptsDeadLettersRetriesButPreservesQuarantine(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-lower-max-attempts")
	events := commitFixture(t, pool, key, 0, "reactor-lower-max-attempts", invite("reader"), invite("reader"), invite("reader"))
	var handled []int64
	worker := fixtureReactor("reactor-lower-max-attempts", func(_ context.Context, event EventEnvelope) error {
		handled = append(handled, event.EventID)
		return nil
	})
	if _, err := pool.Exec(ctx, `INSERT INTO es_reactor_deliveries
 (reactor,event_id,status,attempts,next_attempt_at,last_error_code) VALUES
 ($1,$2,'pending',2,clock_timestamp()-interval '1 minute','handler_failure'),
 ($1,$3,'pending',2,'infinity'::timestamptz,$4)`, worker.Name, events[0].EventID, events[1].EventID, ReactorSchemaCodeUnsupported); err != nil {
		t.Fatal(err)
	}
	worker.MaxAttempts = 2
	commitFailure := errors.New("fixture rollback at claim commit")
	report, err := worker.tickOnce(ctx, pool, func(c context.Context, tx pgx.Tx) error {
		if err := tx.Rollback(c); err != nil {
			return err
		}
		return commitFailure
	})
	if !errors.Is(err, commitFailure) || report != (ReactorTickReport{}) || len(handled) != 0 {
		t.Fatalf("rolled-back exhaustion exposed progress: report=%+v handled=%v err=%v", report, handled, err)
	}
	// A drain continues when the tick processes a due delivery, including a
	// committed transition that takes no lease and runs no handler.
	var reports []ReactorTickReport
	for range 3 {
		report, err := worker.TickOnce(ctx, pool)
		if err != nil {
			t.Fatal(err)
		}
		if !report.Claimed && !report.DeadLettered && !report.SchemaQuarantined {
			if report.EventID != 0 || report.Attempt != 0 {
				t.Fatalf("no-due tick reported delivery progress: %+v", report)
			}
			break
		}
		reports = append(reports, report)
	}
	if len(reports) != 2 {
		t.Fatalf("drain should dead-letter one retry and dispatch one delivery: reports=%+v handled=%v", reports, handled)
	}
	retired, delivered := reports[0], reports[1]
	if retired.Claimed || !retired.DeadLettered || retired.EventID != events[0].EventID ||
		retired.Attempt != 2 || retired.Delivered || retired.RetryScheduled || retired.SchemaQuarantined ||
		retired.Seed.Inserted != 1 {
		t.Fatalf("incorrect committed exhaustion report: %+v", retired)
	}
	if !delivered.Claimed || !delivered.Delivered || delivered.DeadLettered || delivered.EventID != events[2].EventID ||
		delivered.Attempt != 1 || len(handled) != 1 || handled[0] != events[2].EventID {
		t.Fatalf("drain did not dispatch the next due delivery: report=%+v handled=%v", delivered, handled)
	}
	for _, want := range []struct {
		eventID   int64
		status    string
		errorCode string
		parked    bool
		attempts  int
	}{
		{events[0].EventID, "dead", "attempts_exhausted", false, 2},
		{events[1].EventID, "pending", ReactorSchemaCodeUnsupported, true, 2},
		{events[2].EventID, "delivered", "", false, 1},
	} {
		var status, errorCode string
		var attempts int
		var parked, noLease bool
		if err := pool.QueryRow(ctx, `SELECT status,attempts,last_error_code,next_attempt_at='infinity'::timestamptz,
 lease_token IS NULL AND lease_until IS NULL
 FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2`, worker.Name, want.eventID).
			Scan(&status, &attempts, &errorCode, &parked, &noLease); err != nil {
			t.Fatal(err)
		}
		if status != want.status || attempts != want.attempts || errorCode != want.errorCode || parked != want.parked || !noLease {
			t.Fatalf("delivery state changed incorrectly: id=%d status=%s attempts=%d code=%s parked=%v noLease=%v", want.eventID, status, attempts, errorCode, parked, noLease)
		}
	}
}
