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
	events := commitFixture(t, pool, key, 0, "reactor-lower-max-attempts", invite("reader"), invite("reader"))
	calls := 0
	worker := fixtureReactor("reactor-lower-max-attempts", func(context.Context, EventEnvelope) error {
		calls++
		return nil
	})
	if _, err := pool.Exec(ctx, `INSERT INTO es_reactor_deliveries
 (reactor,event_id,status,attempts,next_attempt_at,last_error_code) VALUES
 ($1,$2,'pending',2,clock_timestamp()-interval '1 minute','handler_failure'),
 ($1,$3,'pending',2,'infinity'::timestamptz,$4)`, worker.Name, events[0].EventID, events[1].EventID, ReactorSchemaCodeUnsupported); err != nil {
		t.Fatal(err)
	}
	worker.MaxAttempts = 2
	report, err := worker.TickOnce(ctx, pool)
	if err != nil || report.Claimed || calls != 0 {
		t.Fatalf("worker dispatched an exhausted retry: report=%+v calls=%d err=%v", report, calls, err)
	}
	for _, want := range []struct {
		eventID   int64
		status    string
		errorCode string
		parked    bool
	}{
		{events[0].EventID, "dead", "attempts_exhausted", false},
		{events[1].EventID, "pending", ReactorSchemaCodeUnsupported, true},
	} {
		var status, errorCode string
		var attempts int
		var parked bool
		if err := pool.QueryRow(ctx, `SELECT status,attempts,last_error_code,next_attempt_at='infinity'::timestamptz
 FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2`, worker.Name, want.eventID).
			Scan(&status, &attempts, &errorCode, &parked); err != nil {
			t.Fatal(err)
		}
		if status != want.status || attempts != 2 || errorCode != want.errorCode || parked != want.parked {
			t.Fatalf("delivery state changed incorrectly: id=%d status=%s attempts=%d code=%s parked=%v", want.eventID, status, attempts, errorCode, parked)
		}
	}
}
