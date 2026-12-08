package eventsourcing

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESGO01e2_RequeueDeadAndDeliverOnNextTickOnly(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("redrive-success")
	commitFixture(t, pool, key, 0, "redrive-success-commit", invite("reader"))
	calls := 0
	shouldFail := true
	worker := fixtureReactor("redrive-once", func(_ context.Context, e EventEnvelope) error {
		if e.Key != key {
			t.Fatalf("wrong event delivered: %+v", e.Key)
		}
		calls++
		if shouldFail {
			return errors.New("provider payload should not become persisted error")
		}
		return nil
	})
	worker.MaxAttempts = 1
	dead, err := worker.TickOnce(ctx, pool)
	if err != nil || !dead.DeadLettered || calls != 1 {
		t.Fatalf("initial DLQ: %+v err=%v calls=%d", dead, err, calls)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := RequeueDeadLetterWithinTx(ctx, tx, key.OrganizationID, worker.Name, dead.EventID); err != nil {
		t.Fatal(err)
	}
	// No uncommitted redrive visibility and no immediate external callback.
	var status, lastError string
	if err := pool.QueryRow(ctx, "SELECT status,last_error_code FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, dead.EventID).Scan(&status, &lastError); err != nil {
		t.Fatal(err)
	}
	if status != "dead" || lastError != "handler_failure" || calls != 1 {
		t.Fatalf("uncommitted redrive became visible: status=%s errcode=%s calls=%d", status, lastError, calls)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT status,attempts,last_error_code FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, dead.EventID).Scan(&status, &attempts, &lastError); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 0 || lastError != "handler_failure" || calls != 1 {
		t.Fatalf("redrive should only enqueue: status=%s attempts=%d code=%s calls=%d", status, attempts, lastError, calls)
	}
	shouldFail = false
	delivered, err := worker.TickOnce(ctx, pool)
	if err != nil || !delivered.Delivered || delivered.Attempt != 1 || delivered.EventID != dead.EventID || calls != 2 {
		t.Fatalf("manual redrive not delivered: %+v err=%v calls=%d", delivered, err, calls)
	}
	if next, err := worker.TickOnce(ctx, pool); err != nil || next.Claimed || calls != 2 {
		t.Fatalf("duplicate callback after redrive: %+v err=%v calls=%d", next, err, calls)
	}
	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback(ctx)
	if err := RequeueDeadLetterWithinTx(ctx, tx2, key.OrganizationID, worker.Name, dead.EventID); !errors.Is(err, ErrReactorNotDead) {
		t.Fatalf("delivered event requeued again: %v", err)
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 1 || outbox != 1 {
		t.Fatalf("redrive changed source history/outbox: %d/%d", events, outbox)
	}
}

func TestESGO01e2_RequeueRejectsForeignTenantSubscriberAndNonDead(t *testing.T) {
	pool := poolForTest(t)
	keyA := fixtureKey("redrive-scope-a")
	keyB := AggregateKey{OrganizationID: "org_B", AggregateType: keyA.AggregateType, AggregateID: "redrive-scope-b"}
	commitFixture(t, pool, keyA, 0, "redrive-scope-a-commit", invite("reader"))
	commitFixture(t, pool, keyB, 0, "redrive-scope-b-commit", invite("teacher"))
	workerA := fixtureReactor("redrive-shared-name", func(_ context.Context, _ EventEnvelope) error {
		return errors.New("poison")
	})
	workerA.MaxAttempts = 1
	workerB := fixtureReactor(workerA.Name, func(_ context.Context, _ EventEnvelope) error { return nil })
	workerB.OrganizationID = keyB.OrganizationID
	failed, err := workerA.TickOnce(ctx, pool)
	if err != nil || !failed.DeadLettered {
		t.Fatalf("A must be dead: %+v err=%v", failed, err)
	}
	succeeded, err := workerB.TickOnce(ctx, pool)
	if err != nil || !succeeded.Delivered {
		t.Fatalf("B must be delivered: %+v err=%v", succeeded, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, tc := range []struct {
		org, reactor string
		id           int64
	}{
		{keyB.OrganizationID, workerA.Name, failed.EventID},      // foreign dead
		{keyA.OrganizationID, workerA.Name, succeeded.EventID},   // foreign delivered
		{keyB.OrganizationID, workerB.Name, succeeded.EventID},   // local delivered
		{keyA.OrganizationID, "another-reactor", failed.EventID}, // unregistered subscriber
		{keyA.OrganizationID, workerA.Name, 9223372036854775807}, // unknown
	} {
		if err := RequeueDeadLetterWithinTx(ctx, tx, tc.org, tc.reactor, tc.id); !errors.Is(err, ErrReactorNotDead) {
			t.Fatalf("foreign/nondead requeue accepted: %+v err=%v", tc, err)
		}
	}
	for _, tc := range []struct {
		org, reactor string
		id           int64
	}{
		{"", workerA.Name, failed.EventID},
		{keyA.OrganizationID, "", failed.EventID},
		{keyA.OrganizationID, workerA.Name, 0},
	} {
		if err := RequeueDeadLetterWithinTx(ctx, tx, tc.org, tc.reactor, tc.id); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid input accepted: %+v err=%v", tc, err)
		}
	}
	if err := RequeueDeadLetterWithinTx(ctx, nil, keyA.OrganizationID, workerA.Name, failed.EventID); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil tx accepted: %v", err)
	}
	var state string
	if err := pool.QueryRow(ctx, "SELECT status FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", workerA.Name, failed.EventID).Scan(&state); err != nil || state != "dead" {
		t.Fatalf("foreign attempts changed A: state=%s err=%v", state, err)
	}
}

func TestESGO01e2_RollbackAndConcurrentRequeuesOnlyOneWins(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("redrive-race")
	commitFixture(t, pool, key, 0, "redrive-race-commit", invite("reader"))
	calls := 0
	worker := fixtureReactor("redrive-race-worker", func(_ context.Context, _ EventEnvelope) error {
		calls++
		return errors.New("provider unavailable")
	})
	worker.MaxAttempts = 1
	dead, err := worker.TickOnce(ctx, pool)
	if err != nil || !dead.DeadLettered {
		t.Fatalf("setup DLQ: %+v err=%v", dead, err)
	}
	rollbackTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := RequeueDeadLetterWithinTx(ctx, rollbackTx, key.OrganizationID, worker.Name, dead.EventID); err != nil {
		t.Fatal(err)
	}
	if err := rollbackTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := pool.QueryRow(ctx, "SELECT status FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, dead.EventID).Scan(&state); err != nil || state != "dead" {
		t.Fatalf("rolled-back redrive survived: state=%s err=%v", state, err)
	}

	// Both operations compete for the same single dead row. One CAS commits;
	// the other must reject without resetting the successful row again.
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				results <- err
				return
			}
			defer tx.Rollback(ctx)
			if err := RequeueDeadLetterWithinTx(ctx, tx, key.OrganizationID, worker.Name, dead.EventID); err != nil {
				results <- err
				return
			}
			results <- tx.Commit(ctx)
		}()
	}
	wg.Wait()
	close(results)
	success, rejected := 0, 0
	for err := range results {
		if err == nil {
			success++
		} else if errors.Is(err, ErrReactorNotDead) {
			rejected++
		} else {
			t.Fatalf("unexpected concurrent requeue error: %v", err)
		}
	}
	if success != 1 || rejected != 1 {
		t.Fatalf("expected one redrive and one rejection: success=%d rejected=%d", success, rejected)
	}
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT status,attempts FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, dead.EventID).Scan(&state, &attempts); err != nil ||
		state != "pending" || attempts != 0 || calls != 1 {
		t.Fatalf("concurrent requeue must not run handler: state=%s attempts=%d calls=%d err=%v", state, attempts, calls, err)
	}
}
