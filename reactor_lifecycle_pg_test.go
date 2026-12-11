package eventsourcing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestESRefactorR16_ClaimCommitBeforeDispatchAndNoSpeculativeReport(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("r16-claim")
	event := commitFixture(t, pool, key, 0, "r16-claim-commit", invite("reader"))[0]
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=999 WHERE event_id=$1", event.EventID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	worker := fixtureReactor("r16-lifecycle", func(c context.Context, got EventEnvelope) error {
		calls++
		var status string
		var attempts int
		if err := pool.QueryRow(c, "SELECT status,attempts FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2",
			"r16-lifecycle", got.EventID).Scan(&status, &attempts); err != nil {
			t.Fatal(err)
		}
		if status != "inflight" || attempts != 1 || got.EventID != event.EventID {
			t.Fatalf("effect ran without committed claim: %s/%d/%d", status, attempts, got.EventID)
		}
		return nil
	})
	report, err := worker.TickOnce(ctx, pool)
	if !errors.Is(err, ErrUnsupportedSchema) || report.Claimed || report.EventID != 0 ||
		report.Seed.Inserted != 0 || report.Seed.Scanned != 0 || calls != 0 {
		t.Fatalf("failed claim exposed speculative progress: %+v calls=%d err=%v", report, calls, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_stored_events SET event_schema_version=1 WHERE event_id=$1", event.EventID); err != nil {
		t.Fatal(err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || !report.Claimed || !report.Delivered || report.Attempt != 1 ||
		report.Seed.Inserted != 1 || calls != 1 {
		t.Fatalf("committed claim retry failed: %+v calls=%d err=%v", report, calls, err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || report.Claimed || calls != 1 {
		t.Fatalf("idle tick repeated effect: %+v calls=%d err=%v", report, calls, err)
	}
}

func TestReactorRecoversClaimAfterSyntheticLostCommitAcknowledgment(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-claim-lost-ack")
	event := commitFixture(t, pool, key, 0, "reactor-claim-lost-ack", invite("reader"))[0]
	worker := fixtureReactor("reactor-claim-lost-ack", nil)
	worker.LeaseDuration = time.Hour
	worker.RetryBase = time.Hour
	worker.RetryMax = time.Hour
	wantKey, err := ReactorIdempotencyKey(key.OrganizationID, worker.Name, event.EventID)
	if err != nil {
		t.Fatal(err)
	}
	var attempts []int
	worker.HandleDelivery = func(_ context.Context, got EventEnvelope, delivery ReactorDelivery) error {
		if got.EventID != event.EventID || delivery.IdempotencyKey != wantKey {
			t.Fatalf("delivery identity changed after ambiguous claim: event=%d attempt=%d", got.EventID, delivery.Attempt)
		}
		attempts = append(attempts, delivery.Attempt)
		if delivery.Attempt == 2 {
			return errors.New("fixture provider failure")
		}
		return nil
	}
	lostAck := errors.New("synthetic lost claim commit acknowledgment")
	report, err := worker.tickOnce(ctx, pool, func(c context.Context, tx pgx.Tx) error {
		if err := tx.Commit(c); err != nil {
			return err
		}
		return lostAck
	})
	if !errors.Is(err, lostAck) || report != (ReactorTickReport{}) || len(attempts) != 0 {
		t.Fatalf("ambiguous claim exposed progress or ran a handler: report=%+v attempts=%v err=%v", report, attempts, err)
	}
	var status string
	var consumed int
	var live bool
	err = pool.QueryRow(ctx, `SELECT d.status,d.attempts,
 COALESCE(d.lease_until > clock_timestamp() AND d.lease_token <> '',false)
 FROM es_reactor_deliveries d WHERE d.reactor=$1 AND d.event_id=$2`, worker.Name, event.EventID).
		Scan(&status, &consumed, &live)
	if err != nil || status != "inflight" || consumed != 1 || !live {
		t.Fatalf("physical claim did not persist: status=%s attempts=%d live=%t err=%v", status, consumed, live, err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || report.Claimed || report.EventID != 0 || len(attempts) != 0 {
		t.Fatalf("worker dispatched the unexpired claim: report=%+v attempts=%v err=%v", report, attempts, err)
	}

	// Advance the two durable deadlines in the disposable fixture.
	tag, err := pool.Exec(ctx, `UPDATE es_reactor_deliveries SET lease_until=clock_timestamp()-interval '1 second'
 WHERE reactor=$1 AND event_id=$2 AND status='inflight' AND attempts=1`, worker.Name, event.EventID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("expire the committed claim: rows=%d err=%v", tag.RowsAffected(), err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || !report.Claimed || !report.RetryScheduled || report.Attempt != 2 ||
		len(attempts) != 1 || attempts[0] != 2 {
		t.Fatalf("worker did not recover the expired claim: report=%+v attempts=%v err=%v", report, attempts, err)
	}
	tag, err = pool.Exec(ctx, `UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second'
 WHERE reactor=$1 AND event_id=$2 AND status='pending' AND attempts=2`, worker.Name, event.EventID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("make the scheduled retry due: rows=%d err=%v", tag.RowsAffected(), err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || !report.Delivered || report.Attempt != 3 || len(attempts) != 2 || attempts[1] != 3 {
		t.Fatalf("recovered delivery did not acknowledge the retry: report=%+v attempts=%v err=%v", report, attempts, err)
	}
	report, err = worker.TickOnce(ctx, pool)
	if err != nil || report.Claimed || report.EventID != 0 || len(attempts) != 2 {
		t.Fatalf("acknowledged delivery dispatched again: report=%+v attempts=%v err=%v", report, attempts, err)
	}
	err = pool.QueryRow(ctx, `SELECT status,attempts,lease_token IS NOT NULL OR lease_until IS NOT NULL
 FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2`, worker.Name, event.EventID).
		Scan(&status, &consumed, &live)
	if err != nil || status != "delivered" || consumed != 3 || live {
		t.Fatalf("final delivery state is wrong: status=%s attempts=%d leased=%t err=%v", status, consumed, live, err)
	}
}
