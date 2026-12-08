package eventsourcing

import (
	"context"
	"errors"
	"testing"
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
