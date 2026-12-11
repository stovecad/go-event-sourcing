package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestESGO01v_ProjectorBudgetRejectsBytesAndResumesThroughSweep(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("projector-budget-bytes")
	payload, err := json.Marshal(map[string]string{"role": "reader", "padding": strings.Repeat("x", 2048)})
	if err != nil {
		t.Fatal(err)
	}
	event := Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: payload}
	commitFixture(t, pool, key, 0, "projector-budget-bytes-commit", event, event)
	p := fixtureProjector(key.AggregateType, false)
	apply := p.Apply
	calls := 0
	p.Apply = func(ctx context.Context, tx pgx.Tx, k AggregateKey, events []EventEnvelope) error {
		calls++
		return apply(ctx, tx, k, events)
	}
	budget := replayBudget(2, 1024, 4096)
	p.PageBudget = &budget
	if n, err := p.ProjectStreamPage(ctx, pool, key, 2); n != 0 || !errors.Is(err, ErrReplayBudgetExceeded) {
		t.Fatalf("oversize page accepted: n=%d err=%v", n, err)
	}
	budget = replayBudget(2, 4096, 3000)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	progress, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 2)
	if !errors.Is(err, ErrReplayBudgetExceeded) || progress.AppliedEvents != 0 ||
		progress.NextAfterAggregateID != "" || progress.EndOfPass || calls != 0 {
		t.Fatalf("failed sweep advanced: %+v calls=%d err=%v", progress, calls, err)
	}
	var rows int
	for _, table := range []string{"es_checkpoints", "es_test_member_view"} {
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("failed page persisted %s: %d err=%v", table, rows, err)
		}
	}
	budget = replayBudget(1, 4096, 4096)
	progress, err = p.SweepPendingPage(ctx, pool, scope, "", 2, 2)
	if err != nil || progress.AppliedEvents != 1 || calls != 1 {
		t.Fatalf("configured count ceiling ignored: %+v calls=%d err=%v", progress, calls, err)
	}
	// The next pass must resume the same stream from its durable checkpoint.
	progress, err = p.SweepPendingPage(ctx, pool, scope, "", 2, 2)
	if err != nil || progress.AppliedEvents != 1 || calls != 2 {
		t.Fatalf("resume failed: %+v calls=%d err=%v", progress, calls, err)
	}
	_, events, outbox, checkpoint := state(t, pool, key)
	if events != 2 || outbox != 2 || checkpoint != 2 {
		t.Fatalf("wrong durable state: events=%d outbox=%d checkpoint=%d", events, outbox, checkpoint)
	}
	if _, err := p.ProjectStream(ctx, pool, key); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("legacy full-stream API bypassed configured budget: %v", err)
	}
	if _, err := p.Tick(ctx, pool); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("legacy tick bypassed configured budget: %v", err)
	}
}

func TestESGO01v_ProjectorBudgetDeadlineRollsBackAndWriterContinues(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("projector-budget-time")
	commitFixture(t, pool, key, 0, "projector-budget-time-commit", invite("reader"))
	p := fixtureProjector(key.AggregateType, false)
	budget := replayBudget(2, 4096, 8192)
	// Leave time for setup SQL on a loaded race-enabled runner before Apply
	// waits for the actual page deadline.
	budget.PageTimeout = 2 * time.Second
	p.PageBudget = &budget
	apply := p.Apply
	entered := false
	p.Apply = func(ctx context.Context, tx pgx.Tx, k AggregateKey, events []EventEnvelope) error {
		if err := apply(ctx, tx, k, events); err != nil {
			return err
		}
		entered = true
		<-ctx.Done()
		// Even a callback that returns nil after cancellation must not commit.
		return nil
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 2); n != 0 || !errors.Is(err, context.DeadlineExceeded) || !entered {
		t.Fatalf("deadline did not abort staged view: n=%d entered=%v err=%v", n, entered, err)
	}
	var rows int
	for _, table := range []string{"es_checkpoints", "es_test_member_view"} {
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("timeout persisted %s: %d err=%v", table, rows, err)
		}
	}
	if err := appendWithDeadline(pool, key, 1, "projector-budget-next", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")}); err != nil {
		t.Fatalf("writer blocked after deadline: %v", err)
	}
	p.Apply = apply
	budget.PageTimeout = 5 * time.Second
	if n, err := p.ProjectStreamPage(ctx, pool, key, 2); n != 2 || err != nil {
		t.Fatalf("retry failed: n=%d err=%v", n, err)
	}
	_, events, outbox, checkpoint := state(t, pool, key)
	if events != 2 || outbox != 2 || checkpoint != 2 {
		t.Fatalf("retry changed source or missed checkpoint: %d/%d/%d", events, outbox, checkpoint)
	}
}
