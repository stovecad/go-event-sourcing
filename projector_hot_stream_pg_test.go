package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repeated, deterministic overlap on one hot stream. Every append must
// physically commit while a real projector transaction has staged its
// view and still holds its checkpoint lock. No sleeps establish overlap.
func TestESGO152_HotStreamWriterProgressAcrossPages(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("projector-hot-stream")
	commitFixture(t, pool, key, 0, "hot-projector-start", invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	p := fixtureProjector(key.AggregateType, false)
	budget := replayBudget(1, 4096, 4096)
	p.PageBudget = &budget
	const rounds = 32
	var writerTimes []time.Duration
	for i := 0; i < rounds; i++ {
		version := int64(i + 1)
		writerTimes = append(writerTimes, hotProjectorRound(t, pool, p, key, version))
		assertProjector152State(t, pool, key, version+2, version)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("first final page: %d %v", n, err)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("second final page: %d %v", n, err)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 0 {
		t.Fatalf("caught-up page: %d %v", n, err)
	}
	assertProjector152State(t, pool, key, rounds+2, rounds+2)
	var status, role string
	if err := pool.QueryRow(ctx, "SELECT status,role FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&status, &role); err != nil || status != "active" || role != fmt.Sprintf("role-%d", rounds) {
		t.Fatalf("wrong final model: %s/%s %v", status, role, err)
	}
	sort.Slice(writerTimes, func(i, j int) bool { return writerTimes[i] < writerTimes[j] })
	t.Logf("PROJECTOR152_HOT writers=%d pages=%d p50=%s p95=%s max=%s writer_deadline=3s checkpoint=%d", rounds, rounds+2, writerTimes[(rounds-1)/2], writerTimes[(rounds*95+99)/100-1], writerTimes[rounds-1], rounds+2)
}

func hotProjectorRound(t *testing.T, pool *pgxpool.Pool, p Projector, key AggregateKey, version int64) time.Duration {
	t.Helper()
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	apply := p.Apply
	p.Apply = func(c context.Context, tx pgx.Tx, k AggregateKey, events []EventEnvelope) error {
		if len(events) != 1 || events[0].StreamVersion != version {
			return fmt.Errorf("wrong hot page: wanted version %d", version)
		}
		if err := apply(c, tx, k, events); err != nil {
			return err
		}
		close(entered)
		select {
		case <-release:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}
	go func() {
		n, err := p.ProjectStreamPage(c, pool, key, 1)
		done <- result{n, err}
	}()
	// Always join the goroutine on a failure before fixture cleanup.
	joined := false
	defer func() {
		if !joined {
			cancel()
			<-done
		}
	}()
	select {
	case <-entered:
	case got := <-done:
		joined = true
		t.Fatalf("projector returned before overlap: %+v", got)
	case <-c.Done():
		t.Fatal("projector failed to enter staged Apply")
	}
	start := time.Now()
	err := appendWithDeadline(pool, key, version+1, fmt.Sprintf("hot-projector-%d", version),
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(fmt.Sprintf(`{"role":"role-%d"}`, version))})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("same-stream append blocked during page %d: %v", version, err)
	}
	// The callback is still held. Read the externally visible checkpoint
	// and view BEFORE releasing it: no uncommitted projection is visible.
	var cp, view int64
	if err := pool.QueryRow(c, "SELECT COALESCE((SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5),0),COALESCE((SELECT last_version FROM es_test_member_view WHERE org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5),0)", p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&cp, &view); err != nil || cp != version-1 || view != version-1 {
		t.Fatalf("partial publication: checkpoint=%d view=%d err=%v", cp, view, err)
	}
	close(release)
	got := <-done
	joined = true
	if got.n != 1 || got.err != nil {
		t.Fatalf("hot page %d: %+v", version, got)
	}
	return elapsed
}

// Checkpoint contention is allowed between projectors, but must be bounded
// by trusted caller policy; authoritative append must remain independent.
func TestESGO152_CheckpointWaitDeadlineAndServerTimeout(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("projector-checkpoint-wait")
	commitFixture(t, pool, key, 0, "checkpoint-wait-invite", invite("reader"))
	p := fixtureProjector(key.AggregateType, false)
	budget := replayBudget(1, 4096, 4096)
	p.PageBudget = &budget
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("initial page: %d %v", n, err)
	}
	commitFixture(t, pool, key, 1, "checkpoint-wait-activate", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, lock)
	var cp int64
	if err := lock.QueryRow(ctx, "SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5 FOR UPDATE", p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&cp); err != nil || cp != 1 {
		t.Fatalf("hold checkpoint: %d %v", cp, err)
	}
	calls := 0
	apply := p.Apply
	p.Apply = func(c context.Context, tx pgx.Tx, k AggregateKey, ev []EventEnvelope) error {
		calls++
		return apply(c, tx, k, ev)
	}
	short := budget
	short.PageTimeout = 400 * time.Millisecond
	p.PageBudget = &short
	start := time.Now()
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); n != 0 || !errors.Is(err, context.DeadlineExceeded) || calls != 0 {
		t.Fatalf("checkpoint deadline: n=%d calls=%d err=%v", n, calls, err)
	}
	t.Logf("PROJECTOR152_WAIT kind=caller_deadline elapsed=%s apply_calls=%d", time.Since(start), calls)
	p.PageBudget = &budget
	// Dedicated fixture pool simulates explicit PLT/OPS session settings.
	// A SQLSTATE 55P03 proves PostgreSQL actually hit lock_timeout.
	server := projector152Pool(t, pool, "250ms", "3s")
	start = time.Now()
	n, err := p.ProjectStreamPage(ctx, server, key, 1)
	var pgErr *pgconn.PgError
	if n != 0 || !errors.As(err, &pgErr) || pgErr.Code != "55P03" || calls != 0 {
		t.Fatalf("checkpoint lock_timeout: n=%d calls=%d err=%v", n, calls, err)
	}
	t.Logf("PROJECTOR152_WAIT kind=server_lock_timeout elapsed=%s sqlstate=%s", time.Since(start), pgErr.Code)
	if err := appendWithDeadline(pool, key, 2, "checkpoint-wait-role", Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)}); err != nil {
		t.Fatalf("checkpoint lock blocked source append: %v", err)
	}
	assertProjector152State(t, pool, key, 3, 1)
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Reuse the same one-connection timeout pool after rollback.
	for i := 0; i < 2; i++ {
		if n, err := p.ProjectStreamPage(ctx, server, key, 1); n != 1 || err != nil {
			t.Fatalf("resume after lock timeout: %d %v", n, err)
		}
	}
	if calls != 2 {
		t.Fatalf("unexpected apply count after retry: %d", calls)
	}
	assertProjector152State(t, pool, key, 3, 3)
}

func TestESGO152_StatementTimeoutAfterStagedViewRollsBack(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("projector-statement-timeout")
	commitFixture(t, pool, key, 0, "statement-timeout-invite", invite("reader"))
	server := projector152Pool(t, pool, "500ms", "500ms")
	p := fixtureProjector(key.AggregateType, false)
	budget := replayBudget(1, 4096, 4096)
	p.PageBudget = &budget
	apply := p.Apply
	staged := false
	p.Apply = func(c context.Context, tx pgx.Tx, k AggregateKey, ev []EventEnvelope) error {
		if err := apply(c, tx, k, ev); err != nil {
			return err
		}
		staged = true
		_, err := tx.Exec(c, "SELECT pg_sleep(10)")
		return err
	}
	start := time.Now()
	n, err := p.ProjectStreamPage(ctx, server, key, 1)
	var pgErr *pgconn.PgError
	if n != 0 || !staged || !errors.As(err, &pgErr) || pgErr.Code != "57014" {
		t.Fatalf("statement_timeout: n=%d staged=%v err=%v", n, staged, err)
	}
	t.Logf("PROJECTOR152_WAIT kind=server_statement_timeout elapsed=%s sqlstate=%s", time.Since(start), pgErr.Code)
	for _, table := range []string{"es_checkpoints", "es_test_member_view"} {
		if got := mixedLoadCount(t, pool, "SELECT count(*) FROM "+table); got != 0 {
			t.Fatalf("timeout persisted %s: %d", table, got)
		}
	}
	if err := appendWithDeadline(pool, key, 1, "statement-timeout-activate", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	p.Apply = apply
	for i := 0; i < 2; i++ {
		if n, err := p.ProjectStreamPage(ctx, server, key, 1); n != 1 || err != nil {
			t.Fatalf("reuse timeout connection: %d %v", n, err)
		}
	}
	assertProjector152State(t, pool, key, 2, 2)
}

func projector152Pool(t *testing.T, pool *pgxpool.Pool, lockTimeout, statementTimeout string) *pgxpool.Pool {
	t.Helper()
	cfg := pool.Config()
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = lockTimeout
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = statementTimeout
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if err := guardDisposable(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func assertProjector152State(t *testing.T, pool *pgxpool.Pool, key AggregateKey, head, checkpoint int64) {
	t.Helper()
	gotHead, events, outbox, cp := state(t, pool, key)
	if gotHead != head || events != head || outbox != head || cp != checkpoint {
		t.Fatalf("durable state: head=%d events=%d outbox=%d checkpoint=%d wanted %d/%d", gotHead, events, outbox, cp, head, checkpoint)
	}
	var view int64
	if err := pool.QueryRow(ctx, "SELECT last_version FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&view); err != nil || view != checkpoint {
		t.Fatalf("view/checkpoint divergence: %d/%d %v", view, checkpoint, err)
	}
}
