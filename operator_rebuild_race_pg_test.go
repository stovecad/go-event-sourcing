package eventsourcing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A cutover must not publish a generation while RebuildShadow is still
// writing its read model. The scoped PG transaction lock protects the entire
// read-model + checkpoint write, not merely the initial operator preflight.
func TestESGO01e1_ShadowRebuildCutoverCannotInterleave(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("operator-cutover-race")
	commitFixture(t, pool, key, 0, "operator-cutover-commit", invite("reader"))
	scope := ProjectionScope{
		Projector: "membership-generation", OrganizationID: key.OrganizationID,
		AggregateType: key.AggregateType,
	}
	live := fixtureGenerationProjector(1)
	if n, err := live.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("live page: n=%d err=%v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 1); err != nil {
		t.Fatal(err)
	}

	shadow := fixtureGenerationProjector(2)
	apply := shadow.Apply
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	shadow.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		// RebuildShadow must have taken its shared generation lock before
		// invoking the domain reducer in this same transaction.
		close(entered)
		<-release
		return apply(ctx, tx, key, events)
	}
	type rebuildOutcome struct {
		result ProjectionRebuildResult
		err    error
	}
	rebuildDone := make(chan rebuildOutcome, 1)
	go func() {
		r, err := shadow.RebuildShadow(ctx, pool, scope, 1, 1, 4)
		rebuildDone <- rebuildOutcome{result: r, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("rebuild did not reach the guarded domain reducer")
	}

	// The target checkpoint is still behind, but cutover MUST block at the
	// shared/exclusive lock before it can inspect lag or publish a pointer.
	switchTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := switchTx.Exec(ctx, "SET LOCAL lock_timeout = '250ms'"); err != nil {
		_ = switchTx.Rollback(ctx)
		t.Fatal(err)
	}
	err = (ProjectionGenerationStore{}).ActivateWithinTx(ctx, switchTx, scope, 1, 2)
	_ = switchTx.Rollback(ctx)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("cutover bypassed in-flight rebuild-page lock: %v", err)
	}

	close(release)
	select {
	case outcome := <-rebuildDone:
		if outcome.err != nil || !outcome.result.Completed || outcome.result.AppliedEvents != 1 {
			t.Fatalf("guarded rebuild failed: %+v, err=%v", outcome.result, outcome.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("guarded rebuild did not release its transaction lock")
	}
	if err := fixtureActivate(t, pool, scope, 1, 2); err != nil {
		t.Fatalf("valid cutover after rebuild: %v", err)
	}
	if _, err := shadow.RebuildShadow(ctx, pool, scope, 1, 1, 2); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("rebuilding newly active generation was accepted: %v", err)
	}
	var version int64
	if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints "+
		"WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		shadow.Name, shadow.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&version); err != nil || version != 1 {
		t.Fatalf("unexpected shadow checkpoint: v=%d err=%v", version, err)
	}
	_, events, outbox, _ := state(t, pool, key)
	if events != 1 || outbox != 1 {
		t.Fatalf("rebuild/cutover wrote domain events or outbox: events=%d outbox=%d", events, outbox)
	}
}

func TestShadowReplayFencesEmptyCheckpointWrites(t *testing.T) {
	pool := poolForTest(t)
	shadow := fixtureGenerationProjector(2)
	key := fixtureKey("shadow-empty-lock")
	scope := replayFixtureScope(key)
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx)
	if err := projectionCutoverLockWithinTx(ctx, hold, scope, false); err != nil {
		t.Fatal(err)
	}
	replayCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type rebuildOutcome struct {
		result ProjectionRebuildResult
		err    error
	}
	done := make(chan rebuildOutcome, 1)
	go func() {
		result, err := shadow.RebuildShadow(replayCtx, pool, scope, 2, 1, 1)
		done <- rebuildOutcome{result: result, err: err}
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := hold.QueryRow(replayCtx, `SELECT EXISTS (
			SELECT 1 FROM pg_locks holder
			JOIN pg_locks waiter USING (locktype,database,classid,objid,objsubid)
			WHERE holder.pid=pg_backend_pid() AND holder.locktype='advisory'
			  AND holder.mode='ExclusiveLock' AND holder.granted
			  AND waiter.mode='ShareLock' AND NOT waiter.granted
		)`).Scan(&waiting)
		if err != nil {
			t.Fatalf("empty checkpoint did not wait for cutover: %v", err)
		}
		if waiting {
			break
		}
		select {
		case early := <-done:
			t.Fatalf("rebuild finished while cutover held the lock: %+v err=%v", early.result, early.err)
		case <-replayCtx.Done():
			t.Fatalf("empty checkpoint did not wait for cutover: %v", replayCtx.Err())
		case <-ticker.C:
		}
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-done:
		if outcome.err != nil || !outcome.result.Completed ||
			outcome.result.ScannedStreams != 1 || outcome.result.AppliedEvents != 0 {
			t.Fatalf("empty checkpoint did not complete after cutover lock released: %+v err=%v", outcome.result, outcome.err)
		}
	case <-replayCtx.Done():
		t.Fatal(replayCtx.Err())
	}
}
