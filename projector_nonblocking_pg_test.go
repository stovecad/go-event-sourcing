package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// appendWithDeadline uses a distinct PG connection while a reader holds a
// transaction. No test goroutine invokes testing.T.Fatal.
func appendWithDeadline(pool *pgxpool.Pool, key AggregateKey, expected int64, commit string, events ...Event) error {
	c, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	tx, err := pool.Begin(c)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	_, err = fixtureStore().AppendWithinTx(c, tx, key, ExpectedVersion(expected),
		EventMetadata{CommitID: commit, CommandID: "cmd-" + commit, ActorID: "admin_A"}, events)
	if err != nil {
		return err
	}
	return tx.Commit(c)
}

func TestESGO01k_ReadOnlyMVCCSnapshotDoesNotLockAuthoritativeAppend(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("nonblock-reader-snapshot")
	commitFixture(t, pool, key, 0, "nonblock-invite", invite("reader"))
	store := fixtureStore()

	for i := int64(1); i <= 4; i++ {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		before, err := store.LoadStreamPageWithinTx(ctx, tx, key, 0, 10)
		if err != nil || int64(len(before)) != i {
			_ = tx.Rollback(ctx)
			t.Fatalf("read-only reader pass %d failed: count=%d err=%v", i, len(before), err)
		}

		// Leave the read-only reader transaction open while the authoritative
		// writer updates the SAME stream head. FOR SHARE would either fail
		// immediately in READ ONLY or delay the writer until this tx ends.
		writerDone := make(chan error, 1)
		go func(version int64) {
			writerDone <- appendWithDeadline(pool, key, version,
				"nonblock-role-"+string(rune('0'+version)),
				Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"builder"}`)})
		}(i)
		select {
		case err := <-writerDone:
			if err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("open read snapshot blocked writer at %d: %v", i, err)
			}
		case <-time.After(3500 * time.Millisecond):
			_ = tx.Rollback(ctx)
			t.Fatal("reader held writer-blocking lock beyond append deadline")
		}
		// The REPEATABLE READ snapshot is unchanged, even after another
		// transaction commits version i+1. A fresh read must see it.
		again, err := store.LoadStreamPageWithinTx(ctx, tx, key, i, 10)
		if err != nil || len(again) != 0 {
			_ = tx.Rollback(ctx)
			t.Fatalf("old snapshot falsely saw later commit: page=%+v err=%v", again, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	readTx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer readTx.Rollback(ctx)
	all, err := store.LoadStreamPageWithinTx(ctx, readTx, key, 0, 10)
	if err != nil || len(all) != 5 {
		t.Fatalf("new reader lost an append: len=%d err=%v", len(all), err)
	}
	for i, ev := range all {
		if ev.StreamVersion != int64(i+1) {
			t.Fatalf("missing/duplicate stream version at %d: got=%d", i, ev.StreamVersion)
		}
	}
}

func TestESGO01k_WriterCommitsDuringBlockedReducerAndCancelRollsBack(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("nonblock-apply-cancel")
	commitFixture(t, pool, key, 0, "nonblock-apply-invite", invite("reader"))
	p := fixtureProjector("OrganizationMembership", false)
	entered := make(chan struct{})
	reducerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Write the domain read model in the uncommitted projector tx and then
	// simulate a reducer stalled until its cancellation. A writer must still
	// be able to COMMIT a new event without waiting on the projection.
	p.Apply = func(c context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		if err := projectMembership(c, tx, key, events); err != nil {
			return err
		}
		close(entered)
		<-c.Done()
		return c.Err()
	}
	type outcome struct {
		n   int
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		n, err := p.ProjectStreamPage(reducerCtx, pool, key, 1)
		done <- outcome{n, err}
	}()
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		cancel()
		t.Fatal("projector did not enter in-flight Apply")
	}
	if err := appendWithDeadline(pool, key, 1, "nonblock-apply-activate",
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}); err != nil {
		cancel()
		t.Fatalf("hot writer was blocked by projector Apply: %v", err)
	}
	cancel()
	select {
	case got := <-done:
		if got.n != 0 || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled reducer acknowledged a partial page: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled projector did not return")
	}
	var views, checkpointRows int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_member_view").Scan(&views); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints").Scan(&checkpointRows); err != nil {
		t.Fatal(err)
	}
	if views != 0 || checkpointRows != 0 {
		t.Fatalf("timed-out page left partial view/checkpoint: views=%d checkpoints=%d", views, checkpointRows)
	}
	clean := fixtureProjector("OrganizationMembership", false)
	if n, err := clean.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
		t.Fatalf("retry failed to load both committed versions: count=%d err=%v", n, err)
	}
	var status string
	if err := pool.QueryRow(ctx, "SELECT status FROM es_test_member_view WHERE aggregate_id=$1",
		key.AggregateID).Scan(&status); err != nil || status != "active" {
		t.Fatalf("retry read model state invalid: status=%q err=%v", status, err)
	}
	_, events, outbox, cp := state(t, pool, key)
	if cp != 2 || events != 2 || outbox != 2 {
		t.Fatalf("recovery lost event or doubled source/outbox: cp=%d events=%d outbox=%d", cp, events, outbox)
	}
}

func TestESGO01k_MissingHistoryAndReadOnlyEmptyHeadFailClosed(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("nonblock-corrupt")
	commitFixture(t, pool, key, 0, "nonblock-corrupt-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)})
	// Disposable fixture only: remove middle event but preserve authoritative
	// stream head=3. A bounded reader must reject the missing middle version.
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox WHERE event_id IN "+
		"(SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	page, err := fixtureStore().LoadStreamPageWithinTx(ctx, tx, key, 0, 3)
	if !errors.Is(err, ErrEventGap) || len(page) > 0 {
		t.Fatalf("missing middle event leaked a partial page: page=%+v err=%v", page, err)
	}
	if _, err := fixtureStore().LoadStreamPageWithinTx(ctx, tx, key, 4, 3); !errors.Is(err, ErrEventGap) {
		t.Fatalf("future version past head accepted: %v", err)
	}
	empty := fixtureKey("nonblock-empty-head")
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		empty.OrganizationID, empty.AggregateType, empty.AggregateID); err != nil {
		t.Fatal(err)
	}
	noEvents, err := fixtureStore().LoadStreamPageWithinTx(ctx, tx, empty, 0, 3)
	if err != nil || len(noEvents) != 0 {
		t.Fatalf("empty stream head not recognized: page=%+v err=%v", noEvents, err)
	}
	missing := fixtureKey("nonblock-no-head")
	if _, err := fixtureStore().LoadStreamPageWithinTx(ctx, tx, missing, 0, 3); !errors.Is(err, ErrEventGap) {
		t.Fatalf("missing head incorrectly treated as an empty stream: %v", err)
	}
}
