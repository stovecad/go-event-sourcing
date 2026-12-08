package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type replayMemberState struct {
	Role string
	Seen int
}

func newReplayMemberRoot(t *testing.T, key AggregateKey, registry *Registry) *AggregateRoot[replayMemberState] {
	t.Helper()
	root, err := NewAggregateRoot(key, replayMemberState{}, func(s replayMemberState) (replayMemberState, error) {
		return s, nil
	}, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[replayMemberState]{
		Name: "member",
		Handlers: map[EventSignature]AggregateReducer[replayMemberState]{
			{Type: "MembershipInvited", SchemaVersion: 1}: func(s *replayMemberState, payload json.RawMessage) error {
				var value struct {
					Role string `json:"role"`
				}
				if err := json.Unmarshal(payload, &value); err != nil {
					return err
				}
				if value.Role == "poison" {
					return errors.New("sensitive domain failure should be redacted")
				}
				s.Role = value.Role
				s.Seen++
				return nil
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestESGO01f_ResumablePageReplayAcrossTransactions(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("replay-resume")
	commitFixture(t, pool, key, 0, "replay-resume-commit",
		invite("one"), invite("two"), invite("three"), invite("four"), invite("five"))

	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	for i, want := range []struct {
		applied int
		from    int64
		to      int64
		done    bool
	}{
		{2, 0, 2, false},
		{2, 2, 4, false},
		{1, 4, 5, true},
		{0, 5, 5, true},
	} {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		p, err := ReplayAggregatePageWithinTx(ctx, tx, store, root, 2, nil)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("page %d: %v", i, err)
		}
		if p.Applied != want.applied || p.FromVersion != want.from || p.ToVersion != want.to ||
			p.HeadVersion != 5 || p.Complete != want.done || root.Version() != want.to {
			t.Fatalf("page %d incorrect: %+v want %+v version=%d", i, p, want, root.Version())
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	state, err := root.State()
	if err != nil || state.Seen != 5 || state.Role != "five" || len(root.PendingEvents()) != 0 {
		t.Fatalf("resumed replay corrupted aggregate: %+v err=%v pending=%d", state, err, len(root.PendingEvents()))
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 5 || outbox != 5 {
		t.Fatalf("replay emitted durable events/outbox: events=%d outbox=%d", events, outbox)
	}
}

func TestESGO01f_FullLoaderRejectsMissingTerminalRowAndCursorBeyondHead(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("full-loader-tail")
	commitFixture(t, pool, key, 0, "full-loader-tail-commit", invite("one"), invite("two"), invite("three"))
	store := fixtureStore()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	history, err := store.LoadStreamWithinTx(ctx, tx, key, 0)
	if err != nil || len(history) != 3 {
		t.Fatalf("intact full history rejected: len=%d err=%v", len(history), err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Deliberate corruption of the disposable fixture only; leave head=3.
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox WHERE event_id IN ("+
		"SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=3)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=3",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, after := range []int64{0, 2, 4} {
		items, err := store.LoadStreamWithinTx(ctx, tx, key, after)
		if !errors.Is(err, ErrEventGap) || len(items) != 0 {
			t.Fatalf("missing terminal row or ahead cursor accepted: after=%d len=%d err=%v", after, len(items), err)
		}
	}
	// A page must fail on an empty read while the trusted head is ahead.
	root := newReplayMemberRoot(t, key, store.Registry)
	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback(ctx)
	p, err := ReplayAggregatePageWithinTx(ctx, tx2, store, root, 4, nil)
	if !errors.Is(err, ErrEventGap) || p.Applied != 0 || root.Version() != 0 {
		t.Fatalf("partial damaged stream accepted: %+v err=%v version=%d", p, err, root.Version())
	}
}

func TestESGO01f_FullLoaderNewStreamCompatibilityAndOrphanDetection(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	key := fixtureKey("never-created-aggregate")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	history, err := store.LoadStreamWithinTx(ctx, tx, key, 0)
	if err != nil || len(history) != 0 {
		t.Fatalf("new aggregate must be empty: len=%d err=%v", len(history), err)
	}
	if _, err := store.LoadStreamWithinTx(ctx, tx, key, 1); !errors.Is(err, ErrEventGap) {
		t.Fatalf("future cursor without head accepted: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	created := fixtureKey("orphaned-aggregate")
	commitFixture(t, pool, created, 0, "orphaned-commit", invite("reader"))
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		created.OrganizationID, created.AggregateType, created.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := store.LoadStreamWithinTx(ctx, tx, created, 0); !errors.Is(err, ErrEventGap) {
		t.Fatalf("orphaned events accepted: %v", err)
	}
}

func TestESGO01f_PageRollbackOnDomainFailureAndCancellation(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("page-failure")
	commitFixture(t, pool, key, 0, "page-failure-commit", invite("first"), invite("poison"))
	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ReplayAggregatePageWithinTx(ctx, tx, store, root, 2, nil)
	if !errors.Is(err, ErrInvalidEvent) || root.Version() != 0 {
		t.Fatalf("failed reducer mutated live root: version=%d err=%v", root.Version(), err)
	}
	st, err := root.State()
	if err != nil || st.Seen != 0 || st.Role != "" {
		t.Fatalf("failed page retained partial effects: state=%+v err=%v", st, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := ReplayAggregatePageWithinTx(cancelCtx, tx, store, root, 1, nil); !errors.Is(err, context.Canceled) ||
		root.Version() != 0 {
		t.Fatalf("canceled replay mutated root: version=%d err=%v", root.Version(), err)
	}
}

func TestESGO01f_PageRejectsPendingAndInvalidBudget(t *testing.T) {
	key := fixtureKey("page-invalid")
	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	if err := root.Record(invite("pending")); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{0, -1, MaxProjectionPageEvents + 1} {
		if _, err := ReplayAggregatePageWithinTx(ctx, nil, store, root, limit, nil); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("bad inputs accepted: limit=%d err=%v", limit, err)
		}
	}
}

func TestESGO01f_FullLoaderDoesNotBlockSubsequentWriter(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("full-loader-concurrent-writer")
	commitFixture(t, pool, key, 0, "nonblocking-read-commit", invite("first"))
	store := fixtureStore()
	// The consumer may keep a READ COMMITTED transaction open while it
	// prepares a command. Loading the immutable prefix must not hold a
	// writer-blocking head lock: the actual CAS remains the append authority.
	reader, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback(ctx)
	items, err := store.LoadStreamWithinTx(ctx, reader, key, 0)
	if err != nil || len(items) != 1 {
		t.Fatalf("initial history: len=%d err=%v", len(items), err)
	}
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	writer, err := pool.BeginTx(writeCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback(ctx)
	if _, err := store.AppendWithinTx(writeCtx, writer, key, 1,
		EventMetadata{CommitID: "nonblocking-write-commit", CommandID: "nonblocking-write-cmd", ActorID: "admin_A"},
		[]Event{invite("second")}); err != nil {
		t.Fatalf("active full-history reader blocked concurrent append: %v", err)
	}
	if err := writer.Commit(writeCtx); err != nil {
		t.Fatalf("reader prevented writer commit: %v", err)
	}
	// A fresh READ COMMITTED statement observes the later committed head.
	items, err = store.LoadStreamWithinTx(ctx, reader, key, 0)
	if err != nil || len(items) != 2 || items[1].StreamVersion != 2 {
		t.Fatalf("reader failed to observe new committed suffix: len=%d err=%v", len(items), err)
	}
}
