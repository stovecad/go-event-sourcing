package eventsourcing

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Run the first append on a separate connection AFTER the initial SQL result
// has been consumed, but BEFORE the reader can issue another statement.
// This reproduces the old READ COMMITTED race without timing or sleeps.
type firstAppendBarrierTx struct {
	pgx.Tx
	afterFirst func()
	reads      int
}

func (tx *firstAppendBarrierTx) observed() {
	tx.reads++
	if tx.reads == 1 {
		tx.afterFirst()
	}
}

type firstAppendBarrierRows struct {
	pgx.Rows
	after func()
	done  bool
}

func (r *firstAppendBarrierRows) Next() bool {
	ok := r.Rows.Next()
	if !ok && !r.done {
		r.done = true
		r.after()
	}
	return ok
}

func (tx *firstAppendBarrierTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := tx.Tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return &firstAppendBarrierRows{Rows: rows, after: tx.observed}, nil
}

type firstAppendBarrierRow struct {
	pgx.Row
	after func()
}

func (r firstAppendBarrierRow) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	r.after()
	return err
}

func (tx *firstAppendBarrierTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return firstAppendBarrierRow{Row: tx.Tx.QueryRow(ctx, sql, args...), after: tx.observed}
}

func TestESGO280_FirstAppendAfterEmptyObservation(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	for _, mode := range []string{"budgeted", "count_only", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			key := fixtureKey("first-append-" + mode)
			root := newReplayMemberRoot(t, key, store.Registry)
			reader, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Rollback(ctx)
			var appendErr error
			barrier := &firstAppendBarrierTx{Tx: reader, afterFirst: func() {
				appendErr = appendWithDeadline(pool, key, 0, "first-append-"+mode, invite("reader"))
			}}
			switch mode {
			case "budgeted", "count_only":
				var p AggregateReplayPage
				if mode == "budgeted" {
					p, err = ReplayAggregatePageBudgetedWithinTx(ctx, barrier, store, root, replayBudget(4, 1024, 4096), nil)
				} else {
					p, err = ReplayAggregatePageWithinTx(ctx, barrier, store, root, 4, nil)
				}
				if err != nil || !p.Complete || p.Applied != 0 || p.HeadVersion != 0 || root.Version() != 0 {
					t.Fatalf("empty observation mixed snapshots: %+v root=%d err=%v writer=%v", p, root.Version(), err, appendErr)
				}
			case "legacy":
				items, err := store.LoadStreamWithinTx(ctx, barrier, key, 0)
				if err != nil || len(items) != 0 {
					t.Fatalf("legacy empty observation mixed snapshots: len=%d err=%v writer=%v", len(items), err, appendErr)
				}
			}
			if appendErr != nil || barrier.reads != 1 {
				t.Fatalf("first append barrier failed: reads=%d writer=%v", barrier.reads, appendErr)
			}
			// The next READ COMMITTED statement sees the committed event.
			if mode == "legacy" {
				items, err := store.LoadStreamWithinTx(ctx, reader, key, 0)
				if err != nil || len(items) != 1 || items[0].StreamVersion != 1 {
					t.Fatalf("next legacy read lost first append: %v %v", items, err)
				}
			} else {
				var p AggregateReplayPage
				if mode == "budgeted" {
					p, err = ReplayAggregatePageBudgetedWithinTx(ctx, reader, store, root, replayBudget(4, 1024, 4096), nil)
				} else {
					p, err = ReplayAggregatePageWithinTx(ctx, reader, store, root, 4, nil)
				}
				if err != nil || !p.Complete || p.Applied != 1 || root.Version() != 1 {
					t.Fatalf("next replay lost first append: %+v err=%v", p, err)
				}
			}
			if err := reader.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 3 || outbox != 3 {
		t.Fatalf("unexpected replay side effects: events=%d outbox=%d", events, outbox)
	}
}

func TestESGO280_MissingHeadCorruptionStillRejected(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	orphan := fixtureKey("first-append-real-orphan")
	commitFixture(t, pool, orphan, 0, "first-append-orphan-commit", invite("reader"))
	if _, err := pool.Exec(ctx, "DELETE FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3", orphan.OrganizationID, orphan.AggregateType, orphan.AggregateID); err != nil {
		t.Fatal(err)
	}
	reader, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback(ctx)
	for _, budgeted := range []bool{false, true} {
		root := newReplayMemberRoot(t, orphan, store.Registry)
		var p AggregateReplayPage
		if budgeted {
			p, err = ReplayAggregatePageBudgetedWithinTx(ctx, reader, store, root, replayBudget(4, 1024, 4096), nil)
		} else {
			p, err = ReplayAggregatePageWithinTx(ctx, reader, store, root, 4, nil)
		}
		if !errors.Is(err, ErrEventGap) || p != (AggregateReplayPage{}) || root.Version() != 0 {
			t.Fatalf("true orphan accepted: budgeted=%v progress=%+v root=%d err=%v", budgeted, p, root.Version(), err)
		}
	}
	if _, err := store.LoadStreamWithinTx(ctx, reader, orphan, 0); !errors.Is(err, ErrEventGap) {
		t.Fatalf("legacy true orphan accepted: %v", err)
	}
	missing := fixtureKey("first-append-missing")
	if _, err := store.LoadStreamWithinTx(ctx, reader, missing, 1); !errors.Is(err, ErrEventGap) {
		t.Fatalf("legacy nonzero cursor accepted: %v", err)
	}
	for _, bytes := range []int64{0, 1024} {
		if _, _, err := store.loadStreamPageSnapshotWithinTx(ctx, reader, missing, 1, 4, bytes, bytes, true); !errors.Is(err, ErrEventGap) {
			t.Fatalf("nonzero cursor accepted: budget=%d err=%v", bytes, err)
		}
	}
	if _, err := store.LoadStreamPageWithinTx(ctx, reader, missing, 0, 4); !errors.Is(err, ErrEventGap) {
		t.Fatalf("projector missing head accepted: %v", err)
	}
}
