package eventsourcing

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// AggregateReplayPage describes a validated in-memory aggregate prefix.
// Complete means caught up to the head observed in the source page's ONE
// PostgreSQL statement snapshot. READ COMMITTED transactions do NOT pin an
// entire transaction-level snapshot; later commits may become visible.
type AggregateReplayPage struct {
	FromVersion  int64
	ToVersion    int64
	HeadVersion  int64
	Applied      int
	PayloadBytes int64
	Complete     bool
}

// ReplayAggregatePageWithinTx applies at most limit stored events to one
// aggregate, resuming from root.Version(). Call repeatedly using short,
// authorized transactions and do not publish/use root as a complete domain
// state until Complete is true. No domain events, receipts or outbox work is
// produced. The caller owns the transaction and its eventual COMMIT/ROLLBACK.
//
// This function uses the trusted stream head and contiguous, verified
// LoadStreamPageWithinTx. Each call is all-or-nothing for in-memory root:
// on cancellation, SQL, validation, upcast or reducer error it remains
// unchanged. The root and its partials are NOT safe for concurrent use.
// Provide a pinned Upcasters instance for legacy persisted schemas, or nil
// when every registered reducer handles the stored schema directly.
//
// The count is bounded to MaxProjectionPageEvents, not a hard byte/time
// budget. The caller must enforce context deadlines and memory policy for
// domain-specific event payloads. There is no durable checkpoint for the
// in-memory root: a crashed process restarts from an initial aggregate or
// a separately trusted/validated committed snapshot.
func ReplayAggregatePageWithinTx[S any](
	ctx context.Context,
	tx pgx.Tx,
	store Store,
	root *AggregateRoot[S],
	limit int,
	upcasters *Upcasters,
) (AggregateReplayPage, error) {
	// Compatibility entrypoint: count-bounded but NOT byte/time-bounded.
	// For any untrusted or large domain stream the PLT caller must use the
	// explicit-budget API ReplayAggregatePageBudgetedWithinTx instead.
	return replayAggregatePageWithinTx(ctx, tx, store, root, limit, 0, 0, upcasters)
}

func replayAggregatePageWithinTx[S any](
	ctx context.Context,
	tx pgx.Tx,
	store Store,
	root *AggregateRoot[S],
	limit int,
	maxEventBytes, maxPageBytes int64,
	upcasters *Upcasters,
) (AggregateReplayPage, error) {
	var progress AggregateReplayPage
	if tx == nil || store.Registry == nil || root == nil ||
		root.registry == nil || root.registry != store.Registry ||
		root.clone == nil || root.key.OrganizationID == "" ||
		root.key.AggregateType == "" || root.key.AggregateID == "" ||
		root.version < 0 || len(root.pending) != 0 ||
		limit < 1 || limit > MaxProjectionPageEvents ||
		maxEventBytes < 0 || maxPageBytes < 0 ||
		(upcasters != nil && upcasters.registry != store.Registry) {
		return progress, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return progress, err
	}
	progress.FromVersion = root.version

	// The head MUST come from the SAME PostgreSQL statement snapshot as
	// the source events. The former two-query implementation could observe
	// a concurrent append only in the second query after FOR SHARE removal,
	// falsely reporting a missing tail or incorrect replay completion.
	// Never-created aggregates are valid ONLY at cursor zero with no orphans.
	events, head, err := store.loadStreamPageSnapshotWithinTx(ctx, tx, root.key,
		root.version, limit, maxEventBytes, maxPageBytes, true)
	if err != nil {
		return AggregateReplayPage{}, err
	}
	progress.HeadVersion = head
	progress.ToVersion = root.version + int64(len(events))
	if progress.ToVersion > progress.HeadVersion ||
		(len(events) < limit && progress.ToVersion < progress.HeadVersion) {
		return AggregateReplayPage{}, fmt.Errorf("%w: incomplete aggregate replay page", ErrEventGap)
	}
	for _, e := range events {
		progress.PayloadBytes += int64(len(e.Payload))
	}

	// The copy intentionally shares only immutable registration/policy data.
	// ApplyHistory clones committed domain state before reducer execution;
	// never mutate or expose the original root until the entire page works.
	staged := *root
	if upcasters == nil {
		err = staged.ApplyHistory(events)
	} else {
		err = staged.ApplyHistoryUpcast(events, upcasters)
	}
	if err != nil {
		return AggregateReplayPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return AggregateReplayPage{}, err
	}
	*root = staged
	progress.Applied = len(events)
	progress.Complete = progress.ToVersion == progress.HeadVersion
	return progress, nil
}
