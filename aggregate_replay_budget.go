package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// ReplayAggregatePageBudgetedWithinTx performs one resource-budgeted,
// non-writer-blocking, contiguous aggregate replay page. It is the preferred
// API for all PLT commands and large / externally influenced streams.
//
// Use a fresh, caller-authorized, preferably READ ONLY transaction per page.
// The progress result is not a persistent checkpoint; keep the in-memory root
// private and do not publish it as complete until progress.Complete is true.
// After a complete replay, commands MUST still recheck current authorization
// and use expected-version CAS in the SAME authoritative command transaction.
// Never ACK new events or use snapshots based only on historical completion.
//
// The method NEVER begins, COMMITs or ROLLBACKs the supplied transaction,
// appends stored events, touches outbox/receipts or fires reactors. On any
// byte, timeout, SQL, version-gap, schema, upcast or reducer error, the
// caller's root remains unchanged and no partial page progress is returned.
func ReplayAggregatePageBudgetedWithinTx[S any](
	ctx context.Context,
	tx pgx.Tx,
	store Store,
	root *AggregateRoot[S],
	budget AggregateReplayBudget,
	upcasters *Upcasters,
) (AggregateReplayPage, error) {
	pageCtx, cancel, limit, err := startEventPage(ctx, budget, budget.MaxEvents)
	if err != nil {
		return AggregateReplayPage{}, err
	}
	defer cancel()
	return replayAggregatePageWithinTx(pageCtx, tx, store, root, limit,
		budget.MaxEventBytes, budget.MaxPageBytes, upcasters)
}
