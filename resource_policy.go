package eventsourcing

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrReplayBudgetExceeded means either an append payload exceeds the hard
// per-event JSONB byte limit, or a stored event/page exceeds the read budget.
// It includes no payload, actor, tenant or user-provided data in its message.
var ErrReplayBudgetExceeded = errors.New("eventsourcing: aggregate replay JSON byte budget exceeded")

const (
	// Hard safety ceilings for the explicit-budget API. Domain/PLT callers
	// can choose SMALLER values for each trust boundary and work class.
	MaxAggregateReplayEventBytes int64 = 8 << 20
	MaxAggregateReplayPageBytes  int64 = 16 << 20
	MaxAggregateReplayPageTime         = 60 * time.Second
)

// AggregateReplayBudget is the original named resource policy for reading one
// page of committed events. EventPageBudget is its neutral alias. It bounds source event COUNT, per-event JSON
// transfer bytes, total page JSON transfer bytes and cooperative wall time.
//
// SQL-side CASE suppresses oversized events and payloads beyond the running
// page byte ceiling BEFORE transferring them from PostgreSQL to Go, including
// rows drained on early failure. JSONB octet_length still requires server work.
// Reducers MUST be pure and respect timely cancellation; an arbitrary
// domain callback which ignores context cannot be forcibly preempted.
// Reducer-owned expanded state, Go heap/RSS, DB planner work and connection
// wait are NOT completely bounded by the JSON size alone.
//
// This policy does not authorize stale grants, make source snapshots trusted,
// or replace a final optimistic expected-version CAS + fresh PLT grant fence.
type AggregateReplayBudget struct {
	MaxEvents     int
	MaxEventBytes int64
	MaxPageBytes  int64
	PageTimeout   time.Duration
}

func (b AggregateReplayBudget) valid() bool {
	return b.MaxEvents >= 1 && b.MaxEvents <= MaxProjectionPageEvents &&
		b.MaxEventBytes >= 1 && b.MaxEventBytes <= MaxAggregateReplayEventBytes &&
		b.MaxPageBytes >= 1 && b.MaxPageBytes <= MaxAggregateReplayPageBytes &&
		b.PageTimeout >= time.Millisecond && b.PageTimeout <= MaxAggregateReplayPageTime
}

// EventPageBudget is the shared explicit resource policy for aggregate
// replay, historical queries and paged projections. The original named
// type is retained, including its identity, for existing Go consumers.
type EventPageBudget = AggregateReplayBudget

const (
	MaxEventPageEvents     = MaxProjectionPageEvents
	MaxEventPageEventBytes = MaxAggregateReplayEventBytes
	MaxEventPageBytes      = MaxAggregateReplayPageBytes
	MaxEventPageTime       = MaxAggregateReplayPageTime
)

// startEventPage validates the requested count before clamping it. An
// invalid request never becomes valid merely because a budget is smaller.
// WithTimeout inherits an earlier caller deadline and never extends it.
func startEventPage(ctx context.Context, budget EventPageBudget, requested int) (context.Context, context.CancelFunc, int, error) {
	if !budget.valid() || requested < 1 || requested > MaxEventPageEvents {
		return nil, nil, 0, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	if requested > budget.MaxEvents {
		requested = budget.MaxEvents
	}
	pageCtx, cancel := context.WithTimeout(ctx, budget.PageTimeout)
	return pageCtx, cancel, requested, nil
}

// rollbackOwnedTx is for transactions begun by this library only. Do not
// inherit a canceled operation deadline during cleanup. pgx releases the
// transaction's connection even if rollback fails; the original operation
// error remains authoritative. This is not a retry of an ambiguous COMMIT.
func rollbackOwnedTx(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}
