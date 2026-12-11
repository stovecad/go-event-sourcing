package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// MaxProjectionCatchUpPages bounds the number of sweep pages in one scheduler
// invocation. Each page separately bounds stream count and event count.
// The application MUST also supply a context with an overall time budget.
const MaxProjectionCatchUpPages = 64

// ProjectionLagObservation is a generation-scoped, tenant-scoped READ ONLY
// observation of committed stream heads versus persisted checkpoints.
//
// CaughtUp means no lag in ONE PostgreSQL statement snapshot. It is neither
// a durable "finished" flag nor authorization to switch active generations:
// writes may commit after that statement. Cutover must still use the
// authoritative ProjectionGenerationStore.ActivateWithinTx in its own tx.
type ProjectionLagObservation struct {
	LaggingStreams int64
	LaggingEvents  int64
	CaughtUp       bool
}

// ObserveProjectionLag reads ALL source heads in exactly the authorized
// (org,aggregateType,projector,generation) scope, including keys before the
// scheduler's current keyset cursor. It detects checkpoints ahead of heads
// and orphaned checkpoints rather than silently reporting a healthy system.
//
// This is one read-only SQL statement and cannot see future commits. It is
// intentionally used ONCE at the end of a keyspace pass, never per event.
// It scans stream-head/checkpoint metadata rather than event JSON payloads;
// PLT/OPS must still budget SQL time/cost for very large organizations.
func (p Projector) ObserveProjectionLag(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope ProjectionScope,
) (ProjectionLagObservation, error) {
	return p.observeProjectionLag(ctx, pool, scope, false)
}

func (p Projector) observeProjectionLag(ctx context.Context, pool *pgxpool.Pool, scope ProjectionScope, shadow bool) (ProjectionLagObservation, error) {
	var result ProjectionLagObservation
	if pool == nil || !scope.valid() || p.Name == "" ||
		p.Generation < 1 || p.AggregateType == "" ||
		scope.Projector != p.Name || scope.AggregateType != p.AggregateType {
		return result, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	state, err := readProjectionLag(ctx, pool, scope, p.Generation)
	if err != nil {
		return result, err
	}
	if err := state.provenanceError(); err != nil {
		return result, err
	}
	laggingStreams := state.LaggingStreams
	if shadow {
		// Shadow completion requires the explicit checkpoints that activation
		// checks, including checkpoints for heads with no events.
		laggingStreams = state.mismatchedHeads
	}
	return ProjectionLagObservation{
		LaggingStreams: laggingStreams,
		LaggingEvents:  state.PendingEvents,
		CaughtUp:       laggingStreams == 0 && state.PendingEvents == 0,
	}, nil
}

// ProjectionCatchUpBudget sets explicit count bounds for a SINGLE invocation
// of CatchUpProjectionPages. The caller chooses an overall context deadline.
// No unbounded retries or sleeping/background workers are started by ES.
type ProjectionCatchUpBudget struct {
	MaxPages            int
	StreamsPerPage      int
	EventsPerStreamPage int
}

// ProjectionCatchUpReport distinguishes a keyspace pass end from observed
// catch-up. The NextAfterAggregateID cursor can be persisted by a PLT
// scheduler; it is reset to "" after every end-of-pass with remaining lag.
//
// If a page fails partway through, this report still includes ONLY committed
// per-stream pages and their safely resumable keyset cursor. CaughtUp is false.
type ProjectionCatchUpReport struct {
	NextAfterAggregateID  string
	SweepPages            int
	CompletedPasses       int
	ScannedStreams        int
	AppliedEvents         int
	EndedKeyspacePass     bool
	LastLag               ProjectionLagObservation
	CaughtUpAtObservation bool
	BudgetExhausted       bool
}

// CatchUpProjectionPages is the application scheduler's bounded helper.
//
// A page's EndOfPass is NEVER treated as successful catch-up on its own.
// After every completed keyspace pass it takes a fresh generation-scoped
// checkpoint/head lag observation. If lag remains, it resets the cursor to ""
// and starts another bounded pass, including streams earlier than the cursor.
// If all currently visible heads match checkpoints, it returns
// CaughtUpAtObservation=true; this is historical evidence, not a lasting
// guarantee during concurrent appends or a substitute for cutover validation.
//
// A failure stops immediately, preserving only committed stream page progress.
// No migration, source event, outbox, Reactor, external effect or active
// projection pointer is modified by this scheduler. Caller must authorize
// ProjectionScope before invoking it.
func (p Projector) CatchUpProjectionPages(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope ProjectionScope,
	afterAggregateID string,
	budget ProjectionCatchUpBudget,
) (ProjectionCatchUpReport, error) {
	result := ProjectionCatchUpReport{NextAfterAggregateID: afterAggregateID}
	if pool == nil || !scope.valid() || scope.Projector != p.Name ||
		scope.AggregateType != p.AggregateType || p.Generation < 1 ||
		p.Apply == nil || budget.MaxPages < 1 ||
		budget.MaxPages > MaxProjectionCatchUpPages ||
		budget.StreamsPerPage < 1 ||
		budget.StreamsPerPage > MaxProjectionSweepStreams ||
		budget.EventsPerStreamPage < 1 ||
		budget.EventsPerStreamPage > MaxProjectionPageEvents {
		return result, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	return p.runProjectionPasses(ctx, pool, scope, afterAggregateID, projectionPassOptions{
		streamLimit: budget.StreamsPerPage, eventLimit: budget.EventsPerStreamPage, maxPages: budget.MaxPages,
	})
}
