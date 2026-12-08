package eventsourcing

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProjectionReplayCursor is a resumable, typed keyset position in one
// shadow generation's current scan pass. The authoritative durable resume
// source remains the PostgreSQL per-stream projection checkpoints. Cursor
// values are NOT identity, authorization, commit order, or a global event
// feed. A stale cursor is safe to discard and restart from a zero position.
type ProjectionReplayCursor struct {
	Scope            ProjectionScope
	Generation       int
	AfterAggregateID string
}

// ProjectionReplayOptions bounds one synchronous replay invocation.
// PageTimeout is an optional deadline per sweep page. Domain Apply must
// respect the passed context; a blocked/uncooperative callback cannot be
// forcibly stopped by Go. The caller still owns its overall context budget.
type ProjectionReplayOptions struct {
	StreamLimit int
	EventLimit  int
	MaxPages    int
	PageTimeout time.Duration
	Cursor      *ProjectionReplayCursor
}

// ProjectionReplayProgress is the observed progress of THIS invocation.
// EndOfPass is only a keyspace-scan boundary; it is NOT a completion signal.
// Completed is returned only after EndOfPass and a generation-scoped lag
// inspection reporting zero pending events and zero lagging streams.
// Concurrent new commits may arrive immediately after the observation.
// Cursor always identifies the last fully committed stream in the current
// scan pass; its AfterAggregateID is reset at EndOfPass.
type ProjectionReplayProgress struct {
	Cursor          ProjectionReplayCursor
	Pages           int
	Passes          int
	ScannedStreams  int
	AppliedEvents   int
	LaggingStreams  int64
	RemainingEvents int64
	EndOfPass       bool
	Completed       bool
	BudgetExhausted bool
}

// ProjectionReplayController coordinates bounded, resumable replay of ONE
// domain-supplied shadow Projector. It owns no daemon, migrations, snapshots,
// state authority, worker identity, or generation switch. Caller/PLT must
// authorize scope and generation, use a deterministic generation-isolated
// domain Apply callback, and verify read-model parity before cutover.
type ProjectionReplayController struct {
	Projector Projector
	Scope     ProjectionScope
}

func (c ProjectionReplayController) valid(o ProjectionReplayOptions) bool {
	p := c.Projector
	if !c.Scope.valid() || c.Scope.Projector != p.Name ||
		c.Scope.AggregateType != p.AggregateType || p.Generation < 1 ||
		p.Store.Registry == nil || p.Apply == nil ||
		o.StreamLimit < 1 || o.StreamLimit > MaxProjectionSweepStreams ||
		o.EventLimit < 1 || o.EventLimit > MaxProjectionPageEvents ||
		o.MaxPages < 1 || o.MaxPages > 1024 ||
		o.PageTimeout < 0 || o.PageTimeout > 10*time.Minute {
		return false
	}
	if o.Cursor != nil {
		if o.Cursor.Scope != c.Scope || o.Cursor.Generation != p.Generation {
			return false
		}
	}
	return true
}

// Run continues replay from Cursor, or from the start when Cursor is nil.
// Successful per-stream read-model+checkpoint writes commit before Run
// returns. In a failed sweep, only already committed streams advance Cursor;
// the failed stream can be retried. Across process crashes, starting with an
// empty cursor safely skips durable checkpoints that are already caught up.
//
// Every mutating page acquires the SAME scoped advisory transaction lock
// used by ActivateWithinTx, and rechecks the active generation inside the
// read-model/checkpoint transaction. Concurrent cutover cannot interleave
// with a page's writes. No automatic cutover, outbox, event append or reactor
// callback occurs. Calling this directly with unrestricted DB credentials
// is not an authorization boundary.
//
// A completion observation is valid only for the heads seen in the final
// lag query, never a guarantee against a later concurrent command.
func (c ProjectionReplayController) Run(
	ctx context.Context,
	pool *pgxpool.Pool,
	options ProjectionReplayOptions,
) (ProjectionReplayProgress, error) {
	var result ProjectionReplayProgress
	if pool == nil || !c.valid(options) {
		return result, ErrInvalidEvent
	}
	p := c.Projector
	result.Cursor = ProjectionReplayCursor{Scope: c.Scope, Generation: p.Generation}
	if options.Cursor != nil {
		result.Cursor.AfterAggregateID = options.Cursor.AfterAggregateID
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}

	// Reject the active generation up front. A cutover racing afterward is
	// fenced independently inside each mutating page transaction.
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return result, err
	}
	active, err := (ProjectionGenerationStore{}).ActiveWithinTx(ctx, tx, c.Scope)
	defer rollbackOwnedTx(ctx, tx)
	if err != nil && !errors.Is(err, ErrNoActiveProjection) {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, err
	}
	if active == p.Generation {
		return result, ErrInvalidEvent
	}

	guarded := p
	originalApply := p.Apply
	guarded.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		if err := guardShadowRebuildWithinTx(ctx, tx, c.Scope, p.Generation); err != nil {
			return err
		}
		return originalApply(ctx, tx, key, events)
	}

	progress, err := guarded.runProjectionPasses(ctx, pool, c.Scope, result.Cursor.AfterAggregateID, projectionPassOptions{
		streamLimit: options.StreamLimit, eventLimit: options.EventLimit, maxPages: options.MaxPages,
		pageTimeout: options.PageTimeout, sampleAtBudgetEnd: true,
	})
	result.Cursor.AfterAggregateID = progress.NextAfterAggregateID
	result.Pages = progress.SweepPages
	result.Passes = progress.CompletedPasses
	result.ScannedStreams = progress.ScannedStreams
	result.AppliedEvents = progress.AppliedEvents
	result.EndOfPass = progress.EndedKeyspacePass
	result.LaggingStreams = progress.LastLag.LaggingStreams
	result.RemainingEvents = progress.LastLag.LaggingEvents
	result.Completed = progress.CaughtUpAtObservation
	result.BudgetExhausted = progress.BudgetExhausted
	return result, err
}
