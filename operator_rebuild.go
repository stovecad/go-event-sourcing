package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ProjectionRebuildResult is an observed result, not a future guarantee.
// Completed means all stream heads visible to the final lag query had
// matching checkpoints. New commits can arrive immediately afterward.
type ProjectionRebuildResult struct {
	Pages           int
	Passes          int
	ScannedStreams  int
	AppliedEvents   int
	RemainingEvents int64
	Completed       bool
}

// RebuildShadow runs the domain-supplied pure projector through bounded
// discovery and event batches. This is an explicit synchronous operator
// operation: no implicit scheduler, no event append, no reactor effects,
// and NO active-generation cutover. To publish a built generation, an
// application must independently validate its domain read model and invoke
// ProjectionGenerationStore.ActivateWithinTx in a trusted transaction.
//
// The target generation must not be the currently active generation. Any
// cutover that races with a page waits for that page to commit; subsequent
// pages reject writing the generation that became active. Each
// successful page is durable, and an interrupted run resumes safely using
// per-stream checkpoints. maxPages bounds total work per call.
func (p Projector) RebuildShadow(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope ProjectionScope,
	streamLimit, eventLimit, maxPages int,
) (ProjectionRebuildResult, error) {
	progress, err := (ProjectionReplayController{Projector: p, Scope: scope}).Run(
		ctx, pool,
		ProjectionReplayOptions{StreamLimit: streamLimit, EventLimit: eventLimit, MaxPages: maxPages},
	)
	return ProjectionRebuildResult{
		Pages:           progress.Pages,
		Passes:          progress.Passes,
		ScannedStreams:  progress.ScannedStreams,
		AppliedEvents:   progress.AppliedEvents,
		RemainingEvents: progress.RemainingEvents,
		Completed:       progress.Completed,
	}, err
}
