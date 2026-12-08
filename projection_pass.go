package eventsourcing

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Live catch-up observes lag at completed passes; shadow replay additionally
// samples at budget exhaustion. Public wrappers validate their own limits.
type projectionPassOptions struct {
	streamLimit, eventLimit, maxPages int
	pageTimeout                       time.Duration
	sampleAtBudgetEnd                 bool
}

func (p Projector) runProjectionPasses(ctx context.Context, pool *pgxpool.Pool, scope ProjectionScope, after string, options projectionPassOptions) (ProjectionCatchUpReport, error) {
	result := ProjectionCatchUpReport{NextAfterAggregateID: after}
	for result.SweepPages < options.maxPages {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		pageCtx := ctx
		cancel := func() {}
		if options.pageTimeout > 0 {
			pageCtx, cancel = context.WithTimeout(ctx, options.pageTimeout)
		}
		page, err := p.SweepPendingPage(pageCtx, pool, scope, result.NextAfterAggregateID, options.streamLimit, options.eventLimit)
		cancel()
		result.SweepPages++
		result.ScannedStreams += page.ScannedStreams
		result.AppliedEvents += page.AppliedEvents
		result.NextAfterAggregateID = page.NextAfterAggregateID
		result.EndedKeyspacePass = false
		if err != nil {
			return result, err
		}
		if !page.EndOfPass {
			continue
		}
		result.EndedKeyspacePass = true
		lag, err := p.ObserveProjectionLag(ctx, pool, scope)
		if err != nil {
			// A failed observation is not a completed pass. Keep the
			// last committed cursor and never claim catch-up.
			return result, err
		}
		result.CompletedPasses++
		result.LastLag = lag
		result.NextAfterAggregateID = ""
		if lag.CaughtUp {
			result.CaughtUpAtObservation = true
			return result, nil
		}
	}
	if options.sampleAtBudgetEnd {
		lag, err := p.ObserveProjectionLag(ctx, pool, scope)
		if err != nil {
			return result, err
		}
		result.LastLag = lag
	}
	result.BudgetExhausted = true
	return result, nil
}
