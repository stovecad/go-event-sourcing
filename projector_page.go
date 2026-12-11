package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ProjectStreamPage advances one projector generation by at most limit events.
// The read model and per-stream checkpoint commit in the same transaction.
// Repeated calls resume from the committed checkpoint after a crash; replay
// never appends outbox messages or executes external reactors.
//
// A shadow generation is useful only with an isolated read model supplied by
// Apply; this method does not create tables or switch active generations.
func (p Projector) ProjectStreamPage(ctx context.Context, pool *pgxpool.Pool, key AggregateKey, limit int) (int, error) {
	return p.projectStreamPage(ctx, pool, key, limit, false)
}

func (p Projector) projectStreamPage(ctx context.Context, pool *pgxpool.Pool, key AggregateKey, limit int, shadow bool) (int, error) {
	if pool == nil || p.Name == "" || p.Generation <= 0 || p.AggregateType == "" || key.OrganizationID == "" || key.AggregateType != p.AggregateType || key.AggregateID == "" || p.Apply == nil || limit < 1 || limit > MaxProjectionPageEvents {
		return 0, ErrInvalidEvent
	}
	var maxEventBytes, maxPageBytes int64
	if p.PageBudget != nil {
		budget := *p.PageBudget
		pageCtx, cancel, cappedLimit, err := startEventPage(ctx, budget, limit)
		if err != nil {
			return 0, err
		}
		defer cancel()
		ctx, limit = pageCtx, cappedLimit
		maxEventBytes, maxPageBytes = budget.MaxEventBytes, budget.MaxPageBytes
	}
	return p.projectStreamTransaction(ctx, pool, key, limit, maxEventBytes, maxPageBytes, shadow)
}
