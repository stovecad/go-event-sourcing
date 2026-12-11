package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProjectionApply is a deterministic read-model reducer. It must only mutate
// the supplied tx; it MUST NOT call external systems or enqueue reactor work.
// Replaying a stream uses the same pure callback, with no outbox append.
type ProjectionApply func(context.Context, pgx.Tx, AggregateKey, []EventEnvelope) error

type Projector struct {
	Name          string
	Generation    int
	AggregateType string
	Store         Store
	// Upcasters optionally converts persisted legacy event schemas in memory
	// before invoking Apply; it must use the SAME Registry as Store.
	Upcasters *Upcasters
	Apply     ProjectionApply
	// PageBudget is optional, immutable trusted configuration for ALL paged
	// projection paths (direct, sweep, catch-up and shadow rebuild). Its
	// event limit is an additional ceiling on the caller's page size.
	// Nil preserves the legacy count-only API. ProjectStream/Tick are legacy
	// full-stream APIs and must not be used with a configured PageBudget.
	PageBudget *AggregateReplayBudget
	// BeforeCheckpoint is a failure injection hook, for tests only.
	BeforeCheckpoint func() error
}

// applyStored converts verified source events only for the domain callback.
// The persisted events, source metadata, read-model transaction and checkpoint
// identity remain unchanged. A broken upcast aborts the whole transaction.
func (p Projector) applyStored(ctx context.Context, tx pgx.Tx, key AggregateKey, stored []EventEnvelope) error {
	if p.Apply == nil || p.Store.Registry == nil {
		return ErrInvalidEvent
	}
	if p.Upcasters == nil {
		return p.Apply(ctx, tx, key, stored)
	}
	if p.Upcasters.registry != p.Store.Registry {
		return ErrInvalidEvent
	}
	converted, err := p.Upcasters.UpcastHistory(stored)
	if err != nil {
		return err
	}
	return p.Apply(ctx, tx, key, converted)
}

// Tick discovers *committed* stream heads without treating BIGSERIAL
// allocation order as PostgreSQL commit order. Throughput/scanning cost is
// intentionally left for a later optimized production scheduler.
func (p Projector) Tick(ctx context.Context, pool *pgxpool.Pool) (int, error) {
	if pool == nil || p.PageBudget != nil || p.Name == "" || p.Generation <= 0 || p.AggregateType == "" || p.Apply == nil {
		return 0, ErrInvalidEvent
	}
	rows, err := pool.Query(ctx, `SELECT h.org_id,h.aggregate_type,h.aggregate_id FROM es_stream_heads h LEFT JOIN es_checkpoints c ON
 c.projector=$1 AND c.generation=$2 AND c.org_id=h.org_id AND c.aggregate_type=h.aggregate_type AND c.aggregate_id=h.aggregate_id
 WHERE h.aggregate_type=$3 AND h.head_version>COALESCE(c.last_version,0) ORDER BY h.org_id,h.aggregate_type,h.aggregate_id`, p.Name, p.Generation, p.AggregateType)
	if err != nil {
		return 0, err
	}
	var keys []AggregateKey
	for rows.Next() {
		var k AggregateKey
		if err = rows.Scan(&k.OrganizationID, &k.AggregateType, &k.AggregateID); err != nil {
			rows.Close()
			return 0, err
		}
		keys = append(keys, k)
	}
	rows.Close()
	err = rows.Err()
	if err != nil {
		return 0, err
	}
	total := 0
	for _, key := range keys {
		n, err := p.ProjectStream(ctx, pool, key)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// ProjectStream atomically updates an aggregate read model and its per-stream
// contiguous checkpoint. Independent streams may COMMIT in inverted event ID
// order; each eventually appears in the next committed-head scan.
func (p Projector) ProjectStream(ctx context.Context, pool *pgxpool.Pool, key AggregateKey) (int, error) {
	if pool == nil || p.PageBudget != nil || p.Name == "" || p.Generation <= 0 || p.AggregateType == "" || key.AggregateType != p.AggregateType || p.Apply == nil {
		return 0, ErrInvalidEvent
	}
	return p.projectStreamTransaction(ctx, pool, key, 0, 0, 0, false)
}
