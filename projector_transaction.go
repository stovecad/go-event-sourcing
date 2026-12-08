package eventsourcing

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// projectStreamTransaction is the single owner of the projector transaction,
// checkpoint row lock, domain Apply and checkpoint publication. A zero limit
// is used ONLY by the legacy full-stream adapter; positive limits are already
// validated by the page adapter. Both paths retain their source read contract.
// No event append, outbox or external effect is performed here.
func (p Projector) projectStreamTransaction(ctx context.Context, pool *pgxpool.Pool, key AggregateKey, limit int, maxEventBytes, maxPageBytes int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer rollbackOwnedTx(ctx, tx)
	if _, err := tx.Exec(ctx, "INSERT INTO es_checkpoints(projector,generation,org_id,aggregate_type,aggregate_id,last_version) "+
		"VALUES($1,$2,$3,$4,$5,0) ON CONFLICT DO NOTHING", p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		return 0, err
	}
	var checkpoint int64
	if err := tx.QueryRow(ctx, "SELECT last_version FROM es_checkpoints "+
		"WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5 FOR UPDATE",
		p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&checkpoint); err != nil {
		return 0, err
	}
	var events []EventEnvelope
	if limit == 0 {
		// Legacy full-stream calls retain one callback over the whole
		// committed suffix, including the legacy never-created semantics.
		events, err = p.Store.LoadStreamWithinTx(ctx, tx, key, checkpoint)
	} else {
		events, _, err = p.Store.loadStreamPageSnapshotWithinTx(ctx, tx, key, checkpoint, limit, maxEventBytes, maxPageBytes, false)
	}
	if err != nil {
		return 0, err
	}
	if len(events) > 0 {
		if err := p.applyStored(ctx, tx, key, events); err != nil {
			return 0, err
		}
		if p.BeforeCheckpoint != nil {
			if err := p.BeforeCheckpoint(); err != nil {
				return 0, err
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		last := events[len(events)-1].StreamVersion
		tag, err := tx.Exec(ctx, "UPDATE es_checkpoints SET last_version=$6 "+
			"WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
			p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID, last)
		if err != nil {
			return 0, err
		}
		if tag.RowsAffected() != 1 {
			return 0, fmt.Errorf("%w: projector checkpoint disappeared", ErrEventGap)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(events), nil
}
