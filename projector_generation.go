package eventsourcing

import (
	"context"
	"errors"
	"hash/fnv"

	"github.com/jackc/pgx/v5"
)

var (
	ErrNoActiveProjection       = errors.New("eventsourcing: no active projection generation")
	ErrProjectionNotCaughtUp    = errors.New("eventsourcing: target projection generation has not caught up")
	ErrProjectionSwitchConflict = errors.New("eventsourcing: active projection generation has changed")
)

// ProjectionScope selects a single tenant's projector and aggregate type.
// Resolve/authorize it in the application before reading or switching.
type ProjectionScope struct {
	Projector      string
	OrganizationID string
	AggregateType  string
}

func (s ProjectionScope) valid() bool {
	return s.Projector != "" && s.OrganizationID != "" && s.AggregateType != ""
}

// projectionCutoverLockWithinTx coordinates a rebuild page with a generation
// cutover for exactly one tenant/projector/type. Transaction-scoped advisory
// locks are released by PostgreSQL at COMMIT/ROLLBACK; there is no daemon,
// mutable lease table, or cross-tenant global lock. A hash collision can cause
// harmless extra contention, not a cross-scope authorization grant.
func projectionCutoverLockWithinTx(ctx context.Context, tx pgx.Tx, scope ProjectionScope, shared bool) error {
	if tx == nil || !scope.valid() {
		return ErrInvalidEvent
	}
	h := fnv.New64a()
	for _, part := range []string{"stovecad/es/projection-cutover/v1", scope.Projector, scope.OrganizationID, scope.AggregateType} {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{0})
	}
	sql := "SELECT pg_advisory_xact_lock($1::bigint)"
	if shared {
		sql = "SELECT pg_advisory_xact_lock_shared($1::bigint)"
	}
	_, err := tx.Exec(ctx, sql, int64(h.Sum64()))
	return err
}

// guardShadowRebuildWithinTx must run within the SAME transaction as the
// read-model write/checkpoint. After acquiring a shared lock it re-reads the
// active pointer so a committed cutover cannot slip between the guard and
// the page COMMIT. An absent active pointer is allowed for an initial build.
func guardShadowRebuildWithinTx(ctx context.Context, tx pgx.Tx, scope ProjectionScope, generation int) error {
	if generation < 1 {
		return ErrInvalidEvent
	}
	if err := projectionCutoverLockWithinTx(ctx, tx, scope, true); err != nil {
		return err
	}
	active, err := (ProjectionGenerationStore{}).ActiveWithinTx(ctx, tx, scope)
	if err != nil && !errors.Is(err, ErrNoActiveProjection) {
		return err
	}
	if err == nil && active == generation {
		return ErrInvalidEvent
	}
	return nil
}

// ProjectionGenerationStore stores an active-generation POINTER, never an
// authoritative domain event. Domain read-model tables must include the
// generation as part of their key, and readers must select that generation.
// No projectors, events, outbox rows, or domain view rows are rewritten here.
type ProjectionGenerationStore struct{}

// ActiveWithinTx resolves which read-model generation a caller should read.
// Read the matching domain projection from the SAME transaction, not from a
// separately fetched potentially different active generation.
func (ProjectionGenerationStore) ActiveWithinTx(ctx context.Context, tx pgx.Tx, scope ProjectionScope) (int, error) {
	if tx == nil || !scope.valid() {
		return 0, ErrInvalidEvent
	}
	var generation int
	err := tx.QueryRow(ctx, "SELECT generation FROM es_projection_active_generations "+
		"WHERE projector=$1 AND org_id=$2 AND aggregate_type=$3",
		scope.Projector, scope.OrganizationID, scope.AggregateType).Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNoActiveProjection
	}
	return generation, err
}

// ActivateWithinTx atomically changes the active generation in the caller's
// transaction, conditional on expectedGeneration (0 means no existing row).
// Before switching it checks that the target generation has a contiguous
// committed checkpoint exactly at EVERY presently visible stream head for
// this organization and aggregate type. The domain is responsible for a
// generation-separated, deterministic Apply callback and any domain-specific
// read-model validation. This is not a cross-stream authorizing write fence:
// new events committed after the validation statement may require the new
// generation to catch up, just like any live asynchronous projector.
//
// Callers must commit the transaction to publish the switch. A rollback
// leaves the old active generation unchanged. No schema DDL happens here.
func (ProjectionGenerationStore) ActivateWithinTx(ctx context.Context, tx pgx.Tx, scope ProjectionScope, expectedGeneration, targetGeneration int) error {
	if tx == nil || !scope.valid() || expectedGeneration < 0 || targetGeneration < 1 || expectedGeneration == targetGeneration {
		return ErrInvalidEvent
	}
	// An exclusive scoped transaction lock serializes cutover against every
	// guarded RebuildShadow page, including the initially absent pointer.
	if err := projectionCutoverLockWithinTx(ctx, tx, scope, false); err != nil {
		return err
	}
	state, err := readProjectionLag(ctx, tx, scope, targetGeneration)
	if err != nil {
		return err
	}
	// Keep the strict mismatch error, but reject orphan checkpoints too.
	if state.orphanCheckpoints != 0 {
		return ErrEventGap
	}
	if state.mismatchedHeads != 0 {
		return ErrProjectionNotCaughtUp
	}
	if err := state.provenanceError(); err != nil {
		return err
	}
	if expectedGeneration == 0 {
		tag, err := tx.Exec(ctx, "INSERT INTO es_projection_active_generations(projector,org_id,aggregate_type,generation) "+
			"VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
			scope.Projector, scope.OrganizationID, scope.AggregateType, targetGeneration)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrProjectionSwitchConflict
		}
		return nil
	}
	tag, err := tx.Exec(ctx, "UPDATE es_projection_active_generations "+
		"SET generation=$5, switched_at=clock_timestamp() "+
		"WHERE projector=$1 AND org_id=$2 AND aggregate_type=$3 AND generation=$4",
		scope.Projector, scope.OrganizationID, scope.AggregateType, expectedGeneration, targetGeneration)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrProjectionSwitchConflict
	}
	return nil
}
