package eventsourcing

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// One statement snapshot for all scoped lag observers. Activation also
// requires an explicit checkpoint at every head, including an empty head.
type projectionLagState struct {
	ProjectionLag
	orphanCheckpoints int64
	mismatchedHeads   int64
}

type projectionLagReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

const projectionLagQuery = `WITH heads AS (
 SELECT count(*) AS streams,
  count(*) FILTER (WHERE h.head_version > COALESCE(c.last_version,0)) AS lag_streams,
  COALESCE(sum(GREATEST(h.head_version-COALESCE(c.last_version,0),0)),0)::bigint AS lag_events,
  count(*) FILTER (WHERE COALESCE(c.last_version,0)>h.head_version) AS ahead,
  count(*) FILTER (WHERE c.last_version IS DISTINCT FROM h.head_version) AS mismatched
 FROM es_stream_heads h
 LEFT JOIN es_checkpoints c
  ON c.projector=$1 AND c.generation=$2
  AND c.org_id=h.org_id AND c.aggregate_type=h.aggregate_type
  AND c.aggregate_id=h.aggregate_id
 WHERE h.org_id=$3 AND h.aggregate_type=$4
), orphan_checkpoints AS (
 SELECT count(*) AS orphan
 FROM es_checkpoints c
 LEFT JOIN es_stream_heads h
  ON h.org_id=c.org_id AND h.aggregate_type=c.aggregate_type
  AND h.aggregate_id=c.aggregate_id
 WHERE c.projector=$1 AND c.generation=$2
  AND c.org_id=$3 AND c.aggregate_type=$4 AND h.aggregate_id IS NULL
)
SELECT heads.streams,heads.lag_streams,heads.lag_events,heads.ahead,
 heads.mismatched,orphan_checkpoints.orphan
FROM heads CROSS JOIN orphan_checkpoints`

func readProjectionLag(ctx context.Context, db projectionLagReader, scope ProjectionScope, generation int) (projectionLagState, error) {
	var state projectionLagState
	if !scope.valid() || generation < 1 {
		return state, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return state, err
	}
	err := db.QueryRow(ctx, projectionLagQuery, scope.Projector, generation, scope.OrganizationID, scope.AggregateType).
		Scan(&state.Streams, &state.LaggingStreams, &state.PendingEvents, &state.AheadCheckpoints,
			&state.mismatchedHeads, &state.orphanCheckpoints)
	if err != nil {
		return projectionLagState{}, err
	}
	if err := ctx.Err(); err != nil {
		return projectionLagState{}, err
	}
	return state, nil
}

func (s projectionLagState) provenanceError() error {
	if s.AheadCheckpoints != 0 || s.orphanCheckpoints != 0 || s.LaggingStreams < 0 || s.PendingEvents < 0 {
		return fmt.Errorf("%w: invalid generation checkpoint provenance", ErrEventGap)
	}
	return nil
}
