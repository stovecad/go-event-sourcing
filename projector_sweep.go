package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// MaxProjectionSweepStreams caps stream keys scanned per call.
const MaxProjectionSweepStreams = 64

// ProjectionSweepPage records projector progress, not a domain event.
// NextAfterAggregateID is the keyset cursor for this scan pass.
type ProjectionSweepPage struct {
	NextAfterAggregateID string
	ScannedStreams       int
	AppliedEvents        int
	EndOfPass            bool
}

// ProjectionStreamError identifies the stream whose page failed during a
// sweep, catch-up, or shadow replay. Use errors.As to inspect the stream
// key. Error returns the cause's message without adding stream identifiers.
type ProjectionStreamError struct {
	Key AggregateKey
	err error
}

func (e *ProjectionStreamError) Error() string {
	if e.err == nil {
		return "eventsourcing: projection stream failed"
	}
	return e.err.Error()
}

// Unwrap returns the error from the failed projection page.
func (e *ProjectionStreamError) Unwrap() error { return e.err }

// SweepPendingPage discovers a bounded page of lagging streams for an
// authorized organization and applies a bounded event page to each stream.
// It never uses event_id allocation order as a commit cursor.
//
// Each successful per-stream page commits its read model and checkpoint in
// one transaction. On failure, the returned cursor points only past streams
// whose transactions committed; restarting from the empty cursor is also
// safe because checkpoints prevent duplicate projection. A failed stream page
// returns a *ProjectionStreamError identifying that stream.
//
// New commits behind the cursor require a new pass starting at "".
// EndOfPass does not imply permanent catch-up during concurrent writes.
func (p Projector) SweepPendingPage(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope ProjectionScope,
	afterAggregateID string,
	streamLimit int,
	eventLimit int,
) (ProjectionSweepPage, error) {
	return p.sweepPendingPage(ctx, pool, scope, afterAggregateID, streamLimit, eventLimit, false)
}

func (p Projector) sweepPendingPage(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope ProjectionScope,
	afterAggregateID string,
	streamLimit, eventLimit int,
	shadow bool,
) (ProjectionSweepPage, error) {
	progress := ProjectionSweepPage{NextAfterAggregateID: afterAggregateID}
	if pool == nil || !scope.valid() || scope.Projector != p.Name ||
		scope.AggregateType != p.AggregateType || p.Generation <= 0 ||
		p.Apply == nil || streamLimit < 1 || streamLimit > MaxProjectionSweepStreams ||
		eventLimit < 1 || eventLimit > MaxProjectionPageEvents {
		return progress, ErrInvalidEvent
	}
	pending := "h.head_version>COALESCE(c.last_version,0)"
	if shadow {
		pending = "(c.last_version IS NULL OR h.head_version>c.last_version)"
	}

	// Release the query and connection before beginning per-stream
	// transactions; this works even when pool.MaxConns is one.
	rows, err := pool.Query(ctx, "SELECT h.aggregate_id FROM es_stream_heads h "+
		"LEFT JOIN es_checkpoints c ON c.projector=$1 AND c.generation=$2 "+
		"AND c.org_id=h.org_id AND c.aggregate_type=h.aggregate_type AND c.aggregate_id=h.aggregate_id "+
		"WHERE h.org_id=$3 AND h.aggregate_type=$4 AND h.aggregate_id>$5 "+
		"AND "+pending+" "+
		"ORDER BY h.aggregate_id LIMIT $6",
		scope.Projector, p.Generation, scope.OrganizationID,
		scope.AggregateType, afterAggregateID, streamLimit)
	if err != nil {
		return progress, err
	}
	keys := make([]string, 0, streamLimit)
	for rows.Next() {
		var aggregateID string
		if err := rows.Scan(&aggregateID); err != nil {
			rows.Close()
			return progress, err
		}
		keys = append(keys, aggregateID)
	}
	rows.Close()
	err = rows.Err()
	if err != nil {
		return progress, err
	}

	progress.EndOfPass = len(keys) < streamLimit
	for _, aggregateID := range keys {
		key := AggregateKey{
			OrganizationID: scope.OrganizationID,
			AggregateType:  scope.AggregateType,
			AggregateID:    aggregateID,
		}
		n, err := p.projectStreamPage(ctx, pool, key, eventLimit, shadow)
		if err != nil {
			progress.EndOfPass = false
			return progress, &ProjectionStreamError{Key: key, err: err}
		}
		progress.ScannedStreams++
		progress.AppliedEvents += n
		progress.NextAfterAggregateID = aggregateID
	}
	return progress, nil
}
