package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// LoadStreamWithinTx returns a complete, contiguous suffix of immutable
// stored history, compared with an observed authoritative stream head. It never
// runs reactors. A truly new stream (no head AND no orphan rows) remains an
// empty history for compatibility with initial aggregate commands (PLT #106).
//
// This legacy unbounded API is unsuitable for large histories: use
// ReplayAggregatePageWithinTx for bounded, resumable aggregate rebuilding.
// The caller must authorize the key and use expected-version CAS for writes.
// It reads a stable prefix up to the observed head without writer-blocking
// FOR SHARE: a later commit is intentionally not part of this read.
func (s Store) LoadStreamWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, afterVersion int64) ([]EventEnvelope, error) {
	events, _, err := s.loadStreamWithinTx(ctx, tx, key, afterVersion)
	return events, err
}

// loadStreamWithinTx also reports whether the observed head exists, including
// for empty histories. Projectors use this to avoid persisting a checkpoint
// for a stream that has never been created.
func (s Store) loadStreamWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, afterVersion int64) ([]EventEnvelope, bool, error) {
	if tx == nil || s.Registry == nil || key.OrganizationID == "" || key.AggregateType == "" || key.AggregateID == "" || afterVersion < 0 {
		return nil, false, ErrInvalidEvent
	}
	var headVersion int64
	var orphaned bool
	err := tx.QueryRow(ctx, streamHeadObservationQuery,
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&headVersion, &orphaned)
	if err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if headVersion == -1 {
		if afterVersion != 0 {
			return nil, false, fmt.Errorf("%w: stream head missing for nonzero cursor", ErrEventGap)
		}
		if orphaned {
			return nil, false, fmt.Errorf("%w: stored events without stream head", ErrEventGap)
		}
		return nil, false, nil
	}
	if afterVersion > headVersion {
		return nil, false, fmt.Errorf("%w: cursor ahead of stream head", ErrEventGap)
	}
	rows, err := tx.Query(ctx, `SELECT event_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id,server_occurred_at FROM es_stored_events
 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version>$4 AND stream_version<=$5 ORDER BY stream_version`, key.OrganizationID, key.AggregateType, key.AggregateID, afterVersion, headVersion)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var result []EventEnvelope
	expected := afterVersion + 1
	for rows.Next() {
		var e EventEnvelope
		e.Key = key
		if err = rows.Scan(&e.EventID, &e.StreamVersion, &e.Type, &e.SchemaVersion, &e.Payload, &e.CommitID, &e.Ordinal, &e.CommandID, &e.ActorID, &e.CorrelationID, &e.CausationID, &e.ServerOccurredAt); err != nil {
			return nil, false, err
		}
		if e.StreamVersion != expected {
			return nil, false, fmt.Errorf("%w: stored stream version %d, expected %d", ErrEventGap, e.StreamVersion, expected)
		}
		if err = s.Registry.Validate(Event{Type: e.Type, SchemaVersion: e.SchemaVersion, Payload: e.Payload}); err != nil {
			return nil, false, err
		}
		e.Payload = append(json.RawMessage(nil), e.Payload...)
		result = append(result, e)
		expected++
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if expected-1 != headVersion {
		return nil, false, fmt.Errorf("%w: stored stream suffix ends before head", ErrEventGap)
	}
	return result, true, nil
}
