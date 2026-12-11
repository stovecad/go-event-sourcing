package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// AppendWithinTx appends contiguous stream events and matching outbox rows in
// the caller-owned pgx.Tx. ExpectedVersion CAS is serialized by row lock.
// The caller MUST insert its receipt and any PLT authorization fence in the
// SAME transaction before COMMIT. On error the caller MUST ROLLBACK.
// A nil Registry with otherwise valid arguments returns ErrUnsupportedSchema
// before SQL, preserving the existing Registry.Validate error identity.
// Payloads whose PostgreSQL JSONB text exceeds MaxAggregateReplayEventBytes
// return ErrReplayBudgetExceeded so new events can be read by budgeted APIs.
func (s Store) AppendWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, expected ExpectedVersion, meta EventMetadata, events []Event) ([]EventEnvelope, error) {
	if tx == nil || key.OrganizationID == "" || key.AggregateType == "" || key.AggregateID == "" || int64(expected) < 0 || meta.CommitID == "" || meta.CommandID == "" || meta.ActorID == "" || len(events) == 0 {
		return nil, ErrInvalidEvent
	}
	for _, ev := range events {
		if err := s.Registry.Validate(ev); err != nil {
			return nil, err
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0) ON CONFLICT DO NOTHING`, key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		return nil, err
	}
	var current int64
	if err := tx.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 FOR UPDATE`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&current); err != nil {
		return nil, err
	}
	if current != int64(expected) {
		return nil, ErrVersionConflict
	}
	// One caller-owned transaction can append multiple aggregate streams under
	// one commit ID; allocate event ordinals globally across that commit.
	var nextOrdinal int
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(event_ordinal), -1) + 1 FROM es_stored_events WHERE commit_id=$1`, meta.CommitID).Scan(&nextOrdinal); err != nil {
		return nil, err
	}
	stored := make([]EventEnvelope, 0, len(events))
	for i, ev := range events {
		ordinal := nextOrdinal + i
		var id int64
		var occurred time.Time
		version := current + int64(i) + 1
		err := tx.QueryRow(ctx, `INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id)
 SELECT $1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11,$12,$13
 WHERE octet_length($7::jsonb::text) <= $14::bigint
 RETURNING event_id,server_occurred_at`, key.OrganizationID, key.AggregateType, key.AggregateID,
			version, ev.Type, ev.SchemaVersion, string(ev.Payload), meta.CommitID, ordinal, meta.CommandID,
			meta.ActorID, meta.CorrelationID, meta.CausationID, MaxAggregateReplayEventBytes).Scan(&id, &occurred)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrReplayBudgetExceeded
		}
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO es_outbox(event_id) VALUES($1)`, id); err != nil {
			return nil, err
		}
		stored = append(stored, EventEnvelope{EventID: id, Key: key, StreamVersion: version, Type: ev.Type, SchemaVersion: ev.SchemaVersion, Payload: append(json.RawMessage(nil), ev.Payload...), CommitID: meta.CommitID, Ordinal: ordinal, CommandID: meta.CommandID, ActorID: meta.ActorID, CorrelationID: meta.CorrelationID, CausationID: meta.CausationID, ServerOccurredAt: occurred})
	}
	if _, err := tx.Exec(ctx, `UPDATE es_stream_heads SET head_version=$4 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID, current+int64(len(events))); err != nil {
		return nil, err
	}
	return stored, nil
}
