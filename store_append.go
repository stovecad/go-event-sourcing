package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	maxAppendBatchEvents = 256
	maxAppendBatchBytes  = 16 << 20
)

const appendBatchSQLStart = `WITH batch AS MATERIALIZED (
 SELECT event_type,schema_version,raw_payload::jsonb AS payload,position
 FROM `

const insertAppendBatch = appendBatchSQLStart + `unnest($11::text[],$12::integer[],$13::text[])
 WITH ORDINALITY AS input(event_type,schema_version,raw_payload,position)` + appendBatchSQLEnd

const insertAppendSingle = appendBatchSQLStart + `(VALUES ($11::text,$12::integer,$13::text,1::bigint))
 AS input(event_type,schema_version,raw_payload,position)` + appendBatchSQLEnd

const appendBatchSQLEnd = `
), rejected AS MATERIALIZED (
 SELECT 1 FROM batch WHERE octet_length(payload::text)>$14::bigint LIMIT 1
), inserted AS (
 INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,
                              payload,commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id)
 SELECT $1,$2,$3,$4::bigint+position,event_type,schema_version,payload,$6,
        ($5::bigint+position-1)::integer,$7,$8,$9,$10
 FROM batch
 WHERE NOT EXISTS (SELECT 1 FROM rejected)
 ORDER BY position
 RETURNING event_id,event_ordinal,server_occurred_at
)
SELECT event_id,event_ordinal,server_occurred_at,false AS over_limit FROM inserted
UNION ALL
SELECT 0,0,statement_timestamp(),true FROM rejected
ORDER BY event_ordinal`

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
		check, err := s.Registry.validateForAppend(ev)
		if err != nil {
			return nil, err
		}
		if check != nil {
			if err := validateTypedAppendJSONB(ctx, tx, ev.Payload, check); err != nil {
				return nil, err
			}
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
	stored := make([]EventEnvelope, len(events))
	for start := 0; start < len(events); {
		end := start + appendBatchSize(events[start:])
		if err := appendBatchWithinTx(ctx, tx, key, meta, current+int64(start), nextOrdinal+start, events[start:end], stored[start:end]); err != nil {
			return nil, err
		}
		start = end
	}
	if _, err := tx.Exec(ctx, `UPDATE es_stream_heads SET head_version=$4 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID, current+int64(len(events))); err != nil {
		return nil, err
	}
	return stored, nil
}

// Allow a large input on its own because only the stored JSONB size controls
// admission. Splitting here bounds the combined size of the array arguments.
func appendBatchSize(events []Event) int {
	count := min(len(events), maxAppendBatchEvents)
	remaining := maxAppendBatchBytes
	for i, event := range events[:count] {
		size := len(event.Type) + len(event.Payload)
		if i > 0 && size > remaining {
			return i
		}
		remaining -= size
	}
	return count
}

func appendBatchWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, meta EventMetadata, current int64, nextOrdinal int, events []Event, stored []EventEnvelope) error {
	// Keep the original pgx array and diagnostic for an out-of-range version.
	single := len(events) == 1 && events[0].SchemaVersion <= math.MaxInt32
	query := insertAppendBatch
	var typesParam, versionsParam, payloadsParam any
	if single {
		query = insertAppendSingle
		event := events[0]
		typesParam, versionsParam, payloadsParam = event.Type, event.SchemaVersion, string(event.Payload)
	} else {
		types := make([]string, len(events))
		versions := make([]int64, len(events))
		payloads := make([]string, len(events))
		var maxVersion int
		for i, event := range events {
			types[i], versions[i], payloads[i] = event.Type, int64(event.SchemaVersion), string(event.Payload)
			maxVersion = max(maxVersion, event.SchemaVersion)
		}
		typesParam, versionsParam, payloadsParam = types, versions, payloads
		if maxVersion > math.MaxInt32 {
			legacy := make([]int, len(events))
			for i, event := range events {
				legacy[i] = event.SchemaVersion
			}
			versionsParam = legacy
		}
	}
	rows, err := tx.Query(ctx, query, key.OrganizationID, key.AggregateType, key.AggregateID,
		current, int64(nextOrdinal), meta.CommitID, meta.CommandID, meta.ActorID, meta.CorrelationID, meta.CausationID,
		typesParam, versionsParam, payloadsParam, MaxAggregateReplayEventBytes)
	if err != nil {
		return err
	}
	defer rows.Close()

	var id int64
	var ordinal int
	var occurred time.Time
	var overLimit bool
	fields := []any{&id, &ordinal, &occurred, &overLimit}
	var resultErr error
	i := 0
	for rows.Next() {
		if err := rows.Scan(fields...); err != nil {
			return err
		}
		if overLimit {
			resultErr = ErrReplayBudgetExceeded
			break
		}
		if i == len(events) || ordinal != nextOrdinal+i {
			resultErr = fmt.Errorf("%w: unexpected event ordinal from batch insert", ErrEventGap)
			break
		}
		event := events[i]
		stored[i] = EventEnvelope{
			EventID: id, Key: key, StreamVersion: current + int64(i) + 1,
			Type: event.Type, SchemaVersion: event.SchemaVersion, Payload: append(json.RawMessage(nil), event.Payload...),
			CommitID: meta.CommitID, Ordinal: ordinal, CommandID: meta.CommandID, ActorID: meta.ActorID,
			CorrelationID: meta.CorrelationID, CausationID: meta.CausationID, ServerOccurredAt: occurred,
		}
		i++
	}
	// Finish the statement before interpreting its result. In particular a
	// statement trigger can fail even when the admission check refused a row.
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if resultErr != nil {
		return resultErr
	}
	if i == 0 {
		return pgx.ErrNoRows
	}
	if i != len(events) {
		return fmt.Errorf("%w: incomplete batch insert", ErrEventGap)
	}
	// Keep outbox insertion in a separate statement so policies and triggers
	// can read the staged events through the caller's transaction.
	var tag pgconn.CommandTag
	if single {
		tag, err = tx.Exec(ctx, `INSERT INTO es_outbox(event_id) VALUES($1)`, stored[0].EventID)
	} else {
		ids := make([]int64, len(stored))
		for i, envelope := range stored {
			ids[i] = envelope.EventID
		}
		tag, err = tx.Exec(ctx, `INSERT INTO es_outbox(event_id)
SELECT event_id FROM unnest($1::bigint[]) WITH ORDINALITY AS batch(event_id,position)
ORDER BY position`, ids)
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(events)) {
		return fmt.Errorf("%w: incomplete outbox batch insert", ErrEventGap)
	}
	return nil
}
