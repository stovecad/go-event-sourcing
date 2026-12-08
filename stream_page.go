package eventsourcing

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// MaxProjectionPageEvents caps events materialized per projector transaction.
// It does not impose a byte limit per event.
const MaxProjectionPageEvents = 256

// LoadStreamPageWithinTx reads a bounded contiguous slice of a committed
// stream, with the authoritative head and matching event page observed in
// ONE PostgreSQL statement snapshot. It does NOT acquire FOR SHARE on
// es_stream_heads: a pure domain projector may run for some time without
// holding up a concurrent authoritative AppendWithinTx writer.
//
// In PostgreSQL READ COMMITTED each statement has its own MVCC snapshot;
// using two separate SELECT statements here would permit a concurrent
// append to change the visible head between those reads. This single
// LEFT JOIN LATERAL query observes head + rows at one statement snapshot,
// including when the stream is truly empty. A missing head or absent/corrupt
// event within the observed head still fails CLOSED as ErrEventGap.
//
// The caller owns tx and authorizes the stream key. READ ONLY transactions
// are supported. Event IDs identify events but are NEVER commit cursors.
// Limit is a count bound, not a byte/CPU/deadline guarantee.

func (s Store) LoadStreamPageWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, afterVersion int64, limit int) ([]EventEnvelope, error) {
	events, _, err := s.loadStreamPageSnapshotWithinTx(ctx, tx, key, afterVersion, limit, 0, 0, false)
	return events, err
}

// Both variants share the same bounded LATERAL selection and observed head.
// Legacy count-only reads avoid JSON length/window calculations altogether.
const streamPageSelectPrefix = `SELECT COALESCE(h.head_version,-1::bigint),
 COALESCE(ev.event_id,0::bigint),
 COALESCE(ev.stream_version,0::bigint),
 COALESCE(ev.event_type,''::text),
 COALESCE(ev.event_schema_version,0::integer),
`

const streamPageSelectSuffix = ` COALESCE(ev.commit_id,''::text),
 COALESCE(ev.event_ordinal,0::integer),
 COALESCE(ev.command_id,''::text),
 COALESCE(ev.actor_id,''::text),
 COALESCE(ev.correlation_id,''::text),
 COALESCE(ev.causation_id,''::text),
 COALESCE(ev.server_occurred_at,'epoch'::timestamptz),
 ` + streamOrphanExpression + `
` + streamHeadAnchor + `
LEFT JOIN LATERAL (
 SELECT e.event_id,e.stream_version,e.event_type,e.event_schema_version,e.payload,
        e.commit_id,e.event_ordinal,e.command_id,e.actor_id,e.correlation_id,
        e.causation_id,e.server_occurred_at
 FROM es_stored_events e
 WHERE e.org_id=h.org_id AND e.aggregate_type=h.aggregate_type
   AND e.aggregate_id=h.aggregate_id AND e.stream_version>$4
   AND e.stream_version<=h.head_version
 ORDER BY e.stream_version LIMIT $5
) ev ON true
ORDER BY ev.stream_version NULLS LAST`

const streamPageCountOnlyQuery = streamPageSelectPrefix + ` COALESCE(ev.payload,'null'::jsonb),
 CASE WHEN ev.event_id IS NULL THEN 0::bigint ELSE 1::bigint END,
` + streamPageSelectSuffix

// The window sees ONLY the already limited LATERAL result for this stream.
// Include rejected rows in the running size, so no later payload can
// exceed the cumulative transfer budget even if pgx drains on Close.
const streamPageBudgetedQuery = streamPageSelectPrefix + ` CASE
      WHEN ev.event_id IS NULL THEN 'null'::jsonb
      WHEN ($6::bigint>0 AND octet_length(ev.payload::text)>$6::bigint)
        OR ($7::bigint>0 AND sum(octet_length(ev.payload::text)::bigint)
            OVER (ORDER BY ev.stream_version ROWS UNBOUNDED PRECEDING)>$7::bigint)
      THEN NULL::jsonb ELSE ev.payload END,
 COALESCE(octet_length(ev.payload::text),0)::bigint,
` + streamPageSelectSuffix

// loadStreamPageSnapshotWithinTx returns BOTH the event page and its observed
// head from the SAME PostgreSQL statement/MVCC snapshot. It deliberately does
// not lock the source head. The legacy page API above preserves its existing
// missing-head error and call shape. Aggregate replay may opt into an empty,
// never-created stream at version zero, but never accepts orphaned source rows.
//
// With a byte budget, SQL suppresses JSONB exceeding either the individual
// or running cumulative JSON text size before sending rows to the client.
// The original length is still returned; any suppressed event fails the
// entire page. Limits cover payload bytes, not protocol overhead, metadata,
// reducer allocations, SQL execution memory, or JSON parsing overhead.
// Both zero budgets preserve the original unbudgeted projector API.
func (s Store) loadStreamPageSnapshotWithinTx(
	ctx context.Context, tx pgx.Tx, key AggregateKey, afterVersion int64,
	limit int, maxEventBytes, maxPageBytes int64, allowNeverCreated bool,
) ([]EventEnvelope, int64, error) {
	if tx == nil || s.Registry == nil || key.OrganizationID == "" ||
		key.AggregateType == "" || key.AggregateID == "" || afterVersion < 0 ||
		limit < 1 || limit > MaxProjectionPageEvents ||
		maxEventBytes < 0 || maxPageBytes < 0 {
		return nil, 0, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	// A single SELECT observes one committed head and a contiguous bounded
	// page. It cannot see a future head version after the page was fetched.
	// SQL CASE prevents oversized and over-budget cumulative payloads from
	// reaching the Go client, including rows drained after an early error.
	statement := streamPageCountOnlyQuery
	args := []any{key.OrganizationID, key.AggregateType, key.AggregateID, afterVersion, limit}
	if maxEventBytes > 0 || maxPageBytes > 0 {
		statement = streamPageBudgetedQuery
		args = append(args, maxEventBytes, maxPageBytes)
	}
	rows, err := tx.Query(ctx, statement, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var headVersion int64
	foundHead := false
	missingHead, orphaned := false, false
	events := make([]EventEnvelope, 0, limit)
	expected := afterVersion + 1
	var pageBytes int64
	for rows.Next() {
		var observedHead, payloadBytes int64
		var observedOrphan bool
		var e EventEnvelope
		e.Key = key
		if err := rows.Scan(&observedHead, &e.EventID, &e.StreamVersion, &e.Type,
			&e.SchemaVersion, &e.Payload, &payloadBytes, &e.CommitID,
			&e.Ordinal, &e.CommandID, &e.ActorID, &e.CorrelationID,
			&e.CausationID, &e.ServerOccurredAt, &observedOrphan); err != nil {
			return nil, 0, err
		}
		if observedHead == -1 {
			if foundHead || missingHead || e.EventID != 0 {
				return nil, 0, fmt.Errorf("%w: inconsistent missing-head row", ErrEventGap)
			}
			missingHead, orphaned = true, observedOrphan
			continue
		}
		if missingHead || observedOrphan {
			return nil, 0, fmt.Errorf("%w: inconsistent stream observation", ErrEventGap)
		}
		if !foundHead {
			foundHead = true
			headVersion = observedHead
			if afterVersion > headVersion {
				return nil, 0, fmt.Errorf("%w: cursor ahead of observed stream head", ErrEventGap)
			}
		} else if observedHead != headVersion {
			return nil, 0, fmt.Errorf("%w: inconsistent stream head", ErrEventGap)
		}
		if e.EventID == 0 {
			if len(events) != 0 {
				return nil, 0, fmt.Errorf("%w: null row after events", ErrEventGap)
			}
			continue
		}
		if e.EventID < 0 || e.StreamVersion != expected ||
			e.StreamVersion > headVersion {
			return nil, 0, fmt.Errorf("%w: noncontiguous event version", ErrEventGap)
		}
		if payloadBytes < 1 || ((maxEventBytes > 0 || maxPageBytes > 0) && e.Payload == nil) ||
			(maxEventBytes > 0 && payloadBytes > maxEventBytes) ||
			(maxPageBytes > 0 && payloadBytes > maxPageBytes-pageBytes) {
			return nil, 0, ErrReplayBudgetExceeded
		}
		pageBytes += payloadBytes
		if err := s.Registry.Validate(Event{Type: e.Type, SchemaVersion: e.SchemaVersion, Payload: e.Payload}); err != nil {
			return nil, 0, err
		}
		e.Payload = append(e.Payload[:0:0], e.Payload...)
		events = append(events, e)
		expected++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if !foundHead {
		if !missingHead || !allowNeverCreated || afterVersion != 0 {
			return nil, 0, fmt.Errorf("%w: missing stream head", ErrEventGap)
		}
		if orphaned {
			return nil, 0, fmt.Errorf("%w: orphaned events without stream head", ErrEventGap)
		}
		return nil, 0, nil
	}
	if expected-1 < headVersion && len(events) < limit {
		return nil, 0, fmt.Errorf("%w: missing terminal stored event", ErrEventGap)
	}
	return events, headVersion, nil
}
