package eventsourcing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"github.com/jackc/pgx/v5"
)

// MaxEventQueryPageEvents caps the number of events returned per query.
// Use QueryEventsPageBudgetedWithinTx for explicit byte/time limits.
const MaxEventQueryPageEvents = 128

// MaxEventQueryEventTypes caps filter entries (including repeated names).
const MaxEventQueryEventTypes = 32

// EventQueryCursor is a position in deterministic aggregate-key order,
// NOT an event commit-order cursor. EventID and server timestamps are never
// used to paginate across streams. Callers must not use this as a realtime
// change feed or durable projector/reactor checkpoint.
type EventQueryCursor struct {
	OrganizationID string
	AggregateType  string
	AggregateID    string
	StreamVersion  int64
	// FilterID prevents accidentally resuming a different filter set. It is
	// an ordinary checksum, NOT a signed capability or authorization token.
	FilterID string
}

// EventQueryFilter selects immutable stored events in one trusted organization.
// Empty aggregate type means all types; AggregateID requires AggregateType.
// Empty EventTypes selects every event type. At most MaxEventQueryEventTypes
// entries are allowed, each nonempty and at most 128 bytes. Zero min/max means unbounded;
// the limits apply independently to each aggregate's stream version.
// After must be a cursor returned by the SAME query/filter in the same
// stable read transaction. A changed filter fingerprint is rejected, but
// the cursor cannot guarantee cross-transaction commit visibility.
type EventQueryFilter struct {
	OrganizationID   string
	AggregateType    string
	AggregateID      string
	EventTypes       []string
	MinSchemaVersion int
	MaxSchemaVersion int
	MinStreamVersion int64
	MaxStreamVersion int64
	After            *EventQueryCursor
	Limit            int
}

// EventQueryPage is an immutable snapshot of one filtered history page.
// HasMore refers only to events visible in the caller's transaction snapshot.
// Next is the last RETURNED event, not the extra lookahead row.
type EventQueryPage struct {
	Events  []EventEnvelope
	Next    *EventQueryCursor
	HasMore bool
}

// queryFilterID fingerprints only query-selection options, never the cursor.
// Its purpose is accidental filter-change detection, not authenticity.
func queryFilterID(q EventQueryFilter) string {
	// EventTypes is a set; order and nil versus empty do not change a query.
	eventTypes := append([]string(nil), q.EventTypes...)
	sort.Strings(eventTypes)
	criteria, _ := json.Marshal(struct {
		OrganizationID   string
		AggregateType    string
		AggregateID      string
		EventTypes       []string
		MinSchemaVersion int
		MaxSchemaVersion int
		MinStreamVersion int64
		MaxStreamVersion int64
	}{
		q.OrganizationID, q.AggregateType, q.AggregateID, eventTypes,
		q.MinSchemaVersion, q.MaxSchemaVersion, q.MinStreamVersion, q.MaxStreamVersion,
	})
	digest := sha256.Sum256(criteria)
	return hex.EncodeToString(digest[:])
}

func validEventQueryFilter(q EventQueryFilter) bool {
	if q.OrganizationID == "" || (q.AggregateID != "" && q.AggregateType == "") ||
		q.MinSchemaVersion < 0 || q.MaxSchemaVersion < 0 ||
		(q.MaxSchemaVersion > 0 && q.MinSchemaVersion > q.MaxSchemaVersion) ||
		q.MinStreamVersion < 0 || q.MaxStreamVersion < 0 ||
		(q.MaxStreamVersion > 0 && q.MinStreamVersion > q.MaxStreamVersion) ||
		q.Limit < 1 || q.Limit > MaxEventQueryPageEvents || len(q.EventTypes) > MaxEventQueryEventTypes {
		return false
	}
	for _, typ := range q.EventTypes {
		if typ == "" || len(typ) > 128 {
			return false
		}
	}
	if q.After != nil {
		c := q.After
		if c.OrganizationID != q.OrganizationID || c.AggregateType == "" ||
			c.AggregateID == "" || c.StreamVersion < 1 ||
			(q.AggregateType != "" && c.AggregateType != q.AggregateType) ||
			(q.AggregateID != "" && c.AggregateID != q.AggregateID) ||
			c.FilterID != queryFilterID(q) {
			return false
		}
	}
	return true
}

// QueryEventsPageWithinTx returns read-only, count-bounded, tenant-scoped event
// history. It never writes events/receipts/outbox/checkpoints, runs reducers or
// invokes external effects. PLT must authorize the organization and every
// requested resource BEFORE calling; a raw organization string is not proof
// of access. Full EventEnvelope exposes payload, actor and command metadata:
// do not expose it via esctl, unauthenticated HTTP, AI/MCP or generic support.
//
// Rows are ordered by (aggregate_type, aggregate_id, stream_version), which is
// a deterministic history browse order, not global commit order. Concurrent
// commits may appear behind the cursor when each page uses a separate Read
// Committed transaction. For repeatable multi-page browsing the caller SHOULD
// reuse one REPEATABLE READ READ ONLY pgx.Tx with an application deadline.
// Query results with event type/schema filters are intentionally sparse and
// do NOT prove stream continuity or replace verified aggregate replay.
//
// The query emits only stored schema versions. Consumers can opt to upcast
// the returned EventEnvelope slice with a separately pinned Upcasters policy.
func (s Store) QueryEventsPageWithinTx(ctx context.Context, tx pgx.Tx, q EventQueryFilter) (EventQueryPage, error) {
	return s.queryEventsPageWithinTx(ctx, tx, q, nil)
}

// QueryEventsPageBudgetedWithinTx applies the existing trusted resource budget
// to historical browsing. It does not authorize the filter or turn its cursor
// into a commit feed. A budget error returns NO events or continuation cursor;
// retry with a smaller limit or an approved larger byte budget.
func (s Store) QueryEventsPageBudgetedWithinTx(ctx context.Context, tx pgx.Tx, q EventQueryFilter, budget AggregateReplayBudget) (EventQueryPage, error) {
	if !validEventQueryFilter(q) {
		return EventQueryPage{}, ErrInvalidEvent
	}
	pageCtx, cancel, limit, err := startEventPage(ctx, budget, q.Limit)
	if err != nil {
		return EventQueryPage{}, err
	}
	defer cancel()
	q.Limit = limit
	return s.queryEventsPageWithinTx(pageCtx, tx, q, &budget)
}

// Shared selection keeps the legacy and budgeted paths on the same filter,
// ordering and lookahead contract. Only the latter suppresses payloads in SQL.
const eventQuerySelection = `SELECT e.event_id,e.org_id,e.aggregate_type,e.aggregate_id,e.stream_version,
  e.event_type,e.event_schema_version,e.payload,e.commit_id,e.event_ordinal,e.command_id,
  e.actor_id,e.correlation_id,e.causation_id,e.server_occurred_at
FROM es_stored_events e
WHERE e.org_id=$1
  AND ($2::text='' OR e.aggregate_type=$2)
  AND ($3::text='' OR e.aggregate_id=$3)
  AND ($4::boolean OR e.event_type=ANY($5::text[]))
  AND ($6::integer=0 OR e.event_schema_version >= $6)
  AND ($7::integer=0 OR e.event_schema_version <= $7)
  AND ($8::bigint=0 OR e.stream_version >= $8)
  AND ($9::bigint=0 OR e.stream_version <= $9)
  AND (NOT $10::boolean OR (e.aggregate_type,e.aggregate_id,e.stream_version) >
       ($11::text,$12::text,$13::bigint))
ORDER BY e.aggregate_type,e.aggregate_id,e.stream_version LIMIT $14`

const eventQueryBudgetedSelection = `WITH selected AS MATERIALIZED (` + eventQuerySelection + `
), measured AS (
 SELECT selected.*,
   row_number() OVER (ORDER BY aggregate_type,aggregate_id,stream_version) AS page_row,
   octet_length(payload::text)::bigint AS payload_bytes,
   sum(octet_length(payload::text)::bigint) OVER (
     ORDER BY aggregate_type,aggregate_id,stream_version ROWS UNBOUNDED PRECEDING
   ) AS running_bytes
 FROM selected
)
SELECT event_id,org_id,aggregate_type,aggregate_id,stream_version,
 event_type,event_schema_version,
 CASE WHEN page_row < $14 AND payload_bytes <= $15 AND running_bytes <= $16
      THEN payload ELSE NULL::jsonb END,
 commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id,server_occurred_at
FROM measured ORDER BY aggregate_type,aggregate_id,stream_version`

func (s Store) queryEventsPageWithinTx(ctx context.Context, tx pgx.Tx, q EventQueryFilter, budget *AggregateReplayBudget) (EventQueryPage, error) {
	var page EventQueryPage
	if tx == nil || s.Registry == nil || !validEventQueryFilter(q) {
		return page, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return page, err
	}
	after := EventQueryCursor{}
	if q.After != nil {
		after = *q.After
	}
	statement := eventQuerySelection
	args := []any{
		q.OrganizationID, q.AggregateType, q.AggregateID,
		len(q.EventTypes) == 0, q.EventTypes,
		q.MinSchemaVersion, q.MaxSchemaVersion,
		q.MinStreamVersion, q.MaxStreamVersion,
		q.After != nil, after.AggregateType, after.AggregateID, after.StreamVersion, q.Limit + 1,
	}
	if budget != nil {
		statement = eventQueryBudgetedSelection
		args = append(args, budget.MaxEventBytes, budget.MaxPageBytes)
	}
	rows, err := tx.Query(ctx, statement, args...)
	if err != nil {
		return EventQueryPage{}, err
	}
	defer rows.Close()

	page.Events = make([]EventEnvelope, 0, q.Limit)
	for rows.Next() {
		if len(page.Events) == q.Limit {
			page.HasMore = true
			break
		}
		var event EventEnvelope
		if err := rows.Scan(&event.EventID, &event.Key.OrganizationID,
			&event.Key.AggregateType, &event.Key.AggregateID, &event.StreamVersion,
			&event.Type, &event.SchemaVersion, &event.Payload, &event.CommitID,
			&event.Ordinal, &event.CommandID, &event.ActorID,
			&event.CorrelationID, &event.CausationID, &event.ServerOccurredAt); err != nil {
			return EventQueryPage{}, err
		}
		// SQL NULL marks a payload suppressed by the trusted byte budget.
		// The lookahead row is never scanned or validated as a returned event.
		if budget != nil && event.Payload == nil {
			return EventQueryPage{}, ErrReplayBudgetExceeded
		}
		if event.Key.OrganizationID != q.OrganizationID {
			return EventQueryPage{}, ErrInvalidEvent
		}
		if err := s.Registry.Validate(Event{
			Type: event.Type, SchemaVersion: event.SchemaVersion, Payload: event.Payload,
		}); err != nil {
			return EventQueryPage{}, err
		}
		event.Payload = append(json.RawMessage(nil), event.Payload...)
		page.Events = append(page.Events, event)
	}
	// Close may surface a late drain or transport error after lookahead.
	rows.Close()
	if err := rows.Err(); err != nil {
		return EventQueryPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return EventQueryPage{}, err
	}
	if len(page.Events) > 0 {
		last := page.Events[len(page.Events)-1]
		page.Next = &EventQueryCursor{
			OrganizationID: last.Key.OrganizationID,
			AggregateType:  last.Key.AggregateType,
			AggregateID:    last.Key.AggregateID,
			StreamVersion:  last.StreamVersion,
			FilterID:       queryFilterID(q),
		}
	}
	return page, nil
}
