package eventsourcing

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var ErrStreamNotFound = errors.New("eventsourcing: stream does not exist")

// HistoryEntry deliberately omits the payload, actor and command metadata.
// It is suitable for internal operator inspection of an authorized stream.
type HistoryEntry struct {
	EventID       int64
	StreamVersion int64
	Type          string
	SchemaVersion int
	OccurredAt    time.Time
}

type HistoryPage struct {
	HeadVersion      int64
	AfterVersion     int64
	NextAfterVersion int64
	Events           []HistoryEntry
	Complete         bool
}

// InspectHistoryPageWithinTx retrieves a bounded metadata-only history page.
// The caller owns the transaction and authorizes the aggregate key. For a
// stable view across pages, use one REPEATABLE READ READ ONLY transaction.
// This is not a typed domain replay; consumers must register their own event
// validators and reducers for that purpose.
func InspectHistoryPageWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, afterVersion int64, limit int) (HistoryPage, error) {
	page := HistoryPage{AfterVersion: afterVersion, NextAfterVersion: afterVersion}
	if tx == nil || !validOperatorKey(key) || afterVersion < 0 || limit < 1 || limit > MaxProjectionPageEvents {
		return page, ErrInvalidEvent
	}
	err := tx.QueryRow(ctx, "SELECT head_version FROM es_stream_heads "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&page.HeadVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return page, ErrStreamNotFound
	}
	if err != nil {
		return page, err
	}
	if afterVersion > page.HeadVersion {
		return page, ErrInvalidEvent
	}
	rows, err := tx.Query(ctx, "SELECT event_id,stream_version,event_type,event_schema_version,server_occurred_at "+
		"FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 "+
		"AND stream_version>$4 AND stream_version<=$5 ORDER BY stream_version LIMIT $6",
		key.OrganizationID, key.AggregateType, key.AggregateID,
		afterVersion, page.HeadVersion, limit)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	page.Events = make([]HistoryEntry, 0, limit)
	for rows.Next() {
		var entry HistoryEntry
		if err := rows.Scan(&entry.EventID, &entry.StreamVersion, &entry.Type, &entry.SchemaVersion, &entry.OccurredAt); err != nil {
			return page, err
		}
		if entry.StreamVersion != page.NextAfterVersion+1 {
			return page, fmt.Errorf("%w: history version gap", ErrEventGap)
		}
		page.Events = append(page.Events, entry)
		page.NextAfterVersion = entry.StreamVersion
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	if page.NextAfterVersion < page.HeadVersion && len(page.Events) < limit {
		return page, fmt.Errorf("%w: missing terminal stored events", ErrEventGap)
	}
	page.Complete = page.NextAfterVersion == page.HeadVersion
	return page, nil
}

// StreamStructure contains a structural integrity check against the committed
// stream head. It does not validate event payloads or replay domain logic.
type StreamStructure struct {
	HeadVersion  int64
	StoredEvents int64
	FirstVersion int64
	LastVersion  int64
	Contiguous   bool
}

// CheckStreamStructureWithinTx compares the head with all stored versions in a
// single statement snapshot, including in a READ COMMITTED transaction.
func CheckStreamStructureWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey) (StreamStructure, error) {
	var result StreamStructure
	if tx == nil || !validOperatorKey(key) {
		return result, ErrInvalidEvent
	}
	err := tx.QueryRow(ctx, `SELECT h.head_version, s.stored_events, s.first_version, s.last_version
FROM es_stream_heads h
CROSS JOIN LATERAL (
 SELECT COUNT(*) AS stored_events, COALESCE(MIN(e.stream_version),0) AS first_version,
        COALESCE(MAX(e.stream_version),0) AS last_version
 FROM es_stored_events e
 WHERE e.org_id=h.org_id AND e.aggregate_type=h.aggregate_type AND e.aggregate_id=h.aggregate_id
) s
WHERE h.org_id=$1 AND h.aggregate_type=$2 AND h.aggregate_id=$3`,
		key.OrganizationID, key.AggregateType, key.AggregateID).
		Scan(&result.HeadVersion, &result.StoredEvents, &result.FirstVersion, &result.LastVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, ErrStreamNotFound
	}
	if err != nil {
		return result, err
	}
	result.Contiguous = result.StoredEvents == result.HeadVersion &&
		((result.HeadVersion == 0 && result.FirstVersion == 0 && result.LastVersion == 0) ||
			(result.HeadVersion > 0 && result.FirstVersion == 1 && result.LastVersion == result.HeadVersion))
	if !result.Contiguous {
		return result, ErrEventGap
	}
	return result, nil
}

func validOperatorKey(key AggregateKey) bool {
	return key.OrganizationID != "" && key.AggregateType != "" && key.AggregateID != ""
}

// ProjectionLag describes an observed, tenant-scoped projector generation.
// Newly committed events may appear immediately after this query.
type ProjectionLag struct {
	Streams          int64
	LaggingStreams   int64
	PendingEvents    int64
	AheadCheckpoints int64
}

func InspectProjectionLagWithinTx(ctx context.Context, tx pgx.Tx, scope ProjectionScope, generation int) (ProjectionLag, error) {
	if tx == nil {
		return ProjectionLag{}, ErrInvalidEvent
	}
	state, err := readProjectionLag(ctx, tx, scope, generation)
	if err != nil {
		return ProjectionLag{}, err
	}
	return state.ProjectionLag, state.provenanceError()
}

// DeadLetterEntry contains only operational metadata (never event payloads).
type DeadLetterEntry struct {
	EventID   int64
	Key       AggregateKey
	Type      string
	Attempts  int
	ErrorCode string
	UpdatedAt time.Time
}

// ListDeadLettersWithinTx pages through a named reactor's dead deliveries
// in one trusted organization. Event IDs are only a pagination key here,
// not a commit-order cursor or watermark for newly delivered events.
func ListDeadLettersWithinTx(ctx context.Context, tx pgx.Tx, organizationID, reactor string, afterEventID int64, limit int) ([]DeadLetterEntry, error) {
	if tx == nil || organizationID == "" || reactor == "" || afterEventID < 0 ||
		limit < 1 || limit > MaxProjectionPageEvents {
		return nil, ErrInvalidEvent
	}
	rows, err := tx.Query(ctx, "SELECT d.event_id,e.aggregate_type,e.aggregate_id,e.event_type,d.attempts,d.last_error_code,d.updated_at "+
		"FROM es_reactor_deliveries d JOIN es_stored_events e ON e.event_id=d.event_id "+
		"WHERE d.reactor=$1 AND d.status='dead' AND e.org_id=$2 AND d.event_id>$3 "+
		"ORDER BY d.event_id LIMIT $4", reactor, organizationID, afterEventID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]DeadLetterEntry, 0, limit)
	for rows.Next() {
		var item DeadLetterEntry
		item.Key.OrganizationID = organizationID
		if err := rows.Scan(&item.EventID, &item.Key.AggregateType, &item.Key.AggregateID,
			&item.Type, &item.Attempts, &item.ErrorCode, &item.UpdatedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
