package eventsourcing

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// A seed tick scans at most this many committed, tenant-scoped source event
// identities, regardless of historical outbox/receipt size. It inserts at
// most maxReactorSeedBatch new delivery rows (defined in reactor.go).
//
// The source scan has an index matching (org_id,event_id). The cursor is a
// CYCLIC SCAN POSITION, not a commit watermark: a full pass wraps to zero,
// ensuring lower event IDs that commit late are discovered on later passes.
const maxReactorSeedScanEvents = 2048

const reactorSeedPageQuery = `WITH source_page AS MATERIALIZED (
 SELECT e.event_id,e.event_type
 FROM es_stored_events e
 WHERE e.org_id=$1 AND e.event_id>$2
 ORDER BY e.event_id
 LIMIT $3
)
SELECT s.event_id,s.event_type,(d.event_id IS NULL)
FROM source_page s
LEFT JOIN LATERAL (
 SELECT d.event_id FROM es_reactor_deliveries d
 WHERE d.reactor=$4 AND d.event_id=s.event_id
 LIMIT 1
) d ON true
ORDER BY s.event_id`

// ReactorSeedScanReport is per-tick, tenant-safe operational metadata. These
// counts are source identities scanned and new delivery rows inserted, not
// event payload bytes or externally executed side effects.
type ReactorSeedScanReport struct {
	Scanned  int
	Inserted int
	Wrapped  bool
	Deferred bool // another worker currently holds the same seed cursor lock
	Disabled bool // explicit trusted OPS emergency-stop setting
}

// seedReactorDeliveriesWithinTx performs bounded discovery in the SAME tx as
// the caller's subsequent due-delivery claim. It never commits independently.
// All cursor movement and inserts roll back together. No global event_id
// watermark is used to skip late commits: the cursor wraps after every pass.
//
// This cursor coordinates only source discovery. Concurrent workers may
// still SKIP LOCKED-claim ALREADY seeded due deliveries in the same reactor.
// The row lock is short-lived; no external handler executes within this tx.
func seedReactorDeliveriesWithinTx(
	ctx context.Context, tx pgx.Tx, r Reactor,
) (ReactorSeedScanReport, error) {
	var report ReactorSeedScanReport
	if r.DisableHistoricalSeeding {
		report.Disabled = true
		return report, nil
	}
	if tx == nil || r.OrganizationID == "" || r.Name == "" ||
		len(r.Name) > 128 || len(r.EventTypes) == 0 {
		return report, ErrInvalidEvent
	}
	// Cursor is scoped to trusted tenant AND reactor name. For concurrent
	// first ticks, only the winner can acquire the row; others skip seeding.
	if _, err := tx.Exec(ctx, "INSERT INTO es_reactor_seed_cursors(org_id,reactor) "+
		"VALUES($1,$2) ON CONFLICT DO NOTHING",
		r.OrganizationID, r.Name); err != nil {
		return report, err
	}
	var afterID int64
	err := tx.QueryRow(ctx, "SELECT after_event_id FROM es_reactor_seed_cursors "+
		"WHERE org_id=$1 AND reactor=$2 FOR UPDATE SKIP LOCKED",
		r.OrganizationID, r.Name).Scan(&afterID)
	if errors.Is(err, pgx.ErrNoRows) {
		report.Deferred = true
		return report, nil
	}
	if err != nil {
		return report, err
	}
	// MATERIALIZED bounds source identities to 2048. A plain LEFT JOIN
	// still permits a generic prepared PostgreSQL plan to hash/seq-scan
	// ALL historical es_reactor_deliveries (measured at 100k/1m records).
	// The correlated LATERAL LIMIT 1 keeps delivery lookup PER source ID,
	// using the existing (reactor,event_id) PK, without reading old receipt
	// history. LIMIT 1 is semantically exact because the PK is unique.
	// See opt-in PG16 generic/custom EXPLAIN regression in #156.
	rows, err := tx.Query(ctx, reactorSeedPageQuery,
		r.OrganizationID, afterID, maxReactorSeedScanEvents, r.Name)
	if err != nil {
		return report, err
	}
	types := make(map[string]struct{}, len(r.EventTypes))
	for _, eventType := range r.EventTypes {
		types[eventType] = struct{}{}
	}
	newIDs := make([]int64, 0, maxReactorSeedBatch)
	lastID := afterID
	batchFull := false
	for rows.Next() {
		var eventID int64
		var eventType string
		var missing bool
		if err := rows.Scan(&eventID, &eventType, &missing); err != nil {
			rows.Close()
			return report, err
		}
		if eventID <= lastID {
			rows.Close()
			return report, ErrEventGap
		}
		lastID = eventID
		report.Scanned++
		if _, subscribed := types[eventType]; subscribed && missing {
			newIDs = append(newIDs, eventID)
			if len(newIDs) == maxReactorSeedBatch {
				batchFull = true
				break
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return report, err
	}
	if len(newIDs) > 0 {
		// Re-check canonical tenant/type/outbox in SQL rather than trusting
		// the cursor or the in-memory ID list as a privilege grant.
		tag, err := tx.Exec(ctx, "INSERT INTO es_reactor_deliveries(reactor,event_id) "+
			"SELECT $1,e.event_id FROM es_stored_events e "+
			"JOIN es_outbox o ON o.event_id=e.event_id "+
			"WHERE e.org_id=$2 AND e.event_id=ANY($3::bigint[]) "+
			"AND e.event_type=ANY($4::text[]) "+
			"ON CONFLICT DO NOTHING",
			r.Name, r.OrganizationID, newIDs, r.EventTypes)
		if err != nil {
			return report, err
		}
		report.Inserted = int(tag.RowsAffected())
	}
	nextID := lastID
	// All remaining currently visible rows were exhausted, OR the cursor
	// was already past the highest visible ID. Wrap now; late low-ID
	// commits get another chance on a future TickOnce. A full page needs
	// a subsequent tick to verify end-of-pass.
	if !batchFull && report.Scanned < maxReactorSeedScanEvents {
		nextID = 0
		report.Wrapped = true
	}
	tag, err := tx.Exec(ctx, "UPDATE es_reactor_seed_cursors "+
		"SET after_event_id=$3,updated_at=clock_timestamp() "+
		"WHERE org_id=$1 AND reactor=$2",
		r.OrganizationID, r.Name, nextID)
	if err != nil {
		return report, err
	}
	if tag.RowsAffected() != 1 {
		return report, ErrEventGap
	}
	return report, nil
}
