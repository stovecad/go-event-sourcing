package eventsourcing

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// These helpers run inside TickOnce's ONE caller-owned claim transaction.
// They never COMMIT, open another transaction or execute a user handler.
// Keep the exact SQL predicates and statement order when refactoring here.

// The statement-stable cutoff permits a lease_until index range. A lease
// expiring during the statement is eligible on a later tick. The numeric
// event_id order is unchanged, but the expression prevents an ordered PK
// walk through the entire historical delivery table. Keep the tenant,
// attempt and row-lock predicates in the candidate SELECT.
const reactorExpireExhaustedLeasesQuery = `WITH expired AS (
 SELECT d.reactor,d.event_id FROM es_reactor_deliveries d
 JOIN es_stored_events e ON e.event_id=d.event_id
 WHERE e.org_id=$3 AND d.reactor=$1 AND d.status='inflight'
 AND d.attempts >= $2 AND d.lease_until <= statement_timestamp()
 ORDER BY (d.event_id + 0) LIMIT $4 FOR UPDATE OF d SKIP LOCKED
)
UPDATE es_reactor_deliveries d
SET status='dead',lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp(),last_error_code='lease_exhausted'
FROM expired x WHERE d.reactor=x.reactor AND d.event_id=x.event_id`

// expireExhaustedReactorLeasesWithinTx marks expired, attempt-exhausted
// inflight deliveries dead before selecting the next due delivery.
func (r Reactor) expireExhaustedReactorLeasesWithinTx(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, reactorExpireExhaustedLeasesQuery,
		r.Name, r.MaxAttempts, r.OrganizationID, maxReactorSeedBatch)
	return err
}

// claimDueReactorDeliveryWithinTx SKIP LOCKED-selects a due event and then
// records the new lease in the same transaction. pgx.ErrNoRows means there
// was no due delivery; TickOnce still commits the preceding seeding work.
func (r Reactor) claimDueReactorDeliveryWithinTx(ctx context.Context, tx pgx.Tx, token string) (int64, int, error) {
	var eventID int64
	var previousAttempts int
	err := tx.QueryRow(ctx, "SELECT d.event_id,d.attempts FROM es_reactor_deliveries d "+
		"JOIN es_stored_events e ON e.event_id=d.event_id "+
		"WHERE e.org_id=$3 AND d.reactor=$1 AND d.attempts < $2 AND "+
		"((d.status='pending' AND d.next_attempt_at <= clock_timestamp()) OR "+
		"(d.status='inflight' AND d.lease_until <= clock_timestamp())) "+
		"ORDER BY d.next_attempt_at,d.event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED",
		r.Name, r.MaxAttempts, r.OrganizationID).Scan(&eventID, &previousAttempts)
	if err != nil {
		return 0, 0, err
	}
	tag, err := tx.Exec(ctx, "UPDATE es_reactor_deliveries "+
		"SET status='inflight', attempts=attempts+1, lease_token=$3, "+
		"lease_until=clock_timestamp()+($4::bigint * interval '1 millisecond'), "+
		"updated_at=clock_timestamp() "+
		"WHERE reactor=$1 AND event_id=$2",
		r.Name, eventID, token, r.LeaseDuration.Milliseconds())
	if err != nil {
		return 0, 0, err
	}
	if tag.RowsAffected() != 1 {
		return 0, 0, ErrReactorLeaseLost
	}
	return eventID, previousAttempts, nil
}

// loadClaimedReactorEnvelopeWithinTx reads the committed source only for the
// trusted tenant and event ID, while its delivery lease is still uncommitted.
func (r Reactor) loadClaimedReactorEnvelopeWithinTx(ctx context.Context, tx pgx.Tx, eventID int64) (EventEnvelope, error) {
	var envelope EventEnvelope
	err := tx.QueryRow(ctx, "SELECT event_id,org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,"+
		"commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id,server_occurred_at "+
		"FROM es_stored_events WHERE event_id=$1 AND org_id=$2", eventID, r.OrganizationID).
		Scan(&envelope.EventID, &envelope.Key.OrganizationID, &envelope.Key.AggregateType,
			&envelope.Key.AggregateID, &envelope.StreamVersion, &envelope.Type,
			&envelope.SchemaVersion, &envelope.Payload, &envelope.CommitID,
			&envelope.Ordinal, &envelope.CommandID, &envelope.ActorID,
			&envelope.CorrelationID, &envelope.CausationID, &envelope.ServerOccurredAt)
	return envelope, err
}

// validateAndUpcastClaimedReactorEnvelope keeps schema checking and the
// optional pinned upcast inside the claim transaction, before any handler.
func (r Reactor) validateAndUpcastClaimedReactorEnvelope(envelope EventEnvelope) (EventEnvelope, error, error) {
	originalErr := r.Store.Registry.Validate(Event{
		Type: envelope.Type, SchemaVersion: envelope.SchemaVersion, Payload: envelope.Payload,
	})
	schemaErr := originalErr
	if schemaErr == nil {
		envelope.Payload = append(envelope.Payload[:0:0], envelope.Payload...)
		if r.Upcasters != nil {
			envelope, schemaErr = r.Upcasters.UpcastEnvelope(envelope)
		}
	}
	return envelope, originalErr, schemaErr
}

// quarantineClaimedReactorSchemaWithinTx resets the speculative attempt and
// parks a broken schema as non-due. TickOnce owns the following COMMIT.
func (r Reactor) quarantineClaimedReactorSchemaWithinTx(ctx context.Context, tx pgx.Tx, eventID int64, token string, previousAttempts int, schemaErr error) (string, error) {
	code := reactorSchemaErrorCode(schemaErr)
	tag, quarantineErr := tx.Exec(ctx, "UPDATE es_reactor_deliveries "+
		"SET status='pending',attempts=$4,lease_token=NULL,lease_until=NULL,"+
		"next_attempt_at='infinity'::timestamptz,last_error_code=$5,"+
		"updated_at=clock_timestamp() "+
		"WHERE reactor=$1 AND event_id=$2 AND lease_token=$3 "+
		"AND status='inflight' "+
		"AND EXISTS (SELECT 1 FROM es_stored_events e WHERE e.event_id=$2 AND e.org_id=$6)",
		r.Name, eventID, token, previousAttempts, code, r.OrganizationID)
	if quarantineErr != nil {
		return "", quarantineErr
	}
	if tag.RowsAffected() != 1 {
		return "", ErrReactorLeaseLost
	}
	return code, nil
}
