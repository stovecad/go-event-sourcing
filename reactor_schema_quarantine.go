package eventsourcing

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Reactor schema quarantine codes are intentionally fixed and contain
// neither event payloads, domain callback errors nor untrusted identifiers.
const (
	ReactorSchemaCodeGap         = "schema_upcast_gap"
	ReactorSchemaCodeFailed      = "schema_upcast_failed"
	ReactorSchemaCodeUnsupported = "schema_unsupported"
	ReactorSchemaCodeInvalid     = "schema_invalid"
)

// ErrReactorNotSchemaQuarantined covers missing, delivered, in-flight,
// non-quarantined, already resumed and foreign-tenant rows identically.
var ErrReactorNotSchemaQuarantined = errors.New("eventsourcing: no quarantined reactor delivery in requested scope")

func reactorSchemaErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrUpcastGap):
		return ReactorSchemaCodeGap
	case errors.Is(err, ErrUpcastFailed):
		return ReactorSchemaCodeFailed
	case errors.Is(err, ErrUnsupportedSchema):
		return ReactorSchemaCodeUnsupported
	default:
		// A failed version validator or another redacted upcast failure
		// never emits its original details to a durable error column.
		return ReactorSchemaCodeInvalid
	}
}

// ResumeReactorSchemaQuarantineWithinTx makes exactly one schema-quarantined
// delivery due for retry after the operator has repaired the pinned version
// policy. It never calls a Reactor handler or changes stored events/outbox.
//
// PLT must authenticate/authorize the CURRENT operator, tenant and stable
// reactor name, verify that the repaired schema policy is deployed, and
// append protected operator audit in the SAME caller-owned pgx.Tx. This
// helper is NOT a capability grant, public transport or generic DLQ redrive.
//
// A durable quarantine is represented using the EXISTING delivery row:
// status=pending, attempts unchanged, last_error_code fixed schema code and
// next_attempt_at=infinity. This compare-and-swap only releases that exact
// tenant-scoped state, never already delivered, inflight or dead deliveries.
// Commit and rollback remain the PLT caller's responsibility.
func ResumeReactorSchemaQuarantineWithinTx(
	ctx context.Context,
	tx pgx.Tx,
	organizationID, reactor string,
	eventID int64,
) error {
	if tx == nil || organizationID == "" || reactor == "" || len(reactor) > 128 || eventID <= 0 {
		return ErrInvalidEvent
	}
	tag, err := tx.Exec(ctx, "UPDATE es_reactor_deliveries d "+
		"SET next_attempt_at=clock_timestamp(),updated_at=clock_timestamp() "+
		"WHERE d.reactor=$1 AND d.event_id=$2 AND d.status='pending' "+
		"AND d.next_attempt_at='infinity'::timestamptz "+
		"AND d.last_error_code=ANY($4::text[]) "+
		"AND EXISTS (SELECT 1 FROM es_outbox o "+
		"JOIN es_stored_events e ON e.event_id=o.event_id "+
		"WHERE o.event_id=d.event_id AND e.org_id=$3)",
		reactor, eventID, organizationID,
		[]string{ReactorSchemaCodeGap, ReactorSchemaCodeFailed,
			ReactorSchemaCodeUnsupported, ReactorSchemaCodeInvalid})
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReactorNotSchemaQuarantined
	}
	return nil
}
