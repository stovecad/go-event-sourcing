package eventsourcing

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ErrReactorNotDead also covers missing or foreign-tenant deliveries. It
// deliberately does not disclose whether an event exists in another tenant.
var ErrReactorNotDead = errors.New("eventsourcing: no dead reactor delivery in requested scope")

// RequeueDeadLetterWithinTx makes one previously dead delivery eligible for a
// new at-least-once attempt cycle. It does NOT invoke the handler or emit a
// domain event, and it never modifies the canonical event/outbox records.
//
// PLT must resolve the trusted organization and authorize the operator,
// reactor and requeue action before calling. The caller owns tx and must
// persist the protected operator audit in the SAME transaction, then COMMIT.
// This library method is intentionally not an authorization or audit service.
//
// The update is a single PostgreSQL compare-and-swap: only status='dead' in
// the requested organization is eligible. The old failure code is retained
// until the next delivery result, but attempts resets for the new cycle;
// an external audit is required for full requeue/attempt provenance.
// Duplicate, stale, foreign, inflight and delivered requests fail closed.
func RequeueDeadLetterWithinTx(
	ctx context.Context,
	tx pgx.Tx,
	organizationID, reactor string,
	eventID int64,
) error {
	if tx == nil || organizationID == "" || reactor == "" || len(reactor) > 128 || eventID <= 0 {
		return ErrInvalidEvent
	}
	tag, err := tx.Exec(ctx, "UPDATE es_reactor_deliveries d "+
		"SET status='pending',attempts=0,next_attempt_at=clock_timestamp(),"+
		"lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp() "+
		"WHERE d.reactor=$1 AND d.event_id=$2 AND d.status='dead' "+
		"AND EXISTS (SELECT 1 FROM es_outbox o "+
		"JOIN es_stored_events e ON e.event_id=o.event_id "+
		"WHERE o.event_id=d.event_id AND e.org_id=$3)",
		reactor, eventID, organizationID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReactorNotDead
	}
	return nil
}
