package eventsourcing

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// dispatchReactorClaim runs only after acquireReactorClaim commits and
// returns. The handler and token-fenced ACK/retry remain outside the claim
// transaction. At-least-once and provider idempotency are unchanged.
func (r Reactor) dispatchReactorClaim(ctx context.Context, pool *pgxpool.Pool, claim reactorClaim, report ReactorTickReport) (ReactorTickReport, error) {
	eventID, token, envelope := claim.envelope.EventID, claim.token, claim.envelope
	var handlerErr error
	if r.HandleDelivery != nil {
		delivery := ReactorDelivery{
			Attempt:        report.Attempt,
			IdempotencyKey: reactorEffectKey(r.OrganizationID, r.Name, eventID),
			pool:           pool, organizationID: r.OrganizationID, reactor: r.Name,
			eventID: eventID, token: token, duration: r.LeaseDuration,
		}
		handlerErr = r.HandleDelivery(ctx, envelope, delivery)
	} else {
		handlerErr = r.Handle(ctx, envelope)
	}
	if handlerErr != nil {
		delay := r.retryDelay(report.Attempt)
		dead := report.Attempt >= r.MaxAttempts
		if finishErr := finishReactorDelivery(ctx, pool, r.Name, r.OrganizationID, eventID, token, false, dead, delay); finishErr != nil {
			return report, finishErr
		}
		report.RetryScheduled = !dead
		report.DeadLettered = dead
		return report, nil
	}
	if err := finishReactorDelivery(ctx, pool, r.Name, r.OrganizationID, eventID, token, true, false, 0); err != nil {
		return report, err
	}
	report.Delivered = true
	return report, nil
}

func finishReactorDelivery(ctx context.Context, pool *pgxpool.Pool, reactor, organizationID string, eventID int64, token string, delivered, dead bool, retryDelay time.Duration) error {
	status := "pending"
	errorCode := "handler_failure"
	if delivered {
		status = "delivered"
		errorCode = ""
	} else if dead {
		status = "dead"
	}
	tag, err := pool.Exec(ctx, "UPDATE es_reactor_deliveries "+
		"SET status=$4,lease_token=NULL,lease_until=NULL, "+
		"next_attempt_at=clock_timestamp()+($5::bigint * interval '1 millisecond'), "+
		"last_error_code=$6,updated_at=clock_timestamp() "+
		"WHERE reactor=$1 AND event_id=$2 AND lease_token=$3 "+
		"AND status='inflight' AND lease_until > clock_timestamp() "+
		"AND EXISTS (SELECT 1 FROM es_stored_events e WHERE e.event_id=$2 AND e.org_id=$7)",
		reactor, eventID, token, status, retryDelay.Milliseconds(), errorCode, organizationID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReactorLeaseLost
	}
	return nil
}
