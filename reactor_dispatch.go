package eventsourcing

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// dispatchReactorClaim runs only after acquireReactorClaim commits and
// returns. The handler and token-fenced ACK/retry remain outside the claim
// transaction. At-least-once and provider idempotency are unchanged.
func (r Reactor) dispatchReactorClaim(ctx context.Context, pool *pgxpool.Pool, claim reactorClaim, report ReactorTickReport) (ReactorTickReport, error) {
	eventID, token, envelope := claim.envelope.EventID, claim.token, claim.envelope
	// Materialization keeps the deadline check after the row lock. This
	// implicit transaction ends before the callback; an ongoing handler
	// still needs to renew its lease and deduplicate external effects.
	var live bool
	if err := pool.QueryRow(ctx, "WITH locked AS MATERIALIZED ("+lockReactorLeaseQuery+") "+
		"SELECT EXISTS (SELECT 1 FROM locked WHERE lease_until>clock_timestamp())",
		r.Name, eventID, token, r.OrganizationID).Scan(&live); err != nil {
		return report, err
	}
	if !live {
		return report, ErrReactorLeaseLost
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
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
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)
	if err := lockReactorLeaseWithinTx(ctx, tx, reactor, eventID, token, organizationID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
UPDATE es_reactor_deliveries d
SET status=$4,lease_token=NULL,lease_until=NULL,
    next_attempt_at=tick.now+($5::bigint * interval '1 millisecond'),
    last_error_code=$6,updated_at=tick.now
FROM tick WHERE d.reactor=$1 AND d.event_id=$2 AND d.lease_token=$3
AND d.status='inflight' AND d.lease_until>tick.now`,
		reactor, eventID, token, status, retryDelay.Milliseconds(), errorCode)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReactorLeaseLost
	}
	return tx.Commit(ctx)
}
