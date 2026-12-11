package eventsourcing

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// reactorClaim is private and returned only after a successful physical
// claim COMMIT. It carries validated source and the lease for dispatch.
type reactorClaim struct {
	envelope EventEnvelope
	token    string
	attempt  int
}

// acquireReactorClaim owns the complete seed/expire/claim/quarantine
// transaction. Neither effects nor ACK are allowed inside this boundary.
// Reports expose only committed progress; a failed or ambiguous COMMIT
// returns no claim and must never dispatch a handler.
func (r Reactor) acquireReactorClaim(ctx context.Context, pool *pgxpool.Pool, commit func(context.Context, pgx.Tx) error) (*reactorClaim, ReactorTickReport, error) {
	var report ReactorTickReport
	if err := ctx.Err(); err != nil {
		return nil, report, err
	}
	token, err := newReactorLeaseToken()
	if err != nil {
		return nil, report, err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, report, err
	}
	defer rollbackOwnedTx(ctx, tx)

	// Seed cursor and inserted deliveries commit together with expiration
	// and the selected lease or schema quarantine.
	report.Seed, err = seedReactorDeliveriesWithinTx(ctx, tx, r)
	if err != nil {
		return nil, ReactorTickReport{}, err
	}
	if err := r.expireExhaustedReactorLeasesWithinTx(ctx, tx); err != nil {
		return nil, ReactorTickReport{}, err
	}
	eventID, previousAttempts, err := r.lockDueReactorDeliveryWithinTx(ctx, tx)
	var claim *reactorClaim
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Still commit seeding and expired-final-attempt transitions.
	case err != nil:
		return nil, ReactorTickReport{}, err
	case previousAttempts >= r.MaxAttempts:
		// A pending retry may have become exhausted after a policy change.
		if err := r.deadLetterExhaustedReactorRetryWithinTx(ctx, tx, eventID); err != nil {
			return nil, ReactorTickReport{}, err
		}
		report.EventID = eventID
		report.Attempt = previousAttempts
		report.DeadLettered = true
	default:
		envelope, err := r.loadClaimedReactorEnvelopeWithinTx(ctx, tx, eventID)
		if err != nil {
			return nil, ReactorTickReport{}, err
		}
		envelope, originalErr, schemaErr := r.validateAndUpcastClaimedReactorEnvelope(envelope)
		if schemaErr != nil {
			if !r.QuarantineOnSchemaError {
				if originalErr != nil {
					return nil, ReactorTickReport{}, fmt.Errorf("reactor event validation: %w", originalErr)
				}
				return nil, ReactorTickReport{}, schemaErr
			}
			code, err := r.quarantineReactorSchemaWithinTx(ctx, tx, eventID, schemaErr)
			if err != nil {
				return nil, ReactorTickReport{}, err
			}
			report.EventID = eventID
			report.SchemaQuarantined = true
			report.SchemaErrorCode = code
		} else {
			// Source reads and callbacks in the codec run while holding the
			// delivery lock, before any time is spent from the new lease.
			if err := r.startReactorLeaseWithinTx(ctx, tx, eventID, token); err != nil {
				return nil, ReactorTickReport{}, err
			}
			claim = &reactorClaim{envelope: envelope, token: token, attempt: previousAttempts + 1}
			report.Claimed = true
			report.EventID = eventID
			report.Attempt = claim.attempt
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, ReactorTickReport{}, err
	}
	if err := commit(ctx, tx); err != nil {
		return nil, ReactorTickReport{}, err
	}
	return claim, report, nil
}
