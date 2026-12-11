package eventsourcing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrReactorLeaseLost = errors.New("eventsourcing: reactor delivery lease is no longer owned")

// ReactorHandler performs an effect for a committed event. This callback is
// executed AFTER the claim transaction commits, never during event replay.
// Consumers must deduplicate by (reactor name, event_id), because a crash
// after an external effect but before acknowledgment causes redelivery.
type ReactorHandler func(context.Context, EventEnvelope) error

// ReactorDeliveryHandler receives a stable provider idempotency key and a
// lease-renewal handle for a single committed event. A provider-side atomic
// idempotency contract is STILL required to prevent duplicate remote effects.
type ReactorDeliveryHandler func(context.Context, EventEnvelope, ReactorDelivery) error

// Reactor is a named subscriber to a fixed set of event types. The reactor
// name is stable across process restarts; change it when subscriptions change.
// OrganizationID is an obligatory trusted tenant scope, NOT browser input.
// The application/PLT owns worker lifecycle and domain authorization.
type Reactor struct {
	Name           string
	OrganizationID string
	EventTypes     []string
	Store          Store
	// Upcasters optionally converts a committed event to the handler's pinned
	// schema version, without rewriting the source event. Must share Registry.
	Upcasters *Upcasters
	// QuarantineOnSchemaError is opt-in for worker schedulers: a broken
	// upcast chain is held as a durable, non-due delivery instead of
	// retrying on every TickOnce. Repair uses an authorized explicit resume.
	// When false, the original fail-closed rollback/error is unchanged.
	QuarantineOnSchemaError bool
	Handle                  ReactorHandler
	// HandleDelivery is the optional lease-aware alternative to Handle.
	// Configure exactly ONE handler. Existing Handle users are unchanged.
	HandleDelivery ReactorDeliveryHandler
	// A pending retry exhausted by a lower limit moves to the dead-letter
	// queue when selected on a tick, once its retry time arrives.
	MaxAttempts   int
	LeaseDuration time.Duration
	RetryBase     time.Duration
	RetryMax      time.Duration
	// DisableHistoricalSeeding is a trusted OPS stop for discovering new events.
	// Previously durable due deliveries continue through the normal claim path.
	DisableHistoricalSeeding bool
}

type ReactorTickReport struct {
	// Claimed records a committed lease even if it is lost before dispatch.
	Claimed bool
	EventID int64
	// Attempt is the committed lease's attempt number. For a pending retry
	// dead-lettered without a new lease, it is the count already consumed.
	Attempt        int
	Delivered      bool
	RetryScheduled bool
	// DeadLettered records a committed move to the dead-letter queue. When
	// Claimed is false, the selected pending retry already met the current
	// MaxAttempts limit and no handler ran.
	DeadLettered bool
	// SchemaQuarantined is an operator-action-needed outcome: the upcast
	// failed before the lease started, no handler ran, and no attempt was consumed.
	// EventID identifies the quarantined delivery; SchemaErrorCode is a
	// fixed, payload-free diagnostic. Claimed remains false.
	SchemaQuarantined bool
	SchemaErrorCode   string
	Seed              ReactorSeedScanReport
}

const maxReactorSeedBatch = 64

func (r Reactor) configured() (Reactor, error) {
	if r.MaxAttempts == 0 {
		r.MaxAttempts = 5
	}
	if r.LeaseDuration == 0 {
		r.LeaseDuration = 30 * time.Second
	}
	if r.RetryBase == 0 {
		r.RetryBase = time.Second
	}
	if r.RetryMax == 0 {
		r.RetryMax = time.Minute
	}
	if len(r.Name) == 0 || len(r.Name) > 128 || r.OrganizationID == "" ||
		len(r.EventTypes) == 0 || r.Store.Registry == nil ||
		(r.Handle == nil) == (r.HandleDelivery == nil) ||
		r.MaxAttempts < 1 || r.MaxAttempts > 32 ||
		r.LeaseDuration < time.Millisecond || r.LeaseDuration > time.Hour ||
		r.RetryBase < time.Millisecond || r.RetryMax < r.RetryBase ||
		r.RetryMax > time.Hour {
		return r, ErrInvalidEvent
	}
	if r.QuarantineOnSchemaError && r.Upcasters == nil {
		return r, ErrInvalidEvent
	}
	if r.Upcasters != nil && r.Upcasters.registry != r.Store.Registry {
		return r, ErrInvalidEvent
	}
	for _, typ := range r.EventTypes {
		if typ == "" {
			return r, ErrInvalidEvent
		}
	}
	return r, nil
}

func newReactorLeaseToken() (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(nonce[:]), nil
}

func (r Reactor) retryDelay(attempt int) time.Duration {
	delay := r.RetryBase
	for n := 1; n < attempt && delay < r.RetryMax; n++ {
		if delay >= r.RetryMax/2 {
			return r.RetryMax
		}
		delay *= 2
	}
	if delay > r.RetryMax {
		return r.RetryMax
	}
	return delay
}

// TickOnce tries to dispatch at most one due event for this reactor.
// It seeds named deliveries ONLY from already committed es_outbox rows,
// restricted to this reactor's trusted OrganizationID.
// It takes a durable lease after validating the event and commits that
// transaction. It checks that the lease is still live before dispatching the
// handler, then acknowledges success or schedules retry/DLQ.
//
// At-least-once delivery is intentional. The handler may run again if a
// worker crashes after an effect or its lease expires during processing;
// external effects MUST use domain/provider idempotency keys.
//
// Errors from the domain handler are not persisted or returned verbatim.
// On handler failure, the report indicates retry or dead-letter state.
// SQL, registration, lease and integrity errors are returned to the caller.
// A failed or ambiguous claim COMMIT returns a zero report without dispatch.
//
// After a successful tick, a due delivery drain should continue if any of
// Claimed, DeadLettered or SchemaQuarantined is true. When all are false,
// the tick selected no due delivery. Seeding or expired-lease maintenance
// may still have committed.
func (r Reactor) TickOnce(ctx context.Context, pool *pgxpool.Pool) (ReactorTickReport, error) {
	return r.tickOnce(ctx, pool, func(ctx context.Context, tx pgx.Tx) error { return tx.Commit(ctx) })
}

func (r Reactor) tickOnce(ctx context.Context, pool *pgxpool.Pool, commit func(context.Context, pgx.Tx) error) (ReactorTickReport, error) {
	r, err := r.configured()
	if err != nil || pool == nil {
		return ReactorTickReport{}, ErrInvalidEvent
	}
	claim, report, err := r.acquireReactorClaim(ctx, pool, commit)
	if err != nil || claim == nil {
		return report, err
	}
	return r.dispatchReactorClaim(ctx, pool, *claim, report)
}
