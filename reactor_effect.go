package eventsourcing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ReactorDelivery is passed only to a committed-event HandleDelivery callback.
// Attempt is diagnostic; IdempotencyKey is stable across crash retries,
// requeued dead letters and different lease owners for the SAME tenant,
// reactor name and event ID. It is NOT a secret, authorization capability,
// lease token, acknowledgment or guarantee of remote exactly-once effects.
//
// The private lease token and pool prevent callers from constructing a
// fabricated valid delivery through the exported API. A callback can call
// Renew while it holds the lease; the original delivery is still at-least-once.
type ReactorDelivery struct {
	Attempt        int
	IdempotencyKey string

	pool           *pgxpool.Pool
	organizationID string
	reactor        string
	eventID        int64
	token          string
	duration       time.Duration
}

// ReactorIdempotencyKey derives a stable opaque, length-delimited provider
// deduplication key from a trusted tenant, stable subscriber name and event
// identity. It does not use event IDs as PostgreSQL commit-order watermarks.
//
// The key is public and repeatable: do not use it as a bearer credential,
// privacy boundary or proof that a caller is authorized. The external
// provider (or a domain-owned transactional effect ledger) MUST enforce
// atomic insert-if-absent/idempotency for this key.
func ReactorIdempotencyKey(organizationID, reactor string, eventID int64) (string, error) {
	if organizationID == "" || reactor == "" || len(reactor) > 128 || eventID < 1 {
		return "", ErrInvalidEvent
	}
	return reactorEffectKey(organizationID, reactor, eventID), nil
}

func reactorEffectKey(organizationID, reactor string, eventID int64) string {
	prefixed := fmt.Sprintf("stovecad/reactor-effect/v1/%d:%s/%d:%s/%d",
		len(organizationID), organizationID, len(reactor), reactor, eventID)
	digest := sha256.Sum256([]byte(prefixed))
	return "sc-es-v1-" + hex.EncodeToString(digest[:])
}

// Renew extends only this delivery's still-valid, tenant-scoped PostgreSQL
// lease by the original configured LeaseDuration. It never shortens an
// existing lease and never takes ownership of an expired/reclaimed delivery.
//
// Renew is OPT-IN: long-running handlers should call it at a safe cadence
// before expiry, or use a trusted caller-managed heartbeat. It does not
// automatically cancel the handler if the lease is lost; the handler should
// stop before beginning a new non-idempotent external effect when Renew
// fails. An already started provider operation can still be duplicated;
// external provider-level deduplication remains mandatory.
//
// The callback does not receive the lease token or any unrestricted
// delivery update primitive. The renewal query does not append events,
// create outbox rows, mark delivery successful or invoke other handlers.
func (d ReactorDelivery) Renew(ctx context.Context) error {
	if d.pool == nil || d.organizationID == "" || d.reactor == "" ||
		d.eventID < 1 || d.token == "" ||
		d.duration < time.Millisecond || d.duration > time.Hour {
		return ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tag, err := d.pool.Exec(ctx, "UPDATE es_reactor_deliveries d "+
		"SET lease_until=GREATEST(d.lease_until,clock_timestamp()+($5::bigint * interval '1 millisecond')),"+
		"updated_at=clock_timestamp() "+
		"WHERE d.reactor=$1 AND d.event_id=$2 AND d.lease_token=$3 "+
		"AND d.status='inflight' AND d.lease_until > clock_timestamp() "+
		"AND EXISTS (SELECT 1 FROM es_stored_events e "+
		"WHERE e.event_id=d.event_id AND e.org_id=$4)",
		d.reactor, d.eventID, d.token, d.organizationID, d.duration.Milliseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReactorLeaseLost
	}
	return nil
}
