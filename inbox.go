package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

var (
	ErrInboxConflict     = errors.New("eventsourcing: inbox fingerprint mismatch")
	ErrInboxInconsistent = errors.New("eventsourcing: inconsistent inbox receipt")
)

// InboxKey identifies one delivery-independent message in a trusted consumer
// and source lineage in the current physical namespace. It is not authority.
type InboxKey struct {
	OrganizationID, Consumer, Source, MessageID string
}

// InboxFingerprint is the caller's versioned canonical semantic SHA-256
// digest. Canonicalization and the meaning of each version belong to the caller.
type InboxFingerprint struct {
	Version int
	Digest  [32]byte
}

// InboxReceipt contains the original byte-exact outcome. It is tentative if
// read inside the transaction that created it. Authorization is caller-owned.
type InboxReceipt struct {
	Key         InboxKey
	Fingerprint InboxFingerprint
	Outcome     json.RawMessage
}

// InboxClaim is bound to the original caller transaction. Do not copy or use
// concurrently, across savepoints, or after commit/rollback.
type InboxClaim struct {
	tx          pgx.Tx
	key         InboxKey
	fingerprint InboxFingerprint
}

func validInboxIdentity(k InboxKey, f InboxFingerprint) bool {
	return validIntegrationName(k.OrganizationID) && validIntegrationName(k.Consumer) &&
		validIntegrationName(k.Source) && validIntegrationName(k.MessageID) &&
		f.Version > 0 && f.Version <= math.MaxInt32 && f.Digest != ([32]byte{})
}

func validInboxOutcome(outcome json.RawMessage) bool {
	return len(outcome) > 0 && len(outcome) <= 64<<10 && utf8.Valid(outcome) && json.Valid(outcome)
}

func inboxContext(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidEvent
	}
	if _, ok := ctx.Deadline(); !ok {
		return ErrInvalidEvent
	}
	return ctx.Err()
}

func inboxTransaction(ctx context.Context, tx pgx.Tx, k InboxKey, f InboxFingerprint) error {
	if tx == nil || !validInboxIdentity(k, f) {
		return ErrInvalidEvent
	}
	if err := inboxContext(ctx); err != nil {
		return err
	}
	var isolation string
	if err := tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation); err != nil {
		return err
	}
	if isolation != "read committed" {
		return ErrInvalidEvent
	}
	return nil
}

// ClaimInboxWithinTx arbitrates BEFORE effects using the unique inbox key.
// Exactly one of claim and original receipt is non-nil on success. Authorize
// first, use one key per bounded READ COMMITTED transaction in a stable trusted
// namespace, and roll back the entire transaction on EVERY error. No savepoints
// or direct inbox DML. A claim is never permission to ACK.
func (Store) ClaimInboxWithinTx(ctx context.Context, tx pgx.Tx, key InboxKey, fingerprint InboxFingerprint) (*InboxClaim, *InboxReceipt, error) {
	if err := inboxTransaction(ctx, tx, key, fingerprint); err != nil {
		return nil, nil, err
	}
	var inserted int
	err := tx.QueryRow(ctx, `INSERT INTO es_inbox_receipts(org_id,consumer,source,message_id,fingerprint_version,fingerprint)
VALUES($1,$2,$3,$4,$5,$6)
ON CONFLICT(org_id,consumer,source,message_id) DO NOTHING RETURNING 1`,
		key.OrganizationID, key.Consumer, key.Source, key.MessageID, fingerprint.Version, fingerprint.Digest[:]).Scan(&inserted)
	if err == nil {
		if inserted != 1 {
			return nil, nil, ErrInboxInconsistent
		}
		return &InboxClaim{tx: tx, key: key, fingerprint: fingerprint}, nil, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, err
	}
	// A separate READ COMMITTED statement observes the resolved winner.
	receipt, err := readInbox(ctx, tx, key, fingerprint)
	if err != nil {
		return nil, nil, err
	}
	if receipt == nil {
		return nil, nil, ErrInboxInconsistent
	}
	return nil, receipt, nil
}

func readInbox(ctx context.Context, tx pgx.Tx, key InboxKey, fingerprint InboxFingerprint) (*InboxReceipt, error) {
	var version int
	var digest, outcome []byte
	err := tx.QueryRow(ctx, `SELECT fingerprint_version,
CASE WHEN octet_length(fingerprint)=32 THEN fingerprint END,
CASE WHEN octet_length(outcome) BETWEEN 1 AND 65536 THEN outcome END
FROM es_inbox_receipts WHERE org_id=$1 AND consumer=$2 AND source=$3 AND message_id=$4`,
		key.OrganizationID, key.Consumer, key.Source, key.MessageID).Scan(&version, &digest, &outcome)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(digest) != 32 {
		return nil, ErrInboxInconsistent
	}
	got := InboxFingerprint{Version: version, Digest: [32]byte(digest)}
	if !validInboxIdentity(key, got) {
		return nil, ErrInboxInconsistent
	}
	if got != fingerprint {
		return nil, ErrInboxConflict
	}
	if !validInboxOutcome(outcome) {
		return nil, ErrInboxInconsistent
	}
	return &InboxReceipt{Key: key, Fingerprint: got, Outcome: append(json.RawMessage(nil), outcome...)}, nil
}

// ReadInboxWithinTx observes the original matching receipt, or nil if not
// visible in this statement. Absence is not proof of rollback. To reconcile
// an uncertain COMMIT, discard tentative state and reauthorize in a fresh
// authoritative transaction; retry only through the same exact claim key.
func (Store) ReadInboxWithinTx(ctx context.Context, tx pgx.Tx, key InboxKey, fingerprint InboxFingerprint) (*InboxReceipt, error) {
	if err := inboxTransaction(ctx, tx, key, fingerprint); err != nil {
		return nil, err
	}
	return readInbox(ctx, tx, key, fingerprint)
}

// CompleteWithinTx stages the original outcome after successful caller effects.
// The caller MUST roll back on every error, even after Complete, and ACK only
// after confirmed physical COMMIT. The deferred constraint prevents committing
// an unfinished claim but cannot attest application-level success.
func (c *InboxClaim) CompleteWithinTx(ctx context.Context, outcome json.RawMessage) error {
	if c == nil || c.tx == nil || !validInboxIdentity(c.key, c.fingerprint) || !validInboxOutcome(outcome) {
		return ErrInvalidEvent
	}
	if err := inboxContext(ctx); err != nil {
		return err
	}
	k, f := c.key, c.fingerprint
	tag, err := c.tx.Exec(ctx, `UPDATE es_inbox_receipts SET outcome=$7
WHERE org_id=$1 AND consumer=$2 AND source=$3 AND message_id=$4
AND fingerprint_version=$5 AND fingerprint=$6 AND outcome IS NULL`,
		k.OrganizationID, k.Consumer, k.Source, k.MessageID, f.Version, f.Digest[:], []byte(outcome))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrInboxInconsistent
	}
	return nil
}
