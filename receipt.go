package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ErrReceiptOutcomeTooLarge means the stored outcome exceeds the caller's
// JSONB text byte limit. The outcome is not transferred to the client.
var ErrReceiptOutcomeTooLarge = errors.New("eventsourcing: command receipt outcome exceeds byte limit")

// Receipt stores the original command outcome; PLT MUST authorize again
// before inspecting/replaying it for a requester after a refreshed session.
type Receipt struct {
	Key                     AggregateKey
	CommandID               string
	ActorID                 string
	CanonicalDigest         string
	OriginalExpectedVersion ExpectedVersion
	Outcome                 json.RawMessage
}

func (Store) InsertReceiptWithinTx(ctx context.Context, tx pgx.Tx, r Receipt) error {
	if tx == nil || r.Key.OrganizationID == "" || r.Key.AggregateType == "" || r.Key.AggregateID == "" || r.CommandID == "" || r.ActorID == "" || r.CanonicalDigest == "" || int64(r.OriginalExpectedVersion) < 0 || !json.Valid(r.Outcome) {
		return ErrInvalidEvent
	}
	_, err := tx.Exec(ctx, `INSERT INTO es_receipts(org_id,aggregate_type,aggregate_id,command_id,actor_id,digest,original_expected_version,outcome)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb)`, r.Key.OrganizationID, r.Key.AggregateType, r.Key.AggregateID, r.CommandID, r.ActorID, r.CanonicalDigest, int64(r.OriginalExpectedVersion), string(r.Outcome))
	return err
}

// ReadReceiptWithinTx reads one receipt in the caller's transaction. The
// caller must authorize the stream and verify the original actor, digest
// and expected version before using the outcome. A nil receipt means no row
// was visible to this statement. In particular, absence during reconciliation
// cannot establish that an earlier transaction rolled back.
//
// maxOutcomeBytes must be positive and bounds the PostgreSQL JSONB text
// representation of Outcome. An oversized row returns ErrReceiptOutcomeTooLarge.
func (Store) ReadReceiptWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, commandID string, maxOutcomeBytes int) (*Receipt, error) {
	if ctx == nil || tx == nil || !validOperatorKey(key) || commandID == "" || maxOutcomeBytes < 1 {
		return nil, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	receipt := Receipt{Key: key, CommandID: commandID}
	var expectedVersion int64
	var outcome []byte
	err := tx.QueryRow(ctx, `SELECT actor_id,digest,original_expected_version,
 CASE WHEN octet_length(outcome::text)<=$5::bigint THEN outcome END
FROM es_receipts
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4`,
		key.OrganizationID, key.AggregateType, key.AggregateID, commandID, int64(maxOutcomeBytes)).
		Scan(&receipt.ActorID, &receipt.CanonicalDigest, &expectedVersion, &outcome)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if outcome == nil {
		return nil, ErrReceiptOutcomeTooLarge
	}
	receipt.OriginalExpectedVersion = ExpectedVersion(expectedVersion)
	receipt.Outcome = outcome
	return &receipt, nil
}
