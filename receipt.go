package eventsourcing

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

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
