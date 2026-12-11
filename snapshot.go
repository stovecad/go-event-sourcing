package eventsourcing

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"

	"github.com/jackc/pgx/v5"
)

const (
	MaxSnapshotBytes = 4 << 20 // maximum size of one encoded aggregate snapshot
	// Snapshot candidates are a bounded optimization. Exhausting either budget
	// skips older candidates and falls back to authoritative full event replay.
	MaxSnapshotCandidateCount      = 16
	MaxSnapshotCandidateTotalBytes = 8 << 20
)

var (
	ErrInvalidSnapshot  = errors.New("eventsourcing: invalid snapshot")
	ErrSnapshotConflict = errors.New("eventsourcing: immutable snapshot already exists")
)

// Snapshot is a derived, non-authoritative cache of a committed aggregate.
// Its raw bytes are kept exactly as encoded for stable checksum verification.
// SHA-256 checks accidental corruption; it is NOT an authenticity signature.
type Snapshot struct {
	Key                AggregateKey
	StreamVersion      int64
	StateSchemaVersion int
	State              json.RawMessage
	Checksum           [32]byte
}

// SnapshotCodec belongs to the domain owning S. Decode MUST validate state
// semantics and Encode MUST emit deterministic, JSON-valid bytes.
type SnapshotCodec[S any] struct {
	SchemaVersion int
	Encode        func(S) (json.RawMessage, error)
	Decode        func(json.RawMessage) (S, error)
}

func snapshotKeyValid(k AggregateKey) bool {
	return k.OrganizationID != "" && k.AggregateType != "" && k.AggregateID != ""
}

func writeSnapshotString(h hash.Hash, s string) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(s)))
	_, _ = h.Write(n[:])
	_, _ = h.Write([]byte(s))
}

func checksumSnapshot(s Snapshot) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("stovecad-es-snapshot-v1\x00"))
	writeSnapshotString(h, s.Key.OrganizationID)
	writeSnapshotString(h, s.Key.AggregateType)
	writeSnapshotString(h, s.Key.AggregateID)
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(s.StreamVersion))
	_, _ = h.Write(n[:])
	binary.BigEndian.PutUint64(n[:], uint64(s.StateSchemaVersion))
	_, _ = h.Write(n[:])
	binary.BigEndian.PutUint64(n[:], uint64(len(s.State)))
	_, _ = h.Write(n[:])
	_, _ = h.Write(s.State)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// NewSnapshot is a low-level trusted library primitive, not an input DTO.
// Normal domain producers must use SnapshotFromAggregate or SaveAggregateSnapshotWithinTx.
func NewSnapshot(key AggregateKey, streamVersion int64, stateSchemaVersion int, encoded json.RawMessage) (Snapshot, error) {
	if !snapshotKeyValid(key) || streamVersion < 1 || stateSchemaVersion < 1 || len(encoded) == 0 || len(encoded) > MaxSnapshotBytes || !json.Valid(encoded) {
		return Snapshot{}, ErrInvalidSnapshot
	}
	s := Snapshot{Key: key, StreamVersion: streamVersion, StateSchemaVersion: stateSchemaVersion, State: append(json.RawMessage(nil), encoded...)}
	s.Checksum = checksumSnapshot(s)
	return s, nil
}

// VerifySnapshot checks payload size, JSON validity and scope-bound checksum
// without modifying any supplied input bytes.
func VerifySnapshot(s Snapshot) error {
	if !snapshotKeyValid(s.Key) || s.StreamVersion < 1 || s.StateSchemaVersion < 1 || len(s.State) == 0 || len(s.State) > MaxSnapshotBytes || !json.Valid(s.State) {
		return ErrInvalidSnapshot
	}
	sum := checksumSnapshot(s)
	if subtle.ConstantTimeCompare(sum[:], s.Checksum[:]) != 1 {
		return ErrInvalidSnapshot
	}
	return nil
}

// SnapshotStore is the ONE ES library snapshot repository. It does not own a
// connection pool, commit a transaction or apply migrations.
type SnapshotStore struct{}

// SaveWithinTx verifies checksums and refuses snapshots beyond the visible
// committed stream head. Only a strictly newer state schema can replace a
// snapshot at the same stream version. Equal or older schemas conflict.
// Raw snapshots are trusted internal inputs; the checksum does not prove
// their state was derived from events. Prefer SaveAggregateSnapshotWithinTx.
// PLT owns transaction/actor/tenant authorization and the final COMMIT.
func (SnapshotStore) SaveWithinTx(ctx context.Context, tx pgx.Tx, s Snapshot) error {
	if tx == nil || VerifySnapshot(s) != nil {
		return ErrInvalidSnapshot
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var head int64
	if err := tx.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 FOR SHARE`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&head); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrInvalidSnapshot
		}
		return err
	}
	if s.StreamVersion > head {
		return ErrInvalidSnapshot
	}
	tag, err := tx.Exec(ctx, `INSERT INTO es_snapshots(org_id,aggregate_type,aggregate_id,stream_version,state_schema_version,state_payload,checksum)
VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, s.StreamVersion, s.StateSchemaVersion, []byte(s.State), s.Checksum[:])
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	// Preserve INSERT-only writes for new snapshots. Only a cache upgrade
	// needs UPDATE permission, and its predicate arbitrates concurrent upgrades.
	var existingSchema int
	if err := tx.QueryRow(ctx, `SELECT state_schema_version FROM es_snapshots
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, s.StreamVersion).Scan(&existingSchema); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrSnapshotConflict
		}
		return err
	}
	if s.StateSchemaVersion <= existingSchema {
		return ErrSnapshotConflict
	}
	tag, err = tx.Exec(ctx, `UPDATE es_snapshots
SET state_schema_version=$5,state_payload=$6,checksum=$7,created_at=clock_timestamp()
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4 AND state_schema_version<$5`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, s.StreamVersion, s.StateSchemaVersion, []byte(s.State), s.Checksum[:])
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrSnapshotConflict
	}
	return nil
}

// loadCandidatesWithinTx returns snapshots in descending stream-version order.
// Rows are not assumed correct: restoration independently verifies every one.
func (SnapshotStore) loadCandidatesWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey) ([]Snapshot, error) {
	if tx == nil || !snapshotKeyValid(key) {
		return nil, ErrInvalidSnapshot
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Bound transfer before fetching bytea: only the newest candidate prefix
	// whose total encoded payload fits the budget is returned.
	rows, err := tx.Query(ctx, `WITH newest AS MATERIALIZED (
 SELECT stream_version,octet_length(state_payload) AS bytes FROM es_snapshots
 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 ORDER BY stream_version DESC LIMIT $4
), budgeted AS (
 SELECT stream_version,sum(bytes) OVER (ORDER BY stream_version DESC) AS total_bytes FROM newest
)
SELECT s.stream_version,s.state_schema_version,s.state_payload,s.checksum FROM budgeted b
JOIN es_snapshots s ON s.org_id=$1 AND s.aggregate_type=$2 AND s.aggregate_id=$3 AND s.stream_version=b.stream_version
WHERE b.total_bytes <= $5 ORDER BY s.stream_version DESC`, key.OrganizationID, key.AggregateType, key.AggregateID, MaxSnapshotCandidateCount, MaxSnapshotCandidateTotalBytes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []Snapshot
	totalBytes := 0
	for rows.Next() {
		s := Snapshot{Key: key}
		var checksum []byte
		if err = rows.Scan(&s.StreamVersion, &s.StateSchemaVersion, &s.State, &checksum); err != nil {
			return nil, err
		}
		// Defense in depth: SQL already bounds the transfer. Do not return
		// any candidates if this invariant is unexpectedly violated.
		if len(s.State) > MaxSnapshotBytes || totalBytes+len(s.State) > MaxSnapshotCandidateTotalBytes {
			return nil, ErrInvalidSnapshot
		}
		totalBytes += len(s.State)
		if len(checksum) == sha256.Size {
			copy(s.Checksum[:], checksum)
		}
		s.State = append(json.RawMessage(nil), s.State...)
		candidates = append(candidates, s)
	}
	return candidates, rows.Err()
}
