package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type insertOnlySnapshotTx struct{ pgx.Tx }

type snapshotHeadRow struct{ err error }

func (r snapshotHeadRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*int64) = 1
	return nil
}

func (insertOnlySnapshotTx) QueryRow(_ context.Context, query string, _ ...any) pgx.Row {
	if strings.Contains(query, "es_stream_heads") {
		return snapshotHeadRow{}
	}
	return snapshotHeadRow{err: &pgconn.PgError{Code: "42501"}}
}

func (insertOnlySnapshotTx) Exec(_ context.Context, query string, _ ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(query, "INSERT INTO es_snapshots") {
		return pgconn.NewCommandTag("INSERT 0 0"), nil
	}
	return pgconn.CommandTag{}, &pgconn.PgError{Code: "42501"}
}

func TestSnapshotSaveConflictNeedsNoSnapshotReadOrUpdate(t *testing.T) {
	snapshot, err := NewSnapshot(fixtureKey("insert-only-snapshot"), 1, 2, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := (SnapshotStore{}).SaveWithinTx(t.Context(), insertOnlySnapshotTx{}, snapshot); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("insert-only duplicate writer should see a conflict, got %v", err)
	}
}

func snapshotAggregateFixture(t *testing.T) (*AggregateRoot[aggregateTestState], SnapshotCodec[aggregateTestState], AggregateKey) {
	t.Helper()
	root, key := aggregateFixture(t)
	codec := SnapshotCodec[aggregateTestState]{SchemaVersion: 1,
		Encode: func(s aggregateTestState) (json.RawMessage, error) { return json.Marshal(s) },
		Decode: func(data json.RawMessage) (aggregateTestState, error) {
			var state aggregateTestState
			err := json.Unmarshal(data, &state)
			if err != nil || state.Members == nil {
				return state, ErrInvalidSnapshot
			}
			return state, nil
		},
	}
	return root, codec, key
}

func TestESGO01b3_ChecksumBindsTenantStreamVersionSchemaAndState(t *testing.T) {
	key := AggregateKey{OrganizationID: "org-A", AggregateType: "member", AggregateID: "m1"}
	payload := json.RawMessage(`{"value":1}`)
	s, err := NewSnapshot(key, 7, 2, payload)
	if err != nil || VerifySnapshot(s) != nil {
		t.Fatalf("new/verify snapshot: %v", err)
	}
	payload[2] = 'X'
	if !json.Valid(s.State) {
		t.Fatal("source payload aliased in snapshot")
	}
	mutations := []func(*Snapshot){
		func(s *Snapshot) { s.Key.OrganizationID = "org-B" },
		func(s *Snapshot) { s.Key.AggregateType = "other" },
		func(s *Snapshot) { s.Key.AggregateID = "m2" },
		func(s *Snapshot) { s.StreamVersion++ },
		func(s *Snapshot) { s.StateSchemaVersion++ },
		func(s *Snapshot) { s.State[2] = 'X' },
		func(s *Snapshot) { s.Checksum[0] ^= 0x80 },
	}
	for i, mutate := range mutations {
		altered := s
		altered.State = append(json.RawMessage(nil), s.State...)
		mutate(&altered)
		if !errors.Is(VerifySnapshot(altered), ErrInvalidSnapshot) {
			t.Fatalf("alteration %d not detected", i)
		}
	}
	if VerifySnapshot(s) != nil {
		t.Fatal("source snapshot altered by verification")
	}
}

func TestESGO01b3_RejectMalformedOversizedOrUncommittedSnapshots(t *testing.T) {
	root, codec, key := snapshotAggregateFixture(t)
	if _, err := SnapshotFromAggregate(root, codec); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("version zero allowed: %v", err)
	}
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if _, err := SnapshotFromAggregate(root, codec); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("pending snapshot allowed: %v", err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []json.RawMessage{nil, {}, json.RawMessage(`{"bad":`), json.RawMessage(strings.Repeat("x", MaxSnapshotBytes+1))} {
		if _, err := NewSnapshot(key, 1, 1, p); !errors.Is(err, ErrInvalidSnapshot) {
			t.Fatalf("bad payload accepted: %v", err)
		}
	}
	if _, err := NewSnapshot(key, -1, 1, json.RawMessage(`{}`)); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("negative version accepted")
	}
	if _, err := NewSnapshot(key, 1, 0, json.RawMessage(`{}`)); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("zero state codec version accepted")
	}
	if err := (SnapshotStore{}).SaveWithinTx(nil, nil, Snapshot{}); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("nil tx not refused")
	}
	if _, err := (SnapshotStore{}).loadCandidatesWithinTx(nil, nil, key); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("nil tx read not refused")
	}
}

func TestESGO01b3_EncodeCommittedVersionWithDetachedState(t *testing.T) {
	root, codec, key := snapshotAggregateFixture(t)
	if err := root.Rehydrate([]EventEnvelope{envelope(key, 1, added())}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := SnapshotFromAggregate(root, codec)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.StreamVersion != 1 || snapshot.StateSchemaVersion != 1 || VerifySnapshot(snapshot) != nil {
		t.Fatalf("bad persisted state metadata %v", err)
	}
	var decoded aggregateTestState
	if err := json.Unmarshal(snapshot.State, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Count != 1 || decoded.Members["alice"] != "editor" {
		t.Fatalf("wrong snapshot state %+v", decoded)
	}
	copyOf := append(json.RawMessage(nil), snapshot.State...)
	if err := root.Record(removed()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(snapshot.State, copyOf) || VerifySnapshot(snapshot) != nil {
		t.Fatal("snapshot aliases working mutable state")
	}
	if _, err := SnapshotFromAggregate(root, codec); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("created snapshot from pending work")
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	second, err := SnapshotFromAggregate(root, codec)
	if err != nil || second.Checksum != snapshot.Checksum {
		t.Fatalf("non-deterministic committed snapshot: %v", err)
	}
}

func TestESGO01b3_RestoreCandidateAtomicAndContiguous(t *testing.T) {
	root, _, key := snapshotAggregateFixture(t)
	if err := root.Rehydrate([]EventEnvelope{envelope(key, 1, added())}); err != nil {
		t.Fatal(err)
	}
	before, _ := root.State()
	bad := envelope(key, 3, removed())
	if err := restoreCandidate(root, before, 1, []EventEnvelope{bad}, nil); !errors.Is(err, ErrEventGap) {
		t.Fatalf("gap ignored: %v", err)
	}
	foreign := envelope(key, 2, removed())
	foreign.Key.OrganizationID = "other"
	if err := restoreCandidate(root, before, 1, []EventEnvelope{foreign}, nil); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("tenant ignored: %v", err)
	}
	if root.Version() != 1 {
		t.Fatal("version advanced during failed fallback")
	}
	unchanged, _ := root.State()
	if !reflect.DeepEqual(unchanged, before) {
		t.Fatal("state changed before candidate validated")
	}
	if err := restoreCandidate(root, before, 1, []EventEnvelope{envelope(key, 2, removed())}, nil); err != nil {
		t.Fatal(err)
	}
	after, _ := root.State()
	if root.Version() != 2 || after.Count != 2 || len(after.Members) != 0 {
		t.Fatalf("incorrect restored state %+v", after)
	}
}

func TestESGO01b3_FailedReducerDoesNotMutateCommittedAggregate(t *testing.T) {
	root, _, key := snapshotAggregateFixture(t)
	if err := root.Rehydrate([]EventEnvelope{envelope(key, 1, added())}); err != nil {
		t.Fatal(err)
	}
	before, _ := root.State()
	invalid := Event{Type: "MemberAdded", SchemaVersion: 1, Payload: json.RawMessage(`{"user":"bob","role":""}`)}
	if err := restoreCandidate(root, before, 1, []EventEnvelope{envelope(key, 2, invalid)}, nil); err == nil {
		t.Fatal("reducer should reject")
	}
	after, _ := root.State()
	if root.Version() != 1 || !reflect.DeepEqual(before, after) {
		t.Fatal("failed candidate partially applied")
	}
}

func TestESGO01b3_CandidateReplaysWithPinnedUpcasters(t *testing.T) {
	root, _, key := snapshotAggregateFixture(t)
	// Use MemberAdded v1 as historical schema and map its v2 form to a current
	// reducer on a separately configured root (no DB or external effects).
	registry := NewRegistry()
	for _, v := range []int{1, 2} {
		if err := registry.Register("NameChanged", v, func(json.RawMessage) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	type member struct{ Name string }
	fresh, err := NewAggregateRoot(key, member{}, func(v member) (member, error) { return v, nil }, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.AddPartial(AggregatePartial[member]{Name: "name", Handlers: map[EventSignature]AggregateReducer[member]{
		{Type: "NameChanged", SchemaVersion: 2}: func(s *member, p json.RawMessage) error {
			var v struct {
				Name string `json:"name"`
			}
			if err := json.Unmarshal(p, &v); err != nil {
				return err
			}
			s.Name = v.Name
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	u := NewUpcasters(registry)
	if err := u.SetCurrent("NameChanged", 2); err != nil {
		t.Fatal(err)
	}
	if err := u.Register("NameChanged", 1, 2, func(p json.RawMessage) (json.RawMessage, error) {
		var v struct {
			Name string `json:"oldName"`
		}
		if err := json.Unmarshal(p, &v); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			Name string `json:"name"`
		}{Name: v.Name})
	}); err != nil {
		t.Fatal(err)
	}
	legacy := envelope(key, 1, Event{Type: "NameChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"oldName":"Mira"}`)})
	if err := restoreCandidate(fresh, member{}, 0, []EventEnvelope{legacy}, u); err != nil {
		t.Fatal(err)
	}
	got, _ := fresh.State()
	if got.Name != "Mira" || fresh.Version() != 1 || legacy.SchemaVersion != 1 {
		t.Fatalf("bad snapshot upcast replay %+v", got)
	}
	_ = root
}

func TestESGO01b3_NilAndPendingRestoreFailClosed(t *testing.T) {
	root, codec, _ := snapshotAggregateFixture(t)
	if _, err := RestoreAggregateWithinTx(nil, nil, Store{}, root, codec, nil); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("nil tx accepted %v", err)
	}
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreAggregateWithinTx(nil, nil, Store{}, root, codec, nil); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatal("pending accepted")
	}
}

// SHA-256 detects accidental bitrot, not a privileged writer who can replace
// JSON and recompute its hash. Offline full-history replay is the recovery oracle.
func TestESGO01b3_CoherentForgedSnapshotRequiresTrustedProducerAndReplayParity(t *testing.T) {
	root, codec, key := snapshotAggregateFixture(t)
	history := []EventEnvelope{envelope(key, 1, added())}
	if err := root.Rehydrate(history); err != nil {
		t.Fatal(err)
	}
	valid, err := SnapshotFromAggregate(root, codec)
	if err != nil {
		t.Fatal(err)
	}
	forgedState, err := codec.Decode(valid.State)
	if err != nil {
		t.Fatal(err)
	}
	forgedState.Members["alice"] = "admin"
	raw, err := codec.Encode(forgedState)
	if err != nil {
		t.Fatal(err)
	}
	forged, err := NewSnapshot(key, 1, codec.SchemaVersion, raw)
	if err != nil || VerifySnapshot(forged) != nil {
		t.Fatalf("recomputed hash should pass local bitrot check: %v", err)
	}
	snapshotRoot, _, _ := snapshotAggregateFixture(t)
	if err := restoreCandidate(snapshotRoot, forgedState, forged.StreamVersion, nil, nil); err != nil {
		t.Fatal(err)
	}
	fromCache, _ := snapshotRoot.State()
	oracleRoot, _, _ := snapshotAggregateFixture(t)
	if err := oracleRoot.Rehydrate(history); err != nil {
		t.Fatal(err)
	}
	authoritative, _ := oracleRoot.State()
	if fromCache.Members["alice"] != "admin" || authoritative.Members["alice"] != "editor" || reflect.DeepEqual(fromCache, authoritative) {
		t.Fatal("failed to demonstrate why valid SHA-256 is not historical provenance")
	}
}

// Exercise the same private staging and canonical reducer methods as the
// PostgreSQL restore path without a database.
func restoreCandidate[S any](root *AggregateRoot[S], initial S, fromVersion int64, history []EventEnvelope, upcasters *Upcasters) error {
	staged, err := snapshotStagedRoot(root, initial, fromVersion)
	if err != nil {
		return err
	}
	if upcasters == nil {
		err = staged.ApplyHistory(history)
	} else {
		err = staged.ApplyHistoryUpcast(history, upcasters)
	}
	if err != nil {
		return err
	}
	*root = staged
	return nil
}
