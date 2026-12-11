package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSnapshotSchemaConflictPreservesLegacyOversizedHistoryRecovery(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-legacy-oversized")
	// Construct a stream allowed by the legacy append contract directly in the
	// disposable fixture, including the head and outbox row. The new append
	// admission guard rejects this payload before it can create such history.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	if _, err := tx.Exec(ctx, `INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version)
VALUES($1,$2,$3,1)`, key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `WITH legacy_event AS (
 INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,
  commit_id,event_ordinal,command_id,actor_id)
 VALUES($1,$2,$3,1,'MembershipInvited',1,jsonb_build_object('role','reader','padding',repeat('x',$4)),
  'snapshot-legacy-oversized',1,'snapshot-legacy-oversized','actor') RETURNING event_id
)
INSERT INTO es_outbox(event_id) SELECT event_id FROM legacy_event`, key.OrganizationID, key.AggregateType, key.AggregateID,
		int32(MaxAggregateReplayEventBytes)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	legacyFingerprint := func() string {
		t.Helper()
		var payloadBytes int64
		var fingerprint string
		if err := pool.QueryRow(ctx, `SELECT octet_length(e.payload::text),md5(e.payload::text)
FROM es_stored_events e JOIN es_outbox o USING(event_id)
JOIN es_stream_heads h USING(org_id,aggregate_type,aggregate_id)
WHERE e.org_id=$1 AND e.aggregate_type=$2 AND e.aggregate_id=$3 AND e.stream_version=1 AND h.head_version=1`,
			key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&payloadBytes, &fingerprint); err != nil {
			t.Fatal(err)
		}
		if payloadBytes <= MaxAggregateReplayEventBytes {
			t.Fatalf("legacy event normalized to only %d bytes", payloadBytes)
		}
		return fingerprint
	}
	legacyPayload := legacyFingerprint()
	state := pgSnapshotMember{Role: "reader", Steps: 1}
	root, oldCodec := pgMemberRoot(t, key)
	encoded, err := oldCodec.Encode(state)
	if err != nil {
		t.Fatal(err)
	}
	old, err := NewSnapshot(key, 1, oldCodec.SchemaVersion, encoded)
	if err != nil {
		t.Fatal(err)
	}
	saveSnapshotFixture(t, pool, old)
	createdAt := assertPersistedSnapshot(t, pool, old)
	tx, err = pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	store := Store{Registry: root.registry}
	report, err := RestoreAggregateWithinTx(ctx, tx, store, root, oldCodec, nil)
	got, stateErr := root.State()
	if err != nil || stateErr != nil || got != state || root.Version() != 1 || !report.UsedSnapshot || report.ReplayedEvents != 0 {
		t.Fatalf("compatible snapshot did not cover legacy event: state=%+v version=%d report=%+v err=%v", got, root.Version(), report, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	newCodec := oldCodec
	newCodec.SchemaVersion++
	newCodec.Encode = func(s pgSnapshotMember) (json.RawMessage, error) { return json.MarshalIndent(s, "", "  ") }
	newer, err := SnapshotFromAggregate(root, newCodec)
	if err != nil {
		t.Fatal(err)
	}

	// Negative control: simulate the old replacement statement only inside a
	// rolled-back fixture transaction. A version-1 codec cannot recover from
	// the replaced cache or bring the oversized source event within budget.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	tag, err := tx.Exec(ctx, `UPDATE es_snapshots SET state_schema_version=$5,state_payload=$6,checksum=$7,created_at=clock_timestamp()
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4 AND state_schema_version<$5`,
		key.OrganizationID, key.AggregateType, key.AggregateID, newer.StreamVersion, newer.StateSchemaVersion, []byte(newer.State), newer.Checksum[:])
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("simulate same-version snapshot replacement: rows=%d err=%v", tag.RowsAffected(), err)
	}
	oldReader, _ := pgMemberRoot(t, key)
	report, err = RestoreAggregateWithinTx(ctx, tx, Store{Registry: oldReader.registry}, oldReader, oldCodec, nil)
	if !errors.Is(err, ErrReplayBudgetExceeded) || oldReader.Version() != 0 || report != (SnapshotRestoreReport{}) {
		t.Fatalf("replacement control did not fail closed: version=%d report=%+v err=%v", oldReader.Version(), report, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	if err := SaveAggregateSnapshotWithinTx(ctx, tx, root, newCodec); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("new codec replaced the only compatible snapshot: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := assertPersistedSnapshot(t, pool, old); !got.Equal(createdAt) {
		t.Fatalf("conflict altered snapshot creation time: %s -> %s", createdAt, got)
	}
	if got, version, report := restoreMemberFixture(t, pool, key, oldCodec.SchemaVersion); got != state || version != 1 || !report.UsedSnapshot || report.ReplayedEvents != 0 {
		t.Fatalf("compatible restore failed after conflict: state=%+v version=%d report=%+v", got, version, report)
	}

	tx, err = pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	report, err = RestoreAggregateWithinTx(ctx, tx, store, root, newCodec, nil)
	after, stateErr := root.State()
	if !errors.Is(err, ErrReplayBudgetExceeded) || root.Version() != 1 || report != (SnapshotRestoreReport{}) || stateErr != nil || after != state {
		t.Fatalf("incompatible restore did not preserve the original root: version=%d report=%+v err=%v", root.Version(), report, err)
	}
	if got := legacyFingerprint(); got != legacyPayload {
		t.Fatal("snapshot writes modified the authoritative event payload")
	}
}

func TestSnapshotWriterNeedsInsertOnlyOnCache(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-insert-only-role")
	commitFixture(t, pool, key, 0, "snapshot-insert-only-role", invite("reader"))
	const role = "es105_snapshot_insert_only"
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	for _, statement := range []string{
		`CREATE ROLE ` + role + ` NOLOGIN`,
		`GRANT USAGE ON SCHEMA public TO ` + role,
		`GRANT SELECT, UPDATE(head_version) ON es_stream_heads TO ` + role,
		`GRANT INSERT ON es_snapshots TO ` + role,
		`SET LOCAL ROLE ` + role,
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	var read, update bool
	if err := tx.QueryRow(ctx, `SELECT has_table_privilege('es_snapshots','SELECT'),has_table_privilege('es_snapshots','UPDATE')`).Scan(&read, &update); err != nil {
		t.Fatal(err)
	}
	if read || update {
		t.Fatal("role fixture unexpectedly grants SELECT or UPDATE on snapshots")
	}
	for i, version := range []int{2, 2, 1, 3} {
		snapshot, err := NewSnapshot(key, 1, version, json.RawMessage(`{"role":"reader","steps":1}`))
		if err != nil {
			t.Fatal(err)
		}
		err = (SnapshotStore{}).SaveWithinTx(ctx, tx, snapshot)
		// The first iteration inserts. All subsequent saves occupy the same
		// stream version, regardless of the submitted state schema version.
		if (i == 0 && err != nil) || (i != 0 && !errors.Is(err, ErrSnapshotConflict)) {
			t.Fatalf("INSERT-only snapshot writer received %v for save %d (schema %d)", err, i+1, version)
		}
	}
	if _, err := tx.Exec(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	var count, schema int
	if err := tx.QueryRow(ctx, `SELECT count(*),min(state_schema_version) FROM es_snapshots`).Scan(&count, &schema); err != nil || count != 1 || schema != 2 {
		t.Fatalf("unexpected rows from insert-only writer: count=%d schema=%d err=%v", count, schema, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentSnapshotSchemaWritersKeepFirstCommittedBytes(t *testing.T) {
	pool := pgSnapshotFixture(t)
	for _, tc := range []struct {
		name                      string
		first, second             int
		rollBackFirstBeforeCommit bool
	}{
		{name: "v2-commits-first", first: 2, second: 3},
		{name: "v3-commits-first", first: 3, second: 2},
		{name: "v2-rolls-back", first: 2, second: 3, rollBackFirstBeforeCommit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := fixtureKey(tc.name)
			commitFixture(t, pool, key, 0, tc.name, invite("reader"))
			first, err := NewSnapshot(key, 1, tc.first, json.RawMessage(`{"role": "reader", "steps": 1}`))
			if err != nil {
				t.Fatal(err)
			}
			second, err := NewSnapshot(key, 1, tc.second, json.RawMessage(`{"role":"reader","steps":1}`))
			if err != nil {
				t.Fatal(err)
			}
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			firstTx, err := pool.BeginTx(c, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			defer rollbackOwnedTx(c, firstTx)
			if err := (SnapshotStore{}).SaveWithinTx(c, firstTx, first); err != nil {
				t.Fatal(err)
			}
			secondTx, err := pool.BeginTx(c, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			firstPID, secondPID := int32(firstTx.Conn().PgConn().PID()), int32(secondTx.Conn().PgConn().PID())
			saved := make(chan error, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer rollbackOwnedTx(c, secondTx)
				err := (SnapshotStore{}).SaveWithinTx(c, secondTx, second)
				if err == nil || errors.Is(err, ErrSnapshotConflict) {
					if commitErr := secondTx.Commit(c); commitErr != nil {
						err = commitErr
					}
				}
				saved <- err
			}()
			defer func() {
				cancel()
				<-done
			}()
			for {
				var blocked bool
				if err := pool.QueryRow(c, `SELECT $1::int=ANY(pg_blocking_pids($2::int))`, firstPID, secondPID).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				select {
				case err := <-saved:
					t.Fatalf("competing write completed before the first transaction: %v", err)
				case <-time.After(10 * time.Millisecond):
				}
			}

			if tc.rollBackFirstBeforeCommit {
				if err := firstTx.Rollback(c); err != nil {
					t.Fatal(err)
				}
				if err := <-saved; err != nil {
					t.Fatalf("the competing writer did not survive rollback: %v", err)
				}
				assertPersistedSnapshot(t, pool, second)
				return
			}
			if err := firstTx.Commit(c); err != nil {
				t.Fatal(err)
			}
			if err := <-saved; !errors.Is(err, ErrSnapshotConflict) {
				t.Fatalf("the competing writer replaced a committed cache: %v", err)
			}
			assertPersistedSnapshot(t, pool, first)
		})
	}
}

func assertPersistedSnapshot(t *testing.T, pool *pgxpool.Pool, want Snapshot) time.Time {
	t.Helper()
	var schema int
	var state, checksum []byte
	var createdAt time.Time
	if err := pool.QueryRow(ctx, `SELECT state_schema_version,state_payload,checksum,created_at FROM es_snapshots
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4`,
		want.Key.OrganizationID, want.Key.AggregateType, want.Key.AggregateID, want.StreamVersion).Scan(&schema, &state, &checksum, &createdAt); err != nil {
		t.Fatal(err)
	}
	if schema != want.StateSchemaVersion || !bytes.Equal(state, want.State) || !bytes.Equal(checksum, want.Checksum[:]) {
		t.Fatalf("persisted snapshot metadata or bytes changed: schema=%d want=%d", schema, want.StateSchemaVersion)
	}
	return createdAt
}
