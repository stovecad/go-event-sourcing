package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type appendCountingTx struct {
	pgx.Tx
	calls     int
	afterExec func(string, pgconn.CommandTag)
}

func TestStoreAppendSingleSchemaVersionRange(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("Go int cannot represent a value above PostgreSQL integer maximum")
	}
	pool := poolForTest(t)
	store := Store{Registry: NewRegistry()}
	key := fixtureKey("append-schema-version")
	event := invite("reader")
	versionAboveMax := int64(math.MaxInt32) + 1
	for _, version := range []int{math.MaxInt32, int(versionAboveMax)} {
		if err := store.Registry.Register(event.Type, version, func(json.RawMessage) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	meta := EventMetadata{CommitID: "append-schema-version", CommandID: "append-schema-version", ActorID: "actor"}
	event.SchemaVersion = math.MaxInt32
	tooHigh := event
	tooHigh.SchemaVersion = int(versionAboveMax)
	for _, events := range [][]Event{{tooHigh}, {event, tooHigh}} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		got, err := store.AppendWithinTx(ctx, tx, key, 0, meta, []Event{event})
		if err != nil || len(got) != 1 || got[0].SchemaVersion != math.MaxInt32 {
			t.Fatalf("integer boundary returned %d events, err=%v", len(got), err)
		}
		// Preserve the prior client's range diagnostic, with no lossy int32 cast.
		got, err = store.AppendWithinTx(ctx, tx, key, 1, meta, events)
		if got != nil || err == nil || !strings.Contains(err.Error(), "unable to encode []int{") ||
			!strings.Contains(err.Error(), "2147483648 is greater than maximum value for int4") {
			t.Fatalf("out-of-range schema version returned %d events, err=%v", len(got), err)
		}
		if tx.Conn().PgConn().TxStatus() != 'T' {
			t.Fatalf("client range error aborted PostgreSQL transaction: %c", tx.Conn().PgConn().TxStatus())
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if head, events, outbox, _ := state(t, pool, key); head != 0 || events != 0 || outbox != 0 {
			t.Fatalf("rollback left head=%d events=%d outbox=%d", head, events, outbox)
		}
	}
}

func (tx *appendCountingTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.calls++
	tag, err := tx.Tx.Exec(ctx, sql, args...)
	if err == nil && tx.afterExec != nil {
		tx.afterExec(sql, tag)
	}
	return tag, err
}

func (tx *appendCountingTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	tx.calls++
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *appendCountingTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	tx.calls++
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func TestStoreAppendBatchesPreserveOrderingAndOutbox(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	types := []string{"BatchAdded", "BatchChanged"}
	for i, eventType := range types {
		if err := registry.Register(eventType, i+1, func(json.RawMessage) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	store := Store{Registry: registry}
	keyA := fixtureKey("append-batch-a")
	keyB := fixtureKey("append-batch-b")
	meta := EventMetadata{
		CommitID: "append-batch-commit", CommandID: "append-batch-command", ActorID: "append-batch-actor",
		CorrelationID: "append-batch-correlation", CausationID: "append-batch-cause",
	}
	event := func(sequence int) Event {
		index := sequence % len(types)
		return Event{
			Type:          types[index],
			SchemaVersion: index + 1,
			Payload:       fmt.Appendf(nil, `{"long_key":1e2,"i":%d}`, sequence),
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	appendEvents := func(key AggregateKey, expected ExpectedVersion, firstOrdinal int, events []Event, calls int) []EventEnvelope {
		t.Helper()
		counted := &appendCountingTx{Tx: tx}
		stored, err := store.AppendWithinTx(ctx, counted, key, expected, meta, events)
		if err != nil {
			t.Fatal(err)
		}
		if counted.calls != calls || len(stored) != len(events) {
			t.Fatalf("append %d events: got %d envelopes in %d SQL calls, want %d SQL calls", len(events), len(stored), counted.calls, calls)
		}
		for i, got := range stored {
			input := events[i]
			want := EventEnvelope{
				EventID: got.EventID, Key: key, StreamVersion: int64(expected) + int64(i) + 1,
				Type: input.Type, SchemaVersion: input.SchemaVersion, Payload: input.Payload,
				CommitID: meta.CommitID, Ordinal: firstOrdinal + i, CommandID: meta.CommandID,
				ActorID: meta.ActorID, CorrelationID: meta.CorrelationID, CausationID: meta.CausationID,
				ServerOccurredAt: got.ServerOccurredAt,
			}
			if got.EventID <= 0 || got.ServerOccurredAt.IsZero() || !reflect.DeepEqual(got, want) {
				t.Fatalf("returned envelope %d: got %+v, want %+v", i, got, want)
			}
			if &got.Payload[0] == &input.Payload[0] {
				t.Fatalf("returned envelope %d aliases the input payload", i)
			}
		}
		return stored
	}

	firstA := appendEvents(keyA, 0, 0, []Event{event(0)}, 6)
	firstB := appendEvents(keyB, 0, 1, []Event{event(1)}, 6)
	storedB := firstB
	for _, tc := range []struct{ n, calls int }{{4, 6}, {32, 6}, {255, 6}, {256, 6}, {257, 8}} {
		firstOrdinal := len(firstA) + len(storedB)
		batch := make([]Event, tc.n)
		for i := range batch {
			batch[i] = event(firstOrdinal + i)
		}
		storedB = append(storedB, appendEvents(keyB, ExpectedVersion(len(storedB)), firstOrdinal, batch, tc.calls)...)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	read, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	checkStream := func(key AggregateKey, stored []EventEnvelope) {
		t.Helper()
		loaded, err := store.LoadStreamWithinTx(ctx, read, key, 0)
		if err != nil || len(loaded) != len(stored) {
			t.Fatalf("load %s: got %d events, want %d, err=%v", key.AggregateID, len(loaded), len(stored), err)
		}
		for i, got := range loaded {
			want := stored[i]
			want.Payload = fmt.Appendf(nil, `{"i": %d, "long_key": 100}`, want.Ordinal)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("persisted envelope %d: got %+v, want %+v", i, got, want)
			}
		}
	}
	checkStream(keyA, firstA)
	checkStream(keyB, storedB)

	var events, outbox int
	if err := read.QueryRow(ctx, `SELECT count(*), count(o.event_id)
FROM es_stored_events e
LEFT JOIN es_outbox o ON o.event_id=e.event_id
WHERE e.commit_id=$1`, meta.CommitID).Scan(&events, &outbox); err != nil {
		t.Fatal(err)
	}
	if want := len(firstA) + len(storedB); events != want || outbox != want {
		t.Fatalf("commit has %d events and %d matching outbox rows, want %d of each", events, outbox, want)
	}
}

func TestStoreAppendSplitsRawBytesAndAdmitsLoneLargeInput(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	key := fixtureKey("append-raw-byte-chunks")
	meta := EventMetadata{CommitID: "byte-chunks", CommandID: "byte-chunks", ActorID: "actor"}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// JSON whitespace shrinks away in PostgreSQL. The split inputs each have
	// more than half of the raw byte target, while the lone input exceeds it.
	padded := func(n int) Event {
		event := invite("reader")
		event.Payload = append(bytes.Repeat([]byte{' '}, n), event.Payload...)
		return event
	}
	half := padded(maxAppendBatchBytes / 2)
	for _, tc := range []struct {
		events   []Event
		expected ExpectedVersion
		calls    int
	}{
		{[]Event{half, half}, 0, 8},
		{[]Event{padded(maxAppendBatchBytes)}, 2, 6},
	} {
		counted := &appendCountingTx{Tx: tx}
		got, err := store.AppendWithinTx(ctx, counted, key, tc.expected, meta, tc.events)
		if err != nil || counted.calls != tc.calls || len(got) != len(tc.events) {
			t.Fatalf("raw input %d events: envelopes=%d calls=%d want=%d err=%v", len(tc.events), len(got), counted.calls, tc.calls, err)
		}
		for i, envelope := range got {
			if !bytes.Equal(envelope.Payload, tc.events[i].Payload) || &envelope.Payload[0] == &tc.events[i].Payload[0] {
				t.Fatalf("raw input event %d lost exact bytes or owns the input buffer", i)
			}
		}
	}
	var events int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM es_stored_events WHERE payload::text='{"role": "reader"}'`).Scan(&events); err != nil || events != 3 {
		t.Fatalf("normalized events=%d, err=%v", events, err)
	}
}

func TestStoreAppendBatchFailureRequiresWholeCallerRollback(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	baselineKey := fixtureKey("append-rollback-baseline")
	key := fixtureKey("append-rollback-new-stream")
	commitFixture(t, pool, baselineKey, 0, "append-rollback-baseline", invite("baseline"))
	meta := EventMetadata{CommitID: "append-rollback-test", CommandID: "append-rollback-test", ActorID: "actor"}
	const goodMapping = "valid"
	mapping := IntegrationMapping{ProducerContext: "test", Map: func(EventEnvelope) ([]IntegrationEvent, error) {
		return []IntegrationEvent{{Type: goodMapping, SchemaVersion: 1, Payload: json.RawMessage(`{}`)}}, nil
	}}
	eventCountSQL := `SELECT (SELECT count(*) FROM es_stream_heads),
       (SELECT count(*) FROM es_stored_events), (SELECT count(*) FROM es_outbox),
       (SELECT count(*) FROM es_integration_events), (SELECT count(*) FROM es_receipts),
       (SELECT count(*) FROM es_test_member_view)`
	type counts struct{ heads, events, outbox, messages, receipts, authority int }
	assertCounts := func(t *testing.T, db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, want counts) {
		t.Helper()
		var got counts
		if err := db.QueryRow(ctx, eventCountSQL).Scan(&got.heads, &got.events, &got.outbox, &got.messages, &got.receipts, &got.authority); err != nil || got != want {
			t.Fatalf("row counts got %+v, want %+v, err=%v", got, want, err)
		}
	}
	chunk := func(last Event) []Event {
		events := make([]Event, maxAppendBatchEvents+1)
		for i := range events {
			events[i] = invite("accepted")
		}
		events[len(events)-1] = last
		return events
	}
	accepted := invite("accepted")
	suppressed := invite("suppress")
	// An input at the raw length limit becomes one byte larger in JSONB.
	oversized := invite(strings.Repeat("x", int(MaxAggregateReplayEventBytes)-len(`{"role":""}`)))
	for _, tc := range []struct {
		name        string
		events      []Event
		want        error
		wantSQL     string
		integration bool
		wantCalls   int
		wantStaged  counts
	}{
		{name: "zero rows single", events: []Event{suppressed}, want: pgx.ErrNoRows, wantCalls: 4, wantStaged: counts{2, 2, 2, 1, 1, 1}},
		{name: "zero rows bulk", events: []Event{suppressed, suppressed}, want: pgx.ErrNoRows, wantCalls: 4, wantStaged: counts{2, 2, 2, 1, 1, 1}},
		{name: "leading suppression", events: []Event{suppressed, accepted}, want: ErrEventGap, wantCalls: 4, wantStaged: counts{2, 3, 2, 1, 1, 1}},
		{name: "trailing suppression", events: []Event{accepted, suppressed}, want: ErrEventGap, wantCalls: 4, wantStaged: counts{2, 3, 2, 1, 1, 1}},
		{name: "unexpected ordinal", events: []Event{invite("renumber")}, want: ErrEventGap, wantCalls: 4, wantStaged: counts{2, 3, 2, 1, 1, 1}},
		{name: "later chunk oversized", events: chunk(oversized), want: ErrReplayBudgetExceeded, wantCalls: 6, wantStaged: counts{2, 258, 258, 1, 1, 1}},
		{name: "later chunk SQL rejection", events: chunk(invite("reject-later")), wantSQL: "23514", wantCalls: 6},
		{name: "outbox SQL rejection", events: []Event{invite("reject-outbox")}, wantSQL: "23514", wantCalls: 5},
		{name: "integration SQL rejection", events: []Event{accepted}, wantSQL: "23514", integration: true, wantCalls: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := tx.Exec(ctx, `INSERT INTO es_test_member_view VALUES ($1,$2,$3,'staged','owner',1)`, key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
				t.Fatal(err)
			}
			if err := store.InsertReceiptWithinTx(ctx, tx, Receipt{
				Key: key, CommandID: meta.CommandID, ActorID: meta.ActorID, CanonicalDigest: "digest", Outcome: json.RawMessage(`{}`),
			}); err != nil {
				t.Fatal(err)
			}
			// A successful append in this same transaction supplies staged domain,
			// outbox and integration rows that later errors must also roll back.
			if _, _, err := store.AppendWithIntegrationWithinTx(ctx, tx, key, 0, meta, []Event{accepted}, mapping); err != nil {
				t.Fatal(err)
			}
			installAppendFailureTriggers(t, tx)
			counted := &appendCountingTx{Tx: tx}
			var stored []EventEnvelope
			var messages []IntegrationEnvelope
			if tc.integration {
				stored, messages, err = store.AppendWithIntegrationWithinTx(ctx, counted, key, 1, meta, tc.events, IntegrationMapping{
					ProducerContext: "test", Map: func(EventEnvelope) ([]IntegrationEvent, error) {
						return []IntegrationEvent{
							{Type: goodMapping, SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
							{Type: "reject", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
						}, nil
					},
				})
			} else {
				stored, err = store.AppendWithinTx(ctx, counted, key, 1, meta, tc.events)
			}
			if stored != nil || messages != nil || counted.calls != tc.wantCalls {
				t.Errorf("returned envelopes=%d messages=%d calls=%d want=%d err=%v", len(stored), len(messages), counted.calls, tc.wantCalls, err)
			}
			if tc.wantSQL != "" {
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != tc.wantSQL || tx.Conn().PgConn().TxStatus() != 'E' {
					t.Errorf("SQL rejection=%v tx=%c, want SQLSTATE %s and failed transaction", err, tx.Conn().PgConn().TxStatus(), tc.wantSQL)
				}
			} else {
				if !errors.Is(err, tc.want) || tx.Conn().PgConn().TxStatus() != 'T' {
					t.Errorf("append refusal=%v tx=%c, want %v and healthy transaction", err, tx.Conn().PgConn().TxStatus(), tc.want)
				}
				assertCounts(t, tx, tc.wantStaged)
				var head int64
				if err := tx.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE aggregate_id=$1`, key.AggregateID).Scan(&head); err != nil || head != 1 {
					t.Fatalf("failure advanced head to %d, err=%v", head, err)
				}
			}
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			assertCounts(t, pool, counts{heads: 1, events: 1, outbox: 1})
			var head int64
			if err := pool.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE aggregate_id=$1`, baselineKey.AggregateID).Scan(&head); err != nil || head != 1 {
				t.Fatalf("rollback damaged baseline head=%d err=%v", head, err)
			}
		})
	}
}

func TestStoreAppendCancelBetweenChunksRequiresWholeCallerRollback(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	key := fixtureKey("append-cancel-between-chunks")
	commitFixture(t, pool, key, 0, "before-append-cancel", invite("baseline"))

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conn := tx.Conn()
	rollback := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return tx.Rollback(cleanupCtx)
	}
	defer func() { _ = rollback() }()

	meta := EventMetadata{CommitID: "append-cancel", CommandID: "append-cancel", ActorID: "actor"}
	if _, err := tx.Exec(ctx, `INSERT INTO es_test_member_view VALUES ($1,$2,$3,'staged','owner',1)`,
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, Receipt{
		Key: key, CommandID: meta.CommandID, ActorID: meta.ActorID, CanonicalDigest: "digest",
		OriginalExpectedVersion: 1, Outcome: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AppendWithIntegrationWithinTx(ctx, tx, key, 1, meta, []Event{invite("staged")}, IntegrationMapping{
		ProducerContext: "test", Map: func(EventEnvelope) ([]IntegrationEvent, error) {
			return []IntegrationEvent{{Type: "MemberInvited", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	type inventory struct {
		head, events, outbox, integration, receipts, authority int64
	}
	assertInventory := func(db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, want inventory) {
		t.Helper()
		readCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var got inventory
		err := db.QueryRow(readCtx, `SELECT
 (SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3),
 (SELECT count(*) FROM es_stored_events), (SELECT count(*) FROM es_outbox),
 (SELECT count(*) FROM es_integration_events), (SELECT count(*) FROM es_receipts),
 (SELECT count(*) FROM es_test_member_view)`, key.OrganizationID, key.AggregateType, key.AggregateID).
			Scan(&got.head, &got.events, &got.outbox, &got.integration, &got.receipts, &got.authority)
		if err != nil || got != want {
			t.Fatalf("append inventory got %+v, want %+v, err=%v", got, want, err)
		}
	}

	const firstChunkSize = 256
	events := make([]Event, firstChunkSize+1)
	for i := range events {
		events[i] = invite("batch")
	}
	staged := inventory{head: 2, events: firstChunkSize + 2, outbox: firstChunkSize + 2, integration: 1, receipts: 1, authority: 1}
	appendCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var outboxWrites int
	var headAdvanced bool
	counted := &appendCountingTx{Tx: tx, afterExec: func(sql string, tag pgconn.CommandTag) {
		switch {
		case strings.HasPrefix(sql, "INSERT INTO es_outbox("):
			outboxWrites++
			if outboxWrites == 1 {
				cancel()
				if tag.RowsAffected() != firstChunkSize {
					t.Fatalf("first outbox write inserted %d rows, want %d", tag.RowsAffected(), firstChunkSize)
				}
				// Observe the staged prefix while the caller is still in this
				// hook, before append can attempt the next chunk.
				assertInventory(tx, staged)
			}
		case strings.HasPrefix(sql, "UPDATE es_stream_heads "):
			headAdvanced = true
		}
	}}
	stored, err := store.AppendWithinTx(appendCtx, counted, key, 2, meta, events)
	if !errors.Is(err, context.Canceled) || stored != nil || outboxWrites != 1 || headAdvanced {
		t.Fatalf("append returned err=%v envelopes=%d outbox writes=%d head advanced=%t", err, len(stored), outboxWrites, headAdvanced)
	}
	if !conn.IsClosed() && conn.PgConn().TxStatus() == 'T' {
		assertInventory(tx, staged)
	}
	if err := rollback(); err != nil && !conn.IsClosed() {
		t.Fatalf("caller rollback: %v", err)
	}
	assertInventory(pool, inventory{head: 1, events: 1, outbox: 1})
}

func installAppendFailureTriggers(t *testing.T, tx pgx.Tx) {
	t.Helper()
	for _, statement := range []string{
		`CREATE FUNCTION pg_temp.append_event_fault() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 CASE NEW.payload->>'role'
 WHEN 'suppress' THEN RETURN NULL;
 WHEN 'renumber' THEN NEW.event_ordinal := NEW.event_ordinal + 10;
 WHEN 'reject-later' THEN
  IF (SELECT count(*) FROM es_outbox o JOIN es_stored_events e USING (event_id) WHERE e.commit_id=NEW.commit_id) <> 257 THEN
   RAISE EXCEPTION 'previous outbox chunk missing';
  END IF;
  RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='later event rejected';
 ELSE NULL;
 END CASE;
 RETURN NEW;
END $$`,
		`CREATE TRIGGER append_event_fault BEFORE INSERT ON es_stored_events FOR EACH ROW EXECUTE FUNCTION pg_temp.append_event_fault()`,
		`CREATE FUNCTION pg_temp.append_outbox_fault() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (SELECT payload->>'role' FROM es_stored_events WHERE event_id=NEW.event_id) = 'reject-outbox' THEN
  RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='outbox rejected staged event';
 END IF;
 RETURN NEW;
END $$`,
		`CREATE TRIGGER append_outbox_fault BEFORE INSERT ON es_outbox FOR EACH ROW EXECUTE FUNCTION pg_temp.append_outbox_fault()`,
		`CREATE FUNCTION pg_temp.append_integration_fault() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.event_type='reject' THEN
  IF NOT EXISTS (SELECT 1 FROM es_integration_events WHERE source_event_id=NEW.source_event_id AND integration_ordinal=0) THEN
   RAISE EXCEPTION 'previous integration row missing';
  END IF;
  RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='integration rejected';
 END IF;
 RETURN NEW;
END $$`,
		`CREATE TRIGGER append_integration_fault BEFORE INSERT ON es_integration_events FOR EACH ROW EXECUTE FUNCTION pg_temp.append_integration_fault()`,
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreAppendBatchStatementTriggerAndRLSGrants(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	key := fixtureKey("append-rls")
	meta := EventMetadata{CommitID: "append-rls", CommandID: "append-rls", ActorID: "actor"}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, statement := range []string{
		`CREATE ROLE es_relia_append_writer NOLOGIN`,
		`GRANT USAGE ON SCHEMA public TO es_relia_append_writer`,
		`GRANT INSERT (org_id,aggregate_type,aggregate_id,head_version),
 SELECT (org_id,aggregate_type,aggregate_id,head_version), UPDATE (head_version)
 ON es_stream_heads TO es_relia_append_writer`,
		`GRANT INSERT (org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id,correlation_id,causation_id),
 SELECT (event_id,event_ordinal,server_occurred_at,commit_id)
 ON es_stored_events TO es_relia_append_writer`,
		`GRANT INSERT (event_id) ON es_outbox TO es_relia_append_writer`,
		`ALTER TABLE es_stored_events ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY es_relia_append_tenant ON es_stored_events TO es_relia_append_writer USING (org_id='org_A')`,
		`CREATE FUNCTION pg_temp.append_statement_log() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM set_config('es_relia.append_statements', concat_ws(',', nullif(current_setting('es_relia.append_statements',true),''),
  TG_TABLE_NAME || ':' || (SELECT count(*) FROM inserted)), true);
 RETURN NULL;
END $$`,
		`CREATE TRIGGER append_event_statement AFTER INSERT ON es_stored_events
 REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.append_statement_log()`,
		`CREATE TRIGGER append_outbox_statement AFTER INSERT ON es_outbox
 REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.append_statement_log()`,
		`CREATE FUNCTION pg_temp.append_staged_event_check() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM es_stored_events WHERE event_id=NEW.event_id) THEN
  RAISE EXCEPTION 'outbox trigger cannot see staged event';
 END IF;
 RETURN NEW;
END $$`,
		`CREATE TRIGGER append_staged_event_check BEFORE INSERT ON es_outbox
 FOR EACH ROW EXECUTE FUNCTION pg_temp.append_staged_event_check()`,
		`SET LOCAL ROLE es_relia_append_writer`,
	} {
		if _, err := tx.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	events := make([]Event, maxAppendBatchEvents+1)
	for i := range events {
		events[i] = invite("reader")
	}
	stored, err := store.AppendWithinTx(ctx, tx, key, 0, meta, events)
	if err != nil || len(stored) != len(events) {
		t.Fatalf("scoped grant/RLS append returned %d events, err=%v", len(stored), err)
	}
	var order string
	const want = "es_stored_events:256,es_outbox:256,es_stored_events:1,es_outbox:1"
	if err := tx.QueryRow(ctx, `SELECT current_setting('es_relia.append_statements')`).Scan(&order); err != nil || order != want {
		t.Fatalf("statement triggers got %q, want %q, err=%v", order, want, err)
	}
	denied := key
	denied.OrganizationID = "org_B"
	meta.CommitID = "append-rls-denied"
	stored, err = store.AppendWithinTx(ctx, tx, denied, 0, meta, []Event{invite("reader"), invite("reader")})
	var pgErr *pgconn.PgError
	if stored != nil || !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("RLS rejection returned %d envelopes, err=%v, want SQLSTATE 42501", len(stored), err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_stored_events`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("RLS test rollback left %d events, err=%v", count, err)
	}
}
