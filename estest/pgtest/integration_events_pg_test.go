package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func bc02Events(t *testing.T, names ...string) []es.Event {
	t.Helper()
	result := make([]es.Event, len(names))
	for i, name := range names {
		e, err := codec.Encode(label{Name: name})
		if err != nil {
			t.Fatal(err)
		}
		result[i] = e
	}
	return result
}

func bc02Meta(id string) es.EventMetadata {
	return es.EventMetadata{CommitID: id, CommandID: id, ActorID: "actor"}
}

func bc02Receipt(c context.Context, tx pgx.Tx, s es.Store, id string, expected int64) error {
	outcome, err := json.Marshal(struct {
		CommitID string `json:"commit_id"`
	}{id})
	if err != nil {
		return err
	}
	return s.InsertReceiptWithinTx(c, tx, es.Receipt{Key: key, CommandID: id, ActorID: "actor", CanonicalDigest: id, OriginalExpectedVersion: es.ExpectedVersion(expected), Outcome: outcome})
}

// Example application-owned recovery recipe: exact trusted receipt scope,
// actor/digest/expected verification and original commit ID, no mapper.
func bc02Recover(c context.Context, tx pgx.Tx, id, actor, digest string, expected int64) ([]es.IntegrationEnvelope, error) {
	var storedActor, storedDigest, commitID string
	var storedExpected int64
	err := tx.QueryRow(c, "SELECT actor_id,digest,original_expected_version,outcome->>'commit_id' FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4", key.OrganizationID, key.AggregateType, key.AggregateID, id).Scan(&storedActor, &storedDigest, &storedExpected, &commitID)
	if err != nil {
		return nil, err
	}
	if storedActor != actor || storedDigest != digest || storedExpected != expected || commitID == "" {
		return nil, es.ErrInvalidEvent
	}
	rows, err := tx.Query(c, "SELECT i.producer_context,e.org_id,i.source_event_id,i.integration_ordinal,i.event_type,i.event_schema_version,i.payload FROM es_stored_events e JOIN es_integration_events i ON i.source_event_id=e.event_id WHERE e.org_id=$1 AND e.aggregate_type=$2 AND e.aggregate_id=$3 AND e.command_id=$4 AND e.commit_id=$5 ORDER BY e.event_ordinal,i.integration_ordinal", key.OrganizationID, key.AggregateType, key.AggregateID, id, commitID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]es.IntegrationEnvelope, 0)
	for rows.Next() {
		var m es.IntegrationEnvelope
		var payload []byte
		if err := rows.Scan(&m.ProducerContext, &m.OrganizationID, &m.SourceEventID, &m.Ordinal, &m.Type, &m.SchemaVersion, &payload); err != nil {
			return nil, err
		}
		m.Payload = append(json.RawMessage(nil), payload...)
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func bc02CheckCounts(t *testing.T, c context.Context, r *pgxpool.Conn, events, receipts, children int) {
	t.Helper()
	for _, pair := range []struct {
		table string
		want  int
	}{
		{"es_stored_events", events}, {"es_outbox", events}, {"es_receipts", receipts}, {"es_integration_events", children},
	} {
		if got := count(t, c, r, "SELECT count(*) FROM "+pair.table); got != pair.want {
			t.Fatalf("%s count: %d != %d", pair.table, got, pair.want)
		}
	}
}

func bc02Root(t *testing.T, s es.Store) *es.AggregateRoot[[]string] {
	t.Helper()
	root, err := es.NewAggregateRoot(key, []string{}, func(v []string) ([]string, error) { return append([]string(nil), v...), nil }, s.Registry)
	if err != nil {
		t.Fatal(err)
	}
	reducer, err := es.TypedAggregateReducer(codec, func(v *[]string, e label) error {
		*v = append(*v, e.Name)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(es.AggregatePartial[[]string]{Name: "labels", Handlers: map[es.EventSignature]es.AggregateReducer[[]string]{codec.Signature(): reducer}}); err != nil {
		t.Fatal(err)
	}
	return root
}

func bc02Map(contextID string, calls *int) es.IntegrationMapping {
	return es.IntegrationMapping{ProducerContext: contextID, Map: func(e es.EventEnvelope) ([]es.IntegrationEvent, error) {
		*calls++
		v, err := codec.DecodeEnvelope(e)
		if err != nil {
			return nil, err
		}
		switch v.Name {
		case "zero":
			return nil, nil
		case "one":
			return []es.IntegrationEvent{{Type: "public-label", SchemaVersion: 1, Payload: json.RawMessage(` { "value": 1.00 } `)}}, nil
		default:
			return []es.IntegrationEvent{
				{Type: "public-label", SchemaVersion: 1, Payload: json.RawMessage(`{"value":2}`)},
				{Type: "public-label", SchemaVersion: 2, Payload: json.RawMessage(`{"second":true,"value":2}`)},
			}, nil
		}
	}}
}

func TestBC02AtomicMappingAndRecovery(t *testing.T) {
	p, other := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	ra, rb := readConn(t, c, p), readConn(t, c, other)
	root := bc02Root(t, s)
	for _, e := range bc02Events(t, "zero", "one", "many") {
		if err := root.Record(e); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	mapping := bc02Map("context-a", &calls)
	for _, invalid := range []struct {
		root *es.AggregateRoot[[]string]
		err  error
	}{
		{bc02Root(t, storeFor(t)), es.ErrInvalidEvent},
		{bc02Root(t, s), es.ErrNoPendingEvents},
	} {
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		domain, messages, err := es.AppendAggregatePendingWithIntegrationWithinTx(c, tx, s, invalid.root, bc02Meta("first"), mapping)
		if domain != nil || messages != nil || !errors.Is(err, invalid.err) || tx.Rollback(c) != nil {
			t.Fatal("typed root guard and caller rollback")
		}
	}
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	stored, messages, err := es.AppendAggregatePendingWithIntegrationWithinTx(c, tx, s, root, bc02Meta("first"), mapping)
	if err != nil || len(stored) != 3 || len(messages) != 3 || calls != 3 || root.Version() != 0 || len(root.PendingEvents()) != 3 {
		t.Fatalf("typed append: %d %d %v", len(stored), len(messages), err)
	}
	if messages[0].SourceEventID != stored[1].EventID || messages[0].Ordinal != 0 ||
		messages[1].SourceEventID != stored[2].EventID || messages[1].Ordinal != 0 || messages[2].Ordinal != 1 ||
		messages[2].SchemaVersion != 2 || string(messages[0].Payload) != ` { "value": 1.00 } ` {
		t.Fatal("0/1/N mapping")
	}
	if err := bc02Receipt(c, tx, s, "first", 0); err != nil {
		t.Fatal(err)
	}
	bc02CheckCounts(t, c, ra, 0, 0, 0)
	if tx.Commit(c) != nil || root.AcceptCommitted(stored) != nil || root.Version() != 3 || len(root.PendingEvents()) != 0 {
		t.Fatal("physical commit/ack")
	}
	bc02CheckCounts(t, c, ra, 3, 1, 3)
	bc02CheckCounts(t, c, rb, 0, 0, 0)
	read, err := ra.BeginTx(c, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(c)
	got, err := bc02Recover(c, read, "first", "actor", "first", 0)
	if err != nil || !reflect.DeepEqual(got, messages) {
		t.Fatalf("exact byte/identity recovery: %v", err)
	}
	if _, err := bc02Recover(c, read, "first", "other", "first", 0); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("actor mismatch")
	}
	if _, err := bc02Recover(c, read, "first", "actor", "different", 0); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("digest mismatch")
	}
	history, err := s.LoadStreamWithinTx(c, read, key, 0)
	replayed := bc02Root(t, s)
	if err != nil || replayed.Rehydrate(history) != nil || replayed.Version() != 3 || len(replayed.PendingEvents()) != 0 {
		t.Fatal("rehydration")
	}
	if err := read.Commit(c); err != nil {
		t.Fatal(err)
	}
	snapshotCodec := es.SnapshotCodec[[]string]{SchemaVersion: 1, Encode: func(v []string) (json.RawMessage, error) {
		return json.Marshal(v)
	}, Decode: func(raw json.RawMessage) ([]string, error) {
		var v []string
		err := json.Unmarshal(raw, &v)
		return v, err
	}}
	save := bc01Begin(t, c, p)
	defer save.Rollback(c)
	if err := es.SaveAggregateSnapshotWithinTx(c, save, root, snapshotCodec); err != nil || save.Commit(c) != nil {
		t.Fatal("snapshot save")
	}
	restore := bc01Begin(t, c, p)
	defer restore.Rollback(c)
	restored := bc02Root(t, s)
	rep, err := es.RestoreAggregateWithinTx(c, restore, s, restored, snapshotCodec, nil)
	if err != nil || !rep.UsedSnapshot || restored.Version() != 3 || restore.Commit(c) != nil {
		t.Fatal("snapshot restore")
	}
	pr := es.Projector{Name: "bc02-projection", Generation: 1, AggregateType: key.AggregateType, Store: s, Apply: func(_ context.Context, _ pgx.Tx, _ es.AggregateKey, page []es.EventEnvelope) error {
		if len(page) != 3 {
			return es.ErrEventGap
		}
		return nil
	}}
	if n, err := pr.ProjectStreamPage(c, p, key, 3); err != nil || n != 3 {
		t.Fatalf("projection: %d %v", n, err)
	}
	var handled []int64
	reactor := es.Reactor{Name: "bc02-legacy", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, HandleDelivery: func(_ context.Context, e es.EventEnvelope, d es.ReactorDelivery) error {
		want, err := es.ReactorIdempotencyKey(key.OrganizationID, "bc02-legacy", e.EventID)
		if err != nil || d.IdempotencyKey != want {
			return es.ErrInvalidEvent
		}
		handled = append(handled, e.EventID)
		return nil
	}}
	for i := 0; i < 3; i++ {
		report, err := reactor.TickOnce(c, p)
		if err != nil || !report.Delivered {
			t.Fatalf("old reactor: %v", err)
		}
	}
	if calls != 3 || !reflect.DeepEqual(handled, []int64{stored[0].EventID, stored[1].EventID, stored[2].EventID}) {
		t.Fatal("replay/reactor invoked mapper or changed legacy identities")
	}
	bc02CheckCounts(t, c, ra, 3, 1, 3)
	otherTx := bc01Begin(t, c, other)
	defer otherTx.Rollback(c)
	otherCalls := 0
	otherStored, otherMessages, err := s.AppendWithIntegrationWithinTx(c, otherTx, key, 0, bc02Meta("first"), bc02Events(t, "zero", "one", "many"), bc02Map("context-b", &otherCalls))
	if err != nil || len(otherStored) != 3 || len(otherMessages) != 3 || bc02Receipt(c, otherTx, s, "first", 0) != nil || otherTx.Commit(c) != nil {
		t.Fatal("other context")
	}
	for i := range messages {
		a, b := messages[i], otherMessages[i]
		if a.SourceEventID != b.SourceEventID || a.Ordinal != b.Ordinal || a.OrganizationID != b.OrganizationID || a.ProducerContext == b.ProducerContext {
			t.Fatal("cross-context identity")
		}
	}
	bc02CheckCounts(t, c, ra, 3, 1, 3)
	bc02CheckCounts(t, c, rb, 3, 1, 3)
	t.Log("BC02_ATOMIC_0_1_N_TYPED_RECOVERY_REPLAY_CONTEXT PASS")
}

func bc02FixtureDDL(t *testing.T, c context.Context, p *pgxpool.Pool) {
	t.Helper()
	schema := pgx.Identifier{bc01Schema(t, c, p)}.Sanitize()
	if _, err := p.Exec(c, "CREATE TABLE "+schema+".bc02_authority (id int PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := p.Exec(cc, "DROP TABLE "+schema+".bc02_authority RESTRICT"); err != nil {
			t.Error("authority cleanup")
		}
	})
	sql := "CREATE FUNCTION " + schema + `.bc02_fail() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$ BEGIN
	IF NEW.event_type='reject' THEN
		IF EXISTS (SELECT 1 FROM ` + schema + `.es_integration_events WHERE source_event_id=NEW.source_event_id AND integration_ordinal=0) THEN
			RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='bc02 after first child';
		ELSE RAISE EXCEPTION USING ERRCODE='P0001', MESSAGE='bc02 missing prior child';
		END IF;
	END IF;
	IF NEW.event_type='duplicate' THEN
		INSERT INTO ` + schema + `.es_integration_events VALUES(NEW.source_event_id,NEW.integration_ordinal,NEW.producer_context,'existing',1,convert_to('{}','UTF8'));
	END IF;
	RETURN NEW;
	END; $$;`
	if _, err := p.Exec(c, sql); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := p.Exec(cc, "DROP FUNCTION "+schema+".bc02_fail() RESTRICT"); err != nil {
			t.Error("function cleanup")
		}
	})
	if _, err := p.Exec(c, "CREATE TRIGGER bc02_fail BEFORE INSERT ON "+schema+".es_integration_events FOR EACH ROW EXECUTE FUNCTION "+schema+".bc02_fail()"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := p.Exec(cc, "DROP TRIGGER bc02_fail ON "+schema+".es_integration_events"); err != nil {
			t.Error("trigger cleanup")
		}
	})
}

func TestBC02AtomicRollback(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	bc02FixtureDDL(t, c, p)
	reader := readConn(t, c, p)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if bc02Receipt(c, tx, s, "receipt-fail", 0) != nil || tx.Commit(c) != nil {
		t.Fatal("existing receipt setup")
	}
	noop := bc01Begin(t, c, p)
	defer noop.Rollback(c)
	none, err := bc02Recover(c, noop, "receipt-fail", "actor", "receipt-fail", 0)
	if err != nil || len(none) != 0 || noop.Commit(c) != nil {
		t.Fatal("receipt-only no-op recovery")
	}
	for i, kind := range []string{"mapper", "invalid-output", "insert", "duplicate", "receipt-fail", "cas"} {
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if _, err := tx.Exec(c, "INSERT INTO bc02_authority VALUES($1)", i); err != nil {
			t.Fatal(err)
		}
		calls := 0
		mapping := es.IntegrationMapping{ProducerContext: "context", Map: func(es.EventEnvelope) ([]es.IntegrationEvent, error) {
			calls++
			if kind == "mapper" && calls == 2 {
				return nil, errors.New("private mapper failure")
			}
			first := es.IntegrationEvent{Type: "ok", SchemaVersion: 1, Payload: json.RawMessage("{}")}
			if kind == "invalid-output" && calls == 2 {
				first.Payload = json.RawMessage{'"', 0xff, '"'}
			}
			if kind == "insert" {
				return []es.IntegrationEvent{first, {Type: "reject", SchemaVersion: 1, Payload: json.RawMessage("{}")}}, nil
			}
			if kind == "duplicate" {
				first.Type = "duplicate"
			}
			return []es.IntegrationEvent{first}, nil
		}}
		expected := es.ExpectedVersion(0)
		if kind == "cas" {
			expected = 1
		}
		stored, messages, err := s.AppendWithIntegrationWithinTx(c, tx, key, expected, bc02Meta(kind), bc02Events(t, "one", "many"), mapping)
		switch kind {
		case "mapper", "invalid-output":
			var tentative, children int
			if err != es.ErrInvalidEvent || calls != 2 || tx.QueryRow(c, "SELECT (SELECT count(*) FROM es_stored_events),(SELECT count(*) FROM es_integration_events)").Scan(&tentative, &children) != nil || tentative != 2 || children != 0 {
				t.Fatal("healthy transaction after mapper failure")
			}
		case "insert":
			var pe *pgconn.PgError
			if !errors.As(err, &pe) || pe.Code != "23514" || pe.Message != "bc02 after first child" {
				t.Fatalf("partial insert failure: %v", err)
			}
		case "duplicate":
			if !bc01SQLState(err, "23505") {
				t.Fatalf("identity conflict not rejected: %v", err)
			}
		case "receipt-fail":
			if err != nil || len(stored) != 2 || len(messages) != 2 || !bc01SQLState(bc02Receipt(c, tx, s, kind, 0), "23505") {
				t.Fatal("receipt failure after writes")
			}
		case "cas":
			if !errors.Is(err, es.ErrVersionConflict) || calls != 0 {
				t.Fatal("CAS before mapper")
			}
		}
		if kind != "receipt-fail" && (stored != nil || messages != nil) {
			t.Fatal("error returned success envelopes")
		}
		bc02CheckCounts(t, c, reader, 0, 1, 0)
		if tx.Rollback(c) != nil {
			t.Fatal("caller rollback")
		}
		bc02CheckCounts(t, c, reader, 0, 1, 0)
		if count(t, c, reader, "SELECT count(*) FROM es_stream_heads") != 0 || count(t, c, reader, "SELECT count(*) FROM bc02_authority") != 0 {
			t.Fatal("partial command committed")
		}
	}
	t.Log("BC02_MAPPER_PARTIAL_INSERT_CONFLICT_RECEIPT_CAS_ROLLBACK PASS")
}
