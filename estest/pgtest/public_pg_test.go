package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

type label struct {
	Name string `json:"name"`
}

var codec = es.TypedEventCodec[label]{Type: "LabelAdded", SchemaVersion: 1, Validate: func(v label) error {
	if v.Name == "" {
		return es.ErrInvalidEvent
	}
	return nil
}}

var key = es.AggregateKey{OrganizationID: "tenant", AggregateType: "labels", AggregateID: "one"}

func storeFor(t testing.TB) es.Store {
	t.Helper()
	s := es.Store{Registry: es.NewRegistry()}
	if err := codec.Register(s.Registry); err != nil {
		t.Fatal("register")
	}
	return s
}

func appendTx(t testing.TB, c context.Context, tx pgx.Tx, s es.Store, k es.AggregateKey, expected int64, id string, values ...string) ([]es.EventEnvelope, error) {
	t.Helper()
	var events []es.Event
	for _, v := range values {
		e, err := codec.Encode(label{Name: v})
		if err != nil {
			t.Fatal("encode")
		}
		events = append(events, e)
	}
	out, err := s.AppendWithinTx(c, tx, k, es.ExpectedVersion(expected), es.EventMetadata{CommitID: id, CommandID: id, ActorID: "actor"}, events)
	if err != nil {
		return nil, err
	}
	err = s.InsertReceiptWithinTx(c, tx, es.Receipt{Key: k, CommandID: id, ActorID: "actor", CanonicalDigest: id, OriginalExpectedVersion: es.ExpectedVersion(expected), Outcome: json.RawMessage(`{"ok":true}`)})
	return out, err
}

func commit(t testing.TB, c context.Context, p *pgxpool.Pool, s es.Store, k es.AggregateKey, expected int64, id string, values ...string) []es.EventEnvelope {
	t.Helper()
	tx, err := p.Begin(c)
	if err != nil {
		t.Fatal("begin")
	}
	defer tx.Rollback(c)
	out, err := appendTx(t, c, tx, s, k, expected, id, values...)
	if err != nil || tx.Commit(c) != nil {
		t.Fatal("physical append commit")
	}
	return out
}

func contextFor(t testing.TB) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	t.Cleanup(cancel)
	return c
}

func readConn(t testing.TB, c context.Context, p *pgxpool.Pool) *pgxpool.Conn {
	t.Helper()
	conn, err := p.Acquire(c)
	if err != nil {
		t.Fatal("independent reader")
	}
	t.Cleanup(conn.Release)
	return conn
}

func count(t testing.TB, c context.Context, reader *pgxpool.Conn, q string, args ...any) int {
	t.Helper()
	var n int
	if err := reader.QueryRow(c, q, args...).Scan(&n); err != nil {
		t.Fatal("count query")
	}
	return n
}

func TestPublicStoreAndIsolation(t *testing.T) {
	p, other := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	reader, otherReader := readConn(t, c, p), readConn(t, c, other)
	tx, err := p.Begin(c)
	if err != nil {
		t.Fatal("begin")
	}
	defer tx.Rollback(c)
	if tx.Conn().PgConn().PID() == reader.Conn().PgConn().PID() {
		t.Fatal("not independent backend")
	}
	out, err := appendTx(t, c, tx, s, key, 0, "first", "red", "blue")
	if err != nil || len(out) != 2 || count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 0 {
		t.Fatal("uncommitted visibility")
	}
	if err := tx.Commit(c); err != nil {
		t.Fatal("commit")
	}
	read, err := reader.BeginTx(c, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal("read transaction")
	}
	defer read.Rollback(c)
	history, err := s.LoadStreamWithinTx(c, read, key, 0)
	if err != nil || len(history) != 2 || history[0].EventID != out[0].EventID || history[1].EventID != out[1].EventID || history[1].StreamVersion != 2 || history[1].CommandID != "first" {
		t.Fatal("durable history")
	}
	var names []string
	for _, e := range history {
		v, err := codec.DecodeEnvelope(e)
		if err != nil {
			t.Fatal("decode")
		}
		names = append(names, v.Name)
	}
	if !reflect.DeepEqual(names, []string{"red", "blue"}) || read.Commit(c) != nil {
		t.Fatal("durable replay input")
	}
	for q, want := range map[string]int{
		"SELECT count(*) FROM es_receipts WHERE command_id='first' AND actor_id='actor' AND digest='first' AND original_expected_version=0 AND outcome='{\"ok\":true}'::jsonb": 1,
		"SELECT count(*) FROM es_outbox o JOIN es_stored_events e USING(event_id) WHERE e.command_id='first' AND o.attempts=0 AND NOT o.delivered":                             2,
		"SELECT count(*) FROM es_stream_heads WHERE head_version=2":                                                                                                            1,
	} {
		if count(t, c, reader, q) != want {
			t.Fatal("durable receipt/outbox/head")
		}
	}
	tx, err = p.Begin(c)
	if err != nil {
		t.Fatal("begin stale")
	}
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 0, "stale", "bad"); !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("CAS")
	}
	if tx.Rollback(c) != nil {
		t.Fatal("stale rollback")
	}
	tx, err = p.Begin(c)
	if err != nil {
		t.Fatal("begin rollback")
	}
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 2, "rollback", "bad"); err != nil || tx.Rollback(c) != nil {
		t.Fatal("rollback")
	}
	if count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 2 || count(t, c, reader, "SELECT count(*) FROM es_receipts") != 1 || count(t, c, reader, "SELECT count(*) FROM es_outbox") != 2 {
		t.Fatal("rollback leaked durable writes")
	}
	if count(t, c, otherReader, "SELECT count(*) FROM es_stored_events") != 0 {
		t.Fatal("fixture isolation")
	}
	commit(t, c, other, s, key, 0, "first", "independent")
	if count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 2 || count(t, c, otherReader, "SELECT count(*) FROM es_stored_events") != 1 {
		t.Fatal("cross-schema write")
	}
	t.Log("DX02C_REAL_STORE PASS")
}

func TestPublicProjectorAtomicityAndCompetition(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	reader := readConn(t, c, p)
	var schema string
	if err := reader.QueryRow(c, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal("schema")
	}
	table := pgx.Identifier{schema, "app_labels"}.Sanitize()
	if _, err := p.Exec(c, "CREATE TABLE "+table+" (generation int,org text,typ text,id text,version bigint,label text,PRIMARY KEY(generation,org,typ,id,version))"); err != nil {
		t.Fatal("application DDL")
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := p.Exec(c, "DROP TABLE "+table+" RESTRICT"); err != nil {
			t.Error("application cleanup")
		}
	})
	commit(t, c, p, s, key, 0, "project", "red", "blue", "green")
	makeProjector := func(generation int) es.Projector {
		return es.Projector{Name: "labels-view", Generation: generation, AggregateType: key.AggregateType, Store: s,
			Apply: func(c context.Context, tx pgx.Tx, k es.AggregateKey, page []es.EventEnvelope) error {
				for _, e := range page {
					v, err := codec.DecodeEnvelope(e)
					if err != nil {
						return err
					}
					if _, err := tx.Exec(c, "INSERT INTO "+table+" VALUES($1,$2,$3,$4,$5,$6)", generation, k.OrganizationID, k.AggregateType, k.AggregateID, e.StreamVersion, v.Name); err != nil {
						return err
					}
				}
				return nil
			}}
	}
	check := func(g, want int) {
		t.Helper()
		var n, last int
		err := reader.QueryRow(c, "SELECT (SELECT count(*) FROM "+table+" WHERE generation=$1),COALESCE((SELECT last_version FROM es_checkpoints WHERE projector='labels-view' AND generation=$1),0)", g).Scan(&n, &last)
		if err != nil || n != want || last != want {
			t.Fatal("read model/checkpoint mismatch")
		}
	}
	pr := makeProjector(1)
	failure := errors.New("test checkpoint failure")
	pr.BeforeCheckpoint = func() error { return failure }
	if n, err := pr.ProjectStreamPage(c, p, key, 1); n != 0 || !errors.Is(err, failure) {
		t.Fatal("rollback injection")
	}
	check(1, 0)
	pr.BeforeCheckpoint = nil
	if n, err := pr.ProjectStreamPage(c, p, key, 1); err != nil || n != 1 {
		t.Fatal("retry")
	}
	check(1, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	first := pr
	first.BeforeCheckpoint = func() error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}
	type result struct {
		n   int
		err error
	}
	a, b := make(chan result, 1), make(chan result, 1)
	go func() { n, err := first.ProjectStreamPage(c, p, key, 1); a <- result{n, err} }()
	select {
	case <-entered:
	case <-c.Done():
		t.Fatal("first worker did not reach checkpoint")
	}
	go func() { n, err := pr.ProjectStreamPage(c, p, key, 1); b <- result{n, err} }()
	// Observe actual lock contention on the fixture-tagged connection, not a sleep.
	blocked := false
	for !blocked && c.Err() == nil {
		if err := reader.QueryRow(c, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND cardinality(pg_blocking_pids(pid))>0)", schema).Scan(&blocked); err != nil {
			break
		}
	}
	close(release)
	ra, rb := <-a, <-b
	if !blocked || ra.err != nil || rb.err != nil || ra.n != 1 || rb.n != 1 {
		t.Fatal("competing projector qualification")
	}
	check(1, 3)
	if n, err := makeProjector(2).ProjectStreamPage(c, p, key, 2); err != nil || n != 2 {
		t.Fatal("shadow generation")
	}
	check(1, 3)
	check(2, 2)
	var names []string
	if err := reader.QueryRow(c, "SELECT array_agg(label ORDER BY version) FROM "+table+" WHERE generation=1").Scan(&names); err != nil || !reflect.DeepEqual(names, []string{"red", "blue", "green"}) {
		t.Fatal("ordered projection")
	}
	if count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 3 || count(t, c, reader, "SELECT count(*) FROM es_outbox") != 3 {
		t.Fatal("projection appended source or effects")
	}
	t.Log("DX02C_REAL_PROJECTOR PASS")
}

func TestPublicReactorClaimRetryLeaseAndFence(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	reader := readConn(t, c, p)
	e := commit(t, c, p, s, key, 0, "react", "red")[0]
	foreign := key
	foreign.OrganizationID = "foreign"
	commit(t, c, p, s, foreign, 0, "foreign", "other")
	var intents []string
	var original es.ReactorDelivery
	var handlerProblem error
	r := es.Reactor{Name: "notice", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, MaxAttempts: 3, LeaseDuration: time.Minute, RetryBase: time.Minute, RetryMax: time.Minute}
	r.HandleDelivery = func(c context.Context, envelope es.EventEnvelope, d es.ReactorDelivery) error {
		var status string
		var attempts int
		if err := reader.QueryRow(c, "SELECT status,attempts FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2", r.Name, envelope.EventID).Scan(&status, &attempts); err != nil || status != "inflight" || attempts != d.Attempt || envelope.EventID != e.EventID {
			handlerProblem = errors.New("claim not durably visible")
			return handlerProblem
		}
		if err := d.Renew(c); err != nil {
			handlerProblem = errors.New("renew failed")
			return handlerProblem
		}
		intents = append(intents, d.IdempotencyKey)
		if d.Attempt == 1 {
			original = d
			// A competing worker must not claim the still-valid lease.
			competitor := r
			competitor.HandleDelivery = func(context.Context, es.EventEnvelope, es.ReactorDelivery) error {
				handlerProblem = errors.New("duplicate live claim")
				return handlerProblem
			}
			rep, err := competitor.TickOnce(c, p)
			if err != nil || rep.Claimed {
				handlerProblem = errors.New("competing claim")
				return handlerProblem
			}
			return errors.New("synthetic port failure")
		}
		if !errors.Is(original.Renew(c), es.ErrReactorLeaseLost) {
			handlerProblem = errors.New("old lease not fenced")
			return handlerProblem
		}
		return nil
	}
	rep, err := r.TickOnce(c, p)
	if err != nil || handlerProblem != nil || !rep.RetryScheduled || rep.Attempt != 1 {
		t.Fatal("real first claim/retry")
	}
	if count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='notice' AND status='pending' AND attempts=1 AND lease_token IS NULL") != 1 {
		t.Fatal("durable retry")
	}
	// Isolated fixture scheduling only: no wall-clock sleep or fabricated handle.
	if _, err := p.Exec(c, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE reactor='notice' AND event_id=$1", e.EventID); err != nil {
		t.Fatal("due control")
	}
	rep, err = r.TickOnce(c, p)
	want, _ := es.ReactorIdempotencyKey(key.OrganizationID, r.Name, e.EventID)
	if err != nil || handlerProblem != nil || !rep.Delivered || rep.Attempt != 2 || !reflect.DeepEqual(intents, []string{want, want}) {
		t.Fatal("retry/intent key")
	}
	if count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='notice' AND status='delivered' AND attempts=2 AND lease_token IS NULL") != 1 || count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='notice'") != 1 {
		t.Fatal("durable delivery/tenant isolation")
	}
	dead := r
	dead.Name = "dead-notice"
	dead.MaxAttempts = 1
	dead.HandleDelivery = func(context.Context, es.EventEnvelope, es.ReactorDelivery) error { return errors.New("synthetic failure") }
	rep, err = dead.TickOnce(c, p)
	if err != nil || !rep.DeadLettered || count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='dead-notice' AND status='dead' AND attempts=1 AND lease_token IS NULL") != 1 {
		t.Fatal("DLQ")
	}
	t.Log("DX02C_REAL_REACTOR PASS")
}
