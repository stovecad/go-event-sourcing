package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

type added struct {
	Label string `json:"label"`
}

var codec = es.TypedEventCodec[added]{
	Type: "LabelAdded", SchemaVersion: 1,
	Validate: func(e added) error {
		if e.Label == "" {
			return errors.New("empty label")
		}
		return nil
	},
}
var key = es.AggregateKey{OrganizationID: "test-org", AggregateType: "labels", AggregateID: "one"}

func storeFor(t *testing.T) es.Store {
	t.Helper()
	store := es.Store{Registry: es.NewRegistry()}
	if err := codec.Register(store.Registry); err != nil {
		t.Fatal("register failed")
	}
	return store
}

func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal("fixture operation failed")
	}
}

func appendEvent(ctx context.Context, t *testing.T, store es.Store, conn *pgxpool.Conn, expected int64, id string, commit bool) es.EventEnvelope {
	t.Helper()
	ev, err := codec.Encode(added{Label: id})
	require(t, err)
	tx, err := conn.Begin(ctx)
	require(t, err)
	defer tx.Rollback(ctx)
	meta := es.EventMetadata{CommitID: id, CommandID: id, ActorID: "actor"}
	out, err := store.AppendWithinTx(ctx, tx, key, es.ExpectedVersion(expected), meta, []es.Event{ev})
	require(t, err)
	require(t, store.InsertReceiptWithinTx(ctx, tx, es.Receipt{
		Key: key, CommandID: id, ActorID: "actor", CanonicalDigest: id,
		OriginalExpectedVersion: es.ExpectedVersion(expected), Outcome: json.RawMessage("{}"),
	}))
	if len(out) != 1 || out[0].StreamVersion != expected+1 {
		t.Fatal("append result mismatch")
	}
	if commit {
		require(t, tx.Commit(ctx))
	} else {
		require(t, tx.Rollback(ctx))
	}
	return out[0]
}

func counts(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want int) {
	t.Helper()
	var events, receipts, outbox int
	require(t, pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM es_stored_events),(SELECT count(*) FROM es_receipts),(SELECT count(*) FROM es_outbox)").Scan(&events, &receipts, &outbox))
	if events != want || receipts != want || outbox != want {
		t.Fatal("durable count mismatch")
	}
}

func TestExternalStore(t *testing.T) {
	pool := pgtest.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	store := storeFor(t)
	writer, err := pool.Acquire(ctx)
	require(t, err)
	defer writer.Release()
	event := appendEvent(ctx, t, store, writer, 0, "commit-one", true)
	appendEvent(ctx, t, store, writer, 1, "rolled-back", false)
	// Holding the writer guarantees the reader is another physical backend.
	reader, err := pool.Acquire(ctx)
	require(t, err)
	defer reader.Release()
	if writer.Conn().PgConn().PID() == reader.Conn().PgConn().PID() {
		t.Fatal("reader not independent")
	}
	tx, err := reader.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	require(t, err)
	defer tx.Rollback(ctx)
	history, err := store.LoadStreamPageWithinTx(ctx, tx, key, 0, 3)
	require(t, err)
	if len(history) != 1 || history[0].EventID != event.EventID || history[0].StreamVersion != 1 {
		t.Fatal("durable history mismatch")
	}
	value, err := codec.DecodeEnvelope(history[0])
	require(t, err)
	if value.Label != "commit-one" {
		t.Fatal("durable payload mismatch")
	}
	var receipt, outbox int
	require(t, tx.QueryRow(ctx, "SELECT (SELECT count(*) FROM es_receipts WHERE command_id=$1 AND actor_id='actor'),(SELECT count(*) FROM es_outbox WHERE event_id=$2 AND attempts=0 AND NOT delivered)", event.CommandID, event.EventID).Scan(&receipt, &outbox))
	if receipt != 1 || outbox != 1 {
		t.Fatal("durable receipt/outbox mismatch")
	}
	require(t, tx.Commit(ctx))
	tx, err = writer.Begin(ctx)
	require(t, err)
	defer tx.Rollback(ctx)
	ev, err := codec.Encode(added{Label: "stale"})
	require(t, err)
	_, err = store.AppendWithinTx(ctx, tx, key, 0, es.EventMetadata{CommitID: "stale", CommandID: "stale", ActorID: "actor"}, []es.Event{ev})
	if !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("stale CAS not rejected")
	}
	require(t, tx.Rollback(ctx))
	counts(t, ctx, pool, 1)
}

func TestExternalProjection(t *testing.T) {
	pool := pgtest.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	store := storeFor(t)
	writer, err := pool.Acquire(ctx)
	require(t, err)
	appendEvent(ctx, t, store, writer, 0, "a", true)
	appendEvent(ctx, t, store, writer, 1, "b", true)
	writer.Release()
	var schema string
	require(t, pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema))
	table := pgx.Identifier{schema, "labels_read"}.Sanitize()
	require(t, exec(ctx, pool, "CREATE TABLE "+table+"(generation int NOT NULL,org text NOT NULL,typ text NOT NULL,id text NOT NULL,version bigint NOT NULL,PRIMARY KEY(generation,org,typ,id))"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := exec(c, pool, "DROP TABLE "+table+" RESTRICT"); err != nil {
			t.Error("application table cleanup failed")
		}
	})
	projector := func(generation int) es.Projector {
		return es.Projector{
			Name: "labels", Generation: generation, AggregateType: key.AggregateType, Store: store,
			Apply: func(c context.Context, tx pgx.Tx, k es.AggregateKey, events []es.EventEnvelope) error {
				if len(events) == 0 {
					return errors.New("empty projection callback")
				}
				for _, ev := range events {
					if _, err := codec.DecodeEnvelope(ev); err != nil {
						return err
					}
					tag, err := tx.Exec(c, "INSERT INTO "+table+" AS rm VALUES($1,$2,$3,$4,$5) ON CONFLICT(generation,org,typ,id) DO UPDATE SET version=EXCLUDED.version WHERE rm.version=EXCLUDED.version-1", generation, k.OrganizationID, k.AggregateType, k.AggregateID, ev.StreamVersion)
					if err != nil || tag.RowsAffected() != 1 {
						return errors.New("projection write failed")
					}
				}
				return nil
			},
		}
	}
	check := func(g int, want int64) {
		t.Helper()
		var read, checkpoint int64
		require(t, pool.QueryRow(ctx, "SELECT COALESCE((SELECT version FROM "+table+" WHERE generation=$1 AND org=$2 AND typ=$3 AND id=$4),0),COALESCE((SELECT last_version FROM es_checkpoints WHERE projector='labels' AND generation=$1 AND org_id=$2 AND aggregate_type=$3 AND aggregate_id=$4),0)", g, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&read, &checkpoint))
		if read != want || checkpoint != want {
			t.Fatal("read model/checkpoint atomicity mismatch")
		}
	}
	p := projector(1)
	p.BeforeCheckpoint = func() error { return errors.New("injected checkpoint failure") }
	if _, err := p.ProjectStreamPage(ctx, pool, key, 1); err == nil {
		t.Fatal("injected failure did not rollback")
	}
	check(1, 0)
	p.BeforeCheckpoint = nil
	for i := int64(1); i <= 2; i++ {
		n, err := p.ProjectStreamPage(ctx, pool, key, 1)
		require(t, err)
		if n != 1 {
			t.Fatal("projection page count mismatch")
		}
		check(1, i)
	}
	shadow := projector(2)
	n, err := shadow.ProjectStreamPage(ctx, pool, key, 1)
	require(t, err)
	if n != 1 {
		t.Fatal("shadow page mismatch")
	}
	check(1, 2)
	check(2, 1)
	counts(t, ctx, pool, 2)
}

func exec(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) error {
	_, err := pool.Exec(ctx, sql, args...)
	return err
}

func TestExternalReactor(t *testing.T) {
	pool := pgtest.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	store := storeFor(t)
	writer, err := pool.Acquire(ctx)
	require(t, err)
	event := appendEvent(ctx, t, store, writer, 0, "effect", true)
	writer.Release()
	wantKey, err := es.ReactorIdempotencyKey(key.OrganizationID, "handler", event.EventID)
	require(t, err)
	reader, err := pool.Acquire(ctx)
	require(t, err)
	defer reader.Release()
	var attempts []string
	var first es.ReactorDelivery
	r := es.Reactor{
		Name: "handler", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: store,
		MaxAttempts: 2, LeaseDuration: time.Minute,
		HandleDelivery: func(c context.Context, ev es.EventEnvelope, delivery es.ReactorDelivery) error {
			var status string
			var attempt int
			var lease bool
			if err := reader.QueryRow(c, "SELECT status,attempts,lease_token IS NOT NULL FROM es_reactor_deliveries WHERE reactor='handler' AND event_id=$1", ev.EventID).Scan(&status, &attempt, &lease); err != nil || status != "inflight" || attempt != delivery.Attempt || !lease {
				return errors.New("claim COMMIT not visible in handler")
			}
			if delivery.IdempotencyKey != wantKey || ev.EventID != event.EventID {
				return errors.New("delivery identity mismatch")
			}
			attempts = append(attempts, delivery.IdempotencyKey)
			if delivery.Attempt == 1 {
				first = delivery
				return errors.New("synthetic transient effect intent failure")
			}
			return delivery.Renew(c)
		},
	}
	report, err := r.TickOnce(ctx, pool)
	require(t, err)
	if !report.Claimed || !report.RetryScheduled || report.Delivered || len(attempts) != 1 {
		t.Fatal("retry not scheduled")
	}
	require(t, exec(ctx, pool, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE reactor='handler' AND event_id=$1 AND status='pending'", event.EventID))
	report, err = r.TickOnce(ctx, pool)
	require(t, err)
	if !report.Delivered || report.Attempt != 2 || len(attempts) != 2 || attempts[0] != attempts[1] {
		t.Fatal("retry delivery mismatch")
	}
	if err := first.Renew(ctx); !errors.Is(err, es.ErrReactorLeaseLost) {
		t.Fatal("stale lease not fenced")
	}
	var status string
	var count int
	require(t, pool.QueryRow(ctx, "SELECT status,attempts FROM es_reactor_deliveries WHERE reactor='handler' AND event_id=$1", event.EventID).Scan(&status, &count))
	if status != "delivered" || count != 2 {
		t.Fatal("durable delivery mismatch")
	}
	counts(t, ctx, pool, 1)
}

func TestExternalFixtureIsolation(t *testing.T) {
	a := pgtest.Open(t)
	b := pgtest.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	store := storeFor(t)
	for i, pool := range []*pgxpool.Pool{a, b} {
		conn, err := pool.Acquire(ctx)
		require(t, err)
		appendEvent(ctx, t, store, conn, 0, fmt.Sprintf("fixture-%d", i), true)
		conn.Release()
		counts(t, ctx, pool, 1)
	}
	var as, bs string
	require(t, a.QueryRow(ctx, "SELECT current_schema()").Scan(&as))
	require(t, b.QueryRow(ctx, "SELECT current_schema()").Scan(&bs))
	if as == bs || as == "public" || bs == "public" {
		t.Fatal("fixture schemas not isolated")
	}
}
