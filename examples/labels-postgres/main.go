// A synthetic, single-command example. Never point it at a shared database.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	es "github.com/stovecad/go-event-sourcing"
)

type state struct{ Labels []string }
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

var key = es.AggregateKey{OrganizationID: "demo", AggregateType: "labels", AggregateID: "sample"}
var meta = es.EventMetadata{CommitID: "demo-commit", CommandID: "demo-command", ActorID: "demo-actor"}

const label = "example"
const success = "committed version: 1; replayed labels: [example]; receipt: 1; outbox: 1"

func newRoot(registry *es.Registry) (*es.AggregateRoot[state], error) {
	root, err := es.NewAggregateRoot(key, state{}, func(s state) (state, error) {
		return state{Labels: slices.Clone(s.Labels)}, nil
	}, registry)
	if err != nil {
		return nil, err
	}
	reducer, err := es.TypedAggregateReducer(codec, func(s *state, e added) error {
		s.Labels = append(s.Labels, e.Label)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := root.AddPartial(es.AggregatePartial[state]{
		Name: "labels",
		Handlers: map[es.EventSignature]es.AggregateReducer[state]{
			codec.Signature(): reducer,
		},
	}); err != nil {
		return nil, err
	}
	return root, nil
}

// A fixed synthetic command with a deterministic digest of its typed payload.
// Real applications must authorize the actor/key and resolve command identity
// (including prior receipts) in their authoritative transaction.
func appendLabel(ctx context.Context, f *fixture, store es.Store, root *es.AggregateRoot[state], metadata es.EventMetadata, value string) (es.EventEnvelope, error) {
	event, err := codec.Encode(added{Label: value})
	if err != nil {
		return es.EventEnvelope{}, err
	}
	if err := root.Record(event); err != nil {
		return es.EventEnvelope{}, err
	}
	expected := root.Version()
	tx, err := f.begin(ctx, f.conn, pgx.TxOptions{})
	if err != nil {
		return es.EventEnvelope{}, err
	}
	defer rollback(tx)
	stored, err := es.AppendAggregatePendingWithinTx(ctx, tx, store, root, metadata)
	if err != nil {
		return es.EventEnvelope{}, err
	}
	if len(stored) != 1 || stored[0].StreamVersion != expected+1 || root.Version() != expected || len(root.PendingEvents()) != 1 {
		return es.EventEnvelope{}, errors.New("unexpected append or premature acknowledgment")
	}
	receipt := es.Receipt{
		Key: key, CommandID: metadata.CommandID, ActorID: metadata.ActorID,
		CanonicalDigest:         fmt.Sprintf("%x", sha256.Sum256(event.Payload)),
		OriginalExpectedVersion: es.ExpectedVersion(expected),
		Outcome:                 json.RawMessage(`{"ok":true}`),
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, receipt); err != nil {
		return es.EventEnvelope{}, err
	}
	// pgx.Conn.Begin starts a real SQL transaction, not a nested savepoint.
	if err := tx.Commit(ctx); err != nil {
		return es.EventEnvelope{}, fmt.Errorf("commit outcome uncertain; discard root and resolve original receipt: %w", err)
	}
	if err := root.AcceptCommitted(stored); err != nil {
		return es.EventEnvelope{}, fmt.Errorf("committed but acknowledgment failed; discard root: %w", err)
	}
	return stored[0], nil
}

// Verify from a NEW physical connection and a read-only transaction. Do not
// trust the staged root or an event returned by an uncommitted append.
func verify(ctx context.Context, f *fixture, store es.Store, committed es.EventEnvelope) error {
	reader, err := pgx.ConnectConfig(ctx, f.conn.Config())
	if err != nil {
		return err
	}
	defer closeConn(reader)
	tx, err := f.begin(ctx, reader, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer rollback(tx)
	history, err := store.LoadStreamPageWithinTx(ctx, tx, key, 0, 2)
	if err != nil {
		return err
	}
	if len(history) != 1 || history[0].EventID != committed.EventID || history[0].StreamVersion != 1 ||
		history[0].CommandID != meta.CommandID || history[0].CommitID != meta.CommitID || history[0].ActorID != meta.ActorID {
		return errors.New("persisted event identity mismatch")
	}
	event, err := codec.DecodeEnvelope(history[0])
	if err != nil {
		return err
	}
	if event.Label != label {
		return errors.New("persisted payload mismatch")
	}
	replayed, err := newRoot(store.Registry)
	if err != nil {
		return err
	}
	page, err := es.ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, replayed, es.AggregateReplayBudget{
		MaxEvents: 2, MaxEventBytes: 1024, MaxPageBytes: 2048, PageTimeout: 5 * time.Second,
	}, nil)
	if err != nil {
		return err
	}
	s, err := replayed.State()
	if err != nil {
		return err
	}
	if !page.Complete || page.Applied != 1 || replayed.Version() != 1 || len(replayed.PendingEvents()) != 0 || !slices.Equal(s.Labels, []string{label}) {
		return errors.New("replayed state mismatch")
	}
	var actor, digest string
	var expected int64
	var ok bool
	// Receipt and outbox inspection is read-only fixture verification, not
	// a production receipt lookup API or an external delivery acknowledgment.
	err = tx.QueryRow(ctx, `SELECT actor_id,digest,original_expected_version,outcome = '{"ok":true}'::jsonb
FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4`,
		key.OrganizationID, key.AggregateType, key.AggregateID, meta.CommandID).Scan(&actor, &digest, &expected, &ok)
	if err != nil {
		return err
	}
	payload, err := codec.Encode(added{Label: label})
	if err != nil {
		return err
	}
	if actor != meta.ActorID || digest != fmt.Sprintf("%x", sha256.Sum256(payload.Payload)) || expected != 0 || !ok {
		return errors.New("persisted receipt mismatch")
	}
	var events, receipts, outbox, matching int
	err = tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM es_stored_events),
(SELECT count(*) FROM es_receipts), (SELECT count(*) FROM es_outbox),
(SELECT count(*) FROM es_outbox WHERE event_id=$1 AND attempts=0 AND NOT delivered)`, committed.EventID).Scan(&events, &receipts, &outbox, &matching)
	if err != nil {
		return err
	}
	if events != 1 || receipts != 1 || outbox != 1 || matching != 1 {
		return errors.New("event/receipt/outbox counts mismatch")
	}
	return tx.Commit(ctx)
}

func committedExample(ctx context.Context, f *fixture) (es.Store, *es.AggregateRoot[state], es.EventEnvelope, error) {
	store := es.Store{Registry: es.NewRegistry()}
	if err := codec.Register(store.Registry); err != nil {
		return store, nil, es.EventEnvelope{}, err
	}
	root, err := newRoot(store.Registry)
	if err != nil {
		return store, nil, es.EventEnvelope{}, err
	}
	committed, err := appendLabel(ctx, f, store, root, meta, label)
	if err != nil {
		return store, nil, es.EventEnvelope{}, err
	}
	if root.Version() != 1 || len(root.PendingEvents()) != 0 {
		return store, nil, es.EventEnvelope{}, errors.New("postcommit acknowledgment mismatch")
	}
	return store, root, committed, verify(ctx, f, store, committed)
}

func run(ctx context.Context, dsn string) error {
	return withFixture(ctx, dsn, func(f *fixture) error {
		_, _, _, err := committedExample(ctx, f)
		return err
	})
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, os.Getenv("PG_URL")); err != nil {
		log.Fatal(err)
	}
	fmt.Println(success)
}
