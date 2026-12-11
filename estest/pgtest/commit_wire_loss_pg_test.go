package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

// commitResponseReader observes one real acknowledgment on the dedicated
// fixture connection, then closes the socket without passing the reply to pgx.
type commitResponseReader struct {
	io.Reader
	closeSocket func() error
	armed       atomic.Bool
	confirmed   atomic.Bool
}

func (r *commitResponseReader) Read(p []byte) (int, error) {
	if !r.armed.CompareAndSwap(true, false) {
		return r.Reader.Read(p)
	}
	backend := pgproto3.NewFrontend(r.Reader, io.Discard)
	message, err := backend.Receive()
	if err != nil {
		return 0, err
	}
	complete, ok := message.(*pgproto3.CommandComplete)
	if !ok || string(complete.CommandTag) != "COMMIT" {
		return 0, fmt.Errorf("expected PostgreSQL COMMIT acknowledgment, got %T", message)
	}
	if err := r.closeSocket(); err != nil {
		return 0, err
	}
	r.confirmed.Store(true)
	return 0, io.EOF
}

func TestPostgreSQLLostCommitResponseRecovery(t *testing.T) {
	pool := pgtest.Open(t)
	ctx := contextFor(t)
	store := storeFor(t)

	// Copy the fixture's guarded connection settings and apply the same
	// ownership check to the dedicated writer. The hook sees only this
	// connection's PostgreSQL messages, after TLS if it was negotiated.
	var wire commitResponseReader
	config := pool.Config()
	config.ConnConfig.BuildFrontend = func(in io.Reader, out io.Writer) *pgproto3.Frontend {
		wire.Reader = in
		return pgproto3.NewFrontend(&wire, out)
	}
	writer, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	if err != nil {
		t.Fatal("connect dedicated fixture writer")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = writer.Close(closeCtx)
		select {
		case <-writer.PgConn().CleanupDone():
		case <-closeCtx.Done():
			t.Error("dedicated fixture writer did not close")
		}
	}()
	if config.AfterConnect == nil || config.AfterConnect(ctx, writer) != nil {
		t.Fatal("dedicated writer did not pass fixture guard")
	}
	wire.closeSocket = writer.PgConn().Conn().Close

	const commandID = "wire-commit-recovery"
	meta := bc02Meta(commandID)
	event := bc02Events(t, "one")
	mapperCalls := 0
	mapping := bc02Map("wire-original", &mapperCalls)
	var staged []es.IntegrationEnvelope
	var stagedEventID int64
	run := func(tx pgx.Tx, beforeCommit func()) (*es.Receipt, error) {
		defer tx.Rollback(ctx)
		// Fixed test authority and a schema-scoped command fence. A retry must
		// obtain the same fence before it can inspect or execute the command.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended(current_schema()::text || ':' || $1::text,0))", commandID); err != nil {
			return nil, err
		}
		receipt, err := store.ReadReceiptWithinTx(ctx, tx, key, commandID, 256)
		if err != nil {
			return nil, err
		}
		if receipt == nil {
			domain, messages, err := store.AppendWithIntegrationWithinTx(ctx, tx, key, 0, meta, event, mapping)
			if err != nil {
				return nil, err
			}
			if len(domain) != 1 || len(messages) != 1 {
				return nil, fmt.Errorf("wrong append result: %d events, %d messages", len(domain), len(messages))
			}
			stagedEventID, staged = domain[0].EventID, messages
			if err := bc02Receipt(ctx, tx, store, commandID, 0); err != nil {
				return nil, err
			}
			receipt, err = store.ReadReceiptWithinTx(ctx, tx, key, commandID, 256)
			if err != nil {
				return nil, err
			}
		}
		if receipt == nil || receipt.ActorID != meta.ActorID || receipt.CanonicalDigest != commandID ||
			receipt.OriginalExpectedVersion != 0 {
			return nil, errors.New("original receipt identity mismatch")
		}
		if beforeCommit != nil {
			beforeCommit()
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return receipt, nil
	}

	first, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := run(first, func() { wire.armed.Store(true) })
	// pgx may report EOF or a closed connection. The armed reader only marks
	// the injection confirmed after validating the reply and closing the socket.
	if err == nil || !writer.IsClosed() || !wire.confirmed.Load() || receipt != nil || mapperCalls != 1 {
		t.Fatalf("expected transport failure after PostgreSQL committed: receipt=%+v acknowledged=%t closed=%t mapper calls=%d err=%v",
			receipt, wire.confirmed.Load(), writer.IsClosed(), mapperCalls, err)
	}

	reader := readConn(t, ctx, pool)
	retry, err := reader.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err = run(retry, nil)
	if err != nil || receipt == nil || receipt.Key != key || receipt.CommandID != commandID || mapperCalls != 1 {
		t.Fatalf("retry did not recover the receipt: receipt=%+v mapper calls=%d err=%v", receipt, mapperCalls, err)
	}
	var outcome struct {
		CommitID string `json:"commit_id"`
	}
	if err := json.Unmarshal(receipt.Outcome, &outcome); err != nil || outcome.CommitID != meta.CommitID {
		t.Fatalf("wrong original outcome: %+v err=%v", outcome, err)
	}

	read, err := reader.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	history, err := store.LoadStreamWithinTx(ctx, read, key, 0)
	if err != nil || len(history) != 1 || history[0].EventID != stagedEventID {
		t.Fatalf("wrong durable event: history=%+v err=%v", history, err)
	}
	messages, err := bc02Recover(ctx, read, outcome.CommitID, meta.ActorID, commandID, 0)
	if err != nil || !reflect.DeepEqual(messages, staged) {
		t.Fatalf("wrong durable integration message: got %+v, want %+v, err=%v", messages, staged, err)
	}
	if err := read.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	bc02CheckCounts(t, ctx, reader, 1, 1, 1)
}
