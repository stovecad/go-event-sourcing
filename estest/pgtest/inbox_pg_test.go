package pgtest_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

var inboxKey = es.InboxKey{OrganizationID: "tenant", Consumer: "reservation", Source: "orders", MessageID: "message-1"}
var inboxFP = es.InboxFingerprint{Version: 1, Digest: sha256.Sum256([]byte("fixture/v1:order-created"))}

func inboxClaim(t *testing.T, c context.Context, tx pgx.Tx, k es.InboxKey) *es.InboxClaim {
	t.Helper()
	cl, receipt, err := (es.Store{}).ClaimInboxWithinTx(c, tx, k, inboxFP)
	if err != nil || cl == nil || receipt != nil {
		t.Fatal("claim", err)
	}
	return cl
}

func inboxComplete(t *testing.T, c context.Context, cl *es.InboxClaim, out string) {
	t.Helper()
	if err := cl.CompleteWithinTx(c, json.RawMessage(out)); err != nil {
		t.Fatal("complete", err)
	}
}

func inboxCommit(t *testing.T, c context.Context, tx pgx.Tx) {
	t.Helper()
	if err := tx.Commit(c); err != nil {
		t.Fatal("commit", err)
	}
}

func inboxRead(t *testing.T, c context.Context, p *pgxpool.Pool, k es.InboxKey) *es.InboxReceipt {
	t.Helper()
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	r, err := (es.Store{}).ReadInboxWithinTx(c, tx, k, inboxFP)
	if err != nil {
		t.Fatal("read", err)
	}
	inboxCommit(t, c, tx)
	return r
}

type inboxQueryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// The fixture is private to each test; compare full exact ordered rows,
// including bytea payloads, rather than counts or mutable status alone.
func inboxInventory(t *testing.T, c context.Context, q inboxQueryer) string {
	t.Helper()
	var all strings.Builder
	for _, table := range []string{"es_stream_heads", "es_stored_events", "es_outbox", "es_integration_events", "es_receipts", "es_timers", "es_inbox_receipts", "pm_authority"} {
		var rows string
		if err := q.QueryRow(c, "SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY to_jsonb(x)::text),'[]'::jsonb)::text FROM "+table+" x").Scan(&rows); err != nil {
			t.Fatal("inventory", table, err)
		}
		all.WriteString(rows)
	}
	return all.String()
}

func inboxEffects(t *testing.T, c context.Context, tx pgx.Tx, s es.Store, id string, expected int64) {
	t.Helper()
	calls := 0
	events, intents, err := s.AppendWithIntegrationWithinTx(c, tx, key, es.ExpectedVersion(expected), bc02Meta(id), bc02Events(t, id), bc02Map("inbox-example", &calls))
	if err != nil || len(events) != 1 || len(intents) != 2 || calls != 1 {
		t.Fatal("append integration", err)
	}
	if err := bc02Receipt(c, tx, s, id, expected); err != nil {
		t.Fatal("command receipt", err)
	}
	if _, err := es.ScheduleTimerWithinTx(c, tx, pmKey(id), pmCommand(pmFuture, 0)); err != nil {
		t.Fatal("timer", err)
	}
	if _, err := tx.Exec(c, "INSERT INTO pm_authority VALUES($1)", id); err != nil {
		t.Fatal("caller effects", err)
	}
}

func inboxUnchanged(t *testing.T, c context.Context, q inboxQueryer, want string) {
	t.Helper()
	if got := inboxInventory(t, c, q); got != want {
		t.Fatal("durable rows changed")
	}
}

func TestPM01CAtomicEffectsAndOriginalOutcome(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	s := storeFor(t)
	empty := inboxInventory(t, c, p)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl := inboxClaim(t, c, tx, inboxKey)
	inboxEffects(t, c, tx, s, "original", 0)
	out := ` { "result" : "original", "version":1 } `
	inboxComplete(t, c, cl, out)
	if r, err := s.ReadInboxWithinTx(c, tx, inboxKey, inboxFP); err != nil || r == nil || string(r.Outcome) != out {
		t.Fatal("tentative original result", err)
	}
	inboxUnchanged(t, c, p, empty)
	inboxCommit(t, c, tx)
	// A later domain command changes state without changing the first result.
	next := inboxKey
	next.MessageID = "message-2"
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl = inboxClaim(t, c, tx, next)
	inboxEffects(t, c, tx, s, "later", 1)
	inboxComplete(t, c, cl, "null")
	inboxCommit(t, c, tx)
	before := inboxInventory(t, c, p)
	for _, fp := range []es.InboxFingerprint{inboxFP, {Version: 2, Digest: inboxFP.Digest}, {Version: 1, Digest: sha256.Sum256([]byte("other"))}} {
		tx = bc01Begin(t, c, p)
		defer tx.Rollback(c)
		cl, r, err := s.ClaimInboxWithinTx(c, tx, inboxKey, fp)
		if fp == inboxFP {
			if err != nil || cl != nil || r == nil || r.Key != inboxKey || r.Fingerprint != inboxFP || string(r.Outcome) != out {
				t.Fatal("exact duplicate", err)
			}
			r.Outcome[0] = 'x'
			inboxCommit(t, c, tx)
		} else {
			if !errors.Is(err, es.ErrInboxConflict) || cl != nil || r != nil {
				t.Fatal("conflict", err)
			}
			if _, err := s.ReadInboxWithinTx(c, tx, inboxKey, fp); !errors.Is(err, es.ErrInboxConflict) {
				t.Fatal("read mismatch", err)
			}
			if err := tx.Rollback(c); err != nil {
				t.Fatal(err)
			}
		}
	}
	if r := inboxRead(t, c, p, inboxKey); r == nil || string(r.Outcome) != out {
		t.Fatal("original result after restart")
	}
	bc01History(t, c, s, p, "original", "later")
	inboxUnchanged(t, c, p, before)
	t.Log("PM01C_ATOMIC_ORIGINAL_OUTCOME PASS")
}

func TestPM01CIncompleteCommitAndHealthyRollback(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	s := storeFor(t)
	before := inboxInventory(t, c, p)
	for _, mode := range []string{"incomplete-commit", "early-constraint", "invalid-complete", "after-complete"} {
		t.Run(mode, func(t *testing.T) {
			tx := bc01Begin(t, c, p)
			defer tx.Rollback(c)
			cl := inboxClaim(t, c, tx, inboxKey)
			if r, err := s.ReadInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || r != nil {
				t.Fatal("pending read", err)
			}
			if claim, r, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || claim != nil || r != nil {
				t.Fatal("pending duplicate", err)
			}
			// Intentional test probe: the SQL transaction remains healthy.
			inboxEffects(t, c, tx, s, "rollback", 0)
			inboxUnchanged(t, c, p, before)
			var err error
			switch mode {
			case "incomplete-commit":
				err = tx.Commit(c)
			case "early-constraint":
				_, err = tx.Exec(c, "SET CONSTRAINTS es_inbox_complete_at_commit IMMEDIATE")
			case "invalid-complete":
				if err := cl.CompleteWithinTx(c, json.RawMessage("{")); !errors.Is(err, es.ErrInvalidEvent) {
					t.Fatal("invalid complete", err)
				}
			case "after-complete":
				inboxComplete(t, c, cl, "null")
				if err := cl.CompleteWithinTx(c, json.RawMessage("true")); !errors.Is(err, es.ErrInboxInconsistent) {
					t.Fatal("second complete", err)
				}
			}
			if mode == "incomplete-commit" || mode == "early-constraint" {
				var e *pgconn.PgError
				if !errors.As(err, &e) || e.Code != "23514" || e.ConstraintName != "es_inbox_complete_at_commit" {
					t.Fatal("deferred completion guard", err)
				}
			} else {
				var n int
				if err := tx.QueryRow(c, "SELECT 1").Scan(&n); err != nil || n != 1 {
					t.Fatal("SQL must remain healthy", err)
				}
			}
			if err := tx.Rollback(c); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
				t.Fatal(err)
			}
			inboxUnchanged(t, c, p, before)
		})
	}
	t.Log("PM01C_INCOMPLETE_COMMIT_AND_HEALTHY_ROLLBACK PASS")
}

func inboxWait(c context.Context, p *pgxpool.Pool, owner, waiter int32) bool {
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		var blocked bool
		if err := p.QueryRow(c, "SELECT $1::int=ANY(pg_blocking_pids($2::int))", owner, waiter).Scan(&blocked); err != nil {
			return false
		}
		if blocked {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func TestPM01CConcurrentResolution(t *testing.T) {
	for _, mode := range []string{"commit-match", "commit-conflict", "rollback-successor"} {
		t.Run(mode, func(t *testing.T) {
			p := pgtest.Open(t)
			c := contextFor(t)
			pmAuthority(t, c, p)
			s := storeFor(t)
			empty := inboxInventory(t, c, p)
			a, b := bc01Begin(t, c, p), bc01Begin(t, c, p)
			defer a.Rollback(c)
			defer b.Rollback(c)
			cl := inboxClaim(t, c, a, inboxKey)
			inboxEffects(t, c, a, s, "first", 0)
			inboxComplete(t, c, cl, `{"first":true}`)
			if r := inboxRead(t, c, p, inboxKey); r != nil {
				t.Fatal("in-flight read must be absent")
			}
			inboxUnchanged(t, c, p, empty)
			fp := inboxFP
			if mode == "commit-conflict" {
				fp.Version++
			}
			type result struct {
				claim   *es.InboxClaim
				receipt *es.InboxReceipt
				err     error
			}
			owner, waiter := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
			done := make(chan result, 1)
			go func() {
				cl, r, err := s.ClaimInboxWithinTx(c, b, inboxKey, fp)
				done <- result{cl, r, err}
			}()
			blocked := inboxWait(c, p, owner, waiter)
			var resolution error
			if mode == "rollback-successor" {
				resolution = a.Rollback(c)
			} else {
				resolution = a.Commit(c)
			}
			if resolution != nil {
				_ = a.Rollback(c)
			}
			got := <-done
			if !blocked || resolution != nil {
				t.Fatal("observed unique arbitration", blocked, resolution)
			}
			switch mode {
			case "commit-match":
				if got.err != nil || got.claim != nil || got.receipt == nil || string(got.receipt.Outcome) != `{"first":true}` {
					t.Fatal("matching winner", got.err)
				}
				before := inboxInventory(t, c, p)
				inboxCommit(t, c, b)
				inboxUnchanged(t, c, p, before)
			case "commit-conflict":
				if !errors.Is(got.err, es.ErrInboxConflict) || got.claim != nil || got.receipt != nil {
					t.Fatal("mismatching winner", got.err)
				}
				before := inboxInventory(t, c, p)
				if err := b.Rollback(c); err != nil {
					t.Fatal(err)
				}
				inboxUnchanged(t, c, p, before)
			case "rollback-successor":
				if got.err != nil || got.claim == nil || got.receipt != nil {
					t.Fatal("rollback successor", got.err)
				}
				inboxUnchanged(t, c, p, empty)
				inboxEffects(t, c, b, s, "second", 0)
				inboxComplete(t, c, got.claim, `{"second":true}`)
				inboxCommit(t, c, b)
			}
			want := "first"
			if mode == "rollback-successor" {
				want = "second"
			}
			bc01History(t, c, s, p, want)
			if r := inboxRead(t, c, p, inboxKey); r == nil || string(r.Outcome) != `{"`+want+`":true}` {
				t.Fatal("resolved original result")
			}
			t.Log("PM01C_OBSERVED_CONCURRENT_RESOLUTION PASS")
		})
	}
}

func TestPM01CScopeBoundsAndCorruption(t *testing.T) {
	p, other := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := es.Store{}
	// Same logical key across physical schemas and each distinct key field.
	keys := []es.InboxKey{inboxKey}
	for _, change := range []func(*es.InboxKey){
		func(k *es.InboxKey) { k.OrganizationID = "other" },
		func(k *es.InboxKey) { k.Consumer = "other" },
		func(k *es.InboxKey) { k.Source = "other" },
		func(k *es.InboxKey) { k.MessageID = "Message-1" },
	} {
		k := inboxKey
		change(&k)
		keys = append(keys, k)
	}
	for _, k := range keys {
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		cl := inboxClaim(t, c, tx, k)
		inboxComplete(t, c, cl, "null")
		inboxCommit(t, c, tx)
	}
	if r := inboxRead(t, c, other, inboxKey); r != nil {
		t.Fatal("cross-schema receipt")
	}
	tx := bc01Begin(t, c, other)
	defer tx.Rollback(c)
	inboxComplete(t, c, inboxClaim(t, c, tx, inboxKey), "true")
	inboxCommit(t, c, tx)
	if r := inboxRead(t, c, p, inboxKey); r == nil || string(r.Outcome) != "null" {
		t.Fatal("schema isolation")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	for _, id := range []string{"", strings.Repeat("x", 129), "a\x00b", string([]byte{255})} {
		k := inboxKey
		k.MessageID = id
		if cl, r, err := s.ClaimInboxWithinTx(c, tx, k, inboxFP); !errors.Is(err, es.ErrInvalidEvent) || cl != nil || r != nil {
			t.Fatal("invalid key", err)
		}
	}
	for _, fp := range []es.InboxFingerprint{{}, {Version: 0, Digest: inboxFP.Digest}, {Version: 1}} {
		if _, err := s.ReadInboxWithinTx(c, tx, inboxKey, fp); !errors.Is(err, es.ErrInvalidEvent) {
			t.Fatal("invalid fingerprint", err)
		}
	}
	if _, _, err := s.ClaimInboxWithinTx(context.Background(), tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("deadline required", err)
	}
	var zero es.InboxClaim
	if err := zero.CompleteWithinTx(c, json.RawMessage("null")); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("zero claim", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	tx, err := p.BeginTx(c, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	if _, _, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("unsupported isolation", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	// Privileged fixture corruption: valid byte length but invalid JSON.
	pmExec(t, c, p, "UPDATE es_inbox_receipts SET outcome=$1 WHERE org_id=$2 AND consumer=$3 AND source=$4 AND message_id=$5", []byte("{"), inboxKey.OrganizationID, inboxKey.Consumer, inboxKey.Source, inboxKey.MessageID)
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if r, err := s.ReadInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || r != nil {
		t.Fatal("corrupt read", err)
	}
	if cl, r, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || cl != nil || r != nil {
		t.Fatal("corrupt duplicate", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	if r := inboxRead(t, c, other, inboxKey); r == nil || !bytes.Equal(r.Outcome, []byte("true")) {
		t.Fatal("other namespace changed")
	}
	t.Log("PM01C_SCOPE_BOUNDS_CORRUPTION PASS")
}

func TestPM01CUnknownCommitRecovery(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	s := storeFor(t)
	empty := inboxInventory(t, c, p)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl := inboxClaim(t, c, tx, inboxKey)
	inboxEffects(t, c, tx, s, "uncertain", 0)
	inboxComplete(t, c, cl, ` { "original":true } `)
	if r := inboxRead(t, c, p, inboxKey); r != nil {
		t.Fatal("in-flight absence")
	}
	inboxUnchanged(t, c, p, empty)
	// Synthetic loss of acknowledgement AFTER a real physical COMMIT.
	// This is not a network fault injection or a claim of protocol testing.
	lost := errors.New("synthetic lost commit acknowledgement")
	resolve := func() error {
		if err := tx.Commit(c); err != nil {
			return err
		}
		return lost
	}
	if err := resolve(); !errors.Is(err, lost) {
		t.Fatal("physical commit", err)
	}
	cl = nil // discard provisional claim/state; no local ACK
	before := inboxInventory(t, c, p)
	// Fixture authority is trusted here; production must reauthorize first.
	r := inboxRead(t, c, p, inboxKey)
	if r == nil || string(r.Outcome) != ` { "original":true } ` {
		t.Fatal("authoritative recovery")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl, duplicate, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP)
	if err != nil || cl != nil || duplicate == nil || !bytes.Equal(duplicate.Outcome, r.Outcome) {
		t.Fatal("recovery retry", err)
	}
	inboxCommit(t, c, tx)
	inboxUnchanged(t, c, p, before)
	t.Log("PM01C_PHYSICAL_COMMIT_SYNTHETIC_LOST_ACK PASS")
	t.Log("PM01C_PROTOCOL_LOST_REPLY NOT_RUN")
}

// Reverse is a deployment policy, not a public runtime migration API.
// Retained identity is never automatically purged.
func inboxReverseEmpty(c context.Context, p *pgxpool.Pool) error {
	tx, err := p.Begin(c)
	if err != nil {
		return err
	}
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "LOCK TABLE es_inbox_receipts IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	var retained bool
	if err := tx.QueryRow(c, "SELECT EXISTS(SELECT 1 FROM es_inbox_receipts)").Scan(&retained); err != nil {
		return err
	}
	if retained {
		return es.ErrInboxConflict
	}
	if _, err := tx.Exec(c, "DROP TABLE es_inbox_receipts RESTRICT; DROP FUNCTION es_inbox_require_complete() RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(c)
}

func TestPM01CUpgradeAndSafeReverse(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	s := storeFor(t)
	migration, err := es.MigrationSQL("0010_inbox_receipts.sql")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var exists bool
		if err := p.QueryRow(cc, "SELECT to_regclass('es_inbox_receipts') IS NOT NULL").Scan(&exists); err != nil {
			t.Error(err)
			return
		}
		if !exists {
			if _, err := p.Exec(cc, string(migration)); err != nil {
				t.Error("restore fixture migration", err)
			}
		}
	})
	// Populate previous schema features before applying additive 0010.
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	inboxEffects(t, c, tx, s, "legacy", 0)
	inboxCommit(t, c, tx)
	before := inboxInventory(t, c, p)
	if err := inboxReverseEmpty(c, p); err != nil {
		t.Fatal("empty reverse", err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if cl, r, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP); !bc01SQLState(err, "42P01") || cl != nil || r != nil {
		t.Fatal("missing migration", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, string(migration)); err != nil {
		t.Fatal("additive upgrade", err)
	}
	inboxCommit(t, c, tx)
	inboxUnchanged(t, c, p, before)
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl := inboxClaim(t, c, tx, inboxKey)
	inboxEffects(t, c, tx, s, "new", 1)
	inboxComplete(t, c, cl, "true")
	inboxCommit(t, c, tx)
	before = inboxInventory(t, c, p)
	if err := inboxReverseEmpty(c, p); !errors.Is(err, es.ErrInboxConflict) {
		t.Fatal("nonempty reverse must refuse", err)
	}
	inboxUnchanged(t, c, p, before)
	bc01History(t, c, s, p, "legacy", "new")
	t.Log("PM01C_UPGRADE_SAFE_REVERSE PASS")
}

func TestPM01COversizedStoredReceipt(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	pmAuthority(t, c, p)
	s := storeFor(t)
	// Both outcomes are valid JSON: the only invalid property of the
	// corrupted one is that it exceeds the byte limit by exactly one.
	atLimit := json.RawMessage(`"` + strings.Repeat("x", 65534) + `"`)
	oversized := json.RawMessage(`"` + strings.Repeat("x", 65535) + `"`)
	if len(atLimit) != 65536 || len(oversized) != 65537 || !json.Valid(oversized) {
		t.Fatal("oversized fixture length/JSON")
	}
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	cl := inboxClaim(t, c, tx, inboxKey)
	inboxEffects(t, c, tx, s, "oversized-fixture", 0)
	inboxComplete(t, c, cl, string(atLimit))
	inboxCommit(t, c, tx)
	if r := inboxRead(t, c, p, inboxKey); r == nil || !bytes.Equal(r.Outcome, atLimit) {
		t.Fatal("valid limit receipt")
	}
	original := inboxInventory(t, c, p)
	const update = `UPDATE es_inbox_receipts SET outcome=$1
WHERE org_id=$2 AND consumer=$3 AND source=$4 AND message_id=$5`
	args := []any{[]byte(oversized), inboxKey.OrganizationID, inboxKey.Consumer, inboxKey.Source, inboxKey.MessageID}

	// Prove the actual unmodified 0010 CHECK rejects the oversized row.
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	_, err := tx.Exec(c, update, args...)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "es_inbox_receipts_outcome_check" {
		t.Fatal("normal outcome length CHECK", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	inboxUnchanged(t, c, p, original)

	// Corrupt only this disposable fixture. Keep the unique key, matching
	// fingerprint and deferred completion trigger intact. Commit the
	// corrupt row so independent API transactions observe stored data.
	// Guarded pgtest cleanup discards the entire isolated schema.
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "ALTER TABLE es_inbox_receipts DROP CONSTRAINT es_inbox_receipts_outcome_check"); err != nil {
		t.Fatal("fixture-only length CHECK removal", err)
	}
	tag, err := tx.Exec(c, update, args...)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal("inject oversized stored outcome", err)
	}
	inboxCommit(t, c, tx)
	var size int
	var raw, digest []byte
	var version int
	err = p.QueryRow(c, `SELECT octet_length(outcome),outcome,fingerprint_version,fingerprint
FROM es_inbox_receipts WHERE org_id=$1 AND consumer=$2 AND source=$3 AND message_id=$4`,
		inboxKey.OrganizationID, inboxKey.Consumer, inboxKey.Source, inboxKey.MessageID).Scan(&size, &raw, &version, &digest)
	if err != nil || size != 65537 || !bytes.Equal(raw, oversized) || version != inboxFP.Version || !bytes.Equal(digest, inboxFP.Digest[:]) {
		t.Fatal("persisted oversized fixture precondition", err)
	}
	before := inboxInventory(t, c, p)

	// Separate authorized fixture transactions; each rejection is healthy
	// SQL and leaves all full rows unchanged even before caller rollback.
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if r, err := s.ReadInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || r != nil {
		t.Fatal("oversized stored read", err)
	}
	inboxUnchanged(t, c, tx, before)
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	inboxUnchanged(t, c, p, before)

	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	if claim, r, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP); !errors.Is(err, es.ErrInboxInconsistent) || claim != nil || r != nil {
		t.Fatal("oversized stored duplicate", err)
	}
	inboxUnchanged(t, c, tx, before)
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	inboxUnchanged(t, c, p, before)
	t.Log("PM01C_OVERSIZED_STORED_RECEIPT_65537 PASS")
}
