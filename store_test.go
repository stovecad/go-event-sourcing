package eventsourcing

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func invite(role string) Event {
	return Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"` + role + `"}`)}
}
func state(t *testing.T, p *pgxpool.Pool, key AggregateKey) (head, events, outbox, check int64) {
	t.Helper()
	_ = p.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&head)
	if err := p.QueryRow(ctx, `SELECT count(*) FROM es_stored_events`).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := p.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	_ = p.QueryRow(ctx, `SELECT last_version FROM es_checkpoints WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&check)
	return
}
func fixtureKey(id string) AggregateKey {
	return AggregateKey{OrganizationID: "org_A", AggregateType: "OrganizationMembership", AggregateID: id}
}
func commitFixture(t *testing.T, p *pgxpool.Pool, key AggregateKey, expected int64, commit string, events ...Event) []EventEnvelope {
	t.Helper()
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	got, err := (testStore{}).AppendWithinTx(ctx, tx, key, expected, commit, "cmd-"+commit, "admin_A", events)
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return got
}
func TestES105_AtomicMultiEventAndPerStreamCAS(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("m1")
	commitFixture(t, p, key, 0, "commit-one", invite("reader"), Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	head, events, outbox, _ := state(t, p, key)
	if head != 2 || events != 2 || outbox != 2 {
		t.Fatalf("want 2/2/2, got %d/%d/%d", head, events, outbox)
	}
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = (testStore{}).AppendWithinTx(ctx, tx, key, 0, "stale", "stale-cmd", "admin_A", []Event{invite("reader")})
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("want version conflict, got %v", err)
	}
	tx.Rollback(ctx)
	n, err := tick(ctx, p, false)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("want two applied events, got %d", n)
	}
	var status, role string
	if err = p.QueryRow(ctx, `SELECT status,role FROM es_test_member_view WHERE org_id='org_A' AND aggregate_type='OrganizationMembership' AND aggregate_id='m1'`).Scan(&status, &role); err != nil {
		t.Fatal(err)
	}
	if status != "active" || role != "reader" {
		t.Fatalf("bad state %s %s", status, role)
	}
}
func TestES105_PrecommitRollbackNoGhostAndNoOpReceipt(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("m2")
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = (testStore{}).AppendWithinTx(ctx, tx, key, 0, "rollback", "cmd-rollback", "admin_A", []Event{invite("reader")}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	head, events, outbox, _ := state(t, p, key)
	if head != 0 || events != 0 || outbox != 0 {
		t.Fatal("precommit event/stream/outbox survived rollback")
	}
	tx, err = p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = (testStore{}).InsertReceiptWithinTx(ctx, tx, testReceipt{Key: key, CommandID: "cmd-noop", StableActorID: "admin_A", CanonicalDigest: "test-digest", OriginalExpectedVersion: 0, Outcome: "no_op"}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var receipts int64
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_receipts`).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	_, events, outbox, _ = state(t, p, key)
	if receipts != 1 || events != 0 || outbox != 0 {
		t.Fatalf("no-op must be receipt only, got %d %d %d", receipts, events, outbox)
	}
}
func TestES105_RejectUnsupportedVersion(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("m3")
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = (testStore{}).AppendWithinTx(ctx, tx, key, 0, "badversion", "badcmd", "admin_A", []Event{{Type: "MembershipInvited", SchemaVersion: 999, Payload: json.RawMessage(`{}`)}})
	if !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("want unsupported schema, got %v", err)
	}
	tx.Rollback(ctx)
	_, events, outbox, _ := state(t, p, key)
	if events != 0 || outbox != 0 {
		t.Fatal("unknown schema wrote rows")
	}
}
func TestES105_InvertedCommitBIGSERIALNeverSkips(t *testing.T) {
	p := poolForTest(t)
	keyA := fixtureKey("m_A1")
	keyB := fixtureKey("m_A2")
	txA, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	evA, err := (testStore{}).AppendWithinTx(ctx, txA, keyA, 0, "inverse-a", "inverse-cmd-a", "admin_A", []Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	txB, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txB.Rollback(ctx)
	evB, err := (testStore{}).AppendWithinTx(ctx, txB, keyB, 0, "inverse-b", "inverse-cmd-b", "admin_A", []Event{invite("teacher")})
	if err != nil {
		t.Fatal(err)
	}
	if evA[0].EventID >= evB[0].EventID {
		t.Fatalf("requires A lower ID: %d >= %d", evA[0].EventID, evB[0].EventID)
	}
	if err = txB.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	n, err := tick(ctx, p, false)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("projector must apply ONLY committed B, got %d", n)
	}
	_, _, _, cpB := state(t, p, keyB)
	_, _, _, cpA := state(t, p, keyA)
	if cpB != 1 || cpA != 0 {
		t.Fatalf("checkpoint B=1 A=0 expected, got B=%d A=%d", cpB, cpA)
	}
	if err = txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	n, err = tick(ctx, p, false)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("late committed A must be applied, got %d", n)
	}
	_, _, _, cpA = state(t, p, keyA)
	if cpA != 1 {
		t.Fatalf("late lower event ID skipped, cpA=%d", cpA)
	}
	n, err = tick(ctx, p, false)
	if err != nil || n != 0 {
		t.Fatalf("replay must be idempotent: %d %v", n, err)
	}
	var matchedAfterMax int
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_stored_events WHERE event_id>$1`, evB[0].EventID).Scan(&matchedAfterMax); err != nil {
		t.Fatal(err)
	}
	if matchedAfterMax != 0 {
		t.Fatal("negative control invalid: higher-ID cursor unexpectedly finds earlier A")
	}
	var views int
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_test_member_view`).Scan(&views); err != nil {
		t.Fatal(err)
	}
	if views != 2 {
		t.Fatalf("both aggregates must be projected, got %d", views)
	}
}
func TestES105_ReadModelAndCheckpointRollbackTogether(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("m4")
	commitFixture(t, p, key, 0, "atomic-projector", invite("reader"))
	_, err := tick(ctx, p, true)
	if err == nil {
		t.Fatal("injected readmodel/checkpoint failure missing")
	}
	var views int
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_test_member_view`).Scan(&views); err != nil {
		t.Fatal(err)
	}
	_, _, _, cp := state(t, p, key)
	if views != 0 || cp != 0 {
		t.Fatalf("partial projection survived rollback: views=%d cp=%d", views, cp)
	}
	n, err := tick(ctx, p, false)
	if err != nil || n != 1 {
		t.Fatalf("restart must apply event, got n=%d err=%v", n, err)
	}
}
func TestES105_RebuildPureProjectionNeverReemitsOutbox(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("m5")
	commitFixture(t, p, key, 0, "replay", invite("reader"))
	if _, err := tick(ctx, p, false); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := p.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `TRUNCATE es_test_member_view,es_checkpoints`); err != nil {
		t.Fatal(err)
	} // isolated test-only shadow-rebuild stand-in
	n, err := tick(ctx, p, false)
	if err != nil || n != 1 {
		t.Fatalf("pure rebuild failed %d %v", n, err)
	}
	var after int
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("replay emitted external outbox work")
	}
}
func TestES105_DBGuardIsMandatory(t *testing.T) {
	p := poolForTest(t)
	t.Setenv("ES105_DISPOSABLE_ONLY", "")
	if err := guardDisposable(ctx, p); err == nil {
		t.Fatal("missing opt-in accepted")
	}
}
func TestES105_RemoteDBGuardRejectsBeforeConnect(t *testing.T) {
	t.Setenv("ES105_DISPOSABLE_ONLY", "1")
	cfg, err := pgxpool.ParseConfig("postgresql://es105:fixture@untrusted.invalid:5432/es105_test")
	if err != nil {
		t.Fatal(err)
	}
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := guardDisposable(ctx, p); err == nil {
		t.Fatal("remote DB host accepted")
	}
}
func TestES105_AggregateTypeIncludedInReadModelKey(t *testing.T) {
	p := poolForTest(t)
	k1 := fixtureKey("same-id")
	k2 := AggregateKey{OrganizationID: k1.OrganizationID, AggregateType: "SecondMembership", AggregateID: k1.AggregateID}
	commitFixture(t, p, k1, 0, "agg-type-one", invite("reader"))
	commitFixture(t, p, k2, 0, "agg-type-two", invite("teacher"))
	if n, err := tick(ctx, p, false); err != nil || n != 1 {
		t.Fatalf("project first %d %v", n, err)
	}
	if n, err := fixtureProjector("SecondMembership", false).Tick(ctx, p); err != nil || n != 1 {
		t.Fatalf("project second %d %v", n, err)
	}
	var count int
	if err := p.QueryRow(ctx, `SELECT count(*) FROM es_test_member_view WHERE org_id=$1 AND aggregate_id=$2`, k1.OrganizationID, k1.AggregateID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("same-id across types must have two views, got %d", count)
	}
}
func TestES105_UnexpectedRoleOrDBGuard(t *testing.T) {
	p := poolForTest(t)
	t.Setenv("ES105_DISPOSABLE_ONLY", "1")
	cfg := p.Config()
	cfg.ConnConfig.User = "another_user"
	fake, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Close()
	if err := guardDisposable(ctx, fake); err == nil {
		t.Fatal("wrong database role accepted")
	}
}

func TestESGO_ConcurrentFirstStreamCAS(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("race")
	start := make(chan struct{})
	outcomes := make(chan error, 2)
	for _, commit := range []string{"race-one", "race-two"} {
		commit := commit
		go func() {
			<-start
			tx, err := p.Begin(ctx)
			if err != nil {
				outcomes <- err
				return
			}
			defer tx.Rollback(ctx)
			_, err = (testStore{}).AppendWithinTx(ctx, tx, key, 0, commit, "cmd-"+commit, "admin_A", []Event{invite("reader")})
			if err == nil {
				err = tx.Commit(ctx)
			}
			outcomes <- err
		}()
	}
	close(start)
	ok, conflicts := 0, 0
	for i := 0; i < 2; i++ {
		err := <-outcomes
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrVersionConflict):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if ok != 1 || conflicts != 1 {
		t.Fatalf("one winner and one CAS reject expected, got success=%d conflicts=%d", ok, conflicts)
	}
	head, events, outbox, _ := state(t, p, key)
	if head != 1 || events != 1 || outbox != 1 {
		t.Fatalf("no ghost writes allowed: head=%d events=%d outbox=%d", head, events, outbox)
	}
}
func TestESGO_TypedMetadataRoundTrip(t *testing.T) {
	p := poolForTest(t)
	key := fixtureKey("metadata")
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := fixtureStore().AppendWithinTx(ctx, tx, key, 0, EventMetadata{CommitID: "meta-commit", CommandID: "meta-cmd", ActorID: "verified-test-actor", CorrelationID: "trace-42", CausationID: "cmd-cause"}, []Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || stored[0].EventID <= 0 || stored[0].ServerOccurredAt.IsZero() {
		t.Fatal("missing server event identity/timestamp")
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	history, err := fixtureStore().LoadStreamWithinTx(ctx, tx, key, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].CorrelationID != "trace-42" || history[0].CausationID != "cmd-cause" || history[0].ActorID != "verified-test-actor" {
		t.Fatalf("wrong typed metadata: %+v", history)
	}
}

func TestESGO_ImmutableReturnedPayload(t *testing.T) {
	p := poolForTest(t)
	k := fixtureKey("immutable-return")
	raw := json.RawMessage(`{"role":"reader"}`)
	want := string(raw)
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	env, err := fixtureStore().AppendWithinTx(ctx, tx, k, 0,
		EventMetadata{CommitID: "immutable", CommandID: "immutable", ActorID: "admin_A"},
		[]Event{{Type: "MembershipInvited", SchemaVersion: 1, Payload: raw}})
	if err != nil {
		t.Fatal(err)
	}
	raw[0] = '!'
	if len(env) != 1 || string(env[0].Payload) != want {
		t.Fatalf("returned payload aliases input: %v", env)
	}
	env[0].Payload[0] = '!'
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	got, err := fixtureStore().LoadStreamWithinTx(ctx, tx, k, 0)
	if err != nil || len(got) != 1 {
		t.Fatalf("missing persisted payload: %v %v", got, err)
	}
	// PostgreSQL JSONB may normalize whitespace, so compare actual content.
	var payload struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(got[0].Payload, &payload); err != nil || payload.Role != "reader" {
		t.Fatalf("persisted payload unexpectedly mutated: %s %v", got[0].Payload, err)
	}
}

func TestESGO_CommitOrdinalsCrossStreams(t *testing.T) {
	p := poolForTest(t)
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	meta := EventMetadata{CommitID: "cross-stream-commit", CommandID: "cross-stream-command", ActorID: "admin_A"}
	a, err := fixtureStore().AppendWithinTx(ctx, tx, fixtureKey("ordinal-a"), 0, meta, []Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	b, err := fixtureStore().AppendWithinTx(ctx, tx, fixtureKey("ordinal-b"), 0, meta, []Event{invite("teacher")})
	if err != nil {
		t.Fatal(err)
	}
	if a[0].Ordinal != 0 || b[0].Ordinal != 1 {
		t.Fatalf("ordinals should be unique: %v %v", a, b)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = p.QueryRow(ctx, `SELECT count(*) FROM es_stored_events WHERE commit_id=$1`, meta.CommitID).Scan(&n); err != nil || n != 2 {
		t.Fatalf("expected two events in one commit, count=%d err=%v", n, err)
	}
}

func TestESGO_RegistryConcurrencyAndErrorRedaction(t *testing.T) {
	r := NewRegistry()
	if err := r.Register("Base", 1, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 128)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := r.Register(fmt.Sprintf("Other%d", i), 1, func(json.RawMessage) error { return nil }); err != nil {
				errs <- err
			}
			if err := r.Validate(Event{Type: "Base", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := r.Register("Secret", 1, func(json.RawMessage) error { return errors.New("sk-secret") }); err != nil {
		t.Fatal(err)
	}
	err := r.Validate(Event{Type: "Secret", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	if !errors.Is(err, ErrInvalidEvent) || strings.Contains(fmt.Sprint(err), "sk-secret") {
		t.Fatalf("validator error leaked: %v", err)
	}
}

func TestESGO_DropRefusesForeignViewDependency(t *testing.T) {
	p := poolForTest(t)
	if _, err := p.Exec(ctx, `CREATE SCHEMA fixture_external_guard`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = p.Exec(ctx, `DROP VIEW IF EXISTS fixture_external_guard.protected_view`)
		_, _ = p.Exec(ctx, `DROP SCHEMA IF EXISTS fixture_external_guard`)
	})
	if _, err := p.Exec(ctx, `CREATE VIEW fixture_external_guard.protected_view AS SELECT org_id FROM es_stream_heads`); err != nil {
		t.Fatal(err)
	}
	if err := dropTestSchema(ctx, p); err == nil {
		t.Fatal("destructive fixture dropped external dependent view")
	}
	var v *string
	if err := p.QueryRow(ctx, `SELECT to_regclass('fixture_external_guard.protected_view')::text`).Scan(&v); err != nil || v == nil {
		t.Fatalf("foreign dependent view lost: %v %v", v, err)
	}
}
