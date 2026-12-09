package pgtest_test

import (
	"context"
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

func bc01Schema(t *testing.T, c context.Context, p *pgxpool.Pool) string {
	t.Helper()
	var schema string
	if err := p.QueryRow(c, "SELECT current_schema()").Scan(&schema); err != nil || schema == "" {
		t.Fatal("schema identity")
	}
	return schema
}

func bc01Begin(t *testing.T, c context.Context, p *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := p.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func bc01Names(t *testing.T, c context.Context, s es.Store, tx pgx.Tx, want ...string) {
	t.Helper()
	history, err := s.LoadStreamWithinTx(c, tx, key, 0)
	if err != nil || len(history) != len(want) {
		t.Fatalf("history count: %d, %v", len(history), err)
	}
	for i, e := range history {
		v, err := codec.DecodeEnvelope(e)
		if err != nil || v.Name != want[i] || e.StreamVersion != int64(i+1) {
			t.Fatal("wrong schema history")
		}
	}
}

func bc01History(t *testing.T, c context.Context, s es.Store, p *pgxpool.Pool, want ...string) {
	t.Helper()
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	bc01Names(t, c, s, tx, want...)
}

func bc01SQLState(err error, code string) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == code
}

// Qualify the exact existing nine migrations, relation-local keys and
// locks using two independently owned pgtest schemas in one database.
func TestBC01StoreMigrationScope(t *testing.T) {
	a, b := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	sa, sb := bc01Schema(t, c, a), bc01Schema(t, c, b)
	if sa == sb {
		t.Fatal("same schema")
	}
	ra, rb := readConn(t, c, a), readConn(t, c, b)
	tables := []string{"es_stream_heads", "es_stored_events", "es_receipts", "es_outbox", "es_checkpoints", "es_snapshots", "es_projection_active_generations", "es_reactor_deliveries", "es_reactor_seed_cursors", "es_integration_events", "es_timers"}
	for _, table := range tables {
		var oa, ob uint32
		if err := ra.QueryRow(c, "SELECT to_regclass($1)::oid,to_regclass($2)::oid", pgx.Identifier{sa, table}.Sanitize(), pgx.Identifier{sb, table}.Sanitize()).Scan(&oa, &ob); err != nil || oa == 0 || ob == 0 || oa == ob {
			t.Fatalf("relation identity %s: %v", table, err)
		}
	}
	for _, schema := range []string{sa, sb} {
		if n := count(t, c, ra, "SELECT count(*) FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class src ON src.oid=k.conrelid JOIN pg_catalog.pg_namespace sn ON sn.oid=src.relnamespace JOIN pg_catalog.pg_class dst ON dst.oid=k.confrelid JOIN pg_catalog.pg_namespace dn ON dn.oid=dst.relnamespace WHERE k.contype='f' AND sn.nspname=$1 AND dn.nspname=$1 AND src.relname<>'es_integration_events'", schema); n != 3 {
			t.Fatalf("schema-local FKs: %d", n)
		}
		if n := count(t, c, ra, "SELECT count(*) FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class src ON src.oid=k.conrelid JOIN pg_catalog.pg_namespace sn ON sn.oid=src.relnamespace JOIN pg_catalog.pg_class dst ON dst.oid=k.confrelid JOIN pg_catalog.pg_namespace dn ON dn.oid=dst.relnamespace WHERE k.contype='f' AND sn.nspname=$1 AND dn.nspname=$1 AND src.relname='es_integration_events' AND dst.relname='es_outbox' AND k.confdeltype='r'", schema); n != 1 {
			t.Fatal("migration 0008 local RESTRICT FK")
		}
		if n := count(t, c, ra, "SELECT count(*) FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class src ON src.oid=k.conrelid JOIN pg_catalog.pg_namespace sn ON sn.oid=src.relnamespace JOIN pg_catalog.pg_class dst ON dst.oid=k.confrelid JOIN pg_catalog.pg_namespace dn ON dn.oid=dst.relnamespace WHERE k.contype='f' AND sn.nspname=$1 AND dn.nspname<>$1", schema); n != 0 {
			t.Fatal("cross-schema FK")
		}
		if n := count(t, c, ra, "SELECT count(*) FROM pg_catalog.pg_class x JOIN pg_catalog.pg_namespace n ON n.oid=x.relnamespace WHERE n.nspname=$1 AND x.relkind='S'", schema); n != 2 {
			t.Fatal("identity sequences")
		}
		if n := count(t, c, ra, "SELECT count(*) FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class x ON x.oid=i.indrelid JOIN pg_catalog.pg_class y ON y.oid=i.indexrelid JOIN pg_catalog.pg_namespace n ON n.oid=x.relnamespace WHERE n.nspname=$1 AND x.relnamespace<>y.relnamespace", schema); n != 0 {
			t.Fatal("cross-schema index")
		}
		if n := count(t, c, ra, "SELECT count(*) FROM information_schema.columns WHERE table_schema=$1 AND table_name='es_reactor_seed_cursors' AND column_name='pass_ceiling'", schema); n != 1 {
			t.Fatal("migration 0007 missing")
		}
	}
	ea := commit(t, c, a, s, key, 0, "shared-command", "A")[0]
	eb := commit(t, c, b, s, key, 0, "shared-command", "B")[0]
	if ea.EventID != eb.EventID || ea.Ordinal != eb.Ordinal {
		t.Fatal("test requires identical logical and sequence identities")
	}
	// Keep A's CAS row lock and tentative event/outbox/receipt open while B
	// independently commits the same logical stream and command.
	tx := bc01Begin(t, c, a)
	defer tx.Rollback(c)
	if _, err := appendTx(t, c, tx, s, key, 1, "second", "A-rollback"); err != nil {
		t.Fatal(err)
	}
	commit(t, c, b, s, key, 1, "second", "B-commit")
	if tx.Rollback(c) != nil {
		t.Fatal("rollback")
	}
	bc01History(t, c, s, a, "A")
	bc01History(t, c, s, b, "B", "B-commit")
	for i, reader := range []*pgxpool.Conn{ra, rb} {
		want := i + 1
		if count(t, c, reader, "SELECT count(*) FROM es_stored_events") != want || count(t, c, reader, "SELECT count(*) FROM es_receipts") != want || count(t, c, reader, "SELECT count(*) FROM es_outbox") != want || count(t, c, reader, "SELECT count(*) FROM es_stream_heads WHERE head_version=$1", want) != 1 {
			t.Fatal("store/receipt/outbox/head isolation")
		}
	}
	// A relation-level DDL lock does not lock the namesake relation in B.
	lock := bc01Begin(t, c, a)
	defer lock.Rollback(c)
	if _, err := lock.Exec(c, "LOCK TABLE es_stored_events IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(c, "ALTER TABLE es_stored_events ADD COLUMN bc01_rollback_guard integer"); err != nil {
		t.Fatal(err)
	}
	bc01History(t, c, s, b, "B", "B-commit")
	if count(t, c, rb, "SELECT count(*) FROM information_schema.columns WHERE table_schema IN ($1,$2) AND table_name='es_stored_events' AND column_name='bc01_rollback_guard'", sa, sb) != 0 {
		t.Fatal("uncommitted DDL visible outside migration transaction")
	}
	if err := lock.Rollback(c); err != nil {
		t.Fatal(err)
	}
	if count(t, c, ra, "SELECT count(*) FROM information_schema.columns WHERE table_schema IN ($1,$2) AND table_name='es_stored_events' AND column_name='bc01_rollback_guard'", sa, sb) != 0 {
		t.Fatal("migration rollback leaked DDL")
	}
	t.Log("BC01_STORE_MIGRATIONS_ROW_LOCKS PASS")
}

func TestBC01ProjectorGenerationScope(t *testing.T) {
	a, b := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	for i, p := range []*pgxpool.Pool{a, b} {
		table := pgx.Identifier{bc01Schema(t, c, p), "bc01_labels"}.Sanitize()
		if _, err := p.Exec(c, "CREATE TABLE "+table+" (generation int, version bigint, label text, PRIMARY KEY(generation,version))"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := p.Exec(cc, "DROP TABLE "+table+" RESTRICT"); err != nil {
				t.Error("application cleanup")
			}
		})
		commit(t, c, p, s, key, 0, "shared-command", []string{"A", "B"}[i])
	}
	makeProjector := func(g int) es.Projector {
		return es.Projector{Name: "bc01-view", Generation: g, AggregateType: key.AggregateType, Store: s,
			Apply: func(c context.Context, tx pgx.Tx, _ es.AggregateKey, page []es.EventEnvelope) error {
				for _, e := range page {
					v, err := codec.DecodeEnvelope(e)
					if err != nil {
						return err
					}
					if _, err := tx.Exec(c, "INSERT INTO bc01_labels VALUES($1,$2,$3)", g, e.StreamVersion, v.Name); err != nil {
						return err
					}
				}
				return nil
			}}
	}
	ra, rb := readConn(t, c, a), readConn(t, c, b)
	check := func(reader *pgxpool.Conn, g int, want string) {
		t.Helper()
		var names []string
		if err := reader.QueryRow(c, "SELECT COALESCE(array_agg(label ORDER BY version),ARRAY[]::text[]) FROM bc01_labels WHERE generation=$1", g).Scan(&names); err != nil {
			t.Fatal(err)
		}
		if want == "" {
			if len(names) != 0 || count(t, c, reader, "SELECT count(*) FROM es_checkpoints WHERE generation=$1", g) != 0 {
				t.Fatal("rolled-back page")
			}
		} else if !reflect.DeepEqual(names, []string{want}) || count(t, c, reader, "SELECT count(*) FROM es_checkpoints WHERE projector='bc01-view' AND generation=$1 AND last_version=1", g) != 1 {
			t.Fatal("generation/checkpoint scope")
		}
	}
	pr := makeProjector(2)
	injected := errors.New("before checkpoint")
	pr.BeforeCheckpoint = func() error { return injected }
	if n, err := pr.ProjectStreamPage(c, a, key, 1); n != 0 || !errors.Is(err, injected) {
		t.Fatal("projection rollback")
	}
	check(ra, 2, "")
	check(rb, 2, "")
	for _, p := range []*pgxpool.Pool{a, b} {
		for g := 1; g <= 2; g++ {
			if n, err := makeProjector(g).ProjectStreamPage(c, p, key, 1); err != nil || n != 1 {
				t.Fatalf("project %d: %d %v", g, n, err)
			}
		}
	}
	for g := 1; g <= 2; g++ {
		check(ra, g, "A")
		check(rb, g, "B")
	}
	scope := es.ProjectionScope{Projector: "bc01-view", OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	gs := es.ProjectionGenerationStore{}
	activate := func(p *pgxpool.Pool, from, to int) {
		t.Helper()
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if err := gs.ActivateWithinTx(c, tx, scope, from, to); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(c); err != nil {
			t.Fatal(err)
		}
	}
	active := func(p *pgxpool.Pool, want int) {
		t.Helper()
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		if got, err := gs.ActiveWithinTx(c, tx, scope); err != nil || got != want {
			t.Fatalf("active generation: %d %v", got, err)
		}
	}
	activate(a, 0, 1)
	activate(b, 0, 2)
	// A new context-qualified name keeps the historical lock protocol and
	// allows an independent B cutover on the same tenant/type.
	qualified := makeProjector(3)
	qualified.Name = "context-b:bc01-view"
	if n, err := qualified.ProjectStreamPage(c, b, key, 1); err != nil || n != 1 {
		t.Fatal("context-qualified projection")
	}
	qualifiedScope := scope
	qualifiedScope.Projector = qualified.Name
	tx := bc01Begin(t, c, a)
	defer tx.Rollback(c)
	if err := gs.ActivateWithinTx(c, tx, scope, 1, 2); err != nil {
		t.Fatal(err)
	}
	// Documented compatibility limitation: historical v1 advisory key
	// intentionally has no schema field. Prove actual cross-schema lock
	// contention, not cross-schema generation mutation.
	other := bc01Begin(t, c, b)
	defer other.Rollback(c)
	if _, err := other.Exec(c, "SET LOCAL lock_timeout='100ms'"); err != nil {
		t.Fatal(err)
	}
	if err := gs.ActivateWithinTx(c, other, scope, 2, 1); !bc01SQLState(err, "55P03") {
		t.Fatalf("expected existing shared advisory namespace: %v", err)
	}
	if other.Rollback(c) != nil {
		t.Fatal("blocked cutover rollback")
	}
	independent := bc01Begin(t, c, b)
	defer independent.Rollback(c)
	if _, err := independent.Exec(c, "SET LOCAL lock_timeout='100ms'"); err != nil {
		t.Fatal(err)
	}
	if err := gs.ActivateWithinTx(c, independent, qualifiedScope, 0, 3); err != nil {
		t.Fatalf("context-qualified cutover was not independent: %v", err)
	}
	if err := independent.Commit(c); err != nil {
		t.Fatal(err)
	}
	if tx.Rollback(c) != nil {
		t.Fatal("A cutover rollback")
	}
	active(a, 1)
	active(b, 2)
	activate(b, 2, 1)
	active(a, 1)
	active(b, 1)
	activate(a, 1, 2)
	active(a, 2)
	active(b, 1)
	t.Log("BC01_PROJECTION_GENERATIONS PASS")
	t.Log("BC01_ADVISORY_SHARED_NAMESPACE OBSERVED")
	t.Log("BC01_CONTEXT_QUALIFIED_CUTOVER PASS")
}

func TestBC01ReactorScope(t *testing.T) {
	a, b := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	ea := commit(t, c, a, s, key, 0, "shared-command", "A")[0]
	eb := commit(t, c, b, s, key, 0, "shared-command", "B")[0]
	if ea.EventID != eb.EventID {
		t.Fatal("test needs equal event IDs")
	}
	ra, rb := readConn(t, c, a), readConn(t, c, b)
	var keysA, keysB []string
	var original es.ReactorDelivery
	var problem error
	base := es.Reactor{Name: "bc01-notice", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, MaxAttempts: 3, LeaseDuration: time.Minute, RetryBase: time.Minute, RetryMax: time.Minute}
	br := base
	br.HandleDelivery = func(c context.Context, e es.EventEnvelope, d es.ReactorDelivery) error {
		v, err := codec.DecodeEnvelope(e)
		if err != nil || v.Name != "B" || e.EventID != eb.EventID || d.Attempt != 1 || d.Renew(c) != nil {
			problem = errors.New("B claim")
			return problem
		}
		keysB = append(keysB, d.IdempotencyKey)
		return nil
	}
	ar := base
	ar.HandleDelivery = func(c context.Context, e es.EventEnvelope, d es.ReactorDelivery) error {
		v, err := codec.DecodeEnvelope(e)
		if err != nil || v.Name != "A" || e.EventID != ea.EventID || d.Renew(c) != nil {
			problem = errors.New("A claim")
			return problem
		}
		keysA = append(keysA, d.IdempotencyKey)
		if d.Attempt == 1 {
			original = d
			rep, err := br.TickOnce(c, b)
			if err != nil || !rep.Delivered || d.Renew(c) != nil {
				problem = errors.New("B claim affected A lease")
				return problem
			}
			return errors.New("synthetic A retry")
		}
		if !errors.Is(original.Renew(c), es.ErrReactorLeaseLost) {
			problem = errors.New("A old lease not fenced")
			return problem
		}
		return nil
	}
	rep, err := ar.TickOnce(c, a)
	if err != nil || problem != nil || !rep.RetryScheduled || rep.Attempt != 1 {
		t.Fatalf("first A tick: %v / %v", err, problem)
	}
	if count(t, c, ra, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='bc01-notice' AND status='pending' AND attempts=1 AND lease_token IS NULL") != 1 || count(t, c, rb, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='bc01-notice' AND status='delivered' AND attempts=1 AND lease_token IS NULL") != 1 {
		t.Fatal("independent retry/delivery")
	}
	if _, err := a.Exec(c, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE reactor=$1 AND event_id=$2", ar.Name, ea.EventID); err != nil {
		t.Fatal(err)
	}
	rep, err = ar.TickOnce(c, a)
	if err != nil || problem != nil || !rep.Delivered || rep.Attempt != 2 {
		t.Fatalf("A retry: %v / %v", err, problem)
	}
	if count(t, c, ra, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='bc01-notice' AND status='delivered' AND attempts=2 AND lease_token IS NULL") != 1 || count(t, c, rb, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='bc01-notice' AND status='delivered' AND attempts=1 AND lease_token IS NULL") != 1 {
		t.Fatal("retry crossed schema")
	}
	for _, reader := range []*pgxpool.Conn{ra, rb} {
		if count(t, c, reader, "SELECT count(*) FROM es_reactor_seed_cursors WHERE reactor='bc01-notice'") != 1 || count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries") != 1 {
			t.Fatal("seed scope")
		}
	}
	// v1 keys are stable but lack a database/context discriminator.
	// Equal local identities collide across schemas; caller must namespace
	// external provider deduplication, not silently change historical keys.
	if len(keysA) != 2 || len(keysB) != 1 || keysA[0] == "" || keysA[0] != keysA[1] || keysA[0] != keysB[0] {
		t.Fatal("v1 effect-key compatibility")
	}
	t.Log("BC01_REACTOR_RETRY_LEASE PASS")
	t.Log("BC01_EFFECT_KEY_CONTEXT_COLLISION OBSERVED")
}

func TestBC01SessionRouting(t *testing.T) {
	a, b := pgtest.Open(t), pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	sa, sb := bc01Schema(t, c, a), bc01Schema(t, c, b)
	commit(t, c, a, s, key, 0, "shared-command", "A")
	commit(t, c, b, s, key, 0, "shared-command", "B")
	for i, p := range []*pgxpool.Pool{a, b} {
		schema := []string{sa, sb}[i]
		conn, err := p.Acquire(c)
		if err != nil {
			t.Fatal(err)
		}
		pid := conn.Conn().PgConn().PID()
		conn.Release()
		again, err := p.Acquire(c)
		if err != nil {
			t.Fatal(err)
		}
		var actual string
		err = again.QueryRow(c, "SELECT current_schema()").Scan(&actual)
		reused := again.Conn().PgConn().PID() == pid
		again.Release()
		if err != nil || !reused || actual != schema {
			t.Fatal("reuse routing")
		}
		p.Reset()
		fresh, err := p.Acquire(c)
		if err != nil {
			t.Fatal(err)
		}
		err = fresh.QueryRow(c, "SELECT current_schema()").Scan(&actual)
		newPID := fresh.Conn().PgConn().PID()
		fresh.Release()
		if err != nil || actual != schema || newPID == pid {
			t.Fatal("reconnect routing")
		}
		bc01History(t, c, s, p, []string{"A", "B"}[i])
	}
	// Isolated caller-owned connection: never mutate pgtest's owned pools.
	conn, err := pgx.ConnectConfig(c, a.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cc, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := conn.Close(cc); err != nil {
			t.Error("caller connection cleanup")
		}
	}()
	var db, role, session, schema string
	if err := conn.QueryRow(c, "SELECT current_database(),current_user,session_user,current_schema()").Scan(&db, &role, &session, &schema); err != nil || db != "es105_test" || role != "es105" || session != role || schema != sa {
		t.Fatal("caller session identity")
	}
	local := func(path string, want []string, code string) {
		t.Helper()
		tx, err := conn.Begin(c)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(c)
		_, err = tx.Exec(c, "SELECT pg_catalog.set_config('search_path',$1,true)", path)
		if code == "22023" {
			if !bc01SQLState(err, code) {
				t.Fatalf("malformed path: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if code != "" {
			if _, err := s.LoadStreamWithinTx(c, tx, key, 0); !bc01SQLState(err, code) {
				t.Fatalf("missing schema: %v", err)
			}
			return
		}
		bc01Names(t, c, s, tx, want...)
	}
	// Wrong but valid schema is not rejected by a schema-unaware Store.
	local(pgx.Identifier{sb}.Sanitize()+", pg_catalog", []string{"B"}, "")
	local("pg_catalog", nil, "42P01")
	// PostgreSQL skips nonexistent path entries; a fallback to a real
	// context is not fail-closed. The safe contract excludes fallback.
	local(pgx.Identifier{sa + "_missing"}.Sanitize()+", "+pgx.Identifier{sb}.Sanitize()+", pg_catalog", []string{"B"}, "")
	local(pgx.Identifier{sb + ", invalid; name"}.Sanitize()+", pg_catalog", nil, "42P01")
	local("\"unterminated", nil, "22023")
	local(pgx.Identifier{sa}.Sanitize()+", pg_catalog", []string{"A"}, "")
	// Demonstrate temporary relation shadowing; use only the separate
	// caller connection and roll back all transient objects.
	tx, err := conn.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	for _, table := range []string{"es_stream_heads", "es_stored_events"} {
		if _, err := tx.Exec(c, "CREATE TEMP TABLE "+pgx.Identifier{table}.Sanitize()+" (LIKE "+pgx.Identifier{sa, table}.Sanitize()+") ON COMMIT DROP"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(c, "SELECT pg_catalog.set_config('search_path',$1,true)", "pg_temp, "+pgx.Identifier{sa}.Sanitize()+", pg_catalog"); err != nil {
		t.Fatal(err)
	}
	bc01Names(t, c, s, tx)
	if tx.Rollback(c) != nil {
		t.Fatal("temp cleanup")
	}
	local(pgx.Identifier{sa}.Sanitize()+", pg_catalog", []string{"A"}, "")
	bc01History(t, c, s, a, "A")
	bc01History(t, c, s, b, "B")
	t.Log("BC01_POOL_REUSE_RECONNECT PASS")
	t.Log("BC01_WRONG_SCHEMA_TEMP_SHADOW OBSERVED")
	t.Log("BC01_MALFORMED_MISSING_PATH PASS")
}
