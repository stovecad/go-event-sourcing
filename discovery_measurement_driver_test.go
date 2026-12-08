//go:build linux

package eventsourcing

// Research driver only. The default mandatory test lane validates the
// manifest and compiles the driver; it never executes measurements.
import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const disc02Baseline = "e9072a5d3a799c355de1d9be16598c84127d8f93"
const disc02Prototype = "a6ee226ff30a52582b29b597790d1f1d2977e196"
const disc02ManifestBlob = "60fea4c1b5dca6933f746c861df499b639fb72e4"
const disc02Seed = 20261208
const disc02Org = "disc02-tenant"

type disc02Cell struct {
	ID                                                    string
	History, Live, Subs, Match, Tenants, Writers, Workers int
}

type disc02Manifest struct {
	Baseline, Prototype string
	Seed                int
	Cells               []disc02Cell
}

var disc02PreflightOnly = flag.Bool("disc02-preflight-only", false, "read-only driver cap check, never a trial")
var disc02Run = flag.Bool("disc02-run", false, "execute a reviewed research trial only")
var disc02ManifestPath = flag.String("disc02-manifest", "", "explicit fixed manifest")
var disc02CellID = flag.String("disc02-cell", "", "fixed cell identifier")
var disc02Variant = flag.String("disc02-variant", "", "baseline or prototype")
var disc02Lane = flag.String("disc02-lane", "", "discovery or kernel")
var disc02Output = flag.String("disc02-output", "", "new output directory below /out")
var disc02Review = flag.String("disc02-review", "", "independent safety review receipt (operator gate)")

func disc02Load(path string) (disc02Manifest, error) {
	var m disc02Manifest
	b, err := os.ReadFile(path)
	if err != nil || len(b) > 32768 {
		return m, ErrInvalidEvent
	}
	h := sha1.New()
	fmt.Fprintf(h, "blob %d%c", len(b), byte(0))
	h.Write(b)
	if fmt.Sprintf("%x", h.Sum(nil)) != disc02ManifestBlob {
		return m, ErrInvalidEvent
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, ErrInvalidEvent
	}
	if m.Baseline != disc02Baseline || m.Prototype != disc02Prototype || m.Seed != disc02Seed || len(m.Cells) != 13 {
		return m, ErrInvalidEvent
	}
	seen := map[string]bool{}
	for _, cell := range m.Cells {
		if cell.ID == "" || seen[cell.ID] || cell.History < 1 || cell.History > 1000000 || cell.Live < 1 || cell.Live > 10000 || cell.Subs < 1 || cell.Subs > 32 ||
			cell.Match != 10 && cell.Match != 100 || cell.Tenants < 1 || cell.Tenants > 9 || cell.Writers < 1 || cell.Writers > 4 || cell.Workers < 1 || cell.Workers > 4 ||
			int64(cell.History+cell.Live)*int64(cell.Subs) > 1100000 {
			return m, ErrInvalidEvent
		}
		seen[cell.ID] = true
	}
	return m, nil
}

func TestDisc02ManifestAndCaps(t *testing.T) {
	m, err := disc02Load("research/disc02/manifest.json")
	if err != nil {
		t.Fatal("invalid checked-in manifest")
	}
	if len(m.Cells) != 13 || m.Cells[0].ID != "C0" || m.Cells[4].History != 1000000 {
		t.Fatal("manifest drift")
	}
	for _, i := range []int{0, 1, 2, 3, 4, 5, 6, 7} {
		if !disc02Serial(m.Cells[i]) {
			t.Fatal("serial driver capability drift")
		}
	}
	for _, i := range []int{8, 9} {
		if !disc02Supported(m.Cells[i]) || disc02Serial(m.Cells[i]) {
			t.Fatal("concurrent cell capability drift")
		}
	}
	if !disc02Supported(m.Cells[10]) {
		t.Fatal("C9 driver capability drift")
	}
	for _, i := range []int{11, 12} {
		if !disc02Supported(m.Cells[i]) || disc02ChurnRate(m.Cells[i]) == 0 {
			t.Fatal("churn cell capability drift")
		}
	}
}

func disc02Serial(c disc02Cell) bool {
	return c.Tenants == 1 && c.Writers == 1 && c.Workers == 1 &&
		(c.ID == "C0" || c.ID == "C1" || c.ID == "C2" || c.ID == "C3a" || c.ID == "C3b" || c.ID == "C4" || c.ID == "C5" || c.ID == "C6")
}

func disc02ReadInt(path string) (int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
}

// Positive preflight is an operator/reviewer prerequisite. This process
// also independently checks actual hard cgroup and filesystem bounds.
func disc02LocalCaps() error {
	mem, err := disc02ReadInt("/sys/fs/cgroup/memory.max")
	if err != nil || mem <= 0 || mem > 2<<30 {
		return errors.New("driver memory hard cap absent or above 2 GiB")
	}
	swap, err := disc02ReadInt("/sys/fs/cgroup/memory.swap.max")
	if err != nil || swap != 0 {
		return errors.New("driver swap cap absent")
	}
	b, err := os.ReadFile("/sys/fs/cgroup/cpu.max")
	fields := strings.Fields(string(b))
	if err != nil || len(fields) != 2 {
		return errors.New("driver CPU hard cap absent")
	}
	quota, e1 := strconv.ParseInt(fields[0], 10, 64)
	period, e2 := strconv.ParseInt(fields[1], 10, 64)
	if e1 != nil || e2 != nil || quota <= 0 || period <= 0 || quota > 4*period {
		return errors.New("driver CPU hard cap invalid")
	}
	return disc02DiskCaps()
}

func disc02DiskCaps() error {
	var fs syscall.Statfs_t
	if err := syscall.Statfs("/out", &fs); err != nil || fs.Blocks*uint64(fs.Bsize) > 200<<20 || fs.Bavail*uint64(fs.Bsize) < 8<<20 {
		return errors.New("bounded output filesystem absent")
	}
	if err := syscall.Statfs("/pgdata-cap", &fs); err != nil {
		return errors.New("PGDATA capacity mount absent")
	}
	total := fs.Blocks * uint64(fs.Bsize)
	used := (fs.Blocks - fs.Bfree) * uint64(fs.Bsize)
	available := fs.Bavail * uint64(fs.Bsize)
	if total == 0 || total > 20<<30 || used >= 15<<30 || available*4 < total {
		return errors.New("PGDATA stop threshold")
	}
	return nil
}

// The independent stand preflight can execute this function in the actual
// bounded driver container. It performs no setup DDL or measurements.
func TestDisc02StandPreflight(t *testing.T) {
	if !*disc02PreflightOnly {
		t.Log("ES_DISC_02_STAND_PREFLIGHT NOT_RUN")
		return
	}
	if *disc02Run || disc02LocalCaps() != nil {
		t.Fatal("actual driver hard caps refused")
	}
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" || os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Fatal("disposable consent required")
	}
	cfg, err := pgx.ParseConfig(os.Getenv("PG_URL"))
	if err != nil || cfg.Host != "127.0.0.1" || cfg.Database != "es105_test" || cfg.User != "es105" || len(cfg.Fallbacks) != 0 || len(cfg.RuntimeParams) != 0 {
		t.Fatal("unsafe benchmark DSN")
	}
	f := disc02Fixture{cfg: cfg, raw: "es_disc02_preflight"}
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(c, f.connection("pg_catalog"))
	if err != nil {
		t.Fatal("preflight connection refused")
	}
	defer conn.Close(c)
	if err := f.guard(c, conn, "pg_catalog"); err != nil {
		t.Fatal("actual PG identity/cap refused")
	}
	var n int
	if err := conn.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()").Scan(&n); err != nil || n != 0 {
		t.Fatal("non-dedicated PG instance")
	}
	t.Log("ES_DISC_02_DRIVER_HARD_CAPS PASS (read-only)")
}

type disc02Fixture struct {
	cfg                 *pgx.ConnConfig
	raw, schema, marker string
	pool                *pgxpool.Pool
	research            bool
	commitAttempted     bool
}

func (f *disc02Fixture) connection(path string) *pgx.ConnConfig {
	cfg := f.cfg.Copy()
	cfg.RuntimeParams = map[string]string{
		"application_name":  f.raw,
		"search_path":       path,
		"statement_timeout": "5000",
		"lock_timeout":      "2000",
	}
	cfg.ConnectTimeout = 3 * time.Second
	return cfg
}

func (f *disc02Fixture) guard(c context.Context, conn *pgx.Conn, path string) error {
	var db, role, session, actual, version, auto, app string
	var max int
	err := conn.QueryRow(c, "SELECT current_database(), current_user, session_user, current_setting('search_path'), current_setting('server_version_num'), current_setting('autovacuum'), current_setting('max_connections')::int, current_setting('application_name')").Scan(&db, &role, &session, &actual, &version, &auto, &max, &app)
	peer, ok := conn.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
	if err != nil || db != "es105_test" || role != "es105" || session != "es105" || actual != path || version != "160016" || auto != "on" || max < 1 || max > 12 || !ok || !peer.IP.IsLoopback() || app != f.raw {
		return errors.New("stand identity or connection cap refused")
	}
	return nil
}

func disc02New(c context.Context, research bool, maxConns int32) (*disc02Fixture, error) {
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" || os.Getenv("ES105_REQUIRE_PG") != "1" {
		return nil, errors.New("disposable consent required")
	}
	cfg, err := pgx.ParseConfig(os.Getenv("PG_URL"))
	if err != nil || cfg.Host != "127.0.0.1" || cfg.Database != "es105_test" || cfg.User != "es105" || len(cfg.Fallbacks) != 0 || len(cfg.RuntimeParams) != 0 {
		return nil, errors.New("unsafe benchmark DSN")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	raw := fmt.Sprintf("es_disc02_%x", nonce[:16])
	f := &disc02Fixture{cfg: cfg, raw: raw, schema: pgx.Identifier{raw}.Sanitize(), marker: fmt.Sprintf("es_disc02_owned:%x", nonce[16:]), research: research}
	conn, err := pgx.ConnectConfig(c, f.connection("pg_catalog"))
	if err != nil {
		return f, errors.New("stand connect refused")
	}
	defer conn.Close(c)
	if err := f.guard(c, conn, "pg_catalog"); err != nil {
		return f, err
	}
	// Dedicated instance must have no other client backends before setup.
	var n int
	if err := conn.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()").Scan(&n); err != nil || n != 0 {
		return f, errors.New("stand not dedicated")
	}
	tx, err := conn.Begin(c)
	if err != nil {
		return f, err
	}
	defer rollbackOwnedTx(c, tx)
	if _, err := tx.Exec(c, "CREATE SCHEMA "+f.schema+"; COMMENT ON SCHEMA "+f.schema+" IS '"+f.marker+"'; SET LOCAL search_path TO "+f.schema+", pg_catalog"); err != nil {
		return f, err
	}
	names := []string{"0001_init.sql", "0002_snapshots.sql", "0003_projection_generations.sql", "0004_reactors.sql", "0005_reactor_seed_scan.sql", "0006_reactor_inflight_lease_idx.sql"}
	if !research {
		names = append(names, "0007_reactor_seed_pass_ceiling.sql")
	}
	for _, name := range names {
		b, err := MigrationSQL(name)
		if err != nil {
			return f, err
		}
		if _, err := tx.Exec(c, string(b)); err != nil {
			return f, err
		}
	}
	if research {
		pf := protoFixture{schema: f.schema, rawSchema: f.raw, marker: f.marker}
		if _, err := tx.Exec(c, pf.prototypeDDL()); err != nil {
			return f, err
		}
	}
	f.commitAttempted = true
	if err := tx.Commit(c); err != nil {
		return f, err
	}
	pc, err := pgxpool.ParseConfig("postgresql://es105@127.0.0.1/es105_test?sslmode=disable")
	if err != nil {
		return f, err
	}
	path := f.schema + ", pg_catalog"
	pc.ConnConfig = f.connection(path)
	pc.ConnConfig.Tracer = disc02Tracer{}
	pc.MaxConns = maxConns
	pc.MinConns = 0
	pc.AfterConnect = func(c context.Context, conn *pgx.Conn) error {
		return f.guard(c, conn, path)
	}
	f.pool, err = pgxpool.NewWithConfig(c, pc)
	if err != nil {
		return f, err
	}
	return f, f.pool.Ping(c)
}

func (f *disc02Fixture) cleanup() error {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if f.pool != nil {
		done := make(chan struct{})
		go func() { f.pool.Close(); close(done) }()
		select {
		case <-done:
		case <-c.Done():
			return errors.New("pool drain failed; retain schema")
		}
	}
	if !f.commitAttempted {
		return nil
	}
	conn, err := pgx.ConnectConfig(c, f.connection("pg_catalog"))
	if err != nil {
		return err
	}
	defer conn.Close(c)
	if err := f.guard(c, conn, "pg_catalog"); err != nil {
		return err
	}
	tx, err := conn.Begin(c)
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(c, tx)
	var role, marker string
	err = tx.QueryRow(c, "SELECT r.rolname, COALESCE(obj_description(n.oid,'pg_namespace'),'') FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner WHERE n.nspname=$1", f.raw).Scan(&role, &marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || role != "es105" || marker != f.marker {
		return errors.New("cleanup ownership refused")
	}
	var n int
	if err := tx.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()").Scan(&n); err != nil || n != 0 {
		return errors.New("cleanup live session refused")
	}
	if f.research {
		if _, err := tx.Exec(c, "DROP TRIGGER IF EXISTS es_proto_outbox_after_insert_trg ON "+f.schema+".es_outbox; DROP FUNCTION IF EXISTS "+f.schema+".es_proto_capture_outbox_fn() RESTRICT"); err != nil {
			return err
		}
	}
	tables := []string{"es_reactor_seed_cursors", "es_reactor_deliveries", "es_projection_active_generations", "es_snapshots", "es_checkpoints", "es_receipts", "es_outbox", "es_stored_events", "es_stream_heads"}
	if f.research {
		tables = append([]string{"es_proto_discovery_queue", "es_proto_subscriptions", "es_proto_tenant_barriers"}, tables...)
	}
	for _, table := range tables {
		if _, err := tx.Exec(c, "DROP TABLE "+pgx.Identifier{f.raw, table}.Sanitize()+" RESTRICT"); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(c, "DROP SCHEMA "+f.schema+" RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(c)
}

func disc02Payload(i int) json.RawMessage {
	prefix := fmt.Sprintf(`{"seed":%d, "event":%d, "pad":"`, disc02Seed, i)
	return json.RawMessage(prefix + strings.Repeat("x", 256-len(prefix)-2) + `"}`)
}

func disc02Names(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("disc02-sub-%02d", i)
	}
	return names
}

type disc02Commit struct {
	First       int
	Count       int
	LatencyNS   int64
	CompletedNS int64
}

func disc02Append(c context.Context, p *pgxpool.Pool, s Store, cell disc02Cell, first, end int, versions *[256]int64, start time.Time) ([]disc02Commit, error) {
	return disc02AppendFor(c, p, s, cell, first, end, versions, start, disc02Org, -1)
}

func disc02AppendFor(c context.Context, p *pgxpool.Pool, s Store, cell disc02Cell, first, end int, versions *[256]int64, start time.Time, org string, fixedStream int) ([]disc02Commit, error) {
	var samples []disc02Commit
	for i := first; i < end; {
		if err := c.Err(); err != nil {
			return nil, err
		}
		if err := disc02DiskCaps(); err != nil {
			return nil, err
		}
		n := min(64, end-i)
		stream := (i / 64) % len(versions)
		if fixedStream >= 0 {
			stream = fixedStream
		}
		k := AggregateKey{OrganizationID: org, AggregateType: "disc02", AggregateID: fmt.Sprintf("stream-%03d", stream)}
		events := make([]Event, n)
		for j := range events {
			typ := "Eligible"
			if cell.Match == 10 && (i+j)%10 != 0 {
				typ = "Excluded"
			}
			events[j] = Event{Type: typ, SchemaVersion: 1, Payload: disc02Payload(i + j)}
		}
		id := fmt.Sprintf("disc02-%d", i)
		one, cancel := context.WithTimeout(c, 5*time.Second)
		began := time.Now()
		err := func() error {
			tx, err := p.Begin(one)
			if err != nil {
				return err
			}
			defer rollbackOwnedTx(one, tx)
			if _, err := s.AppendWithinTx(one, tx, k, ExpectedVersion(versions[stream]), EventMetadata{CommitID: id, CommandID: id, ActorID: "fixture"}, events); err != nil {
				return err
			}
			if err := s.InsertReceiptWithinTx(one, tx, Receipt{Key: k, CommandID: id, ActorID: "fixture", CanonicalDigest: id, OriginalExpectedVersion: ExpectedVersion(versions[stream]), Outcome: json.RawMessage(`{"ok":true}`)}); err != nil {
				return err
			}
			return tx.Commit(one)
		}()
		cancel()
		if err != nil {
			return nil, err
		}
		versions[stream] += int64(n)
		samples = append(samples, disc02Commit{First: i, Count: n, LatencyNS: time.Since(began).Nanoseconds(), CompletedNS: time.Since(start).Nanoseconds()})
		i += n
	}
	return samples, nil
}

const disc02Oracle = `WITH expected AS (
 SELECT s.reactor, e.event_id FROM es_stored_events e JOIN es_outbox o USING(event_id)
 JOIN unnest($1::text[],$2::text[]) AS s(reactor,org_id) ON e.org_id=s.org_id WHERE e.event_type='Eligible'
), actual AS (SELECT reactor, event_id FROM es_reactor_deliveries)
SELECT (SELECT count(*) FROM expected),(SELECT count(*) FROM actual),
(SELECT count(*) FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual) a),
(SELECT count(*) FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected) b)`

type disc02Coverage struct{ Expected, Actual, Missing, Extra int64 }

func disc02Check(c context.Context, reader *pgxpool.Conn, names, orgs []string) (disc02Coverage, error) {
	var v disc02Coverage
	err := reader.QueryRow(c, disc02Oracle, names, orgs).Scan(&v.Expected, &v.Actual, &v.Missing, &v.Extra)
	return v, err
}

// Stream canonical logical identities into hashes rather than materializing
// the million-row fixture in memory or comparing allocated event IDs.
func disc02Digest(c context.Context, reader *pgxpool.Conn, sql string) (string, error) {
	rows, err := reader.Query(c, sql)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	h := sha256.New()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return "", err
		}
		fmt.Fprintln(h, v)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func disc02Write(dir, name string, value any) error {
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil || len(b) > 8<<20 {
		return errors.New("artifact limit")
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(b)
	return err
}

func TestDisc02Driver(t *testing.T) {
	if !*disc02Run {
		t.Log("ES_DISC_02_MEASUREMENTS NOT_RUN (explicit reviewed command required)")
		return
	}
	if *disc02PreflightOnly || *disc02ControlsOnly {
		t.Fatal("preflight, controls and measurement modes are mutually exclusive")
	}
	if *disc02Review == "" || os.Getenv("ES_DISC02_PREFLIGHT") != "PASS" || disc02LocalCaps() != nil {
		t.Fatal("stand safety gate not satisfied")
	}
	m, err := disc02Load(*disc02ManifestPath)
	if err != nil {
		t.Fatal("manifest rejected")
	}
	var cell disc02Cell
	for _, v := range m.Cells {
		if v.ID == *disc02CellID {
			cell = v
		}
	}
	if !disc02Supported(cell) {
		t.Fatal("NOT_RUN: unsupported cell in current driver slice")
	}
	if *disc02Variant != "baseline" && *disc02Variant != "prototype" || *disc02Lane != "discovery" && *disc02Lane != "kernel" {
		t.Fatal("invalid variant/lane")
	}
	dir, err := filepath.Abs(*disc02Output)
	if err != nil || filepath.Dir(dir) != "/out" || os.Mkdir(dir, 0700) != nil {
		t.Fatal("output directory must be a new child of /out")
	}
	if disc02Write(dir, "manifest.json", m) != nil {
		t.Fatal("manifest artifact")
	}
	start := time.Now()
	work, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	f, err := disc02New(work, *disc02Variant == "prototype", int32(max(4, cell.Writers+cell.Workers+1)))
	if f != nil {
		t.Cleanup(func() {
			if err := f.cleanup(); err != nil {
				t.Errorf("cleanup refused; retain/discard stand; schema=%s", f.raw)
				return
			}
			if disc02Write(dir, "cleanup.json", map[string]any{"schema": f.raw, "status": "PASS"}) != nil {
				t.Error("cleanup receipt")
			}
		})
	}
	if err != nil {
		t.Fatal("stand setup refused")
	}
	s := Store{Registry: NewRegistry()}
	for _, typ := range []string{"Eligible", "Excluded"} {
		if s.Registry.Register(typ, 1, func(p json.RawMessage) error {
			if !json.Valid(p) {
				return ErrInvalidEvent
			}
			return nil
		}) != nil {
			t.Fatal("registry")
		}
	}
	names, orgs, tenants := disc02Subscriptions(cell)
	pf := protoFixture{pool: f.pool, schema: f.schema, rawSchema: f.raw, marker: f.marker}
	if f.research {
		for i, name := range names {
			if _, err := protoRegisterSubscription(work, f.pool, orgs[i], name, []string{"Eligible"}); err != nil {
				t.Fatal("registration")
			}
		}
		if pf.dropCaptureTrigger(work) != nil {
			t.Fatal("setup capture disable")
		}
	}
	var versions [256]int64
	appendPhase := func(c context.Context, history bool) ([]disc02Commit, error) {
		if cell.Tenants > 1 {
			return disc02AppendPlan(c, f.pool, s, cell, history, start)
		}
		if history {
			return disc02Append(c, f.pool, s, cell, 0, cell.History, &versions, start)
		}
		return disc02Append(c, f.pool, s, cell, cell.History, cell.History+cell.Live, &versions, start)
	}
	if _, err := appendPhase(work, true); err != nil {
		t.Fatal("history setup incomplete")
	}
	// Same accelerated precovered history on both variants; never use this
	// SQL for the measured live pairs. No direct insertion of source events.
	if _, err := f.pool.Exec(work, "INSERT INTO es_reactor_deliveries(reactor, event_id, status, attempts) SELECT n, e.event_id,'delivered',1 FROM es_stored_events e JOIN es_outbox o USING(event_id) JOIN unnest($1::text[],$2::text[]) AS s(n,org_id) ON e.org_id=s.org_id WHERE e.event_type='Eligible'", names, orgs); err != nil {
		t.Fatal("precovered history")
	}
	if f.research && pf.installCaptureTrigger(work) != nil {
		t.Fatal("setup capture enable")
	}
	reader, err := f.pool.Acquire(work)
	if err != nil {
		t.Fatal("independent observer")
	}
	defer reader.Release()
	v, err := disc02Check(work, reader, names, orgs)
	if err != nil || v.Missing != 0 || v.Extra != 0 {
		t.Fatal("setup eligibility oracle")
	}
	if f.research {
		for _, org := range tenants {
			assertPrototypeCompletenessInvariant(t, f.pool, org)
		}
	}
	reactors := make([]Reactor, len(names))
	for i, name := range names {
		reactors[i] = Reactor{Name: name, OrganizationID: orgs[i], EventTypes: []string{"Eligible"}, Store: s, Handle: func(context.Context, EventEnvelope) error { return nil }, DisableHistoricalSeeding: f.research}
	}
	cycle := 0
	var counters disc02NativeCounters
	step := func(c context.Context) (int, int, error) {
		defer func() { cycle++ }()
		scanned, inserted := 0, 0
		if f.research {
			reports := make([]protoFanOutReport, len(tenants))
			sc, ins, err := disc02Tasks(c, cell.Workers, len(tenants), cycle, func(one context.Context, i int) (int, int, error) {
				rep, err := protoDiscoverOneStep(one, f.pool, tenants[i], protoFanOutBudget{MaxSubscriptions: 64, MaxDeliveries: 64, TxTimeout: 5 * time.Second})
				reports[i] = rep
				return rep.ScannedSubs, rep.InsertedDeliveries, err
			})
			if err != nil {
				return 0, 0, err
			}
			scanned, inserted = sc, ins
			for _, rep := range reports {
				counters.PrototypeTicks++
				counters.PrototypeCandidateAttempts += int64(rep.CandidateAttempts)
				counters.PrototypeConsumedPrefix += int64(rep.ConsumedPrefixSubs)
				if rep.EventCompleted {
					counters.PrototypeCompleted++
				}
			}
		}
		if *disc02Lane == "kernel" || !f.research {
			reports := make([]ReactorSeedScanReport, len(reactors))
			sc, ins, err := disc02Tasks(c, cell.Workers, len(reactors), cycle, func(one context.Context, i int) (int, int, error) {
				r := reactors[i]
				if *disc02Lane == "kernel" {
					rep, err := r.TickOnce(one, f.pool)
					reports[i] = rep.Seed
					return rep.Seed.Scanned, rep.Seed.Inserted, err
				}
				tx, err := f.pool.Begin(one)
				if err != nil {
					return 0, 0, err
				}
				defer rollbackOwnedTx(one, tx)
				rep, err := seedReactorDeliveriesWithinTx(one, tx, r)
				if err == nil {
					err = tx.Commit(one)
				}
				reports[i] = rep
				return rep.Scanned, rep.Inserted, err
			})
			if err != nil {
				return 0, 0, err
			}
			scanned += sc
			inserted += ins
			for _, rep := range reports {
				counters.ReactorTicks++
				if rep.Wrapped {
					counters.BaselineWraps++
				}
				if rep.Deferred {
					counters.BaselineDeferred++
				}
			}
		}
		return scanned, inserted, nil
	}

	// C0 uses a complete fixed-H baseline pass, not a single idle tick.
	comparable := cell.ID == "C0" && *disc02Lane == "discovery"
	var idleNS int64
	if comparable {
		proof, err := disc02C0Idle(work, f, reader, reactors[0], cell.History)
		if err != nil || disc02Write(dir, "idle-proof.json", proof) != nil {
			t.Fatal("C0 idle proof", err)
		}
	} else {
		idle := time.Now()
		_, _, err = step(work)
		if err != nil {
			t.Fatal("idle tick")
		}
		idleNS = time.Since(idle).Nanoseconds()
	}
	var historyHigh int64
	if err := reader.QueryRow(work, "SELECT COALESCE(max(event_id),0) FROM es_stored_events").Scan(&historyHigh); err != nil {
		t.Fatal("history high water")
	}
	before, err := disc02Snapshot(work, reader, f.raw)
	if err != nil || disc02Write(dir, "stats-before.json", before) != nil {
		t.Fatal("before stats")
	}
	appendStart := time.Now()
	var samples []disc02Commit
	var late disc02LateProof
	var backfill map[string]any
	var churnObs *disc02Observations
	var churnReport map[string]any
	if disc02ChurnRate(cell) != 0 {
		if os.Getenv("ES_DISC02_CHURN_ACCEPTED") != "1" {
			t.Fatal("NOT_RUN: explicit C0-C9 acceptance required")
		}
		cancel()
		samples, churnObs, churnReport, err = disc02Churn(cell, names, orgs, f, reader, s, &versions, start, step)
		if disc02Write(dir, "churn.json", churnReport) != nil || disc02Write(dir, "churn-append.json", samples) != nil {
			t.Fatal("churn evidence artifact")
		}
	} else if cell.ID == "C9" {
		samples, late, err = disc02C9(work, f, reader, s, cell, &versions, start, step, func(c context.Context) error {
			registered := time.Now()
			name := disc02Names(2)[1]
			r := Reactor{Name: name, OrganizationID: disc02Org, EventTypes: []string{"Eligible"}, Store: s, Handle: func(context.Context, EventEnvelope) error { return nil }, DisableHistoricalSeeding: f.research}
			var cutoff int64
			if err := reader.QueryRow(c, "SELECT max(event_id) FROM es_stored_events").Scan(&cutoff); err != nil {
				return err
			}
			if f.research {
				sub, err := protoRegisterSubscription(c, f.pool, disc02Org, name, []string{"Eligible"})
				if err != nil || sub.BackfillEnd != cutoff {
					return errors.New("registration horizon mismatch")
				}
			}
			registrationNS := time.Since(registered).Nanoseconds()
			var err error
			backfill, err = disc02Backfill(c, f, reader, r, cutoff, int64(cell.History+64))
			if err != nil {
				return err
			}
			backfill["registration_ns"] = registrationNS
			names = append(names, name)
			orgs = append(orgs, disc02Org)
			reactors = append(reactors, r)
			return nil
		})
		if err == nil && disc02Write(dir, "registration-backfill.json", backfill) != nil {
			err = errors.New("registration/backfill artifact")
		}
	} else {
		samples, err = appendPhase(work, false)
	}
	if err != nil {
		t.Fatal("live append incomplete")
	}
	appendNS := time.Since(appendStart).Nanoseconds()
	if disc02Write(dir, "append.json", samples) != nil {
		t.Fatal("append samples")
	}
	cancel()
	drain, cancelDrain := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancelDrain()
	var src, box int64
	if err := reader.QueryRow(drain, "SELECT (SELECT count(*) FROM es_stored_events),(SELECT count(*) FROM es_outbox)").Scan(&src, &box); err != nil || src != int64(cell.History+cell.Live) || box != src {
		t.Fatal("source/outbox cardinality")
	}
	drainStart := time.Now()
	var scanned, inserted, cycles int64
	var observerNS int64
	observationCell := cell
	observationCell.Subs = len(names) / cell.Tenants
	observations := churnObs
	if observations == nil {
		observations = newDisc02Observations(observationCell, names, samples)
	}
	var comparableDrain disc02C0DrainResult
	if comparable {
		comparableDrain, err = disc02C0Drain(drain, f, reader, reactors[0], cell, observations, historyHigh, start)
		if disc02Write(dir, "c0-phases.json", comparableDrain) != nil || err != nil {
			t.Fatal("C0 measured drain failed", err)
		}
		scanned, inserted, cycles = comparableDrain.Scanned, comparableDrain.Inserted, comparableDrain.Cycles
		observerNS, v, counters = comparableDrain.ObserverNS, comparableDrain.Coverage, comparableDrain.Counters
	} else {
		for {
			if drain.Err() != nil || disc02DiskCaps() != nil {
				t.Fatal("NOT_RUN: drain deadline or resource threshold, no completed result")
			}
			sc, ins, err := step(drain)
			if err != nil {
				t.Fatal("discovery/claim step failed")
			}
			scanned += int64(sc)
			inserted += int64(ins)
			cycles++
			observe := time.Now()
			v, err = disc02Check(drain, reader, names, orgs)
			if err == nil {
				err = observations.poll(drain, reader, historyHigh, start)
			}
			observerNS += time.Since(observe).Nanoseconds()
			if err != nil || v.Extra != 0 || v.Expected > 1100000 || v.Actual > 1100000 {
				t.Fatal("eligibility or pair cap")
			}
			if v.Missing != 0 {
				continue
			}
			if *disc02Lane == "kernel" {
				var pending int64
				if err := reader.QueryRow(drain, "SELECT count(*) FROM es_reactor_deliveries WHERE status<>'delivered'").Scan(&pending); err != nil {
					t.Fatal("delivery status")
				}
				if pending != 0 {
					continue
				}
			}
			if f.research {
				var queued int
				if err := reader.QueryRow(drain, "SELECT count(*) FROM es_proto_discovery_queue").Scan(&queued); err != nil {
					t.Fatal("queue status")
				}
				if queued != 0 {
					continue
				}
				for _, org := range tenants {
					assertPrototypeCompletenessInvariant(t, f.pool, org)
				}
			}
			break
		}
	}
	if cell.ID == "C9" {
		late.LowerNS = append([]int64(nil), observations.lower[64*observationCell.Subs:65*observationCell.Subs]...)
		late.UpperNS = append([]int64(nil), observations.first[64*observationCell.Subs:65*observationCell.Subs]...)
		if disc02Write(dir, "late-commit.json", late) != nil {
			t.Fatal("late commit artifact")
		}
	}
	if disc02Write(dir, "native-counters.json", counters) != nil {
		t.Fatal("native counters artifact")
	}
	// Compare canonical source/outbox, receipts and delivery identities across
	// A/B. Hashing is separate observer/verification cost, not drain time.
	drainNS := time.Since(drainStart).Nanoseconds()
	if comparable {
		drainNS = comparableDrain.DrainNS
	}
	after, err := disc02Snapshot(drain, reader, f.raw)
	if err != nil || disc02Write(dir, "stats-after.json", after) != nil {
		t.Fatal("after stats")
	}
	latency, err := observations.summary(observationCell)
	if err != nil || disc02Write(dir, "discovery-latency.json", latency) != nil {
		t.Fatal("live pair observation coverage")
	}
	verifyStart := time.Now()
	sourceHash, err := disc02Digest(drain, reader, "SELECT jsonb_build_array(e.org_id,e.aggregate_type,e.aggregate_id,e.stream_version,e.event_type,e.event_schema_version,e.payload,e.commit_id,e.command_id,e.actor_id,o.event_id IS NOT NULL)::text FROM es_stored_events e LEFT JOIN es_outbox o USING(event_id) ORDER BY e.org_id,e.aggregate_type,e.aggregate_id,e.stream_version")
	if err != nil {
		t.Fatal("canonical source digest")
	}
	receiptHash, err := disc02Digest(drain, reader, "SELECT jsonb_build_array(org_id,aggregate_type,aggregate_id,command_id,actor_id,digest,original_expected_version,outcome)::text FROM es_receipts ORDER BY org_id,aggregate_type,aggregate_id,command_id")
	if err != nil {
		t.Fatal("canonical receipt digest")
	}
	pairHash, err := disc02Digest(drain, reader, "SELECT jsonb_build_array(d.reactor,e.org_id,e.aggregate_type,e.aggregate_id,e.stream_version,d.status,d.attempts)::text FROM es_reactor_deliveries d JOIN es_stored_events e USING(event_id) ORDER BY d.reactor,e.org_id,e.aggregate_type,e.aggregate_id,e.stream_version")
	if err != nil {
		t.Fatal("canonical pair digest")
	}
	verifyNS := time.Since(verifyStart).Nanoseconds()
	result := map[string]any{"cell": cell.ID, "tenants": cell.Tenants, "writers": cell.Writers, "workers": cell.Workers, "variant": *disc02Variant, "lane": *disc02Lane, "idle_cycle_ns": idleNS, "append_ns": appendNS, "drain_ns": drainNS, "observer_ns": observerNS, "cycles": cycles, "scanned_native_units": scanned, "inserted": inserted, "coverage": v, "source_digest": sourceHash, "receipt_digest": receiptHash, "pair_digest": pairHash, "verify_ns": verifyNS, "elapsed_ns": time.Since(start).Nanoseconds(), "append_phase_includes_registration_backfill": cell.ID == "C9", "append_phase_includes_churn": disc02ChurnRate(cell) != 0, "unavailable_metrics": []string{"baseline candidate attempts/conflicts", "prototype exact conflicts", "EXPLAIN", "PG process RSS", "continuous lock sampling", "full idle pass"}}
	if comparable {
		delete(result, "idle_cycle_ns")
		result["measurement_revision"] = "c0-comparable-v1"
		result["append_commits"] = len(samples)
		result["terminal_observation_ns"] = comparableDrain.TerminalPollNS
		result["terminal_oracle_ns"] = comparableDrain.OracleNS
		result["unavailable_metrics"] = []string{"baseline candidate attempts/conflicts", "prototype exact conflicts", "EXPLAIN", "PG process RSS", "continuous lock sampling", "physical wire round trips"}
	}
	if disc02Write(dir, "run.json", result) != nil {
		t.Fatal("result artifact")
	}
	t.Log("ES_DISC_02_TRIAL_COMPLETE")
}
