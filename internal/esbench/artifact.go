package esbench

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const MaxInput = 8 << 20
const module = "github.com/stovecad/go-event-sourcing"
const profile = "obs-grouped-100ms-count3-v1"
const maxExact = uint64(1<<53 - 1)

var scenarios = []string{"Micro", "Append", "Replay", "ReactorNoDue"}
var modes = []string{"Baseline", "Disabled", "Enabled"}
var envKeys = []string{"go_version", "goos", "goarch", "cpu_model", "gomaxprocs", "race", "pg_version", "fixture_revision", "fixture_kind", "runner_class", "resource_limit", "pg_image", "pg_settings", "migration_revision"}
var safeToken = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:+() -]{0,127}$")
var sha40 = regexp.MustCompile("^[a-f0-9]{40}$")
var sha64 = regexp.MustCompile("^[a-f0-9]{64}$")
var sourceRE = regexp.MustCompile("^https://github[.]com/stovecad/go-event-sourcing/actions/runs/[0-9]+/job/[0-9]+$")
var sumRE = regexp.MustCompile("^h1:[A-Za-z0-9+/]{43}=$")
var decimal = regexp.MustCompile("^[0-9]+([.][0-9]+)?$")
var rowRE = regexp.MustCompile("^BenchmarkObservability(Micro|Append|Replay|ReactorNoDue)/(Baseline|Disabled|Enabled)-2[ \t]+([0-9]+)[ \t]+([0-9]+(?:[.][0-9]+)?)[ \t]+ns/op[ \t]+([0-9]+)[ \t]+B/op[ \t]+([0-9]+)[ \t]+allocs/op$")
var invalid = errors.New("INVALID")
var missing = errors.New("MISSING")

type Environment map[string]*string

type Manifest struct {
	Schema            string      `json:"schema"`
	Version           int         `json:"schema_version"`
	RunID             string      `json:"run_id"`
	EvidenceKind      string      `json:"evidence_kind"`
	SourceURL         *string     `json:"source_url"`
	SourceCommit      *string     `json:"source_commit"`
	SourceTree        *string     `json:"source_tree"`
	ModuleVersion     *string     `json:"module_version"`
	ModuleSum         *string     `json:"module_sum"`
	CheckoutRecorded  *bool       `json:"checkout_recorded"`
	IsolationRecorded *bool       `json:"isolation_recorded"`
	ExitCode          *int        `json:"exit_code"`
	RecordedStatus    string      `json:"recorded_status"`
	SourceFirstLine   *int        `json:"source_first_line"`
	Environment       Environment `json:"environment"`
}
type Sample struct {
	Mode       string      `json:"mode"`
	Occurrence int         `json:"occurrence"`
	InputLine  int         `json:"input_line"`
	SourceLine *int        `json:"source_line"`
	Timestamp  *string     `json:"timestamp"`
	Session    *int        `json:"session"`
	Block      *int        `json:"block"`
	Slot       *int        `json:"slot"`
	Iterations uint64      `json:"iterations"`
	NS         json.Number `json:"ns_per_op"`
	Bytes      uint64      `json:"bytes_per_op"`
	Allocs     uint64      `json:"allocs_per_op"`
}
type Stats struct {
	Count  int     `json:"count"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	Median float64 `json:"median"`
}
type Summary struct {
	Mode   string `json:"mode"`
	NS     *Stats `json:"ns_per_op"`
	Bytes  *Stats `json:"bytes_per_op"`
	Allocs *Stats `json:"allocs_per_op"`
}
type Group struct {
	Scenario string    `json:"scenario"`
	Revision string    `json:"scenario_revision"`
	Status   string    `json:"status"`
	Samples  []Sample  `json:"samples"`
	Summary  []Summary `json:"summary"`
}
type Result struct {
	Schema        string      `json:"schema"`
	Version       int         `json:"schema_version"`
	Manifest      Manifest    `json:"manifest"`
	InputSHA256   string      `json:"input_sha256"`
	Observed      Environment `json:"observed_environment"`
	Environment   Environment `json:"environment"`
	Missing       []string    `json:"missing_metadata"`
	Profile       string      `json:"profile"`
	Scope         string      `json:"measurement_scope"`
	Kind          string      `json:"sample_kind"`
	Module        string      `json:"module_path"`
	Status        string      `json:"status"`
	Reason        string      `json:"reason_code"`
	BlockComplete bool        `json:"block_complete"`
	Groups        []Group     `json:"groups"`
}

func str(s string) *string   { return &s }
func intp(i int) *int        { return &i }
func digest(b []byte) string { x := sha256.Sum256(b); return hex.EncodeToString(x[:]) }
func env() Environment {
	e := Environment{}
	for _, k := range envKeys {
		e[k] = nil
	}
	return e
}
func has(a []string, s string) bool {
	for _, x := range a {
		if x == s {
			return true
		}
	}
	return false
}
func validEnv(e Environment) bool {
	if len(e) != len(envKeys) {
		return false
	}
	for _, k := range envKeys {
		v, ok := e[k]
		if !ok {
			return false
		}
		if v == nil {
			continue
		}
		if !safeToken.MatchString(*v) {
			return false
		}
		switch k {
		case "gomaxprocs":
			if *v != "2" {
				return false
			}
		case "race":
			if *v != "false" {
				return false
			}
		case "fixture_revision", "migration_revision", "pg_settings":
			if !sha40.MatchString(*v) && !sha64.MatchString(*v) {
				return false
			}
		case "goos":
			if !has([]string{"linux", "darwin", "windows", "freebsd"}, *v) {
				return false
			}
		case "goarch":
			if !has([]string{"amd64", "arm64", "386"}, *v) {
				return false
			}
		}
	}
	return true
}
func validOptional(s *string, re *regexp.Regexp) bool { return s == nil || re.MatchString(*s) }
func validateManifest(m Manifest) error {
	if m.Schema != "esbench.manifest" || m.Version != 1 || !safeToken.MatchString(m.RunID) || !has([]string{"full_job", "extracted"}, m.EvidenceKind) || !has([]string{"complete", "incomplete", "failed", "not_run"}, m.RecordedStatus) || !validEnv(m.Environment) {
		return invalid
	}
	if !validOptional(m.SourceURL, sourceRE) || !validOptional(m.SourceCommit, sha40) || !validOptional(m.SourceTree, sha40) || !validOptional(m.ModuleVersion, safeToken) || !validOptional(m.ModuleSum, sumRE) {
		return invalid
	}
	if m.SourceFirstLine != nil && (*m.SourceFirstLine < 1 || *m.SourceFirstLine > 1000000000 || m.EvidenceKind != "extracted" || m.SourceURL == nil) {
		return invalid
	}
	if m.ExitCode != nil && (*m.ExitCode < 0 || *m.ExitCode > 255) {
		return invalid
	}
	if m.RecordedStatus == "complete" && (m.ExitCode == nil || *m.ExitCode != 0) {
		return invalid
	}
	if m.RecordedStatus == "not_run" && m.ExitCode != nil {
		return invalid
	}
	return nil
}

// Read limits allocation before parsing; accept regular files only.
func Read(path string) ([]byte, error) {
	info, e := os.Stat(path)
	if errors.Is(e, os.ErrNotExist) {
		return nil, missing
	}
	if e != nil || !info.Mode().IsRegular() || info.Size() > MaxInput {
		return nil, invalid
	}
	f, e := os.Open(path)
	if e != nil {
		return nil, invalid
	}
	defer f.Close()
	info, e = f.Stat()
	if e != nil || !info.Mode().IsRegular() || info.Size() > MaxInput {
		return nil, invalid
	}
	b, e := io.ReadAll(io.LimitReader(f, MaxInput+1))
	if e != nil || len(b) > MaxInput || !utf8.Valid(b) {
		return nil, invalid
	}
	return b, nil
}

// Reject duplicate keys before typed decoding; bound nesting and container sizes.
func scan(d *json.Decoder, depth int) (any, error) {
	if depth > 32 {
		return nil, invalid
	}
	t, e := d.Token()
	if e != nil {
		return nil, invalid
	}
	switch t {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return nil, invalid
			}
			s, ok := k.(string)
			if !ok || len(s) > 128 || len(m) >= 128 {
				return nil, invalid
			}
			if _, ok = m[s]; ok {
				return nil, invalid
			}
			v, e := scan(d, depth+1)
			if e != nil {
				return nil, e
			}
			m[s] = v
		}
		if t, e = d.Token(); e != nil || t != json.Delim('}') {
			return nil, invalid
		}
		return m, nil
	case json.Delim('['):
		a := []any{}
		for d.More() {
			if len(a) >= 1000 {
				return nil, invalid
			}
			v, e := scan(d, depth+1)
			if e != nil {
				return nil, e
			}
			a = append(a, v)
		}
		if t, e = d.Token(); e != nil || t != json.Delim(']') {
			return nil, invalid
		}
		return a, nil
	}
	return t, nil
}
func shape(v any, t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		return v == nil || shape(v, t.Elem())
	}
	if v == nil {
		return false
	}
	if t == reflect.TypeOf(json.Number("")) {
		_, ok := v.(json.Number)
		return ok
	}
	switch t.Kind() {
	case reflect.Struct:
		m, ok := v.(map[string]any)
		if !ok || len(m) != t.NumField() {
			return false
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			x, ok := m[f.Tag.Get("json")]
			if !ok || !shape(x, f.Type) {
				return false
			}
		}
		return true
	case reflect.Map:
		m, ok := v.(map[string]any)
		if !ok {
			return false
		}
		for _, x := range m {
			if !shape(x, t.Elem()) {
				return false
			}
		}
		return true
	case reflect.Slice:
		a, ok := v.([]any)
		if !ok {
			return false
		}
		for _, x := range a {
			if !shape(x, t.Elem()) {
				return false
			}
		}
		return true
	case reflect.String:
		_, ok := v.(string)
		return ok
	case reflect.Bool:
		_, ok := v.(bool)
		return ok
	default:
		_, ok := v.(json.Number)
		return ok
	}
}
func decode(b []byte, out any) error {
	if len(b) > MaxInput || !utf8.Valid(b) {
		return invalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	v, e := scan(d, 0)
	if e != nil {
		return e
	}
	if _, e = d.Token(); e != io.EOF {
		return invalid
	}
	if !shape(v, reflect.TypeOf(out).Elem()) {
		return invalid
	}
	d = json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil {
		return invalid
	}
	return nil
}
func parseNS(n json.Number) (float64, error) {
	s := string(n)
	if len(s) > 64 || !decimal.MatchString(s) || (len(s) > 1 && s[0] == '0' && s[1] != '.') {
		return 0, invalid
	}
	v, e := strconv.ParseFloat(s, 64)
	if e != nil || math.IsInf(v, 0) || math.IsNaN(v) || v <= 0 || v > float64(maxExact) {
		return 0, invalid
	}
	return v, nil
}
func counter(s string, positive bool) (uint64, error) {
	v, e := strconv.ParseUint(s, 10, 64)
	if e != nil || v > maxExact || (positive && v == 0) {
		return 0, invalid
	}
	return v, nil
}
func cleanCPU(s string) string { return strings.Join(strings.Fields(s), " ") }
func mergeEnvironment(m Environment, observed Environment) (Environment, []string, error) {
	if !validEnv(m) || !validEnv(observed) {
		return nil, nil, invalid
	}
	out := env()
	absent := []string{}
	for _, k := range envKeys {
		a, b := m[k], observed[k]
		if b != nil && !has([]string{"go_version", "goos", "goarch", "cpu_model", "gomaxprocs", "pg_version"}, k) {
			return nil, nil, invalid
		}
		if k == "cpu_model" {
			if a != nil {
				a = str(cleanCPU(*a))
			}
			if b != nil {
				b = str(cleanCPU(*b))
			}
		}
		if a != nil && b != nil && *a != *b {
			return nil, nil, invalid
		}
		if b != nil {
			out[k] = b
		} else {
			out[k] = a
		}
		if out[k] == nil {
			absent = append(absent, k)
		}
	}
	return out, absent, nil
}
func revision(s string) string { return "obs-" + strings.ToLower(s) + "-v1" }
func newGroups() []Group {
	a := []Group{}
	for _, s := range scenarios {
		a = append(a, Group{Scenario: s, Revision: revision(s), Samples: []Sample{}, Summary: []Summary{}})
	}
	return a
}
func stats(a []float64) *Stats {
	if len(a) == 0 {
		return nil
	}
	sort.Float64s(a)
	n := len(a)
	m := a[n/2]
	if n%2 == 0 {
		m = a[n/2-1] + (a[n/2]-a[n/2-1])/2
	}
	return &Stats{n, a[0], a[n-1], m}
}
func summarize(g *Group) error {
	g.Summary = []Summary{}
	counts := map[string]int{}
	last := 0
	lastMode := -1
	for _, s := range g.Samples {
		counts[s.Mode]++
		mi := -1
		for j, x := range modes {
			if x == s.Mode {
				mi = j
			}
		}
		if mi < 0 || mi < lastMode || counts[s.Mode] > 3 || s.Occurrence != counts[s.Mode] || s.InputLine <= last || s.Iterations == 0 || s.Iterations > maxExact || s.Bytes > maxExact || s.Allocs > maxExact {
			return invalid
		}
		if s.Session != nil || s.Block != nil || s.Slot != nil {
			return invalid
		}
		if s.Timestamp != nil {
			if _, e := time.Parse(time.RFC3339Nano, *s.Timestamp); e != nil {
				return invalid
			}
		}
		if _, e := parseNS(s.NS); e != nil {
			return e
		}
		last = s.InputLine
		lastMode = mi
	}
	g.Status = "complete"
	if len(g.Samples) != 9 {
		g.Status = "incomplete"
	}
	for _, mode := range modes {
		a, b, c := []float64{}, []float64{}, []float64{}
		for _, s := range g.Samples {
			if s.Mode == mode {
				n, _ := parseNS(s.NS)
				a = append(a, n)
				b = append(b, float64(s.Bytes))
				c = append(c, float64(s.Allocs))
			}
		}
		g.Summary = append(g.Summary, Summary{mode, stats(a), stats(b), stats(c)})
	}
	return nil
}
func recompute(r *Result) error {
	if validateManifest(r.Manifest) != nil || !sha64.MatchString(r.InputSHA256) || r.Schema != "esbench.result" || r.Version != 1 || r.Profile != profile || r.Scope != "whole_benchmark" || r.Kind != "benchmark_aggregate" || r.Module != module || len(r.Groups) != 4 {
		return invalid
	}
	if r.Manifest.EvidenceKind != "full_job" && r.Observed["pg_version"] != nil {
		return invalid
	}
	e, miss, err := mergeEnvironment(r.Manifest.Environment, r.Observed)
	if err != nil {
		return err
	}
	r.Environment = e
	r.Missing = miss
	for _, x := range []struct {
		name   string
		absent bool
	}{{"source_url", r.Manifest.SourceURL == nil}, {"source_commit", r.Manifest.SourceCommit == nil}, {"source_tree", r.Manifest.SourceTree == nil}, {"module_version", r.Manifest.ModuleVersion == nil}, {"module_sum", r.Manifest.ModuleSum == nil}, {"checkout_recorded", r.Manifest.CheckoutRecorded == nil}, {"isolation_recorded", r.Manifest.IsolationRecorded == nil}, {"exit_code", r.Manifest.ExitCode == nil}, {"source_first_line", r.Manifest.SourceFirstLine == nil && r.Manifest.EvidenceKind == "extracted"}} {
		if x.absent {
			r.Missing = append(r.Missing, x.name)
		}
	}
	last := 0
	total := 0
	for i := range r.Groups {
		g := &r.Groups[i]
		if g.Scenario != scenarios[i] || g.Revision != revision(g.Scenario) || len(g.Samples) > 9 {
			return invalid
		}
		if err := summarize(g); err != nil {
			return err
		}
		for _, s := range g.Samples {
			if s.InputLine <= last || s.InputLine > MaxInput {
				return invalid
			}
			last = s.InputLine
			total++
			var want *int
			if r.Manifest.EvidenceKind == "full_job" {
				want = intp(s.InputLine)
			} else if r.Manifest.SourceFirstLine != nil {
				want = intp(*r.Manifest.SourceFirstLine + s.InputLine - 1)
			}
			if !reflect.DeepEqual(s.SourceLine, want) {
				return invalid
			}
		}
	}
	r.Status = "complete"
	r.Reason = "RECORDED_COMPLETE"
	m := r.Manifest
	switch {
	case m.RecordedStatus == "failed" || (m.ExitCode != nil && *m.ExitCode != 0):
		r.Status = "failed"
		r.Reason = "RECORDED_FAILURE"
	case m.RecordedStatus == "not_run":
		if total != 0 {
			return invalid
		}
		r.Status = "not_run"
		r.Reason = "NOT_RUN"
	case m.RecordedStatus != "complete" || total != 36 || !r.BlockComplete:
		r.Status = "incomplete"
		r.Reason = "INCOMPLETE_EVIDENCE"
	}
	return nil
}
func stripTimestamp(s string) string {
	if i := strings.IndexByte(s, ' '); i > 0 {
		if _, e := time.Parse(time.RFC3339Nano, s[:i]); e == nil {
			return strings.TrimSpace(s[i+1:])
		}
	}
	return strings.TrimSpace(s)
}
func setObserved(e Environment, k, v string) error {
	if k == "cpu_model" {
		v = cleanCPU(v)
	}
	if e[k] != nil && *e[k] != v {
		return invalid
	}
	e[k] = str(v)
	return nil
}

const benchEnd = "ES_OBS_01_BENCH_EVIDENCE PASS (4 operations x 3 modes x 3 repetitions)"
const standaloneEnd = "ES_OSS_STANDALONE_LOCKED_BUILD_PG_RACE_CONSUMER PASS"
const locksStart = "##[group]Run git diff --exit-code -- go.mod go.sum"
const cleanupEnd = "Cleaning up orphan processes"

var pgStartupRE = regexp.MustCompile(`^(?:waiting for server to start\.\.\.\.)?[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:.]+ UTC \[[0-9]+\] LOG:\s+starting PostgreSQL ([0-9]+(?:\.[0-9]+)+) \(`)

func actualFailure(s string) bool {
	return s == "FAIL" || strings.HasPrefix(s, "FAIL\t") || strings.HasPrefix(s, "FAIL ") ||
		strings.HasPrefix(s, "--- FAIL:") || strings.HasPrefix(s, "##[error]") ||
		s == "WARNING: DATA RACE" || s == "DATA RACE"
}

// fullJobEvidence recognizes the emitted boundaries of the existing GitHub job,
// not a generic CI format or an authentication mechanism.
type fullJobEvidence struct {
	phase         int
	checkoutNext  bool
	revParseGroup bool
	revParseReady bool
	checkout      *string
}

func (f *fullJobEvidence) observe(s string, benchEnded bool, r *Result) error {
	// An Actions command and its immediate output establish one checkout
	// observation. The preflight rev-parse is printed in a shell group; its
	// output follows the group's end, not the ANSI-colored command echo.
	if f.checkoutNext {
		f.checkoutNext = false
		if !sha40.MatchString(s) {
			return invalid
		}
		if err := f.recordCheckout(s, r.Manifest.SourceCommit); err != nil {
			return err
		}
	}
	if s == "[command]/usr/bin/git log -1 --format=%H" || s == "##[command]/usr/bin/git log -1 --format=%H" {
		f.checkoutNext = true
	}
	if s == "\x1b[36;1mgit rev-parse HEAD\x1b[0m" {
		f.revParseGroup = true
	}
	if s == "##[endgroup]" && f.revParseGroup {
		f.revParseGroup = false
		f.revParseReady = true
	} else if f.revParseReady {
		switch {
		case sha40.MatchString(s):
			f.revParseReady = false
			if err := f.recordCheckout(s, r.Manifest.SourceCommit); err != nil {
				return err
			}
		case strings.HasPrefix(s, "##[group]"):
			f.revParseReady = false
		}
	}
	if m := pgStartupRE.FindStringSubmatch(s); m != nil {
		if err := setObserved(r.Observed, "pg_version", m[1]); err != nil {
			return err
		}
	}
	switch s {
	case standaloneEnd:
		if !benchEnded || f.phase != 0 {
			return invalid
		}
		f.phase = 1
	case locksStart:
		if f.phase != 1 {
			return invalid
		}
		f.phase = 2
	case "##[endgroup]":
		if f.phase == 2 {
			f.phase = 3
		}
	case cleanupEnd:
		if f.phase != 3 {
			return invalid
		}
		f.phase = 4
	default:
		if f.phase == 4 && s != "" && !strings.HasPrefix(s, "##[warning]") {
			return invalid
		}
	}
	return nil
}

func (f *fullJobEvidence) recordCheckout(value string, declared *string) error {
	if (f.checkout != nil && *f.checkout != value) || (declared != nil && *declared != value) {
		return invalid
	}
	f.checkout = str(value)
	return nil
}

// Import parses one bounded recorded run. The manifest is an assertion, never authentication.
func Import(log, manifest []byte) (Result, error) {
	var m Manifest
	if decode(manifest, &m) != nil || validateManifest(m) != nil || len(log) > MaxInput || !utf8.Valid(log) {
		return Result{}, invalid
	}
	r := Result{Schema: "esbench.result", Version: 1, Manifest: m, InputSHA256: digest(log), Observed: env(), Profile: profile, Scope: "whole_benchmark", Kind: "benchmark_aggregate", Module: module, Groups: newGroups()}
	starts, ends := 0, 0
	active := m.EvidenceKind == "extracted"
	pkg := ""
	lastGroup := -1
	lastMode := -1
	var full fullJobEvidence
	for i, raw := range strings.Split(string(log), "\n") {
		s := stripTimestamp(raw)
		if actualFailure(s) {
			// A recorded error is invalid evidence regardless of a manifest's
			// claim of complete, incomplete, failed or not_run.
			return Result{}, invalid
		}
		if m.EvidenceKind == "full_job" {
			if err := full.observe(s, ends == 1, &r); err != nil {
				return Result{}, err
			}
		}
		if s == "ES_OBS_01_BENCH_ENV GOMAXPROCS=2" {
			starts++
			if starts > 1 || ends > 0 || lastGroup >= 0 {
				return Result{}, invalid
			}
			active = true
			if setObserved(r.Observed, "gomaxprocs", "2") != nil {
				return Result{}, invalid
			}
			continue
		}
		if s == benchEnd {
			ends++
			if ends > 1 || !active || starts != 1 {
				return Result{}, invalid
			}
			active = false
			continue
		}
		if strings.HasPrefix(s, "Benchmark") {
			if !active {
				return Result{}, invalid
			}
			a := rowRE.FindStringSubmatch(s)
			if a == nil {
				return Result{}, invalid
			}
			g, mi := -1, -1
			for j, x := range scenarios {
				if x == a[1] {
					g = j
				}
			}
			for j, x := range modes {
				if x == a[2] {
					mi = j
				}
			}
			if g < 0 || mi < 0 || g < lastGroup || (g == lastGroup && mi < lastMode) {
				return Result{}, invalid
			}
			lastGroup, lastMode = g, mi
			want := module + "/estest/pgtest"
			if g == 0 {
				want = module + "/observe"
			}
			if pkg != "" && pkg != want {
				return Result{}, invalid
			}
			if m.EvidenceKind == "full_job" && pkg == "" {
				return Result{}, invalid
			}
			n, e := counter(a[3], true)
			if e != nil {
				return Result{}, e
			}
			if _, e = parseNS(json.Number(a[4])); e != nil {
				return Result{}, e
			}
			b, e := counter(a[5], false)
			if e != nil {
				return Result{}, e
			}
			c, e := counter(a[6], false)
			if e != nil {
				return Result{}, e
			}
			occ := 1
			for _, p := range r.Groups[g].Samples {
				if p.Mode == a[2] {
					occ++
				}
			}
			if occ > 3 {
				return Result{}, invalid
			}
			var source *int
			if m.EvidenceKind == "full_job" {
				source = intp(i + 1)
			} else if m.SourceFirstLine != nil {
				source = intp(*m.SourceFirstLine + i)
			}
			var stamp *string
			if cut := strings.IndexByte(raw, ' '); cut > 0 {
				if _, e := time.Parse(time.RFC3339Nano, raw[:cut]); e == nil {
					stamp = str(raw[:cut])
				}
			}
			r.Groups[g].Samples = append(r.Groups[g].Samples, Sample{Mode: a[2], Occurrence: occ, InputLine: i + 1, SourceLine: source, Timestamp: stamp, Iterations: n, NS: json.Number(a[4]), Bytes: b, Allocs: c})
			continue
		}
		if !active {
			continue
		}
		if strings.HasPrefix(s, "pkg: ") {
			pkg = strings.TrimPrefix(s, "pkg: ")
			if pkg != module+"/observe" && pkg != module+"/estest/pgtest" {
				return Result{}, invalid
			}
		}
		for _, kv := range [][2]string{{"goos: ", "goos"}, {"goarch: ", "goarch"}, {"cpu: ", "cpu_model"}} {
			if strings.HasPrefix(s, kv[0]) {
				if setObserved(r.Observed, kv[1], strings.TrimSpace(strings.TrimPrefix(s, kv[0]))) != nil {
					return Result{}, invalid
				}
			}
		}
		if strings.HasPrefix(s, "go version ") {
			f := strings.Fields(s)
			if len(f) != 4 {
				return Result{}, invalid
			}
			p := strings.Split(f[3], "/")
			if len(p) != 2 {
				return Result{}, invalid
			}
			for _, kv := range [][2]string{{"go_version", f[2]}, {"goos", p[0]}, {"goarch", p[1]}} {
				if setObserved(r.Observed, kv[0], kv[1]) != nil {
					return Result{}, invalid
				}
			}
		}
	}
	r.BlockComplete = (starts == 1 && ends == 1) || (m.EvidenceKind == "extracted" && starts == 0 && ends == 0)
	if m.EvidenceKind == "full_job" {
		r.BlockComplete = r.BlockComplete && full.phase == 4 && !full.checkoutNext && strings.HasSuffix(string(log), "\n")
	}
	if err := recompute(&r); err != nil {
		return Result{}, err
	}
	return r, nil
}
func DecodeResult(b []byte) (Result, error) {
	var r Result
	if decode(b, &r) != nil {
		return r, invalid
	}
	before, _ := json.Marshal(r)
	if recompute(&r) != nil {
		return r, invalid
	}
	after, _ := json.Marshal(r)
	if !bytes.Equal(before, after) {
		return r, invalid
	}
	return r, nil
}

// Write creates a private temp file in the destination directory, then links it
// atomically to the requested name. Link fails if any destination entry exists.
func Write(path string, v any) error {
	if path == "" {
		return invalid
	}
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil || len(b) >= MaxInput {
		return invalid
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".esbench-")
	if e != nil {
		return invalid
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, e = f.Write(append(b, '\n')); e != nil {
		f.Close()
		return invalid
	}
	if e = f.Sync(); e != nil {
		f.Close()
		return invalid
	}
	if e = f.Close(); e != nil {
		return invalid
	}
	if e = os.Link(tmp, path); e != nil {
		return invalid
	}
	return nil
}
