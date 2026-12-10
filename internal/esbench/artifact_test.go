package esbench

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func encode(t *testing.T, v any) []byte {
	t.Helper()
	b, e := json.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func synthetic(t *testing.T) ([]byte, Manifest) {
	t.Helper()
	m := Manifest{Schema: "esbench.manifest", Version: 1, RunID: "test", EvidenceKind: "extracted", ExitCode: intp(0), RecordedStatus: "complete", Environment: env()}
	for k, v := range map[string]string{"go_version": "go1.27.4", "goos": "linux", "goarch": "amd64", "cpu_model": "Intel Test", "gomaxprocs": "2", "race": "false", "pg_version": "16.16", "fixture_revision": strings.Repeat("a", 40), "fixture_kind": "pgtest-v1"} {
		m.Environment[k] = str(v)
	}
	var b strings.Builder
	for _, s := range scenarios {
		for _, mode := range modes {
			for i := 0; i < 3; i++ {
				fmt.Fprintf(&b, "BenchmarkObservability%s/%s-2\t100 1.2500 ns/op 0 B/op 0 allocs/op\n", s, mode)
			}
		}
	}
	return []byte(b.String()), m
}
func imported(t *testing.T, l []byte, m Manifest) Result {
	t.Helper()
	r, e := Import(l, encode(t, m))
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func TestActualCorpus(t *testing.T) {
	runs := []string{"48335153371", "48339465712", "48398754390", "48402865792"}
	expected := [][]float64{{0.8942, 6.863, 97.55, 764073, 756769, 763582, 227172, 220348, 308867, 338040, 341966, 344954}, {0.8912, 6.819, 97.41, 776238, 754591, 747418, 313831, 289640, 305044, 334737, 331033, 328707}, {0.9031, 6.876, 97.73, 730457, 739980, 739975, 236399, 214705, 256288, 329793, 328713, 325037}, {1.253, 12.68, 133.6, 1461922, 1526786, 1476151, 603977, 609831, 606538, 706033, 698745, 690838}}
	results := []Result{}
	total := 0
	for i, id := range runs {
		t.Run(id, func(t *testing.T) {
			l, e := os.ReadFile("testdata/" + id + ".log")
			if e != nil {
				t.Fatal(e)
			}
			m, e := os.ReadFile("testdata/" + id + ".json")
			if e != nil {
				t.Fatal(e)
			}
			r, e := Import(l, m)
			if e != nil || r.Status != "complete" {
				t.Fatalf("import %s: %v %s", id, e, r.Status)
			}
			if r.InputSHA256 != digest(l) {
				t.Fatal("hash")
			}
			lines := strings.Split(string(l), "\n")
			n := 0
			for _, g := range r.Groups {
				for _, s := range g.Samples {
					raw := rowRE.FindStringSubmatch(stripTimestamp(lines[s.InputLine-1]))
					if raw == nil || raw[1] != g.Scenario || raw[2] != s.Mode || raw[3] != fmt.Sprint(s.Iterations) || raw[4] != string(s.NS) || raw[5] != fmt.Sprint(s.Bytes) || raw[6] != fmt.Sprint(s.Allocs) || s.Timestamp == nil || s.SourceLine == nil || *s.SourceLine != *r.Manifest.SourceFirstLine+s.InputLine-1 {
						t.Fatal("raw evidence mismatch")
					}
					total++
				}
				for _, sum := range g.Summary {
					if sum.NS.Count != 3 || sum.NS.Median != expected[i][n] {
						t.Fatal("golden median", id, n, sum.NS)
					}
					n++
				}
			}
			if _, e := DecodeResult(encode(t, r)); e != nil {
				t.Fatal(e)
			}
			results = append(results, r)
		})
	}
	if total != 144 || len(results) != 4 {
		t.Fatal("corpus incomplete", total)
	}
	if c := comparisons(&results[0], &results[1], nil, nil, nil, nil); c.Status != "INCONCLUSIVE" {
		t.Fatal(c.Status)
	}
	if c := comparisons(&results[2], &results[3], nil, nil, nil, nil); c.Status != "INCOMPARABLE" {
		t.Fatal(c.Status)
	} else {
		for _, g := range c.Groups {
			for _, m := range g.Metrics {
				if m.Absolute != nil || m.Relative != nil {
					t.Fatal("cross-host delta")
				}
			}
		}
	}
}
func TestImportNegative(t *testing.T) {
	l, m := synthetic(t)
	lines := strings.Split(string(l), "\n")
	r := imported(t, l, m)
	if r.Status != "complete" || len(r.Groups[0].Samples) != 9 || string(r.Groups[0].Samples[1].NS) != "1.2500" {
		t.Fatal("identical repeats or raw precision lost")
	}
	for _, v := range []string{strings.Replace(string(l), "100 1.2500", "0 1.2500", 1), strings.Replace(string(l), "ns/op", "ms/op", 1), strings.Replace(string(l), "100 1.2500", "100 NaN", 1), strings.Replace(string(l), "100 1.2500", "100 0", 1), strings.Replace(string(l), "100 1.2500", "9007199254740993 1.2500", 1), strings.Replace(string(l), "0 B/op", "18446744073709551616 B/op", 1), strings.Replace(string(l), "Baseline-2", "Baseline-8", 1), lines[0] + "\n" + string(l), string(l) + "FAIL\n", strings.Replace(string(l), "Micro", "Unknown", 1)} {
		if _, e := Import([]byte(v), encode(t, m)); e == nil {
			t.Fatal("invalid accepted", v[:min(len(v), 100)])
		}
	}
	if r = imported(t, []byte(strings.Join(lines[1:], "\n")), m); r.Status != "incomplete" {
		t.Fatal(r.Status)
	}
	if r = imported(t, []byte(strings.ReplaceAll(string(l), "\n", "\r\n")), m); r.Status != "complete" {
		t.Fatal("CRLF")
	}
	m.RecordedStatus = "failed"
	m.ExitCode = intp(1)
	if r = imported(t, l, m); r.Status != "failed" {
		t.Fatal(r.Status)
	}
}
func TestFullLogBoundary(t *testing.T) {
	l, m := synthetic(t)
	m.EvidenceKind = "full_job"
	stamp := "2026-12-09T20:00:00.123Z "
	sha := strings.Repeat("a", 40)
	m.SourceCommit = str(sha)
	var b strings.Builder
	b.WriteString(stamp + "[command]/usr/bin/git log -1 --format=%H\n" + stamp + sha + "\n")
	b.WriteString(stamp + "\x1b[36;1mgit rev-parse HEAD\x1b[0m\n" + stamp + "##[endgroup]\n" + stamp + "go version go1.27.4 linux/amd64\n" + stamp + sha + "\n")
	b.WriteString(stamp + "echo ES_OBS_01_BENCH_ENV GOMAXPROCS=2\n")
	b.WriteString(stamp + "ES_OBS_01_BENCH_ENV GOMAXPROCS=2\n" + stamp + "go version go1.27.4 linux/amd64\n" + stamp + "cpu: Intel Test\n" + stamp + "pkg: " + module + "/observe\n")
	for i, line := range strings.Split(strings.TrimSpace(string(l)), "\n") {
		if i == 9 {
			b.WriteString(stamp + "pkg: " + module + "/estest/pgtest\n")
		}
		b.WriteString(stamp + line + "\n")
	}
	body := b.String()
	end := stamp + benchEnd + "\n"
	success := stamp + standaloneEnd + "\n"
	locks := stamp + locksStart + "\n" + stamp + "\x1b[36;1mgit diff --exit-code -- go.mod go.sum\x1b[0m\n" + stamp + "##[endgroup]\n"
	pg := stamp + " 2026-12-09 20:00:00.000 UTC [1] LOG:  starting PostgreSQL 16.16 (Debian) on x86_64\n"
	cleanup := stamp + cleanupEnd + "\n"
	tail := success + locks + pg + cleanup
	whole := body + end + tail
	if r := imported(t, []byte(whole), m); r.Status != "complete" || r.Groups[0].Samples[0].Timestamp == nil || r.Observed["pg_version"] == nil || *r.Observed["pg_version"] != "16.16" {
		t.Fatal(r.Status)
	}
	for _, prefix := range []string{body, body + end, body + end + success, body + end + success + locks + pg, strings.TrimSuffix(whole, "\n")} {
		if r := imported(t, []byte(prefix), m); r.Status != "incomplete" {
			t.Fatal("truncated full log", r.Status)
		}
	}
	for _, malformed := range []string{body + end + body + end, body + end + locks + success + cleanup, body + end + success + success + locks + cleanup, body + end + success + locks + locks + cleanup, whole + cleanup, body + end + "echo " + standaloneEnd + "\n" + locks + cleanup} {
		if _, e := Import([]byte(malformed), encode(t, m)); e == nil {
			t.Fatal("duplicate/misordered/echoed terminal evidence accepted")
		}
	}
	for _, claim := range []string{"complete", "incomplete", "not_run", "failed"} {
		m.RecordedStatus = claim
		m.ExitCode = nil
		if claim == "complete" {
			m.ExitCode = intp(0)
		}
		for _, failure := range []string{"##[error]Process completed with exit code 1.", "--- FAIL: TestX", "FAIL", "WARNING: DATA RACE"} {
			if _, e := Import([]byte(body+end+stamp+failure+"\n"), encode(t, m)); e == nil {
				t.Fatal("observed failure downgraded", claim, failure)
			}
		}
	}
	m.RecordedStatus, m.ExitCode = "complete", intp(0)
	for _, kv := range [][2]string{{"cpu_model", "AMD Test"}, {"pg_version", "15.0"}, {"race", "true"}} {
		old := m.Environment[kv[0]]
		m.Environment[kv[0]] = str(kv[1])
		if _, e := Import([]byte(whole), encode(t, m)); e == nil {
			t.Fatal("contradictory metadata", kv[0])
		}
		m.Environment[kv[0]] = old
	}
	m.SourceCommit = str(strings.Repeat("b", 40))
	if _, e := Import([]byte(whole), encode(t, m)); e == nil {
		t.Fatal("contradictory checkout")
	}
	m.SourceCommit = nil
	m.Environment["pg_version"] = nil
	m.Environment["race"] = nil
	r := imported(t, []byte(whole), m)
	if r.Status != "complete" || r.Manifest.SourceCommit != nil || r.Manifest.Environment["pg_version"] != nil || r.Environment["pg_version"] == nil || r.Environment["race"] != nil {
		t.Fatal("declared/observed or unknown metadata conflated")
	}
	for _, conflict := range []string{strings.Replace(whole, stamp+sha+"\n"+stamp+"echo ", stamp+strings.Repeat("b", 40)+"\n"+stamp+"echo ", 1), body + end + success + locks + pg + strings.Replace(pg, "16.16", "15.0", 1) + cleanup} {
		if _, e := Import([]byte(conflict), encode(t, m)); e == nil {
			t.Fatal("conflicting observations")
		}
	}
	m.EvidenceKind = "extracted"
	if r := imported(t, l, m); r.Status != "complete" {
		t.Fatal("extracted semantics changed")
	}
}
func TestStrictJSON(t *testing.T) {
	l, m := synthetic(t)
	mb := encode(t, m)
	for _, bad := range [][]byte{bytes.Replace(mb, []byte(`"schema_version":1`), []byte(`"schema_version":2`), 1), bytes.Replace(mb, []byte(`"schema_version":1`), []byte(`"schema_version":1,"schema_version":1`), 1), append(append([]byte{}, mb...), []byte("{}")...), bytes.Replace(mb, []byte(`"schema_version":1`), []byte(`"schema_version":1,"unknown":0`), 1), bytes.Replace(mb, []byte(`"exit_code":0,`), nil, 1), make([]byte, MaxInput+1)} {
		if _, e := Import(l, bad); e == nil {
			t.Fatal("invalid manifest accepted")
		}
	}
	r := imported(t, l, m)
	r.Groups[0].Summary[0].NS.Median = 99
	if _, e := DecodeResult(encode(t, r)); e == nil {
		t.Fatal("tampered summary")
	}
	r = imported(t, l, m)
	r.Status = "failed"
	if _, e := DecodeResult(encode(t, r)); e == nil {
		t.Fatal("tampered status")
	}
	r = imported(t, l, m)
	r.Groups[0].Samples[1].Occurrence = 1
	if _, e := DecodeResult(encode(t, r)); e == nil {
		t.Fatal("duplicate slot")
	}
	r = imported(t, l, m)
	r.Groups[0].Samples[0].Session = intp(1)
	if _, e := DecodeResult(encode(t, r)); e == nil {
		t.Fatal("invented pairing")
	}
}
func TestCompareAndOutput(t *testing.T) {
	l, m := synthetic(t)
	a := imported(t, l, m)
	b := imported(t, l, m)
	c := comparisons(&a, &b, nil, nil, nil, nil)
	if c.Status != "INCONCLUSIVE" || c.Groups[0].Metrics[1].Relative != nil || c.Groups[0].Metrics[1].Absolute == nil || *c.Groups[0].Metrics[1].Absolute != 0 {
		t.Fatal("zero baseline")
	}
	if !bytes.Equal(encode(t, c), encode(t, comparisons(&a, &b, nil, nil, nil, nil))) {
		t.Fatal("nondeterministic")
	}
	m.Environment["race"] = nil
	b = imported(t, l, m)
	if c = comparisons(&a, &b, nil, nil, nil, nil); c.Status != "INCOMPARABLE" {
		t.Fatal(c.Status)
	}
	m.Environment["cpu_model"] = str("AMD Test")
	m.Environment["race"] = str("false")
	b = imported(t, l, m)
	if c = comparisons(&a, &b, nil, nil, nil, nil); c.Status != "INCOMPARABLE" {
		t.Fatal(c.Status)
	}
	if c = comparisons(nil, nil, missing, invalid, nil, nil); c.Status != "FAIL" {
		t.Fatal(c.Status)
	}
	if c = comparisons(nil, &b, missing, nil, nil, nil); c.Status != "MISSING" {
		t.Fatal(c.Status)
	}
	d := t.TempDir()
	p := filepath.Join(d, "result.json")
	if Write(p, a) != nil || Write(p, b) == nil {
		t.Fatal("overwrite")
	}
	target := filepath.Join(d, "absent")
	link := filepath.Join(d, "link")
	if e := os.Symlink(target, link); e == nil {
		if Write(link, a) == nil {
			t.Fatal("symlink overwrite")
		}
		if _, e = os.Stat(target); !os.IsNotExist(e) {
			t.Fatal("symlink target")
		}
	}
	out := filepath.Join(d, "compare.json")
	var stdout, stderr bytes.Buffer
	if code := Run([]string{"compare", "--baseline", p, "--candidate", p, "--out", out}, &stdout, &stderr); code != 3 {
		t.Fatal(code, stderr.String())
	}
	if code := Run([]string{"compare", "--baseline", p, "--candidate", p, "--out", out, "--policy", "secret"}, &stdout, &stderr); code != 1 || strings.Contains(stderr.String(), "secret") {
		t.Fatal("unsupported policy or leaked arg")
	}
	if code := Run([]string{"run"}, &stdout, &stderr); code != 1 {
		t.Fatal(code)
	}
	if code := Run([]string{"list"}, &stdout, &stderr); code != 0 {
		t.Fatal(code)
	}
}
