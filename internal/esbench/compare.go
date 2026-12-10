package esbench

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
)

type Metric struct {
	Mode      string   `json:"mode"`
	Metric    string   `json:"metric"`
	Unit      string   `json:"unit"`
	Baseline  *Stats   `json:"baseline"`
	Candidate *Stats   `json:"candidate"`
	Absolute  *float64 `json:"absolute_delta"`
	Relative  *float64 `json:"relative_delta_pct"`
}
type ComparedGroup struct {
	Scenario string   `json:"scenario"`
	Revision string   `json:"scenario_revision"`
	Verdict  string   `json:"verdict"`
	Reasons  []string `json:"reasons"`
	Metrics  []Metric `json:"metrics"`
}
type Comparison struct {
	Schema               string          `json:"schema"`
	Version              int             `json:"schema_version"`
	BaselineHash         *string         `json:"baseline_sha256"`
	CandidateHash        *string         `json:"candidate_sha256"`
	Baseline             *Manifest       `json:"baseline_provenance"`
	Candidate            *Manifest       `json:"candidate_provenance"`
	BaselineEnvironment  *Environment    `json:"baseline_environment"`
	CandidateEnvironment *Environment    `json:"candidate_environment"`
	Status               string          `json:"status"`
	Groups               []ComparedGroup `json:"groups"`
	Limitations          []string        `json:"limitations"`
}

func rank(s string) int {
	switch s {
	case "FAIL":
		return 4
	case "MISSING":
		return 3
	case "INCOMPARABLE":
		return 2
	default:
		return 1
	}
}
func statusOf(r *Result, e error) string {
	if errors.Is(e, missing) {
		return "MISSING"
	}
	if e != nil || r.Status == "failed" {
		return "FAIL"
	}
	if r.Status != "complete" {
		return "MISSING"
	}
	return "INCONCLUSIVE"
}
func comparisons(a, b *Result, ae, be error, ah, bh *string) Comparison {
	out := Comparison{Schema: "esbench.comparison", Version: 1, BaselineHash: ah, CandidateHash: bh, Status: "INCONCLUSIVE", Groups: []ComparedGroup{}, Limitations: []string{"DESCRIPTIVE_ONLY", "NOT_PAIRED", "RECORDED_METADATA_NOT_AUTHENTICATED", "NO_CONTROLLED_ENVIRONMENT_CLAIM"}}
	if ae == nil {
		out.Baseline = &a.Manifest
		out.BaselineEnvironment = &a.Environment
	}
	if be == nil {
		out.Candidate = &b.Manifest
		out.CandidateEnvironment = &b.Environment
	}
	for i, s := range scenarios {
		g := ComparedGroup{Scenario: s, Revision: revision(s), Verdict: "INCONCLUSIVE", Reasons: []string{}, Metrics: []Metric{}}
		as, bs := statusOf(a, ae), statusOf(b, be)
		if rank(as) > rank(g.Verdict) {
			g.Verdict = as
		}
		if rank(bs) > rank(g.Verdict) {
			g.Verdict = bs
		}
		if as != "INCONCLUSIVE" {
			g.Reasons = append(g.Reasons, "BASELINE_"+as)
		}
		if bs != "INCONCLUSIVE" {
			g.Reasons = append(g.Reasons, "CANDIDATE_"+bs)
		}
		if ae == nil && be == nil {
			required := []string{"go_version", "goos", "goarch", "cpu_model", "gomaxprocs", "race"}
			if i != 0 {
				required = append(required, "pg_version", "fixture_revision", "fixture_kind")
			}
			for _, k := range envKeys {
				av, bv := a.Environment[k], b.Environment[k]
				if i == 0 && has([]string{"pg_version", "fixture_revision", "fixture_kind", "pg_image", "pg_settings", "migration_revision"}, k) {
					continue
				}
				if av == nil || bv == nil {
					if has(required, k) {
						g.Reasons = append(g.Reasons, "MISSING_METADATA_"+k)
						if rank(g.Verdict) < 2 {
							g.Verdict = "INCOMPARABLE"
						}
					} else {
						out.Limitations = appendUnique(out.Limitations, "UNAVAILABLE_"+k)
					}
					continue
				}
				if *av != *bv {
					g.Reasons = append(g.Reasons, "MISMATCH_"+k)
					if rank(g.Verdict) < 2 {
						g.Verdict = "INCOMPARABLE"
					}
				}
			}
			for j, mode := range modes {
				aa, bb := a.Groups[i].Summary[j], b.Groups[i].Summary[j]
				for _, m := range []Metric{{Mode: mode, Metric: "ns_per_op", Unit: "ns/op", Baseline: aa.NS, Candidate: bb.NS}, {Mode: mode, Metric: "bytes_per_op", Unit: "B/op", Baseline: aa.Bytes, Candidate: bb.Bytes}, {Mode: mode, Metric: "allocs_per_op", Unit: "allocs/op", Baseline: aa.Allocs, Candidate: bb.Allocs}} {
					if g.Verdict == "INCONCLUSIVE" && m.Baseline != nil && m.Candidate != nil {
						d := m.Candidate.Median - m.Baseline.Median
						m.Absolute = &d
						if m.Baseline.Median != 0 {
							p := 100 * (m.Candidate.Median/m.Baseline.Median - 1)
							if !math.IsInf(p, 0) && !math.IsNaN(p) {
								m.Relative = &p
							}
						}
					}
					g.Metrics = append(g.Metrics, m)
				}
			}
		}
		if g.Verdict == "INCONCLUSIVE" {
			g.Reasons = append(g.Reasons, "DESCRIPTIVE_ONLY")
		}
		if rank(g.Verdict) > rank(out.Status) {
			out.Status = g.Verdict
		}
		out.Groups = append(out.Groups, g)
	}
	return out
}
func appendUnique(a []string, s string) []string {
	if has(a, s) {
		return a
	}
	return append(a, s)
}
func load(path string) (*Result, error, *string) {
	b, e := Read(path)
	if e != nil {
		return nil, e, nil
	}
	h := digest(b)
	r, e := DecodeResult(b)
	if e != nil {
		return nil, e, &h
	}
	return &r, nil, &h
}
func CompareFiles(base, candidate string) Comparison {
	a, ae, ah := load(base)
	b, be, bh := load(candidate)
	return comparisons(a, b, ae, be, ah, bh)
}
func Format(v any, w io.Writer) error {
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	return e.Encode(v)
}
func List() any {
	return struct {
		Schema    string   `json:"schema"`
		Version   int      `json:"schema_version"`
		Profile   string   `json:"profile"`
		Scenarios []string `json:"scenarios"`
		Modes     []string `json:"modes"`
		Rows      int      `json:"expected_rows"`
	}{"esbench.list", 1, profile, scenarios, modes, 36}
}
func diagnostic(w io.Writer, code string) int { fmt.Fprintln(w, code); return 1 }
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return diagnostic(stderr, "UNSUPPORTED_COMMAND")
	}
	if args[0] == "plan" || args[0] == "validate-plan" {
		return planCLI(args, stdout, stderr)
	}
	if args[0] == "list" {
		if len(args) != 1 {
			return diagnostic(stderr, "UNSUPPORTED_ARGUMENT")
		}
		if Format(List(), stdout) != nil {
			return 1
		}
		return 0
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(io.Discard)
	switch args[0] {
	case "import":
		format := f.String("format", "", "")
		input := f.String("input", "", "")
		manifest := f.String("manifest", "", "")
		out := f.String("out", "", "")
		if f.Parse(args[1:]) != nil || f.NArg() != 0 || *format != "go-bench-v1" || *input == "" || *manifest == "" || *out == "" {
			return diagnostic(stderr, "INVALID_ARGUMENT")
		}
		l, e := Read(*input)
		if e != nil {
			return diagnostic(stderr, "INPUT_ERROR")
		}
		m, e := Read(*manifest)
		if e != nil {
			return diagnostic(stderr, "MANIFEST_ERROR")
		}
		r, e := Import(l, m)
		if e != nil {
			return diagnostic(stderr, "INVALID_EVIDENCE")
		}
		if Write(*out, r) != nil {
			return diagnostic(stderr, "OUTPUT_ERROR")
		}
		switch r.Status {
		case "complete":
			return 0
		case "failed":
			return 1
		default:
			return 3
		}
	case "compare":
		base := f.String("baseline", "", "")
		candidate := f.String("candidate", "", "")
		out := f.String("out", "", "")
		if f.Parse(args[1:]) != nil || f.NArg() != 0 || *base == "" || *candidate == "" || *out == "" {
			return diagnostic(stderr, "INVALID_ARGUMENT")
		}
		c := CompareFiles(*base, *candidate)
		if Write(*out, c) != nil {
			return diagnostic(stderr, "OUTPUT_ERROR")
		}
		if c.Status == "FAIL" {
			return 1
		}
		return 3
	default:
		return diagnostic(stderr, "UNSUPPORTED_COMMAND")
	}
}
