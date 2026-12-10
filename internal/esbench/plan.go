package esbench

import (
	"io"
	"reflect"
)

const (
	replayScenario = "obs-replay-v1"
	pairedProfile  = "paired-v1"
	slotSeconds    = 45
	sessionSeconds = 900
	totalSeconds   = 1800
)

type plannedSlot struct {
	Session    int      `json:"session"`
	Block      int      `json:"block"`
	Slot       int      `json:"slot"`
	Phase      string   `json:"phase"`
	Mode       string   `json:"mode"`
	Iterations int      `json:"iterations"`
	Argv       []string `json:"argv"`
}

type executionPlan struct {
	Schema          string        `json:"schema"`
	Version         int           `json:"schema_version"`
	Scenario        string        `json:"scenario"`
	Profile         string        `json:"profile"`
	Status          string        `json:"status"`
	ExecutionStatus string        `json:"execution_status"`
	GoVersion       string        `json:"go_version"`
	Platform        string        `json:"platform"`
	PGVersion       string        `json:"pg_version"`
	PGImage         string        `json:"pg_image"`
	FixtureDatabase string        `json:"fixture_database"`
	FixtureRole     string        `json:"fixture_role"`
	GOMAXPROCS      int           `json:"gomaxprocs"`
	Race            bool          `json:"race"`
	SlotSeconds     int           `json:"slot_timeout_seconds"`
	SessionSeconds  int           `json:"session_timeout_seconds"`
	TotalSeconds    int           `json:"total_timeout_seconds"`
	BuildArgv       []string      `json:"build_argv"`
	FixedEnv        []string      `json:"fixed_environment"`
	RequiredConsent []string      `json:"required_consent"`
	RequiredGuards  []string      `json:"required_guards"`
	Slots           []plannedSlot `json:"slots"`
}

// New plans are canonical, not caller-provided commands. The scratch token
// denotes a future trusted adapter's owned directory; it is never expanded here.
func newExecutionPlan(scenario, profileID string) (executionPlan, error) {
	if scenario != replayScenario || profileID != pairedProfile {
		return executionPlan{}, invalid
	}
	p := executionPlan{
		Schema: "esbench.execution_plan", Version: 1,
		Scenario: scenario, Profile: profileID, Status: "planned", ExecutionStatus: "not_run",
		GoVersion: "go1.27.4", Platform: "linux/amd64", PGVersion: "16.16",
		PGImage:         "docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84",
		FixtureDatabase: "es105_test", FixtureRole: "es105",
		GOMAXPROCS: 2, Race: false,
		SlotSeconds: slotSeconds, SessionSeconds: sessionSeconds, TotalSeconds: totalSeconds,
		BuildArgv:       []string{"go", "test", "-mod=readonly", "-c", "-o", "{owned_scratch}/replay.test", "./estest/pgtest"},
		FixedEnv:        []string{"GOMAXPROCS=2", "GOWORK=off", "GOENV=off", "GOTOOLCHAIN=local", "GOPROXY=off"},
		RequiredConsent: []string{"ES105_DISPOSABLE_ONLY=1", "ES105_REQUIRE_PG=1"},
		RequiredGuards: []string{
			"explicit_execution_authorization", "exclusive_reserved_linux_amd64_host",
			"clean_exact_checkout_and_locked_dependencies", "verified_toolchain_and_binary_hash",
			"offline_measurement_environment", "explicit_disposable_consent_and_require_pg",
			"two_distinct_fresh_operator_owned_pg_instances", "exact_pg_image_and_version",
			"loopback_only_fixture_database_and_role", "container_system_id_and_data_directory_identity",
			"no_shared_or_persistent_data", "read_only_guard_before_workload_ddl",
			"owned_private_scratch_and_bounded_output", "process_group_cancel_kill_reap",
			"owned_fixture_cleanup_verified",
		},
		Slots: []plannedSlot{},
	}
	// C=Baseline, A=Disabled, B=Enabled. Session two reverses block order.
	permutations := [6][3]string{
		{"Baseline", "Disabled", "Enabled"},
		{"Enabled", "Baseline", "Disabled"},
		{"Disabled", "Enabled", "Baseline"},
		{"Baseline", "Enabled", "Disabled"},
		{"Disabled", "Baseline", "Enabled"},
		{"Enabled", "Disabled", "Baseline"},
	}
	add := func(session, block, slot int, phase, mode string, iterations int, count string) {
		p.Slots = append(p.Slots, plannedSlot{
			Session: session, Block: block, Slot: slot, Phase: phase, Mode: mode, Iterations: iterations,
			Argv: []string{"{owned_scratch}/replay.test", "-test.run=^$", "-test.bench=^BenchmarkObservabilityReplay$/^" + mode + "$", "-test.benchmem", "-test.benchtime=" + count, "-test.count=1", "-test.cpu=2", "-test.timeout=45s"},
		})
	}
	for session := 1; session <= 2; session++ {
		for i, mode := range []string{"Baseline", "Disabled", "Enabled"} {
			add(session, 0, i+1, "warmup", mode, 1000, "1000x")
		}
		for block := 1; block <= 6; block++ {
			index := block - 1
			if session == 2 {
				index = 6 - block
			}
			for i, mode := range permutations[index] {
				add(session, block, i+1, "measured", mode, 5000, "5000x")
			}
		}
	}
	return p, nil
}

func validateExecutionPlan(p executionPlan) error {
	expected, err := newExecutionPlan(p.Scenario, p.Profile)
	if err != nil || !reflect.DeepEqual(p, expected) {
		return invalid
	}
	return nil
}

func decodeExecutionPlan(data []byte) (executionPlan, error) {
	var p executionPlan
	if decode(data, &p) != nil || validateExecutionPlan(p) != nil {
		return executionPlan{}, invalid
	}
	return p, nil
}

// Closed flags: no free-form commands, target, environment, credentials, or
// duplicate options. Neither command touches a process or a database.
func planningArgs(args []string, keys ...string) (map[string]string, bool) {
	if len(args) != 2*len(keys) {
		return nil, false
	}
	out := make(map[string]string, len(keys))
	for i := 0; i < len(args); i += 2 {
		k, v := args[i], args[i+1]
		if !has(keys, k) || v == "" || out[k] != "" {
			return nil, false
		}
		out[k] = v
	}
	return out, true
}

func planCLI(args []string, stdout, stderr io.Writer) int {
	if args[0] == "plan" {
		a, ok := planningArgs(args[1:], "--scenario", "--profile", "--out")
		if !ok {
			return diagnostic(stderr, "INVALID_ARGUMENT")
		}
		p, err := newExecutionPlan(a["--scenario"], a["--profile"])
		if err != nil {
			return diagnostic(stderr, "UNSUPPORTED_PROFILE")
		}
		if Write(a["--out"], p) != nil {
			return diagnostic(stderr, "OUTPUT_ERROR")
		}
		return 0
	}
	a, ok := planningArgs(args[1:], "--input")
	if !ok {
		return diagnostic(stderr, "INVALID_ARGUMENT")
	}
	data, err := Read(a["--input"])
	if err != nil {
		return diagnostic(stderr, "INPUT_ERROR")
	}
	if _, err = decodeExecutionPlan(data); err != nil {
		return diagnostic(stderr, "INVALID_PLAN")
	}
	if Format(struct {
		Schema          string `json:"schema"`
		Version         int    `json:"schema_version"`
		Status          string `json:"status"`
		ExecutionStatus string `json:"execution_status"`
		Isolation       string `json:"isolation"`
	}{"esbench.plan_validation", 1, "valid", "not_run", "not_verified"}, stdout) != nil {
		return 1
	}
	return 0
}
