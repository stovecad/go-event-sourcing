package estest_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest"
)

// Use real testing.TB failures in a subprocess, not a fake testing object.
// Every child must actually fail; a missing failure is itself a parent failure.
func TestEstestNegativeAssertions(t *testing.T) {
	const childKey = "GO_ES_ESTEST_NEGATIVE_CHILD"
	if mode := os.Getenv(childKey); mode != "" {
		negativeChild(t, mode)
		return
	}
	for _, tc := range []struct {
		mode   string
		marker string
	}{
		{"nil-result", "invalid result"},
		{"zero-result", "invalid result"},
		{"unexpected-error", "command error mismatch"},
		{"missing-error", "command error mismatch"},
		{"wrong-error", "command error mismatch"},
		{"count", "event count"},
		{"order", "event[0] payload mismatch"},
		{"type", "event[0] type mismatch"},
		{"schema", "event[0] schema"},
		{"payload", "event[0] payload mismatch"},
		{"malformed", "event[0] invalid JSON payload"},
		{"key-order", "event[0] payload mismatch"},
		{"numeric", "event[0] payload mismatch"},
		{"numeric-spelling", "event[0] payload mismatch"},
		{"state", "State mismatch"},
		{"baseline", "GivenState mismatch"},
		{"nil-empty", "GivenState mismatch"},
		{"version", "Version: got 0, want 1"},
		{"legacy-expectation", "event[0] schema"},
		{"panic", "panic: deliberate command panic"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEstestNegativeAssertions$", "-test.v")
			cmd.Env = append(os.Environ(), childKey+"="+tc.mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) {
				t.Fatalf("child did not fail as expected: %v", err)
			}
			wantCode := 1
			if tc.mode == "panic" {
				wantCode = 2
			}
			if exit.ExitCode() != wantCode || !strings.Contains(string(output), tc.marker) {
				t.Fatalf("wrong child failure (code %d): %s", exit.ExitCode(), output)
			}
			if strings.Contains(string(output), "secret-") {
				t.Fatal("assertion printed raw test data")
			}
		})
	}
}

func negativeChild(t *testing.T, mode string) {
	t.Helper()
	if mode == "nil-result" {
		var r *estest.Result[state]
		r.Then(t, estest.Expect[state]{})
		return
	}
	if mode == "zero-result" {
		var r estest.Result[state]
		r.Then(t, estest.Expect[state]{})
		return
	}
	e := event(t, "red", 9007199254740993)
	next := event(t, "blue", 1)
	s := given(t)
	cause := errors.New("secret-command-error")
	r := when(t, s, func(root *es.AggregateRoot[state]) error {
		if mode == "panic" {
			panic("deliberate command panic")
		}
		if err := root.Record(e); err != nil {
			return err
		}
		if err := root.Record(next); err != nil {
			return err
		}
		if mode == "unexpected-error" || mode == "wrong-error" {
			return cause
		}
		return nil
	})
	want := estest.Expect[state]{
		Events: []es.Event{e, next},
		State: state{
			Labels: []string{"red", "blue"},
			Counts: map[string][]int64{"red": {9007199254740993}, "blue": {1}},
		},
	}
	switch mode {
	case "unexpected-error":
	case "missing-error", "wrong-error":
		want.Err = errors.New("secret-expected-error")
	case "count":
		want.Events = nil
	case "order":
		want.Events[0], want.Events[1] = want.Events[1], want.Events[0]
	case "type":
		want.Events[0].Type = "secret-expected-type"
	case "schema":
		want.Events[0].SchemaVersion = 3
	case "payload":
		want.Events[0].Payload = json.RawMessage(`{"label":"secret-expected-payload","count":9007199254740993}`)
	case "malformed":
		want.Events[0].Payload = json.RawMessage("{secret-invalid")
	case "key-order":
		want.Events[0].Payload = json.RawMessage(`{"count":9007199254740993,"label":"red"}`)
	case "numeric":
		want.Events[0].Payload = json.RawMessage(`{"label":"red","count":9007199254740992}`)
	case "numeric-spelling":
		want.Events[0].Payload = json.RawMessage(`{"label":"red","count":9007199254740993.0}`)
	case "state":
		want.State.Labels[0] = "secret-state"
	case "baseline":
		want.GivenState = wantState("secret-baseline")
	case "nil-empty":
		want.GivenState.Labels = []string{}
	case "version":
		want.Version = 1
	case "legacy-expectation":
		old, err := oldCodec.Encode(legacy{Name: "red"})
		if err != nil {
			t.Fatal(err)
		}
		want.Events[0] = old
	default:
		t.Fatal("unknown negative case")
	}
	r.Then(t, want)
}
