// Package estest tests domain aggregate commands against synthetic history
// using the real event-sourcing aggregate. It does not provide persistence,
// authorization, transaction, receipt, outbox or delivery guarantees.
package estest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

// History builds synthetic full-stream fixtures, not evidence of a commit.
// Only key, stream version, type, schema and copied payload are populated.
// Given validates the history using the core. To test malformed envelopes,
// supply them directly to Given instead.
func History(key es.AggregateKey, events ...es.Event) []es.EventEnvelope {
	history := make([]es.EventEnvelope, len(events))
	for i, event := range events {
		history[i] = es.EventEnvelope{
			Key:           key,
			StreamVersion: int64(i) + 1,
			Type:          event.Type,
			SchemaVersion: event.SchemaVersion,
			Payload:       append(json.RawMessage(nil), event.Payload...),
		}
	}
	return history
}

// Scenario owns one private aggregate and permits one When attempt. Do not
// reuse or concurrently access a Scenario. Copies share the lifecycle token.
type Scenario[S any] struct {
	lifecycle *lifecycle[S]
}

type lifecycle[S any] struct {
	root     *es.AggregateRoot[S]
	baseline S
	version  int64
	consumed bool
}

// Given calls a fresh, fully configured root factory once and replays the
// complete history from version one (including empty history). Setup errors
// are separate from command errors. The caller must supply a correct deep
// clone policy and must not reuse roots or mutate them during the scenario.
func Given[S any](
	newRoot func() (*es.AggregateRoot[S], error),
	history ...es.EventEnvelope,
) (*Scenario[S], error) {
	return given(newRoot, nil, history)
}

// GivenUpcast replays explicit historical envelopes through the core's
// configured upcasters. The factory and upcasters must use the same registry.
func GivenUpcast[S any](
	newRoot func() (*es.AggregateRoot[S], error),
	upcasters *es.Upcasters,
	history ...es.EventEnvelope,
) (*Scenario[S], error) {
	if upcasters == nil {
		return nil, fmt.Errorf("estest Given: nil upcasters: %w", es.ErrInvalidEvent)
	}
	return given(newRoot, upcasters, history)
}

func given[S any](
	newRoot func() (*es.AggregateRoot[S], error),
	upcasters *es.Upcasters,
	history []es.EventEnvelope,
) (*Scenario[S], error) {
	if newRoot == nil {
		return nil, fmt.Errorf("estest Given: nil factory: %w", es.ErrInvalidEvent)
	}
	copied := make([]es.EventEnvelope, len(history))
	for i, event := range history {
		copied[i] = event
		copied[i].Payload = append(json.RawMessage(nil), event.Payload...)
	}
	root, err := newRoot()
	if err != nil {
		return nil, fmt.Errorf("estest Given factory: %w", err)
	}
	if root == nil {
		return nil, fmt.Errorf("estest Given: nil root: %w", es.ErrInvalidEvent)
	}
	key := root.Key()
	if key.OrganizationID == "" || key.AggregateType == "" || key.AggregateID == "" ||
		root.Version() != 0 || len(root.PendingEvents()) != 0 {
		return nil, fmt.Errorf("estest Given: root must be fresh: %w", es.ErrInvalidEvent)
	}
	if upcasters == nil {
		err = root.Rehydrate(copied)
	} else {
		err = root.RehydrateUpcast(copied, upcasters)
	}
	if err != nil {
		return nil, fmt.Errorf("estest Given replay: %w", err)
	}
	baseline, err := root.State()
	if err != nil {
		return nil, fmt.Errorf("estest Given state: %w", err)
	}
	if root.Version() != int64(len(copied)) || len(root.PendingEvents()) != 0 {
		return nil, errors.New("estest Given: unexpected replay result")
	}
	return &Scenario[S]{lifecycle: &lifecycle[S]{
		root: root, baseline: baseline, version: root.Version(),
	}}, nil
}

// Result holds independent observations of one command. Its zero value is
// invalid. State isolation relies on the domain's correct deep clone policy.
type Result[S any] struct {
	valid    bool
	err      error
	events   []es.Event
	baseline S
	state    S
	version  int64
}

// When invokes one real domain command synchronously, without rollback or
// acknowledgment. Even an error or panic consumes the scenario. A failed
// Record is atomic, but earlier successful Records remain staged. Panics
// propagate. The command must not replay, discard, acknowledge or use SQL or
// external effects. A trusted callback can violate that contract; this helper
// is not a sandbox. Only distinct fresh scenarios may execute concurrently.
// Extra command return values can be captured by the caller's closure.
func (s *Scenario[S]) When(command func(*es.AggregateRoot[S]) error) (*Result[S], error) {
	if s == nil || s.lifecycle == nil || s.lifecycle.consumed {
		return nil, errors.New("estest When: invalid or consumed scenario")
	}
	life := s.lifecycle
	life.consumed = true
	root := life.root
	life.root = nil
	if command == nil {
		return nil, errors.New("estest When: nil command")
	}
	if root.Version() != life.version || len(root.PendingEvents()) != 0 {
		return nil, errors.New("estest When: root changed after Given")
	}
	commandErr := command(root)
	if root.Version() != life.version {
		return nil, errors.New("estest When: command changed historical version")
	}
	state, err := root.State()
	if err != nil {
		return nil, fmt.Errorf("estest When state: %w", err)
	}
	return &Result[S]{
		valid:    true,
		err:      commandErr,
		events:   root.PendingEvents(),
		baseline: life.baseline,
		state:    state,
		version:  root.Version(),
	}, nil
}

// CommandError returns the original domain error for errors.As or other
// domain-specific assertions. It is not an independent copy of the error;
// callers must treat errors as immutable.
func (r *Result[S]) CommandError() error {
	if r == nil {
		return nil
	}
	return r.err
}

// Expect requires all dimensions to match. Nil Err means success; nil and
// empty Events both mean no new events. GivenState is the in-memory historical
// baseline, not persisted-state evidence. State includes staged changes.
// Version is the historical version, excluding pending events.
type Expect[S any] struct {
	Err        error
	Events     []es.Event
	GivenState S
	State      S
	Version    int64
}

// Then asserts every dimension with ordinary testing.TB errors. Errors match
// via errors.Is (nil matches only nil). Payload comparison validates JSON and
// ignores whitespace only, preserving object-key order and numeric spelling;
// it is not PostgreSQL JSONB equality. State uses reflect.DeepEqual, which
// distinguishes nil and empty collections and has its usual func/NaN/identity
// limitations. Diagnostics omit raw payloads, states and error strings.
func (r *Result[S]) Then(t testing.TB, want Expect[S]) {
	t.Helper()
	if r == nil || !r.valid {
		t.Error("estest Then: invalid result")
		return
	}
	if !errors.Is(r.err, want.Err) {
		t.Error("estest Then: command error mismatch")
	}
	if len(r.events) != len(want.Events) {
		t.Errorf("estest Then: event count: got %d, want %d", len(r.events), len(want.Events))
	}
	for i := 0; i < len(r.events) && i < len(want.Events); i++ {
		got, expected := r.events[i], want.Events[i]
		if got.Type != expected.Type {
			t.Errorf("estest Then: event[%d] type mismatch", i)
		}
		if got.SchemaVersion != expected.SchemaVersion {
			t.Errorf("estest Then: event[%d] schema: got %d, want %d", i, got.SchemaVersion, expected.SchemaVersion)
		}
		var actualJSON, expectedJSON bytes.Buffer
		if json.Compact(&actualJSON, got.Payload) != nil || json.Compact(&expectedJSON, expected.Payload) != nil {
			t.Errorf("estest Then: event[%d] invalid JSON payload", i)
		} else if !bytes.Equal(actualJSON.Bytes(), expectedJSON.Bytes()) {
			t.Errorf("estest Then: event[%d] payload mismatch", i)
		}
	}
	if !reflect.DeepEqual(r.baseline, want.GivenState) {
		t.Errorf("estest Then: GivenState mismatch (%T)", r.baseline)
	}
	if !reflect.DeepEqual(r.state, want.State) {
		t.Errorf("estest Then: State mismatch (%T)", r.state)
	}
	if r.version != want.Version {
		t.Errorf("estest Then: Version: got %d, want %d", r.version, want.Version)
	}
}
