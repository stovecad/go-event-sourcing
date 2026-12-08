package estest_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest"
)

type state struct {
	Labels []string
	Counts map[string][]int64
}

type added struct {
	Label string `json:"label"`
	Count int64  `json:"count"`
}

type legacy struct {
	Name string `json:"name"`
}

var key = es.AggregateKey{OrganizationID: "test-org", AggregateType: "labels", AggregateID: "test-set"}
var codec = es.TypedEventCodec[added]{
	Type: "LabelAdded", SchemaVersion: 2,
	Validate: func(e added) error {
		if e.Label == "" {
			return errors.New("secret-codec-input")
		}
		return nil
	},
}
var oldCodec = es.TypedEventCodec[legacy]{
	Type: "LabelAdded", SchemaVersion: 1,
	Validate: func(e legacy) error {
		if e.Name == "" {
			return errors.New("secret-legacy-input")
		}
		return nil
	},
}

var errDuplicate = errors.New("duplicate label")

type domainError struct{ label string }

func (e *domainError) Error() string { return "secret-domain-input: " + e.label }

func clone(s state) (state, error) {
	out := state{}
	if s.Labels != nil {
		out.Labels = append(make([]string, 0, len(s.Labels)), s.Labels...)
	}
	if s.Counts != nil {
		out.Counts = make(map[string][]int64, len(s.Counts))
		for k, v := range s.Counts {
			out.Counts[k] = append([]int64(nil), v...)
		}
	}
	return out, nil
}

func rootWith(reg *es.Registry, copyState es.CloneState[state], reject bool) (*es.AggregateRoot[state], error) {
	root, err := es.NewAggregateRoot(key, state{}, copyState, reg)
	if err != nil {
		return nil, err
	}
	reduce, err := es.TypedAggregateReducer(codec, func(s *state, e added) error {
		s.Labels = append(s.Labels, e.Label)
		if s.Counts == nil {
			s.Counts = make(map[string][]int64)
		}
		s.Counts[e.Label] = append(s.Counts[e.Label], e.Count)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := root.AddPartial(es.AggregatePartial[state]{
		Name: "labels", Handlers: map[es.EventSignature]es.AggregateReducer[state]{codec.Signature(): reduce},
	}); err != nil {
		return nil, err
	}
	if reject {
		if err := root.AddPartial(es.AggregatePartial[state]{
			Name: "rejector", Handlers: map[es.EventSignature]es.AggregateReducer[state]{
				codec.Signature(): func(s *state, p json.RawMessage) error {
					e, err := codec.DecodePayload(p)
					if err != nil {
						return err
					}
					if e.Label == "reject" {
						s.Labels[0] = "corrupted"
						s.Counts[e.Label][0] = -1
						return errors.New("secret-reducer-input")
					}
					return nil
				},
			},
		}); err != nil {
			return nil, err
		}
	}
	return root, nil
}

func registry() (*es.Registry, error) {
	reg := es.NewRegistry()
	if err := codec.Register(reg); err != nil {
		return nil, err
	}
	if err := oldCodec.Register(reg); err != nil {
		return nil, err
	}
	return reg, nil
}

func newRoot() (*es.AggregateRoot[state], error) {
	reg, err := registry()
	if err != nil {
		return nil, err
	}
	return rootWith(reg, clone, false)
}

func event(t testing.TB, label string, count int64) es.Event {
	t.Helper()
	e, err := codec.Encode(added{Label: label, Count: count})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func wantState(labels ...string) state {
	if len(labels) == 0 {
		return state{}
	}
	s := state{Labels: append([]string(nil), labels...), Counts: make(map[string][]int64)}
	for _, label := range labels {
		s.Counts[label] = append(s.Counts[label], 1)
	}
	return s
}

func add(root *es.AggregateRoot[state], label string) error {
	current, err := root.State()
	if err != nil {
		return err
	}
	for _, existing := range current.Labels {
		if label == existing {
			return fmt.Errorf("add: %w", errDuplicate)
		}
	}
	e, err := codec.Encode(added{Label: label, Count: 1})
	if err != nil {
		return err
	}
	return root.Record(e)
}

func given(t testing.TB, history ...es.EventEnvelope) *estest.Scenario[state] {
	t.Helper()
	s, err := estest.Given(newRoot, history...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func when(t testing.TB, s *estest.Scenario[state], command func(*es.AggregateRoot[state]) error) *estest.Result[state] {
	t.Helper()
	r, err := s.When(command)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestEstestGivenWhenThen(t *testing.T) {
	red, blue, green, yellow := event(t, "red", 1), event(t, "blue", 1), event(t, "green", 1), event(t, "yellow", 1)
	for _, tc := range []struct {
		name    string
		history []es.Event
		labels  []string
	}{
		{"empty", nil, nil},
		{"multiple", []es.Event{red, blue}, []string{"red", "blue"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factories, commands := 0, 0
			s, err := estest.Given(func() (*es.AggregateRoot[state], error) {
				factories++
				return newRoot()
			}, estest.History(key, tc.history...)...)
			if err != nil {
				t.Fatal(err)
			}
			result := when(t, s, func(root *es.AggregateRoot[state]) error {
				commands++
				if root.Version() != int64(len(tc.history)) || len(root.PendingEvents()) != 0 {
					t.Fatal("historical events became pending")
				}
				if err := add(root, "green"); err != nil {
					return err
				}
				return add(root, "yellow")
			})
			result.Then(t, estest.Expect[state]{
				Events:     []es.Event{green, yellow},
				GivenState: wantState(tc.labels...),
				State:      wantState(append(append([]string(nil), tc.labels...), "green", "yellow")...),
				Version:    int64(len(tc.history)),
			})
			if factories != 1 || commands != 1 {
				t.Fatal("unexpected call count")
			}
		})
	}
}

func TestEstestNoopAndDomainErrors(t *testing.T) {
	history := estest.History(key, event(t, "red", 1))
	baseline := wantState("red")
	t.Run("noop", func(t *testing.T) {
		r := when(t, given(t, history...), func(*es.AggregateRoot[state]) error { return nil })
		r.Then(t, estest.Expect[state]{GivenState: baseline, State: baseline, Version: 1})
	})
	t.Run("wrapped", func(t *testing.T) {
		r := when(t, given(t, history...), func(root *es.AggregateRoot[state]) error { return add(root, "red") })
		r.Then(t, estest.Expect[state]{Err: errDuplicate, GivenState: baseline, State: baseline, Version: 1})
	})
	t.Run("typed", func(t *testing.T) {
		cause := &domainError{label: "red"}
		extra := 0
		r := when(t, given(t, history...), func(*es.AggregateRoot[state]) error {
			extra = 7
			return fmt.Errorf("wrapped: %w", cause)
		})
		var typed *domainError
		if !errors.As(r.CommandError(), &typed) || typed != cause || typed.label != "red" || extra != 7 {
			t.Fatal("typed domain error or extra result lost")
		}
		r.Then(t, estest.Expect[state]{Err: cause, GivenState: baseline, State: baseline, Version: 1})
	})
}

func TestEstestRecordFailureAndPartialCommand(t *testing.T) {
	reg, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	factory := func() (*es.AggregateRoot[state], error) { return rootWith(reg, clone, true) }
	for _, tc := range []struct {
		name   string
		first  bool
		reject string
	}{
		{"codec", false, ""},
		{"reducer", false, "reject"},
		{"partial", true, "reject"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := estest.Given(factory, estest.History(key, event(t, "red", 1))...)
			if err != nil {
				t.Fatal(err)
			}
			r := when(t, s, func(root *es.AggregateRoot[state]) error {
				if tc.first {
					if err := add(root, "blue"); err != nil {
						return err
					}
				}
				return add(root, tc.reject)
			})
			want := estest.Expect[state]{Err: es.ErrInvalidEvent, GivenState: wantState("red"), State: wantState("red"), Version: 1}
			if tc.first {
				want.Events = []es.Event{event(t, "blue", 1)}
				want.State = wantState("red", "blue")
			}
			r.Then(t, want)
			if r.CommandError() != es.ErrInvalidEvent {
				t.Fatal("core error identity changed")
			}
		})
	}
}

func TestEstestInvalidHistory(t *testing.T) {
	e := event(t, "red", 1)
	for _, tc := range []struct {
		name string
		edit func([]es.EventEnvelope)
		want error
	}{
		{"foreign", func(h []es.EventEnvelope) { h[1].Key.OrganizationID = "foreign" }, es.ErrInvalidEvent},
		{"gap", func(h []es.EventEnvelope) { h[1].StreamVersion = 3 }, es.ErrEventGap},
		{"duplicate", func(h []es.EventEnvelope) { h[1].StreamVersion = 1 }, es.ErrEventGap},
		{"out-of-order", func(h []es.EventEnvelope) { h[0], h[1] = h[1], h[0] }, es.ErrEventGap},
		{"unknown-schema", func(h []es.EventEnvelope) { h[1].SchemaVersion = 99 }, es.ErrUnsupportedSchema},
		{"malformed", func(h []es.EventEnvelope) { h[1].Payload = json.RawMessage("{") }, es.ErrUnsupportedSchema},
		{"codec", func(h []es.EventEnvelope) { h[1].Payload = json.RawMessage("{}") }, es.ErrInvalidEvent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			history := estest.History(key, e, e)
			tc.edit(history)
			var retained *es.AggregateRoot[state]
			s, err := estest.Given(func() (*es.AggregateRoot[state], error) {
				var err error
				retained, err = newRoot()
				return retained, err
			}, history...)
			if s != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Given failed to reject history: %v", err)
			}
			actual, err := retained.State()
			if err != nil || !reflect.DeepEqual(actual, state{}) || retained.Version() != 0 || len(retained.PendingEvents()) != 0 {
				t.Fatal("failed history changed root")
			}
		})
	}
}

func TestEstestUpcast(t *testing.T) {
	reg, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	factory := func() (*es.AggregateRoot[state], error) { return rootWith(reg, clone, false) }
	legacyEvent, err := oldCodec.Encode(legacy{Name: "red"})
	if err != nil {
		t.Fatal(err)
	}
	history := estest.History(key, legacyEvent, event(t, "blue", 1))
	makeUpcasters := func(r *es.Registry, step es.EventUpcast) *es.Upcasters {
		t.Helper()
		u := es.NewUpcasters(r)
		if err := u.SetCurrent(codec.Type, 2); err != nil {
			t.Fatal(err)
		}
		if step != nil {
			if err := u.Register(codec.Type, 1, 2, step); err != nil {
				t.Fatal(err)
			}
		}
		return u
	}
	step := func(p json.RawMessage) (json.RawMessage, error) {
		value, err := oldCodec.DecodePayload(p)
		if err != nil {
			return nil, err
		}
		e, err := codec.Encode(added{Label: value.Name, Count: 1})
		return e.Payload, err
	}
	u := makeUpcasters(reg, step)
	original := estest.History(key, legacyEvent, event(t, "blue", 1))
	s, err := estest.GivenUpcast(factory, u, history...)
	if err != nil {
		t.Fatal(err)
	}
	r := when(t, s, func(root *es.AggregateRoot[state]) error { return add(root, "green") })
	r.Then(t, estest.Expect[state]{
		Events:     []es.Event{event(t, "green", 1)},
		GivenState: wantState("red", "blue"),
		State:      wantState("red", "blue", "green"),
		Version:    2,
	})
	if !reflect.DeepEqual(history, original) {
		t.Fatal("upcast mutated history")
	}
	foreign, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		u    *es.Upcasters
		want error
	}{
		{"nil", nil, es.ErrInvalidEvent},
		{"missing-step", makeUpcasters(reg, nil), es.ErrUpcastGap},
		{"foreign-registry", makeUpcasters(foreign, step), es.ErrInvalidEvent},
		{"failing-step", makeUpcasters(reg, func(json.RawMessage) (json.RawMessage, error) {
			return nil, errors.New("secret-upcast-input")
		}), es.ErrUpcastFailed},
		{"invalid-result", makeUpcasters(reg, func(json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage("{}"), nil
		}), es.ErrUpcastFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := estest.GivenUpcast(factory, tc.u, history...)
			if s != nil || !errors.Is(err, tc.want) {
				t.Fatalf("unexpected upcast result: %v", err)
			}
		})
	}
}

func TestEstestAliasAndRetainedRoot(t *testing.T) {
	old := event(t, "red", 1)
	history := estest.History(key, old)
	if history[0].EventID != 0 || history[0].ActorID != "" || history[0].CommitID != "" ||
		history[0].CommandID != "" || history[0].Ordinal != 0 || !history[0].ServerOccurredAt.IsZero() ||
		history[0].CorrelationID != "" || history[0].CausationID != "" {
		t.Fatal("History invented durable metadata")
	}
	old.Payload[0] = 'X'
	var retained *es.AggregateRoot[state]
	s, err := estest.Given(func() (*es.AggregateRoot[state], error) {
		var err error
		retained, err = newRoot()
		return retained, err
	}, history...)
	if err != nil {
		t.Fatal(err)
	}
	history[0].Payload[0] = 'X'
	next := event(t, "blue", 1)
	r := when(t, s, func(root *es.AggregateRoot[state]) error {
		if err := root.Record(next); err != nil {
			return err
		}
		next.Payload[0] = 'X'
		p := root.PendingEvents()
		p[0].Payload[0] = 'X'
		p[0].Type = "changed"
		got, err := root.State()
		if err != nil {
			return err
		}
		got.Labels[0] = "changed"
		got.Counts["red"][0] = 99
		return nil
	})
	if err := retained.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	if err := add(retained, "green"); err != nil {
		t.Fatal(err)
	}
	r.Then(t, estest.Expect[state]{
		Events:     []es.Event{event(t, "blue", 1)},
		GivenState: wantState("red"),
		State:      wantState("red", "blue"),
		Version:    1,
	})
}

func TestEstestFreshParallel(t *testing.T) {
	history := estest.History(key, event(t, "red", 1))
	for i := 0; i < 8; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			r := when(t, given(t, history...), func(root *es.AggregateRoot[state]) error {
				return add(root, "blue")
			})
			r.Then(t, estest.Expect[state]{
				Events:     []es.Event{event(t, "blue", 1)},
				GivenState: wantState("red"),
				State:      wantState("red", "blue"),
				Version:    1,
			})
		})
	}
}

func TestEstestHarnessErrors(t *testing.T) {
	if s, err := estest.Given[state](nil); s != nil || !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("nil factory accepted")
	}
	if s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return nil, nil }); s != nil || err == nil {
		t.Fatal("nil root accepted")
	}
	if s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return &es.AggregateRoot[state]{}, nil }); s != nil || err == nil {
		t.Fatal("zero root accepted")
	}
	if s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return nil, errDuplicate }); s != nil || !errors.Is(err, errDuplicate) {
		t.Fatal("factory error lost")
	}
	for _, dirty := range []string{"pending", "history"} {
		t.Run(dirty, func(t *testing.T) {
			root, err := newRoot()
			if err != nil {
				t.Fatal(err)
			}
			if dirty == "pending" {
				err = add(root, "red")
			} else {
				err = root.Rehydrate(estest.History(key, event(t, "red", 1)))
			}
			if err != nil {
				t.Fatal(err)
			}
			if s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return root, nil }); s != nil || err == nil {
				t.Fatal("dirty root accepted")
			}
		})
	}
	var nilScenario *estest.Scenario[state]
	for _, s := range []*estest.Scenario[state]{nilScenario, {}, given(t)} {
		if r, err := s.When(nil); r != nil || err == nil {
			t.Fatal("invalid scenario or command accepted")
		}
	}
	for _, mode := range []string{"success", "error", "panic", "nil-command", "capture-error", "version-change"} {
		t.Run(mode, func(t *testing.T) {
			reg, err := registry()
			if err != nil {
				t.Fatal(err)
			}
			failClone := false
			copyState := func(s state) (state, error) {
				if failClone {
					return state{}, errors.New("secret-clone-input")
				}
				return clone(s)
			}
			s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return rootWith(reg, copyState, false) })
			if err != nil {
				t.Fatal(err)
			}
			copied := *s
			calls := 0
			command := func(root *es.AggregateRoot[state]) error {
				calls++
				switch mode {
				case "error":
					return errDuplicate
				case "panic":
					panic("command panic")
				case "capture-error":
					failClone = true
				case "version-change":
					return root.Rehydrate(estest.History(key, event(t, "red", 1)))
				}
				return nil
			}
			switch mode {
			case "panic":
				func() {
					defer func() {
						if recover() != "command panic" {
							t.Fatal("panic did not propagate")
						}
					}()
					_, _ = s.When(command)
				}()
			case "nil-command":
				if r, err := s.When(nil); r != nil || err == nil {
					t.Fatal("nil command accepted")
				}
			case "capture-error", "version-change":
				if r, err := s.When(command); r != nil || err == nil {
					t.Fatal("harness failure became command result")
				}
			default:
				r := when(t, s, command)
				if mode == "error" && r.CommandError() != errDuplicate {
					t.Fatal("command error lost")
				}
			}
			for _, attempt := range []*estest.Scenario[state]{s, &copied} {
				if r, err := attempt.When(command); r != nil || err == nil {
					t.Fatal("consumed scenario reused")
				}
			}
			want := 1
			if mode == "nil-command" {
				want = 0
			}
			if calls != want {
				t.Fatal("command called after consumption")
			}
		})
	}
}

func TestEstestGivenCloneError(t *testing.T) {
	reg, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	for _, failAt := range []int{1, 4, 6} {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) {
			calls := 0
			s, err := estest.Given(func() (*es.AggregateRoot[state], error) {
				return rootWith(reg, func(s state) (state, error) {
					calls++
					if calls == failAt {
						return state{}, errors.New("secret-clone-input")
					}
					return clone(s)
				}, false)
			})
			if s != nil || !errors.Is(err, es.ErrInvalidEvent) {
				t.Fatalf("clone failure not surfaced: %v (calls=%d)", err, calls)
			}
		})
	}
}

func TestEstestPayloadWhitespaceAndLargeInteger(t *testing.T) {
	e := event(t, "red", 9007199254740993)
	r := when(t, given(t), func(root *es.AggregateRoot[state]) error { return root.Record(e) })
	e.Payload = json.RawMessage(`{ "label" : "red" , "count" : 9007199254740993 }`)
	r.Then(t, estest.Expect[state]{
		Events: []es.Event{e},
		State:  state{Labels: []string{"red"}, Counts: map[string][]int64{"red": {9007199254740993}}},
	})
}

// ExampleGiven runs the real factory, replay and command. The test functions
// above additionally call Then with a real testing.TB.
func ExampleGiven() {
	old, err := codec.Encode(added{Label: "red", Count: 1})
	if err != nil {
		panic(err)
	}
	s, err := estest.Given(newRoot, estest.History(key, old)...)
	if err != nil {
		panic(err)
	}
	r, err := s.When(func(root *es.AggregateRoot[state]) error {
		if err := add(root, "blue"); err != nil {
			return err
		}
		got, err := root.State()
		if err != nil {
			return err
		}
		fmt.Printf("labels: %v; history version: %d; pending: %d\n", got.Labels, root.Version(), len(root.PendingEvents()))
		return nil
	})
	if err != nil {
		panic(err)
	}
	fmt.Println("command succeeded:", r.CommandError() == nil)
	// Output:
	// labels: [red blue]; history version: 1; pending: 1
	// command succeeded: true
}

func TestEstestGivenReducerFailure(t *testing.T) {
	reg, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	var retained *es.AggregateRoot[state]
	s, err := estest.Given(func() (*es.AggregateRoot[state], error) {
		var err error
		retained, err = rootWith(reg, clone, true)
		return retained, err
	}, estest.History(key, event(t, "red", 1), event(t, "reject", 1))...)
	if s != nil || !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatalf("Given reducer failure: %v", err)
	}
	got, err := retained.State()
	if err != nil || !reflect.DeepEqual(got, state{}) || retained.Version() != 0 || len(retained.PendingEvents()) != 0 {
		t.Fatal("failed replay published partial state")
	}
}

func TestEstestUpcastReducerFailure(t *testing.T) {
	reg, err := registry()
	if err != nil {
		t.Fatal(err)
	}
	u := es.NewUpcasters(reg)
	if err := u.SetCurrent(codec.Type, 2); err != nil {
		t.Fatal(err)
	}
	if err := u.Register(codec.Type, 1, 2, func(p json.RawMessage) (json.RawMessage, error) {
		old, err := oldCodec.DecodePayload(p)
		if err != nil {
			return nil, err
		}
		next, err := codec.Encode(added{Label: old.Name, Count: 1})
		return next.Payload, err
	}); err != nil {
		t.Fatal(err)
	}
	old, err := oldCodec.Encode(legacy{Name: "reject"})
	if err != nil {
		t.Fatal(err)
	}
	factory := func() (*es.AggregateRoot[state], error) { return rootWith(reg, clone, true) }
	s, err := estest.GivenUpcast(factory, u, estest.History(key, old)...)
	if s != nil || !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatalf("upcast reducer failure: %v", err)
	}
}

func TestEstestRootChangedBeforeWhen(t *testing.T) {
	root, err := newRoot()
	if err != nil {
		t.Fatal(err)
	}
	s, err := estest.Given(func() (*es.AggregateRoot[state], error) { return root, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := add(root, "red"); err != nil {
		t.Fatal(err)
	}
	r, err := s.When(func(*es.AggregateRoot[state]) error {
		t.Fatal("changed root reached command")
		return nil
	})
	if r != nil || err == nil {
		t.Fatal("changed root accepted")
	}
}
