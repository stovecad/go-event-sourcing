package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	es "github.com/stovecad/go-event-sourcing"
)

var inconsistent = errors.New("saga: inconsistent durable evidence")

type scope struct {
	Context string
	Key     es.AggregateKey
}

func name(s string) bool {
	return len(s) > 0 && len(s) <= 128 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func (s scope) valid() bool {
	return name(s.Context) && name(s.Key.OrganizationID) && s.Key.AggregateType == "process.fulfillment-saga" && name(s.Key.AggregateID)
}
func hash(fields ...string) [32]byte {
	h := sha256.New()
	for _, v := range fields {
		fmt.Fprintf(h, "%d:%s", len(v), v)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}
func (s scope) digest(domain string, fields ...string) [32]byte {
	return hash(append([]string{domain, s.Context, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID}, fields...)...)
}
func (s scope) fence() int64 {
	h := s.digest("fulfillment-saga/fence/v1")
	return int64(binary.BigEndian.Uint64(h[:8]))
}
func firingID(ref es.TimerRef) string {
	k := ref.Key
	h := sha256.Sum256([]byte(fmt.Sprintf("stovecad/timer-command/v1/%d:%s/%d:%s/%d:%s/%d", len(k.ProducerContext), k.ProducerContext, len(k.OrganizationID), k.OrganizationID, len(k.TimerID), k.TimerID, ref.Generation)))
	return "sc-es-timer-v1-" + hex.EncodeToString(h[:])
}

const (
	start        = "start"
	finalize     = "finalize"
	cancel       = "cancel"
	forward      = "forward"
	release      = "release"
	deadline     = "deadline"
	watchdog     = "watchdog"
	dead         = "dead"
	resolve      = "resolve"
	success      = "success"
	noEffect     = "no_effect"
	ambiguous    = "ambiguous"
	retryable    = "retryable"
	permanent    = "permanent"
	awaiting     = "awaiting"
	succeeded    = "succeeded"
	required     = "required"
	retryWait    = "retry_wait"
	released     = "released"
	intervention = "intervention"
	active       = "active"
	cancelled    = "cancelled"
	completed    = "completed"
)

// Timer identity and immutable command data remain in state even when retired.
// Older watchdogs are retained in the immutable predecessor events.
type timer struct {
	Ref                    es.TimerRef
	Due, Kind, Disposition string
	Step, Attempt          int
}
type step struct {
	Forward, Resource, ForwardEvidence                string
	Compensation, ReleaseEvidence, InterventionReason string
	Attempts                                          int
	Watch                                             timer
}
type state struct {
	Scope    scope
	Started  bool
	Decision string
	Deadline timer
	Steps    [2]step
}
type input struct {
	Kind, Direction, Action, Outcome, Resource, Evidence, Due string
	Step, Attempt                                             int
	Ref                                                       es.TimerRef
}
type intent struct {
	Scope                   scope
	Step, Attempt           int
	Direction, ID, Resource string
}
type change struct {
	Before, After state
	Input         input
	Now           string
	Intent        intent
}

func dueTime(value string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || t.IsZero() || t.Year() < 1 || t.Year() > 9999 || t.Nanosecond()%1000 != 0 || t.UTC().Format(time.RFC3339Nano) != value {
		return time.Time{}, es.ErrInvalidEvent
	}
	return t, nil
}
func (s scope) action(i int, direction string) string {
	h := s.digest("fulfillment-saga/action/v1", fmt.Sprint(i), direction)
	return "sg-v1-" + hex.EncodeToString(h[:])
}
func (s scope) timer(kind string, i, attempt int, due string) timer {
	h := s.digest("fulfillment-saga/timer/v1", kind, fmt.Sprint(i), fmt.Sprint(attempt))
	return timer{Ref: es.TimerRef{Key: es.TimerKey{ProducerContext: s.Context, OrganizationID: s.Key.OrganizationID, TimerID: "sg-v1-" + hex.EncodeToString(h[:])}, Generation: 1}, Due: due, Kind: kind, Step: i, Attempt: attempt, Disposition: active}
}
func (t timer) firingInput() input {
	return input{Kind: t.Kind, Step: t.Step, Attempt: t.Attempt, Ref: t.Ref, Due: t.Due}
}
func scheduled(s scope, t timer) (es.ScheduledCommand, error) {
	due, err := dueTime(t.Due)
	if err != nil {
		return es.ScheduledCommand{}, err
	}
	payload, err := json.Marshal(t.firingInput())
	return es.ScheduledCommand{Target: s.Key, Type: "FulfillmentSagaTimer", SchemaVersion: 1, Payload: payload, DueAt: due, MaxAttempts: 3}, err
}
func (s state) phase() string {
	if !s.Started {
		return "absent"
	}
	if s.Decision == "commit" {
		return completed
	}
	if s.Decision != "abort" {
		return "running"
	}
	for i := 1; i >= 0; i-- {
		p := s.Steps[i]
		if p.Forward == awaiting || p.Compensation == intervention {
			return "intervention_required"
		}
		if p.Forward == succeeded && p.Compensation != released {
			return "compensating"
		}
	}
	return "compensated"
}
func (s state) timers() []timer {
	var out []timer
	if s.Deadline != (timer{}) {
		out = append(out, s.Deadline)
	}
	for _, p := range s.Steps {
		if p.Watch != (timer{}) {
			out = append(out, p.Watch)
		}
	}
	return out
}
func (s scope) request(i, attempt int, direction, resource string) intent {
	return intent{Scope: s, Step: i, Attempt: attempt, Direction: direction, ID: s.action(i, direction), Resource: resource}
}
func dispatch(s *state, i int, now time.Time) intent {
	p := &s.Steps[i]
	p.Attempts++
	p.Compensation = awaiting
	p.InterventionReason = ""
	p.Watch = s.Scope.timer(watchdog, i, p.Attempts, now.Add(30*time.Second).Format(time.RFC3339Nano))
	return s.Scope.request(i, p.Attempts, release, p.Resource)
}

// An abort records all known obligations before examining dependency order.
func drive(s *state, now time.Time) intent {
	if s.Decision != "abort" {
		return intent{}
	}
	for i := range s.Steps {
		p := &s.Steps[i]
		if p.Forward == succeeded && p.Compensation == "" {
			p.Compensation = required
		}
	}
	for i := 1; i >= 0; i-- {
		p := s.Steps[i]
		if p.Forward == awaiting {
			return intent{}
		}
		if p.Forward == succeeded && p.Compensation != released {
			if p.Compensation == required {
				return dispatch(s, i, now)
			}
			return intent{}
		}
	}
	return intent{}
}
func blocked(s state, i int) bool {
	return i == 0 && (s.Steps[1].Forward == awaiting || (s.Steps[1].Forward == succeeded && s.Steps[1].Compensation != released))
}
func retire(t *timer, disposition string) {
	if t.Disposition == active {
		t.Disposition = disposition
	}
}
func transition(s state, in input, nowString string) (change, error) {
	bad := func() (change, error) { return change{}, es.ErrInvalidEvent }
	now, err := dueTime(nowString)
	if err != nil || !s.Scope.valid() {
		return bad()
	}
	n := s
	var out intent
	if in.Kind != start && !s.Started {
		return bad()
	}
	switch in.Kind {
	case start:
		if s.Started || in != (input{Kind: start, Due: in.Due}) {
			return bad()
		}
		if _, err := dueTime(in.Due); err != nil {
			return bad()
		}
		n.Started = true
		n.Deadline = s.Scope.timer(deadline, 0, 0, in.Due)
		n.Steps[0].Forward = awaiting
		out = s.Scope.request(0, 1, forward, "")
	case finalize:
		if in != (input{Kind: finalize}) || s.Decision != "" || s.Steps[0].Forward != succeeded || s.Steps[1].Forward != succeeded {
			return bad()
		}
		n.Decision = "commit"
		retire(&n.Deadline, cancelled)
	case cancel:
		if in != (input{Kind: cancel}) || s.Decision == "commit" {
			return bad()
		}
		n.Decision = "abort"
		retire(&n.Deadline, cancelled)
	case deadline:
		if s.Decision != "" || s.Deadline.Disposition != active || in != s.Deadline.firingInput() {
			return bad()
		}
		n.Decision = "abort"
		retire(&n.Deadline, completed)
	case forward, release, resolve:
		direction := in.Kind
		if in.Kind == resolve {
			direction = in.Direction
			if s.Decision != "abort" || (direction != forward && direction != release) {
				return bad()
			}
		}
		if in.Step < 0 || in.Step > 1 || in.Action != s.Scope.action(in.Step, direction) || !name(in.Evidence) || in.Ref != (es.TimerRef{}) || in.Due != "" || (in.Kind != resolve && in.Direction != "") {
			return bad()
		}
		p := &n.Steps[in.Step]
		if direction == forward {
			if in.Attempt != 1 || p.Forward == "" || (in.Kind == resolve && in.Outcome != success && in.Outcome != noEffect) {
				return bad()
			}
			switch in.Outcome {
			case success, noEffect:
				want := succeeded
				if in.Outcome == noEffect {
					want = noEffect
					if in.Resource != "" {
						return bad()
					}
				} else if !name(in.Resource) {
					return bad()
				}
				if p.Forward != awaiting {
					if p.Forward != want || p.Resource != in.Resource || p.ForwardEvidence != in.Evidence {
						return bad()
					}
					break
				}
				p.Forward = want
				p.Resource = in.Resource
				p.ForwardEvidence = in.Evidence
				if want == noEffect && n.Decision == "" {
					n.Decision = "abort"
					retire(&n.Deadline, cancelled)
				}
				if want == succeeded && n.Decision == "" && in.Step == 0 {
					n.Steps[1].Forward = awaiting
					out = s.Scope.request(1, 1, forward, "")
				}
			case ambiguous, retryable:
				if in.Resource != "" || in.Kind == resolve {
					return bad()
				}
			default:
				return bad()
			}
		} else {
			if s.Decision != "abort" || p.Forward != succeeded || in.Resource != p.Resource || blocked(s, in.Step) {
				return bad()
			}
			if in.Kind == resolve {
				if in.Outcome != success || in.Attempt != 0 || p.Compensation == "" {
					return bad()
				}
			} else if in.Attempt < 1 || in.Attempt > p.Attempts {
				return bad()
			}
			switch in.Outcome {
			case success:
				if p.Compensation == released {
					if p.ReleaseEvidence != in.Evidence {
						return bad()
					}
					break
				}
				p.Compensation = released
				p.ReleaseEvidence = in.Evidence
				retire(&p.Watch, cancelled)
			case ambiguous, retryable, permanent:
				if in.Kind == resolve {
					return bad()
				}
				// A current or old failure can never regress intervention or release.
				if in.Attempt != p.Attempts || p.Compensation == released || p.Compensation == intervention {
					break
				}
				if p.Watch.Disposition != active || (p.Compensation != awaiting && p.Compensation != retryWait) {
					return bad()
				}
				if in.Outcome == permanent {
					p.Compensation = intervention
					p.InterventionReason = "permanent"
					retire(&p.Watch, cancelled)
				} else {
					p.Compensation = retryWait
				}
			default:
				return bad()
			}
		}
	case watchdog:
		if s.Decision != "abort" || in.Step < 0 || in.Step > 1 || blocked(s, in.Step) {
			return bad()
		}
		p := &n.Steps[in.Step]
		if p.Watch.Disposition != active || in != p.Watch.firingInput() || p.Attempts != in.Attempt || (p.Compensation != awaiting && p.Compensation != retryWait) {
			return bad()
		}
		retire(&p.Watch, completed)
		if p.Attempts == 3 {
			p.Compensation = intervention
			p.InterventionReason = "exhausted"
		} else {
			out = dispatch(&n, in.Step, now)
		}
	case dead:
		if in != (input{Kind: dead, Ref: in.Ref}) || in.Ref == (es.TimerRef{}) {
			return bad()
		}
		if s.Deadline.Ref == in.Ref && s.Deadline.Disposition == active {
			n.Decision = "abort"
			retire(&n.Deadline, cancelled)
		} else {
			found := false
			for i := range n.Steps {
				p := &n.Steps[i]
				if p.Watch.Ref == in.Ref && p.Watch.Disposition == active {
					retire(&p.Watch, cancelled)
					p.Compensation = intervention
					p.InterventionReason = "dead_watchdog"
					found = true
				}
			}
			if !found {
				return bad()
			}
		}
	default:
		return bad()
	}
	if out == (intent{}) {
		out = drive(&n, now)
	}
	for _, t := range n.timers() {
		if _, err := dueTime(t.Due); err != nil {
			return bad()
		}
	}
	return change{Before: s, After: n, Input: in, Now: nowString, Intent: out}, nil
}

var codec = es.TypedEventCodec[change]{Type: "FulfillmentSagaTransition", SchemaVersion: 1, Validate: func(c change) error {
	want, err := transition(c.Before, c.Input, c.Now)
	if err != nil || want != c || c.Before == c.After {
		return es.ErrInvalidEvent
	}
	raw, err := json.Marshal(c)
	if err != nil || len(raw) > 16<<10 {
		return es.ErrInvalidEvent
	}
	return nil
}}

func newStore() (es.Store, error) {
	s := es.Store{Registry: es.NewRegistry()}
	return s, codec.Register(s.Registry)
}
func newRoot(s scope, store es.Store) (*es.AggregateRoot[state], error) {
	if !s.valid() {
		return nil, es.ErrInvalidEvent
	}
	root, err := es.NewAggregateRoot(s.Key, state{Scope: s}, func(v state) (state, error) { return v, nil }, store.Registry)
	if err != nil {
		return nil, err
	}
	reducer, err := es.TypedAggregateReducer(codec, func(v *state, c change) error {
		if *v != c.Before {
			return es.ErrInvalidEvent
		}
		*v = c.After
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = root.AddPartial(es.AggregatePartial[state]{Name: "fulfillment-saga", Handlers: map[es.EventSignature]es.AggregateReducer[state]{codec.Signature(): reducer}})
	return root, err
}
func mapping(s scope) es.IntegrationMapping {
	return es.IntegrationMapping{ProducerContext: s.Context, Map: func(e es.EventEnvelope) ([]es.IntegrationEvent, error) {
		c, err := codec.DecodeEnvelope(e)
		if err != nil {
			return nil, err
		}
		if c.After.Scope != s {
			return nil, inconsistent
		}
		if c.Intent == (intent{}) {
			return nil, nil
		}
		raw, err := json.Marshal(c.Intent)
		if err != nil {
			return nil, err
		}
		return []es.IntegrationEvent{{Type: "FulfillmentSagaAction", SchemaVersion: 1, Payload: raw}}, nil
	}}
}
