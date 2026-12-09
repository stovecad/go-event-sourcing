package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	es "github.com/stovecad/go-event-sourcing"
)

var inconsistent = errors.New("process: inconsistent durable evidence")

type scope struct {
	Context string
	Key     es.AggregateKey
}

func name(s string) bool {
	return len(s) > 0 && len(s) <= 128 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func (s scope) valid() bool {
	return name(s.Context) && name(s.Key.OrganizationID) && name(s.Key.AggregateType) &&
		strings.HasPrefix(s.Key.AggregateType, "process.") && name(s.Key.AggregateID)
}

// One trusted canonical context per physical stream namespace. All writers
// must use these exact bytes. This is serialization, not authorization.
func hash(fields ...string) [32]byte {
	h := sha256.New()
	for _, field := range fields {
		fmt.Fprintf(h, "%d:%s", len(field), field)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func (s scope) digest(domain string, fields ...string) [32]byte {
	return hash(append([]string{domain, s.Context, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID}, fields...)...)
}

func (s scope) fence() int64 {
	h := s.digest("reservation/process-fence/v1")
	return int64(binary.BigEndian.Uint64(h[:8]))
}

func (s scope) timer() es.TimerRef {
	h := hash("reservation/timer-slot/v1", s.Key.AggregateType, s.Key.AggregateID, "expiry")
	return es.TimerRef{Key: es.TimerKey{ProducerContext: s.Context, OrganizationID: s.Key.OrganizationID, TimerID: "reservation-expiry-v1-" + hex.EncodeToString(h[:])}, Generation: 1}
}

// The published PM01A identity format; verify it against Claim.CommandID.
func firingID(ref es.TimerRef) string {
	k := ref.Key
	h := sha256.Sum256([]byte(fmt.Sprintf("stovecad/timer-command/v1/%d:%s/%d:%s/%d:%s/%d",
		len(k.ProducerContext), k.ProducerContext, len(k.OrganizationID), k.OrganizationID, len(k.TimerID), k.TimerID, ref.Generation)))
	return "sc-es-timer-v1-" + hex.EncodeToString(h[:])
}

const (
	start      = "start"
	reschedule = "reschedule"
	confirm    = "confirm"
	expire     = "expire"
	observe    = "observe"
	waiting    = "waiting"
	confirmed  = "confirmed"
	expired    = "expired"
)

type state struct {
	Scope scope
	Phase string
	Ref   es.TimerRef
	Due   string
}

type change struct {
	Kind          string
	Before, After state
}

type command struct {
	ID, Actor, Kind string
	Expected        int64
	Ref             es.TimerRef
	Due             string
}

func dueTime(value string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || t.IsZero() || t.Year() < 1 || t.Year() > 9999 || t.Nanosecond()%1000 != 0 || t.UTC().Format(time.RFC3339Nano) != value {
		return time.Time{}, es.ErrInvalidEvent
	}
	return t, nil
}

func scheduled(s state) (es.ScheduledCommand, error) {
	t, err := dueTime(s.Due)
	if err != nil {
		return es.ScheduledCommand{}, err
	}
	return es.ScheduledCommand{Target: s.Scope.Key, Type: "ExpireReservation", SchemaVersion: 1,
		Payload: json.RawMessage(`{"expire":true}`), DueAt: t, MaxAttempts: 5}, nil
}

func (s state) valid() bool {
	if !s.Scope.valid() {
		return false
	}
	if s.Phase == "" {
		return s.Ref == (es.TimerRef{}) && s.Due == ""
	}
	_, err := dueTime(s.Due)
	return err == nil && s.Ref.Key == s.Scope.timer().Key && s.Ref.Generation > 0 &&
		(s.Phase == waiting || s.Phase == confirmed || s.Phase == expired)
}

func transition(s state, kind string, ref es.TimerRef, due string) (state, error) {
	if !s.valid() {
		return state{}, es.ErrInvalidEvent
	}
	next := s
	switch kind {
	case start:
		if s.Phase != "" || ref != (es.TimerRef{}) {
			return state{}, es.ErrInvalidEvent
		}
		next.Phase, next.Ref, next.Due = waiting, s.Scope.timer(), due
	case reschedule:
		if s.Phase != waiting || s.Ref != ref || ref.Generation == math.MaxInt64 {
			return state{}, es.ErrInvalidEvent
		}
		next.Ref.Generation++
		next.Due = due
	case confirm, expire:
		if s.Phase != waiting || s.Ref != ref || (kind == expire && due != s.Due) || (kind == confirm && due != "") {
			return state{}, es.ErrInvalidEvent
		}
		next.Phase = confirmed
		if kind == expire {
			next.Phase = expired
		}
	case observe:
		if s.Phase == "" || ref != (es.TimerRef{}) || due != "" {
			return state{}, es.ErrInvalidEvent
		}
	default:
		return state{}, es.ErrInvalidEvent
	}
	if !next.valid() {
		return state{}, es.ErrInvalidEvent
	}
	return next, nil
}

var codec = es.TypedEventCodec[change]{
	Type: "ReservationTransition", SchemaVersion: 1,
	Validate: func(c change) error {
		if c.Kind == observe {
			return es.ErrInvalidEvent
		}
		due := c.After.Due
		if c.Kind == confirm {
			due = ""
		}
		want, err := transition(c.Before, c.Kind, c.Before.Ref, due)
		if err != nil || want != c.After {
			return es.ErrInvalidEvent
		}
		return nil
	},
}

func newStore() (es.Store, error) {
	s := es.Store{Registry: es.NewRegistry()}
	return s, codec.Register(s.Registry)
}

func newRoot(s scope, store es.Store) (*es.AggregateRoot[state], error) {
	if !s.valid() {
		return nil, es.ErrInvalidEvent
	}
	root, err := es.NewAggregateRoot(s.Key, state{Scope: s}, func(v state) (state, error) {
		// State is value-only: strings, integers and value structs.
		return v, nil
	}, store.Registry)
	if err != nil {
		return nil, err
	}
	reducer, err := es.TypedAggregateReducer(codec, func(v *state, event change) error {
		if *v != event.Before {
			return es.ErrInvalidEvent
		}
		*v = event.After
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = root.AddPartial(es.AggregatePartial[state]{Name: "reservation", Handlers: map[es.EventSignature]es.AggregateReducer[state]{codec.Signature(): reducer}})
	return root, err
}

func (c command) valid(s scope) bool {
	if !s.valid() || !name(c.ID) || !name(c.Actor) || c.Expected < 0 {
		return false
	}
	switch c.Kind {
	case start, observe:
		if c.Ref != (es.TimerRef{}) {
			return false
		}
	case reschedule, confirm, expire:
		if c.Ref.Key != s.timer().Key || c.Ref.Generation < 1 {
			return false
		}
	default:
		return false
	}
	if c.Kind == expire {
		return c.ID == firingID(c.Ref)
	}
	return !strings.HasPrefix(c.ID, "sc-es-timer-v1-")
}

func (c command) digest(s scope) string {
	h := s.digest("reservation/command/v1", c.ID, c.Actor, c.Kind, strconv.FormatInt(c.Expected, 10),
		c.Ref.Key.ProducerContext, c.Ref.Key.OrganizationID, c.Ref.Key.TimerID, strconv.FormatInt(c.Ref.Generation, 10),
		c.Due, "ExpireReservation", "1", `{"expire":true}`, "5")
	return hex.EncodeToString(h[:])
}

func (c command) commitID(s scope) string {
	h := s.digest("reservation/commit/v1", c.ID)
	return "reservation-v1-" + hex.EncodeToString(h[:])
}

func mapping(s scope) es.IntegrationMapping {
	return es.IntegrationMapping{ProducerContext: s.Context, Map: func(e es.EventEnvelope) ([]es.IntegrationEvent, error) {
		ch, err := codec.DecodeEnvelope(e)
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(struct{ Phase string }{ch.After.Phase})
		if err != nil {
			return nil, err
		}
		return []es.IntegrationEvent{{Type: "ReservationStateChanged", SchemaVersion: 1, Payload: payload}}, nil
	}}
}
