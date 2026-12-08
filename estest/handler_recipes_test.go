package estest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest"
)

// This is application-owned projection logic, not a generic replay engine.
// The runtime supplies selected, ordered stream events; this function
// makes no claim about history completeness or durable checkpoints.
func labelPage(ctx context.Context, scope es.AggregateKey, prior []added, page []es.EventEnvelope) ([]added, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next := append([]added(nil), prior...)
	for _, envelope := range page {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if envelope.Key != scope {
			return nil, es.ErrInvalidEvent
		}
		value, err := codec.DecodeEnvelope(envelope)
		if err != nil {
			return nil, err
		}
		next = append(next, value)
	}
	return next, nil
}

// Compile-check the real callback boundary, without inventing pgx.Tx.
// This illustrative SQL adapter is single-generation only: its keys omit
// generation. Do not reuse it unchanged for shadow rebuild or cutover.
// Bind generation in an application-owned closure and include it in every
// read/write/conflict key for multi-generation use. The application owns
// the table; it is not created or exercised by these pure tests.
func labelProjectionApply(ctx context.Context, tx pgx.Tx, scope es.AggregateKey, page []es.EventEnvelope) error {
	var prior []added
	err := tx.QueryRow(ctx, "SELECT labels FROM app_label_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		scope.OrganizationID, scope.AggregateType, scope.AggregateID).Scan(&prior)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	next, err := labelPage(ctx, scope, prior, page)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "INSERT INTO app_label_view(org_id,aggregate_type,aggregate_id,labels) VALUES($1,$2,$3,$4::jsonb) "+
		"ON CONFLICT(org_id,aggregate_type,aggregate_id) DO UPDATE SET labels=excluded.labels",
		scope.OrganizationID, scope.AggregateType, scope.AggregateID, next)
	return err
}

var _ es.ProjectionApply = labelProjectionApply

type labelIntent struct {
	Key   string
	Label string
	Count int64
}

type labelIntentPort interface {
	Request(context.Context, labelIntent) error
}

func labelHandler(org, name string, port labelIntentPort) es.ReactorHandler {
	return func(ctx context.Context, envelope es.EventEnvelope) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if envelope.Key.OrganizationID != org {
			return es.ErrInvalidEvent
		}
		value, err := codec.DecodeEnvelope(envelope)
		if err != nil {
			return err
		}
		id, err := es.ReactorIdempotencyKey(org, name, envelope.EventID)
		if err != nil {
			return err
		}
		if err := port.Request(ctx, labelIntent{Key: id, Label: value.Label, Count: value.Count}); err != nil {
			return fmt.Errorf("label intent: %w", err)
		}
		return nil
	}
}

// Record requests, including failures, not executed effects or durable ACKs.
type recordingPort struct {
	calls []labelIntent
	fail  error
	hook  func(context.Context) error
}

func (p *recordingPort) Request(ctx context.Context, intent labelIntent) error {
	p.calls = append(p.calls, intent)
	if p.hook != nil {
		return p.hook(ctx)
	}
	return p.fail
}

func requireRecipeEqual(t testing.TB, got, want any, dimension string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		// dimension is a fixed test-owned label, never domain input.
		t.Errorf("handler recipe: %s mismatch", dimension)
	}
}

func recipeHistory(t testing.TB) []es.EventEnvelope {
	t.Helper()
	return estest.History(key, event(t, "red", 9007199254740993), event(t, "blue", 2))
}

func TestDX02B_ProjectionRecipe(t *testing.T) {
	c := context.Background()
	prior := []added{{Label: "existing", Count: 3}}
	page := recipeHistory(t)
	want := []added{{Label: "existing", Count: 3}, {Label: "red", Count: 9007199254740993}, {Label: "blue", Count: 2}}
	got, err := labelPage(c, key, prior, page)
	if err != nil {
		t.Fatal("projection failed")
	}
	requireRecipeEqual(t, got, want, "ordered state")
	first, err := labelPage(c, key, prior, page[:1])
	if err != nil {
		t.Fatal("first page failed")
	}
	second, err := labelPage(c, key, first, page[1:])
	if err != nil {
		t.Fatal("second page failed")
	}
	requireRecipeEqual(t, second, want, "split page state")
	again, err := labelPage(c, key, prior, page)
	if err != nil {
		t.Fatal("repeat failed")
	}
	requireRecipeEqual(t, again, want, "deterministic state")
	duplicate, err := labelPage(c, key, got, page)
	if err != nil {
		t.Fatal("duplicate page failed")
	}
	requireRecipeEqual(t, duplicate, append(append([]added(nil), want...), want[1:]...), "duplicate page is not deduplicated")
	got[0].Label = "changed"
	requireRecipeEqual(t, prior, []added{{Label: "existing", Count: 3}}, "prior isolation")
}

func TestDX02B_ProjectionNegative(t *testing.T) {
	prior := []added{{Label: "existing", Count: 3}}
	for _, tc := range []struct {
		name string
		edit func(*es.EventEnvelope)
		err  error
	}{
		{"key", func(e *es.EventEnvelope) { e.Key.OrganizationID = "foreign" }, es.ErrInvalidEvent},
		{"schema", func(e *es.EventEnvelope) { e.SchemaVersion = 99 }, es.ErrUnsupportedSchema},
		{"payload", func(e *es.EventEnvelope) { e.Payload = json.RawMessage(`{"label":""}`) }, es.ErrInvalidEvent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := recipeHistory(t)
			tc.edit(&page[1])
			got, err := labelPage(context.Background(), key, prior, page)
			if !errors.Is(err, tc.err) || got != nil {
				t.Fatal("invalid page returned state or wrong error")
			}
			requireRecipeEqual(t, prior, []added{{Label: "existing", Count: 3}}, "prior isolation")
		})
	}
	c, cancel := context.WithCancel(context.Background())
	cancel()
	if got, err := labelPage(c, key, prior, recipeHistory(t)); !errors.Is(err, context.Canceled) || got != nil {
		t.Fatal("canceled projection returned state or wrong error")
	}
}

func TestDX02B_ReactorRecipe(t *testing.T) {
	c := context.Background()
	page := recipeHistory(t)
	page[0].EventID, page[1].EventID = 41, 42 // explicitly synthetic
	port := &recordingPort{}
	handle := labelHandler(key.OrganizationID, "label-notice", port)
	for _, e := range []es.EventEnvelope{page[0], page[0], page[1]} {
		if err := handle(c, e); err != nil {
			t.Fatal("handler failed")
		}
	}
	id1, err := es.ReactorIdempotencyKey(key.OrganizationID, "label-notice", 41)
	if err != nil {
		t.Fatal("first key failed")
	}
	id2, err := es.ReactorIdempotencyKey(key.OrganizationID, "label-notice", 42)
	if err != nil || id1 == id2 {
		t.Fatal("distinct key failed")
	}
	red := labelIntent{Key: id1, Label: "red", Count: 9007199254740993}
	requireRecipeEqual(t, port.calls, []labelIntent{red, red, {Key: id2, Label: "blue", Count: 2}}, "ordered intents")
}

func TestDX02B_ReactorFailureAndCancellation(t *testing.T) {
	e := recipeHistory(t)[0]
	e.EventID = 41
	cause := &domainError{label: "secret-handler-input"}
	port := &recordingPort{fail: cause}
	handle := labelHandler(key.OrganizationID, "label-notice", port)
	var typed *domainError
	err := handle(context.Background(), e)
	if !errors.Is(err, cause) || !errors.As(err, &typed) || typed != cause || len(port.calls) != 1 {
		t.Fatal("typed error or attempted intent mismatch")
	}
	c, cancel := context.WithCancel(context.Background())
	cancel()
	if err := handle(c, e); !errors.Is(err, context.Canceled) || len(port.calls) != 1 {
		t.Fatal("pre-canceled handler requested intent")
	}
	c, cancel = context.WithCancel(context.Background())
	defer cancel()
	port.hook = func(received context.Context) error {
		if received != c {
			return es.ErrInvalidEvent
		}
		cancel()
		return received.Err()
	}
	if err := handle(c, e); !errors.Is(err, context.Canceled) || len(port.calls) != 2 {
		t.Fatal("in-port cancellation mismatch")
	}
	for _, tc := range []struct {
		edit func(*es.EventEnvelope)
		err  error
	}{
		{func(e *es.EventEnvelope) { e.EventID = 0 }, es.ErrInvalidEvent},
		{func(e *es.EventEnvelope) { e.Key.OrganizationID = "foreign" }, es.ErrInvalidEvent},
		{func(e *es.EventEnvelope) { e.SchemaVersion = 99 }, es.ErrUnsupportedSchema},
		{func(e *es.EventEnvelope) { e.Payload = json.RawMessage(`{"label":""}`) }, es.ErrInvalidEvent},
	} {
		bad := e
		tc.edit(&bad)
		if err := handle(context.Background(), bad); !errors.Is(err, tc.err) || len(port.calls) != 2 {
			t.Fatal("invalid handler input requested intent or wrong error")
		}
	}
	requireRecipeEqual(t, port.calls[0], port.calls[1], "retry intent")
}

func ExampleHistory_projectionRecipe() {
	e, err := codec.Encode(added{Label: "example", Count: 2})
	if err != nil {
		panic("encode failed")
	}
	page := estest.History(key, e)
	got, err := labelPage(context.Background(), key, nil, page)
	if err != nil {
		panic("projection failed")
	}
	fmt.Println("projected labels:", len(got))
	// Output: projected labels: 1
}

func ExampleHistory_reactorRecipe() {
	e, err := codec.Encode(added{Label: "example", Count: 2})
	if err != nil {
		panic("encode failed")
	}
	envelope := estest.History(key, e)[0]
	envelope.EventID = 41 // synthetic identity, not a committed row
	port := &recordingPort{}
	handle := labelHandler(key.OrganizationID, "label-notice", port)
	for i := 0; i < 2; i++ {
		if err := handle(context.Background(), envelope); err != nil {
			panic("handler failed")
		}
	}
	fmt.Println("intent requests:", len(port.calls), "same key:", port.calls[0].Key == port.calls[1].Key)
	// Output: intent requests: 2 same key: true
}

func TestDX02B_RedactedMismatch(t *testing.T) {
	const childKey = "GO_ES_DX02B_NEGATIVE_CHILD"
	if os.Getenv(childKey) == "1" {
		requireRecipeEqual(t, []labelIntent{{Key: "secret-key", Label: "secret-label"}}, []labelIntent{{Key: "secret-want"}}, "ordered intents")
		requireRecipeEqual(t, []added{{Label: "secret-state"}}, []added{{Label: "secret-prior"}}, "ordered state")
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(c, os.Args[0], "-test.run=^TestDX02B_RedactedMismatch$", "-test.v")
	cmd.Env = append(os.Environ(), childKey+"=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if c.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 ||
		!strings.Contains(string(out), "ordered intents mismatch") || !strings.Contains(string(out), "ordered state mismatch") {
		t.Fatal("negative child did not fail with both expected diagnostics")
	}
	if strings.Contains(string(out), "secret-") {
		t.Fatal("negative assertion leaked synthetic input")
	}
}
