package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func TestESGO01e1_CLIRejectsInvalidInputWithoutOpeningDatabase(t *testing.T) {
	t.Setenv("PG_URL", "")
	tests := [][]string{
		{},
		{"-command=history", "-org=org_A", "-type=Membership"},
		{"-command=history", "-org=org_A", "-type=Membership", "-id=A", "-limit=0"},
		{"-command=history", "-org=org_A", "-type=Membership", "-id=A", "-after=-1"},
		{"-command=lag", "-org=org_A", "-type=Membership", "-projector=p"},
		{"-command=dead", "-org=org_A"},
		{"-command=quarantine", "-org=org_A"},
		{"-command=quarantine", "-org=org_A", "-reactor=r", "-limit=257"},
		{"-command=invalid", "-org=org_A"},
		{"-command=history", "-org=org_A", "-type=Membership", "-id=A", "unexpected"},
	}
	for _, args := range tests {
		var out bytes.Buffer
		if err := run(context.Background(), args, &out); err == nil {
			t.Fatalf("invalid args accepted: %v", args)
		}
		if out.Len() != 0 {
			t.Fatalf("invalid invocation wrote output: %v %q", args, out.String())
		}
	}
}

func TestCLIListsQuarantineMetadata(t *testing.T) {
	pool := pgtest.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	path := pgx.Identifier{schema}.Sanitize() + ",pg_catalog"
	dsn := os.Getenv("PG_URL")
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("invalid fixture connection URL")
		}
		q := u.Query()
		q.Set("search_path", path)
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path='" + path + "'"
	}
	t.Setenv("PG_URL", dsn)

	const hidden = "payload-must-stay-hidden"
	registry := es.NewRegistry()
	if err := registry.Register("QuarantineFixture", 1, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	store := es.Store{Registry: registry}
	key := es.AggregateKey{OrganizationID: "org_A", AggregateType: "cli-fixture", AggregateID: "quarantined"}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	events, err := store.AppendWithinTx(ctx, tx, key, 0,
		es.EventMetadata{CommitID: "cli-quarantine", CommandID: "command", ActorID: "actor"},
		[]es.Event{{Type: "QuarantineFixture", SchemaVersion: 1, Payload: json.RawMessage(`"` + hidden + `"`)}})
	if err != nil {
		t.Fatal(err)
	}
	eventID := events[0].EventID
	if _, err := tx.Exec(ctx, `INSERT INTO es_reactor_deliveries (reactor,event_id,next_attempt_at,last_error_code)
VALUES ('fixture',$1,'infinity',$2)`, eventID, es.ReactorSchemaCodeUnsupported); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	args := []string{"-command=quarantine", "-org=org_A", "-reactor=fixture", "-limit=1"}
	var out bytes.Buffer
	if err := run(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	var entries []es.ReactorSchemaQuarantineEntry
	if err := json.Unmarshal(out.Bytes(), &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].EventID != eventID || entries[0].Key != key ||
		entries[0].Type != "QuarantineFixture" || entries[0].SchemaVersion != 1 ||
		entries[0].ErrorCode != es.ReactorSchemaCodeUnsupported ||
		strings.Contains(out.String(), hidden) {
		t.Fatalf("unexpected quarantine metadata: %s", out.String())
	}

	out.Reset()
	if err := run(ctx, append(args, "-after="+strconv.FormatInt(eventID, 10)), &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &entries); err != nil || len(entries) != 0 {
		t.Fatalf("expected an empty next page: %s, error: %v", out.String(), err)
	}
}

func TestESGO01e1_CLIMissingConnectionNeverLeaksCredentials(t *testing.T) {
	t.Setenv("PG_URL", "")
	var out bytes.Buffer
	err := run(context.Background(), []string{"-command=history", "-org=org_A", "-type=Membership", "-id=A"}, &out)
	if err == nil || !strings.Contains(err.Error(), "PG_URL") {
		t.Fatalf("missing PG_URL did not fail closed: %v", err)
	}
	if errors.Is(err, es.ErrInvalidEvent) {
		t.Fatalf("valid command rejected as malformed: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("missing connection emitted output: %s", out.String())
	}
	if os.Getenv("PG_URL") != "" {
		t.Fatal("environment mutated")
	}
}
