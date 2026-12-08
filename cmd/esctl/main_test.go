package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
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
