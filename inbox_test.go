package eventsourcing

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestInboxValidation(t *testing.T) {
	k := InboxKey{OrganizationID: "tenant", Consumer: "consumer", Source: "source", MessageID: "message"}
	f := InboxFingerprint{Version: 1, Digest: sha256.Sum256([]byte("canonical"))}
	if !validInboxIdentity(k, f) {
		t.Fatal("valid identity")
	}
	for _, name := range []string{"", strings.Repeat("x", 129), "a\x00b", string([]byte{255})} {
		for _, key := range []InboxKey{
			{OrganizationID: name, Consumer: k.Consumer, Source: k.Source, MessageID: k.MessageID},
			{OrganizationID: k.OrganizationID, Consumer: name, Source: k.Source, MessageID: k.MessageID},
			{OrganizationID: k.OrganizationID, Consumer: k.Consumer, Source: name, MessageID: k.MessageID},
			{OrganizationID: k.OrganizationID, Consumer: k.Consumer, Source: k.Source, MessageID: name},
		} {
			if validInboxIdentity(key, f) {
				t.Fatal("invalid name")
			}
		}
	}
	for _, bad := range []InboxFingerprint{{}, {Version: 1}, {Version: -1, Digest: f.Digest}} {
		if validInboxIdentity(k, bad) {
			t.Fatal("invalid fingerprint")
		}
	}
	for _, raw := range []json.RawMessage{nil, {}, json.RawMessage("{"), json.RawMessage([]byte{'"', 255, '"'}), json.RawMessage(strings.Repeat(" ", 65536) + "0")} {
		if validInboxOutcome(raw) {
			t.Fatal("invalid outcome")
		}
	}
	for _, raw := range []json.RawMessage{json.RawMessage("null"), json.RawMessage(" { \"a\":1 } "), json.RawMessage(strings.Repeat(" ", 65535) + "0")} {
		if !validInboxOutcome(raw) {
			t.Fatal("valid outcome")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, _, err := (Store{}).ClaimInboxWithinTx(ctx, nil, k, f); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("nil tx", err)
	}
	if _, err := (Store{}).ReadInboxWithinTx(ctx, nil, k, f); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("nil read tx", err)
	}
	var cl *InboxClaim
	if err := cl.CompleteWithinTx(ctx, json.RawMessage("null")); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("nil claim", err)
	}
	if !errors.Is(inboxContext(context.Background()), ErrInvalidEvent) {
		t.Fatal("no deadline")
	}
	cancel()
	if !errors.Is(inboxContext(ctx), context.Canceled) {
		t.Fatal("canceled context")
	}
}
