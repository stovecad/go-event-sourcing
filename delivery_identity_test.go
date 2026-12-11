package eventsourcing

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestV1DeliveryIdentityBytes(t *testing.T) {
	org, reactor := "организация", "mail:/通知"
	producer, timer := "worker:/объект", "通知"
	if got, err := ReactorIdempotencyKey(org, reactor, math.MaxInt64); err != nil || got != "sc-es-v1-763b3106aa08b81bff27599ed394c4840b5a36278504821d5e4b614274bfdf80" {
		t.Fatalf("reactor golden ID: got %q, error %v", got, err)
	}
	claim := TimerClaim{ref: TimerRef{Key: TimerKey{ProducerContext: producer, OrganizationID: org, TimerID: timer}, Generation: math.MaxInt64}}
	if got := claim.CommandID(); got != "sc-es-timer-v1-2fb7fccb798cb4108d0ab52a67f01e52c0b93761aafcbbe9fdd360412bba0ed4" {
		t.Fatalf("timer golden ID: got %q", got)
	}

	// Use the former v1 formatting as an independent reference for decimal
	// boundaries, byte lengths, delimiter bytes and long reactor tenant IDs.
	reactorNames := []string{"a", "mail:/通知", strings.Repeat("世", 42) + "/:"}
	orgIDs := []string{"o", "-/:通知", "\x00\xff", strings.Repeat("组织/", 2048)}
	longTimerField := strings.Repeat("世", 42) + "/:"
	timerKeys := []TimerKey{
		{ProducerContext: "ctx", OrganizationID: "org", TimerID: "timer"},
		{ProducerContext: "a:/", OrganizationID: "通知:/", TimerID: "12:34/"},
		{ProducerContext: longTimerField, OrganizationID: longTimerField, TimerID: longTimerField},
	}
	for _, n := range []int64{1, 9, 10, 99, 100, 255, 256, 4294967296, math.MaxInt64} {
		for _, org := range orgIDs {
			for _, name := range reactorNames {
				input := fmt.Sprintf("stovecad/reactor-effect/v1/%d:%s/%d:%s/%d", len(org), org, len(name), name, n)
				digest := sha256.Sum256([]byte(input))
				want := "sc-es-v1-" + hex.EncodeToString(digest[:])
				if got, err := ReactorIdempotencyKey(org, name, n); err != nil || got != want {
					t.Fatalf("reactor ID at %d with field lengths %d/%d: got %q, error %v", n, len(org), len(name), got, err)
				}
			}
		}
		for _, key := range timerKeys {
			input := fmt.Sprintf("stovecad/timer-command/v1/%d:%s/%d:%s/%d:%s/%d",
				len(key.ProducerContext), key.ProducerContext, len(key.OrganizationID), key.OrganizationID, len(key.TimerID), key.TimerID, n)
			digest := sha256.Sum256([]byte(input))
			want := "sc-es-timer-v1-" + hex.EncodeToString(digest[:])
			claim := TimerClaim{ref: TimerRef{Key: key, Generation: n}}
			if got := claim.CommandID(); got != want {
				t.Fatalf("timer ID at %d with field lengths %d/%d/%d: got %q", n, len(key.ProducerContext), len(key.OrganizationID), len(key.TimerID), got)
			}
		}
	}
}

var benchmarkDeliveryIdentity string

func BenchmarkV1DeliveryIdentity(b *testing.B) {
	for _, tc := range []struct{ name, org, reactor string }{
		{"Reactor", "organization-9999", "mail-reactor"},
		{"ReactorUnicode", "организация", "mail:/通知"},
		{"ReactorLongTenant", strings.Repeat("组织/", 2048), "mail-reactor"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				benchmarkDeliveryIdentity, _ = ReactorIdempotencyKey(tc.org, tc.reactor, 4294967296)
			}
		})
	}
	longTimerField := strings.Repeat("世", 42) + "/:"
	for _, tc := range []struct {
		name string
		key  TimerKey
	}{
		{"Timer", TimerKey{ProducerContext: "worker.producer", OrganizationID: "org_00001", TimerID: "reschedule-trigger"}},
		{"TimerUnicode", TimerKey{ProducerContext: longTimerField, OrganizationID: longTimerField, TimerID: longTimerField}},
	} {
		claim := TimerClaim{ref: TimerRef{Key: tc.key, Generation: 4294967296}}
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				benchmarkDeliveryIdentity = claim.CommandID()
			}
		})
	}
}
