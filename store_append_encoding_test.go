package eventsourcing

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestAppendVersionArrayEncodingParity(t *testing.T) {
	codec := pgtype.NewMap()
	for _, mode := range []struct {
		name   string
		oid    uint32
		format int16
	}{
		{"described binary", pgtype.Int4ArrayOID, pgtype.BinaryFormatCode},
		{"described text", pgtype.Int4ArrayOID, pgtype.TextFormatCode},
		{"inferred text", 0, pgtype.TextFormatCode},
	} {
		t.Run(mode.name, func(t *testing.T) {
			compare := func(values []int, wantRangeError bool) {
				t.Helper()
				wide := make([]int64, len(values))
				for i, v := range values {
					wide[i] = int64(v)
				}
				want, oldErr := codec.Encode(mode.oid, mode.format, values, nil)
				got, err := codec.Encode(mode.oid, mode.format, wide, nil)
				if !bytes.Equal(got, want) || (err != nil) != wantRangeError || (oldErr != nil) != wantRangeError {
					t.Fatalf("for %v, []int64 encoded %x (%v), []int encoded %x (%v)", values, got, err, want, oldErr)
				}
				if wantRangeError {
					const marker = "format for _int4 (OID 1007): "
					_, oldCause, oldOK := strings.Cut(oldErr.Error(), marker)
					_, cause, ok := strings.Cut(err.Error(), marker)
					if !oldOK || !ok || cause != oldCause {
						t.Fatalf("range errors disagree: %v and %v", oldErr, err)
					}
				}
			}
			compare([]int{math.MinInt32, 0, 1, 256, math.MaxInt32}, false)
			if strconv.IntSize == 64 {
				for _, v := range []int64{math.MinInt32 - 1, math.MaxInt32 + 1} {
					compare([]int{1, int(v)}, mode.oid != 0)
				}
			}
		})
	}
}

// BenchmarkAppendParameterEncoding isolates pgx parameter preparation and
// encoding. It excludes SQL, schema validation, scans and network traffic.
func BenchmarkAppendParameterEncoding(b *testing.B) {
	for _, n := range []int{1, 4, 32, maxAppendBatchEvents} {
		events := make([]Event, n)
		for i := range events {
			events[i] = invite("reader")
		}
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			b.Run("arrays_int", func(b *testing.B) {
				benchmarkAppendArrays[int](b, events)
			})
			b.Run("arrays_int64", func(b *testing.B) {
				benchmarkAppendArrays[int64](b, events)
			})
			b.Run("arrays_int32_in_range", func(b *testing.B) {
				benchmarkAppendArrays[int32](b, events)
			})
			if n == 1 {
				b.Run("scalar", func(b *testing.B) {
					codec := pgtype.NewMap()
					buf := make([]byte, 128)
					event := events[0]
					b.ReportAllocs()
					for b.Loop() {
						encodeAppendBenchmarkParam(b, codec, buf, pgtype.TextOID, event.Type)
						encodeAppendBenchmarkParam(b, codec, buf, pgtype.Int4OID, event.SchemaVersion)
						encodeAppendBenchmarkParam(b, codec, buf, pgtype.TextOID, string(event.Payload))
						encodeAppendBenchmarkParam(b, codec, buf, pgtype.Int8OID, int64(1))
					}
				})
			}
		})
	}
}

func benchmarkAppendArrays[V int | int64 | int32](b *testing.B, events []Event) {
	codec := pgtype.NewMap()
	buf := make([]byte, 128*len(events))
	b.ReportAllocs()
	for b.Loop() {
		types := make([]string, len(events))
		versions := make([]V, len(events))
		payloads := make([]string, len(events))
		ids := make([]int64, len(events))
		for i, event := range events {
			types[i], versions[i], payloads[i], ids[i] = event.Type, V(event.SchemaVersion), string(event.Payload), int64(i+1)
		}
		encodeAppendBenchmarkParam(b, codec, buf, pgtype.TextArrayOID, types)
		encodeAppendBenchmarkParam(b, codec, buf, pgtype.Int4ArrayOID, versions)
		encodeAppendBenchmarkParam(b, codec, buf, pgtype.TextArrayOID, payloads)
		encodeAppendBenchmarkParam(b, codec, buf, pgtype.Int8ArrayOID, ids)
	}
}

func encodeAppendBenchmarkParam(b *testing.B, codec *pgtype.Map, buf []byte, oid uint32, parameter any) {
	if _, err := codec.Encode(oid, codec.FormatCodeForOID(oid), parameter, buf[:0]); err != nil {
		b.Fatal(err)
	}
}
