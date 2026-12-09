package observe

import "testing"

func BenchmarkObservabilityMicro(b *testing.B) {
	for _, mode := range []string{"Baseline", "Disabled", "Enabled"} {
		b.Run(mode, func(b *testing.B) {
			var sum, recorded int64
			var rec Recorder
			if mode == "Enabled" {
				rec = NewRecorder(func(o Observation) { _, _, _, d := o.Values(); recorded += d.EventsStaged })
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var stamp Stamp
				if mode != "Baseline" {
					stamp = rec.Start()
				}
				n := int64(i&1) + 1
				sum += n
				if mode != "Baseline" {
					rec.Emit(rec.Capture(stamp, OpAppend, OutcomeStaged, Deltas{EventsStaged: n}))
				}
			}
			b.StopTimer()
			if sum <= 0 || (mode == "Enabled" && recorded != sum) || (mode != "Enabled" && recorded != 0) {
				b.Fatal("observation checksum")
			}
		})
	}
}
