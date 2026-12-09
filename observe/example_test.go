package observe_test

import (
	"fmt"
	"github.com/stovecad/go-event-sourcing/observe"
)

func ExampleRecorder() {
	// In a real caller, stage the sample from the successful API result,
	// then finish the outer physical transaction before emitting anything.
	rec := observe.NewRecorder(func(o observe.Observation) {
		op, outcome, _, d := o.Values()
		fmt.Println(op, outcome, d.EventsStaged)
	})
	start := rec.Start()
	// A simulated successful AppendWithinTx returning two envelopes.
	sample := rec.Capture(start, observe.OpAppend, observe.OutcomeStaged, observe.Deltas{EventsStaged: 2})
	// Caller has now confirmed physical rollback (not a savepoint release).
	// Here it is simulated; the PG composition test exercises the actual DB.
	finish := rec.Capture(rec.Start(), observe.OpTxFinish, observe.OutcomeRolledBack, observe.Deltas{})
	rec.Emit(sample)
	rec.Emit(finish)
	// Output:
	// append staged 2
	// tx_finish rolled_back 0
}
