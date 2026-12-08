# DX-02C lifecycle probe (test-only, not public API)

Candidate protocol: caller cancels and joins its workers, releases all
borrowed connections, closes Rows and ends transactions; bounded app cleanup
runs first. Start fixture pool.Close in one goroutine, wait on a completion
channel with an explicit independent deadline. On completion only, connect
with a separate guarded admin connection and verify schema ownership marker
and role before qualified known-object RESTRICT cleanup. If the deadline
fires, fail the test with safe fixture ID; do not drop schema or pretend
Close stopped. The goroutine may remain blocked until the borrower releases.
A process-level test deadline and disposable instance are the outer failure
boundary. Never terminate a backend or elevate privileges. No guarantee
against arbitrary caller goroutines or code that ignores context.

Setup: random schema and marker in the same physical transaction; register
cleanup before setup COMMIT. Known failure/collision cannot authorize another
schema; cleanup checks exact marker and owner and refuses live sessions.
After unknown outcome, independent guarded connection reads the marker; if
owned, perform bounded RESTRICT cleanup only after setup connection is closed
and pool drain confirmed. Otherwise retain/fail closed. No raw DSN/error
logging. Test-only probe uses a tiny known table to isolate lifecycle, not the
full migrations or Store/Projector/Reactor matrix.

Three real subprocess cases: normal releases borrowed resource then Close
and guarded teardown, intentional borrowed-resource leak causes nonzero
exit and retained schema (parent checks after child exit then reclaims only
its owned fixture if no tagged sessions remain), physical setup COMMIT +
synthetic response loss followed by independent readback/guarded teardown
and nonzero setup failure. Parent bounds child lifetime, checks failure
markers, verifies durable absence/presence. No claim that a timed-out Close
returns, nor that network loss is actually injected. Child process exit,
not timeout, terminates its own leaked client resources. If child timeout,
wrong marker or sessions remain, retain schema and discard dedicated DB.

No public Open implemented. Review protocol and evidence before any public
API or full matrix. If caller lifecycle contract and bounded failure path
are not accepted, ship a tested recipe instead. Research test-only candidate,
not part of v0.2.0.
