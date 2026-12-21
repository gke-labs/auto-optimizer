---
eternal: true
verify: 'test -z "$(gofmt -l .)" && go vet ./... && go test ./...'
---
# Improve Go code reliability

Production Go code under `pkg/`, `cmd/`, and `spiffe/` handles failures,
cancellation, and restarts cleanly. Services enforce resource bounds and prevent
leaked goroutines, hung requests, and dropped errors.

Long-lived background loops and servers implement `pkg/service.Service` with a
`Run(ctx context.Context) error` method. Components register them with
`pkg/service.Manager` instead of spawning raw goroutines or adding ad-hoc
`Shutdown` or `Stop` methods. Background loops honor context cancellation and
exit cleanly on shutdown. Graceful termination on `SIGTERM` lets long-lived
RPCs and streams drain under Kubernetes `terminationGracePeriodSeconds` through
calls such as `GracefulStop`. Changes avoid adding arbitrary short
forced-shutdown timeouts around graceful termination. Changes never turn
expected graceful shutdown into a non-zero exit error solely because an active
RPC or stream is still draining.

HTTP clients and servers enforce explicit timeouts and bounded request or
response reads. Outbound HTTP clients reuse the shared `pkg/httpclient` helpers
instead of adding duplicate timeout or response-read wrappers. Callers that
bound large or unbounded command or tool output prefer spooling complete streams
to temporary files and reading bounded prefixes over buffering and truncating in
memory. Callers close and clean up files, network connections, and response
bodies reliably on both success and error paths.

Concurrency fixes prefer small `// +immutable` value structs published with
`atomic.Pointer` over adding extra mutexes when a snapshot model fits. The
`dev/linters/immutable` analyzer enforces immutability for those structs.
Changes fix state-isolation bugs structurally at the caller or harness boundary
instead of repeating per-type boilerplate across implementations. Error handling
preserves root-cause chains with `%w` when callers inspect errors. Failure paths
report diagnostics through `scoped.Log(ctx)` with structured fields.
Reconcilers, workflow steps, and file-backed state stores remain idempotent and
recover safely after crashes or partial failures.

Each change fixes a concrete reliability defect or missing safeguard confirmed
in the codebase. Every fix verifies the failure mode with deterministic tests
that run without network access or fixed sleeps. Tests follow the rules in
`AGENTS.md` and avoid thin wrapper checks, static copy assertions, or test-only
constructor seams. Changes preserve documented behavior, API contracts, and
security boundaries in `docs/design.md`. Changes avoid speculative
abstractions, style-only refactors, and local workarounds for upstream bugs in
`agent-sandbox`, `service-portals`, or `in-cluster-storage`.

Each pull request addresses one reliability issue in a single package or
component and changes at most about 200 lines including tests. Pull requests
leave `.goals/`, generated files such as `zz_generated.*.go` and `*.pb.go`, and
unrelated packages untouched.
