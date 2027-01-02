#!/usr/bin/env bash
# Fails if a service binary's `main.rs` uses `pending()` as its shutdown source.
# That is a future which never resolves, so the graceful-shutdown plumbing behind
# it can never fire and the process is SIGKILLed at the end of its container
# termination grace period — the defect fixed in #587. Binaries must use
# `Shutdown::install(...)` from `loom_lifecycle` instead of `pending()`.
# `.signalled()` is the right shutdown source for a binary with no external
# routing lag to wait out (engine, worker, the standalone composite's own
# main); `.draining()` (signal + any pre-drain delay) is for an HTTP
# listener's graceful-shutdown hook that must stay reachable while a
# Service's endpoints are still being withdrawn (ingest, query-api — see
# #709). The two resolve identically when the delay is zero, which is the
# binary default, so the distinction only matters for those two
# chart-configured services. A component that already takes a
# `CancellationToken` rather than a future wants `.token()` instead — e.g.
# the worker's dispatch loop — so a binary can legitimately use `.signalled()`
# for one consumer (its admin listener) and `.token()` for another.
#
# `service_runtime::serve()` legitimately uses it (it is the explicit "serve until
# the process is killed" helper, used only by test support), so the check is scoped
# to `src/services/*/src/main.rs`. It matches the bare call form as well as the
# `future::pending` path form, and the `^[^/]*` prefix keeps a `//` comment that
# merely MENTIONS the old shutdown source from tripping it — those comments are
# exactly what the fixed mains carry. Invoked by prek with the changed Rust files
# as arguments (`pass_filenames = true`).
set -euo pipefail

# Call syntax only, and only when no `/` precedes it on the line (so `// ... pending()`
# in a comment does not match).
pat='^[^/]*\bpending[[:space:]]*(::<[^>]*>)?[[:space:]]*\('

status=0
for f in "$@"; do
    case "$f" in
        src/services/*/src/main.rs) : ;;
        *) continue ;;
    esac
    if grep -nE "$pat" "$f" >/dev/null; then
        echo "error: $f calls pending() — a shutdown source that never resolves."
        echo "       use service_runtime::Shutdown::install(...) instead. .signalled()"
        echo "       suits a binary with no routing lag to wait out; .draining() suits"
        echo "       an HTTP listener with a pre-drain delay; .token() suits a"
        echo "       component that already takes a CancellationToken (see #587, #709)."
        grep -nE "$pat" "$f" | sed 's/^/         /'
        status=1
    fi
done
exit "$status"
