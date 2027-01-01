load("//platforms:defs.bzl", "RE_FIXTURE_TEST_PROPS")
load("//src:loom_rust.bzl", "loom_rust_lint")
load("//src:loom_test.bzl", "LOOM_TEST_LINT_ALLOWS")

# Single source of truth for the pinned PostgreSQL version, shared by the
# postgres http_archive/http_file pins and the managed-postgres-embed cache
# key, so a version bump can never desync the embedded bytes from the key.
PG_VERSION = "17.9.0"

# Shared macro for hermetic-fixture rust_test targets.
#
# Fixture tests boot real initdb/postgres processes, which refuse to run as root.
# While remote execution is on, the macro pins the test RUN to RE
# (`remote_execution = RE_FIXTURE_TEST_PROPS`, platforms/defs.bzl): the worker is
# the non-root `buildbuddy` user, so a root host (a cloud session) needs no
# `--config project.tests_on_re=true`, and a dev machine is not asked to boot
# every fixture's Postgres itself. The profile is None -- the test runs on the
# local executor, as every test did before -- when remote execution is off
# (`[project] remote_enabled = false`) or when `[project] local_fixture_tests =
# true` is set, so RE-less development and local debugging still work. A
# per-target `remote_execution = ...` overrides it.
# Centralising the env here means a new fixture test gets correct wiring by
# construction — there is no separate lint to forget.
#
# The $(location //src/control-plane/postgres:...) labels are absolute, so this
# produces identical env whether called from postgres/, query-api/, or worker/.

def loom_fixture_test(
        name,
        crate,
        srcs,
        crate_root,
        deps,
        minio = False,
        edition = "2024",
        env = {},
        **kwargs):
    fixture_env = {
        "POSTGRES_BIN_DIR": "$(location //src/control-plane/postgres:postgres-bin)/bin",
        "POSTGRES_LD_LIBRARY_PATH": "$(location //src/control-plane/postgres:postgres-bin)/lib:$(location //src/control-plane/postgres:libxml2)",
        # Host-stable shared dir so the fixture boot throttle's K slots are shared
        # across ALL fixture-test processes (buck2's local executor may hand each
        # action a per-action TMPDIR; keying the slot dir off that would
        # un-throttle the cross-target axis). The fixture code defaults to this
        # same literal, so a direct cargo test behaves identically. Override-safe:
        # placed before fixture_env.update(env), so a per-target `env` (and ambient
        # env) wins.
        "LOOM_PG_FIXTURE_SLOT_DIR": "/tmp/loom-pg-fixture-slots",
    }
    if minio:
        fixture_env["MINIO_BIN"] = "$(location //src/control-plane/postgres:minio-bin)"
    fixture_env.update(env)
    native.rust_test(
        name = name,
        crate = crate,
        srcs = srcs,
        crate_root = crate_root,
        edition = edition,
        env = fixture_env,
        deps = deps,
        # Same test panic-lint exemption as the loom_rust_test wrapper.
        rustc_flags = kwargs.pop("rustc_flags", []) + LOOM_TEST_LINT_ALLOWS,
        remote_execution = kwargs.pop("remote_execution", RE_FIXTURE_TEST_PROPS),
        **kwargs
    )
    loom_rust_lint(name, srcs)
