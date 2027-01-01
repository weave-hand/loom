# Multi-arch loom RBE image (a manifest-list / index digest). ONE digest serves
# both execution platforms: each BuildBuddy executor pulls the manifest matching
# its own arch, so only the `Arch` platform property routes an action to an
# amd64-vs-arm64 worker. After (re)publishing the image as a multi-arch manifest
# via .github/workflows/rbe-image.yml, update this single digest.
#
# This is a multi-arch index (linux/amd64 + linux/arm64), published by
# .github/workflows/rbe-image.yml. Re-publish and repin this digest to refresh
# the RBE base (design doc in git history:
# 2026-07-22-multi-arch-arm64-images-design).
_RBE_IMAGE = "docker://ghcr.io/weave-hand/loom-rbe-browser@sha256:8fe89f64f6b27bae9c3f7917eca7b86a7e3baea0abef357f7c2ca265b53b6e10"

# Base BuildBuddy RE worker properties, shared by the execution platform's
# executor config (which adds the per-arch `Arch` key) and by tests that PIN
# their run to RE via the `remote_execution` attr (see RE_TEST_PROPS).
RE_EXECUTION_PROPERTIES = {
    "OSFamily": "Linux",
    "container-image": _RBE_IMAGE,
    "dockerUser": "buildbuddy",
}

def _flag(key):
    # A config value is text, so "false" must not count as on. Unset and empty
    # (`--config project.remote_enabled=`) are off too.
    return (read_root_config("project", key, "") or "").lower() in ("true", "1", "yes")

# Read when this file loads: config cannot be read later, during analysis.
REMOTE_ENABLED = _flag("remote_enabled")
_REMOTE_ONLY = _flag("remote_only")

# `remote_execution` attr value for tests that must ALWAYS run on RE (the
# prelude turns it into the test's default executor — no
# `project.tests_on_re` needed). Today that is every python_test:
# the inplace par's shebang bakes the interpreter's absolute path from the
# par-build action's sandbox (RE), so local test execution cannot work until
# the prelude bootstrap learns a machine-independent shebang
# (fut-python-par-local-shebang). Escape hatch for RE-less environments:
# -c fbcode.disable_re_tests=True (prelude re_utils honors it). Tests run on
# amd64 (no `Arch` key → BuildBuddy's amd64 default).
RE_TEST_PROPS = {
    "capabilities": RE_EXECUTION_PROPERTIES,
    "use_case": "buck2-default",
} if REMOTE_ENABLED else None

# `remote_execution` attr value for the hermetic-fixture tests (real Postgres /
# MinIO / browser processes; see loom_fixture_test). The same RE profile while
# remote execution is on -- the worker is the non-root `buildbuddy` user, which
# initdb/postgres require, and the machine running `buck2 test` no longer boots
# dozens of Postgres instances at once. None (run locally) when remote execution
# is off, or when `[project] local_fixture_tests = true` asks for local runs,
# e.g. to attach a debugger (set it in .buckconfig.local or with --config).
RE_FIXTURE_TEST_PROPS = None if _flag("local_fixture_tests") else RE_TEST_PROPS

# Run every test on RE, not just the ones that carry their own
# `remote_execution` profile. Off by default (a developer's `buck2 test` runs
# pure-logic tests locally); CI and the cloud buck2 shim pass
# `--config project.tests_on_re=true`. It becomes the default profile of
# toolchains//:remote_test_execution -- the only lever: the prelude gives a test
# with no profile a LOCAL-ONLY executor, so `--unstable-allow-all-tests-on-re`
# (what this replaced) no longer moves anything.
TESTS_ON_RE = REMOTE_ENABLED and _flag("tests_on_re")

def _executor_config(arch):
    if REMOTE_ENABLED:

        # BuildBuddy executor selection: arm64 is served by self-hosted executors
        # in the default pool; amd64 is the managed pool. Add `Arch` to the shared
        # base props per platform.
        props = dict(RE_EXECUTION_PROPERTIES)
        props["Arch"] = arch

        return CommandExecutorConfig(
            local_enabled = True,
            remote_enabled = True,
            use_limited_hybrid = not _REMOTE_ONLY,
            remote_execution_properties = props,
            remote_execution_use_case = "buck2-default",
            remote_output_paths = "output_paths",
        )
    else:
        return CommandExecutorConfig(
            local_enabled = True,
            remote_enabled = False,
        )

def _loom_execution_platforms_impl(ctx):
    # Register both arches. buck2 picks the first platform in this list whose
    # configuration satisfies the action's exec_compatible_with: unconstrained
    # (x86) actions land on amd64; a target whose toolchain constrains exec to
    # arm64 (see the rust toolchain's exec_compatible_with) lands on arm64. Each
    # platform carries the matching `Arch` RE property.
    platforms = []
    for dep, arch in [(ctx.attrs.amd64, "amd64"), (ctx.attrs.arm64, "arm64")]:
        platforms.append(ExecutionPlatformInfo(
            label = dep.label.raw_target(),
            configuration = dep[PlatformInfo].configuration,
            executor_config = _executor_config(arch),
        ))

    return [
        DefaultInfo(),
        ExecutionPlatformRegistrationInfo(platforms = platforms),
    ]

# Aggregates the per-arch `platform()` targets into the single
# ExecutionPlatformRegistrationInfo that `.buckconfig [build] execution_platforms`
# points at. Each `amd64`/`arm64` dep supplies both its label (for the exec
# platform identity) and its cpu+os ConfigurationInfo (for exec compatibility).
loom_execution_platforms = rule(
    impl = _loom_execution_platforms_impl,
    attrs = {
        "amd64": attrs.dep(providers = [PlatformInfo]),
        "arm64": attrs.dep(providers = [PlatformInfo]),
    },
)
