"""Lint and format checks as buck2 tests.

Each check is a build action that writes a report (empty when clean), so it is
cached and runs on the remote executors like any other action. A `lint_test`
then fails if a report has anything in it, printing every finding. `buck2 test
//src/...` runs them with the other tests, and the btd-driven `affected` CI job
scopes them to what a PR touches like any other test.

rustfmt and clippy are the ones from the pinned nightly (toolchains//); nothing
comes from the machine.

First-party Rust targets get a `<name>-lint` test automatically through the
wrappers in //src:loom_rust.bzl -- nothing to list by hand.
"""

_REPORT = attrs.default_only(attrs.source(default = "//tools/lint:lint_report.sh"))

def _rustfmt_report_impl(ctx: AnalysisContext) -> list[Provider]:
    rustfmt = ctx.attrs._rustfmt[DefaultInfo].default_outputs[0]
    rustc = ctx.attrs._rustc[DefaultInfo].default_outputs[0]
    out = ctx.actions.declare_output(ctx.label.name + ".txt")
    ctx.actions.run(
        cmd_args(
            ctx.attrs._report,
            out.as_output(),
            cmd_args(rustfmt, format = "{}/bin/rustfmt"),
            "--check",
            "--config-path",
            ctx.attrs._config,
            "--color",
            "never",
            ctx.attrs.srcs,
        ),
        # rustfmt is linked against the compiler's libraries.
        env = {"LD_LIBRARY_PATH": cmd_args(rustc, format = "{}/lib")},
        category = "lint",
        identifier = ctx.label.name,
    )
    return [DefaultInfo(default_output = out)]

rustfmt_report = rule(
    impl = _rustfmt_report_impl,
    attrs = {
        "srcs": attrs.list(attrs.source()),
        "_config": attrs.default_only(attrs.source(default = "root//:rustfmt.toml")),
        "_report": _REPORT,
        "_rustc": attrs.default_only(attrs.exec_dep(default = "toolchains//:rustc-dist")),
        "_rustfmt": attrs.default_only(attrs.exec_dep(default = "toolchains//:rustfmt-dist")),
    },
)

def _lint_test_impl(ctx: AnalysisContext) -> list[Provider]:
    return [
        DefaultInfo(),
        ExternalRunnerTestInfo(
            type = "lint",
            command = [cmd_args(ctx.attrs._check, ctx.attrs.reports)],
            run_from_project_root = True,
        ),
    ]

lint_test = rule(
    impl = _lint_test_impl,
    attrs = {
        "reports": attrs.list(attrs.source(), doc = "Report files; the test fails if any is not empty."),
        "_check": attrs.default_only(attrs.source(default = "//tools/lint:lint_check.sh")),
    },
)

def rust_lint(name, target, srcs):
    """`name`: a test that fails on clippy/compiler diagnostics in `target` (a
    rust_library, rust_binary or rust_test in this package) or on files in
    `srcs` that rustfmt would reformat."""
    reports = [target + "[clippy.txt]"]
    if srcs:
        rustfmt_report(name = name + "-rustfmt", srcs = srcs)
        reports.append(":" + name + "-rustfmt")
    lint_test(name = name, reports = reports)
