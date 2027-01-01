"""Wrappers for first-party Rust targets: each gets a `<name>-lint` test.

`load("//src:loom_rust.bzl", "rust_binary", "rust_library", "rust_test")` at the
top of a BUCK file and the existing `rust_*(...)` calls keep working unchanged.
Every target then also declares `<name>-lint`, a test that fails on clippy
diagnostics in the target or on sources rustfmt would reformat (see
//tools/lint:defs.bzl). `buck2 test //src/...` therefore lints exactly the Rust
targets that exist -- there is no list to keep in sync, and a new crate is
covered by construction.

`rust_test` additionally carries the test-only panic-lint exemption
(`LOOM_TEST_LINT_ALLOWS`, see //src:loom_test.bzl).
"""

load("@prelude//rust:cargo_package.bzl", _cargo = "cargo")
load("//src:loom_test.bzl", "LOOM_TEST_LINT_ALLOWS")
load("//tools/lint:defs.bzl", "rust_lint")

def _own_sources(srcs):
    # Only files checked in to this package: a generated source (a target
    # label) is not ours to format.
    return [s for s in srcs if type(s) == "string" and not s.startswith(":") and "//" not in s]

def loom_rust_lint(name, srcs):
    """Declares `<name>-lint` for the Rust target `name` in this package."""
    rust_lint(name = name + "-lint", target = ":" + name, srcs = _own_sources(srcs))

def rust_library(name, srcs = [], **kwargs):
    native.rust_library(name = name, srcs = srcs, **kwargs)
    loom_rust_lint(name, srcs)

def rust_binary(name, srcs = [], **kwargs):
    native.rust_binary(name = name, srcs = srcs, **kwargs)
    loom_rust_lint(name, srcs)

def rust_test(name, srcs = [], rustc_flags = [], **kwargs):
    native.rust_test(
        name = name,
        srcs = srcs,
        rustc_flags = rustc_flags + LOOM_TEST_LINT_ALLOWS,
        **kwargs
    )
    loom_rust_lint(name, srcs)

def _cargo_rust_library(name, srcs = [], **kwargs):
    _cargo.rust_library(name = name, srcs = srcs, **kwargs)
    loom_rust_lint(name, srcs)

def _cargo_rust_binary(name, srcs = [], **kwargs):
    _cargo.rust_binary(name = name, srcs = srcs, **kwargs)
    loom_rust_lint(name, srcs)

# Drop-in for the prelude's `cargo` struct (cargo_package.bzl), for the few
# crates that use `cargo.rust_library` / `cargo.rust_binary`.
cargo = struct(
    rust_binary = _cargo_rust_binary,
    rust_library = _cargo_rust_library,
)
