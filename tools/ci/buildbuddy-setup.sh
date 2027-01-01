#!/bin/bash
# Shared per-action setup for loom's BuildBuddy Workflows CI (buildbuddy.yaml).
#
# Runs at the top of every action. BuildBuddy snapshots/reuses workflow VMs, so
# every install is existence-guarded — warm runs are near-instant. This is the DRY
# replacement for the old .github/actions/{setup-buck2,install-bsdtar} composite
# actions plus prelude submodule init: the runner checks out neither submodules nor
# the buck2 binary nor the apt packages we need.
#
# Mirrors the buck2-install logic in tools/cloud-setup.sh. The buck2 release is
# read from tools/ci/buck2-release, the single pin (kept aligned with the prelude
# submodule -- see CLAUDE.md / .gitmodules).
set -euo pipefail

BUCK2_RELEASE="$(tr -d '[:space:]' < "$(dirname "$0")/buck2-release")"
BUCK2_DIR="$HOME/.cache/loom-buck2/$BUCK2_RELEASE"
BUCK2_BIN="$BUCK2_DIR/buck2"

# 1. Packages. zstd decompresses the buck2 release; bsdtar (libarchive-tools) is
#    used by the control-plane-postgres libxml2 genrule (runs locally on the
#    runner); jq parses btd output in the affected action. Guarded — a snapshotted
#    VM that already has them skips apt entirely.
need_pkg=()
command -v zstd   >/dev/null 2>&1 || need_pkg+=(zstd)
command -v bsdtar >/dev/null 2>&1 || need_pkg+=(libarchive-tools)
command -v jq     >/dev/null 2>&1 || need_pkg+=(jq)
if [ "${#need_pkg[@]}" -gt 0 ]; then
  sudo apt-get update -y
  sudo apt-get install -y --no-install-recommends "${need_pkg[@]}"
fi

# 2. buck2 -> a version-stamped cache dir, symlinked onto the default PATH. The
#    filesystem persists across an action's steps (only the shell env does not), and
#    /usr/local/bin is on the default PATH, so later steps find buck2 without re-
#    exporting PATH. A BUCK2_RELEASE bump lands in a fresh dir; the snapshot keeps
#    prior versions warm.
if [ ! -x "$BUCK2_BIN" ]; then
  mkdir -p "$BUCK2_DIR"
  url="https://github.com/facebook/buck2/releases/download/$BUCK2_RELEASE/buck2-x86_64-unknown-linux-gnu.zst"
  curl -fsSL "$url" -o "$BUCK2_DIR/buck2.zst"
  zstd -d -f "$BUCK2_DIR/buck2.zst" -o "$BUCK2_BIN"
  chmod +x "$BUCK2_BIN"
fi
sudo ln -sf "$BUCK2_BIN" /usr/local/bin/buck2

# 3. watchman — buck2's file_watcher (.buckconfig). Must be present before any
#    buck2 invocation starts a daemon, or the daemon refuses to start.
"$(dirname "$0")/install-watchman.sh"

# 4. Prelude submodule (the runner does not check it out). Idempotent.
git submodule update --init --recursive

# NOTE: buck-out is kept warm across runs via `git_clean_exclude: [buck-out]` in
# buildbuddy.yaml — without it the runner's repo-sync `git clean -x` would delete
# buck-out while the snapshot restores the buck2 daemon, leaving the daemon pointed
# at a missing buck-out ("Failed to stat .../buck-out/v2"). Excluding it keeps the
# warm daemon + cache consistent, which is the point of VM snapshotting. So we do
# NOT kill the daemon here -- except in step 5.
buck2 --version

# 5. Disk guard. The kept buck-out only grows: a prelude/toolchain bump changes
#    every action key, so the old outputs become dead weight beside the new ones,
#    and the runner's small disk then fills mid-test ("No space left on device"
#    while materializing a test binary -- seen at 99.9% with an 18G buck-out).
#    `.buckconfig`'s clean_stale only trims outputs unused for three days, too slow
#    for that. So when the disk is already mostly full, drop buck-out (head and the
#    `affected` action's _base worktree) and start cold; everything is in the RE
#    cache, so a cold run re-downloads only what it needs. The daemon is killed
#    FIRST so it is never left pointing at a missing buck-out.
used_pct="$(df --output=pcent . | tail -1 | tr -dc '0-9')"
if [ "${used_pct:-0}" -ge 70 ]; then
  echo "disk ${used_pct}% used -- clearing buck-out for a cold start"
  base_dir="${BUILDBUDDY_CI_RUNNER_ROOT_DIR:-$PWD}/_base"
  buck2 kill || true
  if [ -d "$base_dir" ]; then ( cd "$base_dir" && buck2 kill ) || true; fi
  rm -rf buck-out "$base_dir/buck-out"
  df -h . | tail -1
fi
