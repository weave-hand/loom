#!/usr/bin/env bash
# Model-check every TLA+ config under formal/tla/ using everystate (no JVM required).
#
# Each `<Module>[_<tag>].cfg` declares its expected outcome on line 1:
#   \* EXPECT: pass
#   \* EXPECT: violation <InvariantName>
#   \* EXPECT: liveness
#
# Usage:
#   formal/tla/check.sh [substring-filter]
#   EVERYSTATE_BIN=/path/to/everystate formal/tla/check.sh
set -euo pipefail
cd "$(dirname "$0")"

if [[ -n ${EVERYSTATE_BIN:-} ]]; then
  es="$EVERYSTATE_BIN"
elif command -v everystate >/dev/null 2>&1; then
  es="$(command -v everystate)"
else
  es="npx --yes everystate@0.4.5"
fi

filter=${1:-}
fail=0
ran=0

while IFS= read -r cfg; do
  [[ -n $filter && $cfg != *$filter* ]] && continue
  dir=$(dirname "$cfg")
  base=$(basename "$cfg" .cfg)
  module=${base%%_*}
  expect=$(head -n1 "$cfg" | sed -n 's/^\\\* EXPECT: //p')
  if [[ -z $expect ]]; then
    echo "FAIL $cfg: missing '\* EXPECT: ...' header" >&2
    fail=1
    continue
  fi
  start=$(date +%s)
  set +e
  out=$(cd "$dir" && $es -config "$base.cfg" -workers auto -deadlock "$module.tla" 2>&1)
  rc=$?
  set -e
  secs=$(($(date +%s) - start))
  states=$(printf '%s\n' "$out" | grep -Eo '[0-9,]+ distinct states found' | tail -n1 | cut -d' ' -f1 || true)
  ran=$((ran + 1))
  ok=0
  case $expect in
    pass)
      [[ $rc -eq 0 ]] && printf '%s\n' "$out" | grep -q 'No error has been found' && ok=1 ;;
    violation\ *)
      name=${expect#violation }
      printf '%s\n' "$out" | grep -Eq "Error: (Invariant|Action property) $name is violated" && ok=1 ;;
    liveness)
      printf '%s\n' "$out" | grep -q 'Error: Temporal properties were violated' && ok=1 ;;
    *)
      echo "FAIL $cfg: unknown EXPECT '$expect'" >&2 ;;
  esac
  if [[ $ok -eq 1 ]]; then
    printf 'ok   %-44s %-38s %8s states %3ss\n' "$cfg" "($expect)" "${states:-?}" "$secs"
  else
    printf 'FAIL %-44s expected %s (exit %s)\n' "$cfg" "$expect" "$rc" >&2
    printf '%s\n' "$out" | grep -E 'Error|error|violated' | head -n 10 >&2 || true
    fail=1
  fi
done < <(find . -name '*.cfg' -print | sort)

if [[ $ran -eq 0 ]]; then
  echo "no TLA+ configs matched" >&2
  exit 1
fi
if [[ $fail -ne 0 ]]; then
  echo "TLA+ model checking FAILED" >&2
  exit 1
fi
echo "all $ran TLA+ configs matched expected outcomes"
