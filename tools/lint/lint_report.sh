#!/bin/sh
# Runs a lint command and writes what it found to a report file.
#
#   lint_report.sh REPORT command [args...]
#
# The report is empty when the command succeeds and holds its output when it
# fails. This script itself always succeeds: the report is a build output, and
# the `lint_test` that reads it (lint.bzl) is what fails. That way one
# `buck2 test` shows every finding, not just the first failing action.
report=$1
shift
"$@" >"$report" 2>&1
status=$?
if [ "$status" -eq 0 ]; then
    : >"$report"
elif [ ! -s "$report" ]; then
    echo "exited with status $status and no output: $*" >"$report"
fi
exit 0
