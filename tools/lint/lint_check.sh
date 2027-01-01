#!/bin/sh
# Fails if any of the given lint reports has something in it, printing them.
#
#   lint_check.sh REPORT...
status=0
for report in "$@"; do
    if [ -s "$report" ]; then
        cat "$report"
        status=1
    fi
done
exit "$status"
