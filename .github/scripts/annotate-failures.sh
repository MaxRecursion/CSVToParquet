#!/usr/bin/env bash
# Writes the failing part of a CI log as one error annotation, so a pull request's checks show it without the job log.
# usage: annotate-failures.sh <title> <log file> <grep -E pattern>
set -euo pipefail
title=$1 log=$2 pattern=$3
[ -f "$log" ] || exit 0
excerpt=$(grep -E -A 12 -e "$pattern" "$log" | head -n 150 || true)
[ -n "$excerpt" ] || excerpt=$(tail -n 60 "$log")
# Workflow commands need %, CR and LF escaped.
message=$(printf '%s\n' "$excerpt" | tr -d '\r' | sed 's/%/%25/g' | awk '{ printf "%s%%0A", $0 }')
printf '::error title=%s::%s\n' "$title" "$message"
