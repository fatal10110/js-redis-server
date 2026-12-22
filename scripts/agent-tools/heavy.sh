#!/usr/bin/env bash
# Run a heavy local command (tsc, eslint, test files) under one machine-wide lock, so the
# lanes of a lanewright run never load a small box with several runs at once. Waiting for the
# lock is normal. Refuses to run, printing "### STOP", once the run that owns the current
# worktree is stopping.
set -u
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
paths=("$PWD"); for a in "$@"; do [[ "$a" == /* ]] && paths+=("$a"); done
python3 "$here/lanes_env.py" stopcheck "${paths[@]}" || exit 3
lock_dir="$(python3 "$here/lanes_env.py" tools-dir)" || exit 1
exec flock "$lock_dir/heavy.lock" "$@"
