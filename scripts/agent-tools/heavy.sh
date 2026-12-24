#!/usr/bin/env bash
# Run a heavy local command (tsc, eslint, test files) in one of a few machine-wide slots, so the
# lanes of a lanewright run never load a small box with many runs at once. Waiting for a slot is
# normal; stderr says how long it took. Refuses to run, printing "### STOP", once the run that
# owns the current worktree is stopping.
#
#   HEAVY_SLOTS         commands at once (default 2; 1 = one at a time)
#   HEAVY_MIN_FREE_MB   available memory without which only the first slot is given out
#                       (default 4096; the heaviest two commands measured together peaked at 2.2 GB)
#
# A run with TEST_BACKEND=real always takes the first slot: such runs use the shared probe
# servers, where two suites at once would disturb each other (profile_tests.py starts its own).
set -u
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
paths=("$PWD"); for a in "$@"; do [[ "$a" == /* ]] && paths+=("$a"); done
python3 "$here/lanes_env.py" stopcheck "${paths[@]}" || exit 3
lock_dir="$(python3 "$here/lanes_env.py" tools-dir)" || exit 1
slots="${HEAVY_SLOTS:-2}" min_free="${HEAVY_MIN_FREE_MB:-4096}"
[[ "$slots" =~ ^[1-9]$ && "$min_free" =~ ^[0-9]{1,9}$ ]] || {
  echo "heavy.sh: HEAVY_SLOTS must be 1 to 9 and HEAVY_MIN_FREE_MB a number of MB" >&2; exit 2; }
[[ "TEST_BACKEND=${TEST_BACKEND:-} $*" == *TEST_BACKEND=real* ]] && slots=1

# True when another command may start beside a running one (never where /proc is missing).
has_memory() {
  awk -v min="$1" '/^MemAvailable:/ { ok = $2 >= min * 1024 } END { exit !ok }' /proc/meminfo 2>/dev/null
}

# Slot 1 is heavy.lock, slot N heavy-N.lock. File descriptor 9 holds the lock: the command
# inherits it, so the slot is free again when the command ends, however it ends.
take_slot() {
  local i
  for ((i = 1; i <= slots; i++)); do
    ((i == 1)) || has_memory "$min_free" || return 1
    if ((i == 1)); then exec 9>>"$lock_dir/heavy.lock"; else exec 9>>"$lock_dir/heavy-$i.lock"; fi
    flock -n 9 && slot=$i && return
  done
  return 1
}

slot=0 SECONDS=0
if ! take_slot; then
  echo "(heavy.sh: waiting for a slot)" >&2
  if ((slots == 1)); then
    flock 9 && slot=1 || exit 1
  else
    until take_slot; do sleep 0.5; done
  fi
fi
echo "(heavy.sh: waited $SECONDS s for the lock, slot $slot of $slots)" >&2
exec "$@"
