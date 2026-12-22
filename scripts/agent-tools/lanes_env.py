#!/usr/bin/env python3
"""Where the agent tools keep shared files, and the stop signal of a lanewright run.

Lane worktrees, the run state and the tools' locks and caches live in <checkout>-worktrees, next
to the primary checkout ($LANES_ROOT overrides it). .lanewright/profile.json relies on the same
lanewright defaults (worktrees <root>-worktrees, state <worktrees>/.lanewright): change both
together.

  lanes_env.py tools-dir           print (and create) the directory of the tools' locks
  lanes_env.py stopcheck PATH...   print "### STOP ..." and exit 3 when a path lies in a lane or
                                   review worktree of a run that is stopping
"""

import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def lanes_root():
    explicit = os.environ.get("LANES_ROOT")
    if explicit:
        return Path(explicit).resolve()
    # The common git dir belongs to the primary checkout, whichever worktree this file is in.
    r = subprocess.run(["git", "-C", str(HERE), "rev-parse", "--path-format=absolute", "--git-common-dir"],
                       capture_output=True, text=True)
    main = Path(r.stdout.strip()).parent if r.returncode == 0 else HERE.parent.parent
    return main.with_name(main.name + "-worktrees")


ROOT = lanes_root()
STATE = ROOT / ".lanewright"
TOOLS_DIR = ROOT / ".tools"
SRC_CACHE = ROOT / ".cache" / "src"


def stop_banner(paths):
    """'### STOP ...' when a path lies in a worktree of a run that is stopping, else ''.

    Lets tools an agent runs anyway (heavy.sh, look.py, probe.py) carry the stop signal, so no
    agent spends a turn of its own checking for it.
    """
    if not any(STATE.glob("*/STOP")):
        return ""
    try:
        cli = json.loads((STATE / "profile.json").read_text(encoding="utf-8"))["cli"]
        r = subprocess.run(["node", cli, "--state", str(STATE), "stopcheck", *(os.path.abspath(p) for p in paths if p)],
                           capture_output=True, text=True, timeout=30)
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as e:
        print(f"(stop check skipped: {e})", file=sys.stderr)
        return ""
    if r.returncode not in (0, 3):
        print(f"(stop check failed: {(r.stderr or r.stdout).strip()[-200:]})", file=sys.stderr)
    return r.stdout.strip() if r.returncode == 3 else ""


def main(argv):
    if argv == ["tools-dir"]:
        TOOLS_DIR.mkdir(parents=True, exist_ok=True)
        print(TOOLS_DIR)
        return 0
    if argv[:1] == ["stopcheck"] and len(argv) > 1:
        banner = stop_banner(argv[1:])
        if banner:
            print(banner)
        return 3 if banner else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
