#!/usr/bin/env python3
"""Run test files once per compatibility profile, several profiles at a time.

  heavy.sh python3 profile_tests.py [--real] [-p PROFILES] [-j N] FILE...

Run it from the worktree root and through heavy.sh, like every other heavy command: the whole
call takes one slot. It prints one line per profile (passed and failed counts, time) and the
details of failures only; the full output of a failed profile goes to a file it names. Exits
with 1 when a profile failed.

  (default)     TEST_BACKEND=mock, the mock of this checkout.
  --real        the real servers of probe.py. Every call starts its own plain and requirepass
                server per profile and removes them at the end, and runs the files on a server
                one after the other, as CI does. So no other run or probe can disturb a test,
                and a FLUSHALL or CONFIG SET of a test reaches nobody else.
  -p PROFILES   comma-separated profile names (default: all), "redis" or "valkey"; with --real
                also a profile with an image tag (redis-7.2@7.2.16).
  -j N          profiles at a time (default: one per CPU, at most 4; more is not faster on 4 CPUs).

Suites that need a cluster skip on --real (REDIS_STANDALONE_ONLY=1).
"""

import argparse
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import probe  # noqa: E402

# Port variable -> server arguments. Any argument makes a probe.py container a one-off of its
# owner; --port 6379 is the default port, so it changes nothing else.
SERVERS = {"REDIS_STANDALONE_PORT": "--port 6379", "REDIS_STANDALONE_AUTH_PORT": "--requirepass testpass"}
COUNTS = ("tests", "pass", "fail", "cancelled", "skipped")
DETAIL_LINES = 60


def command(files, real):
    return ["node", "--enable-source-maps", "--import", "tsx", "--no-warnings", "--test-timeout", "60000",
            "--test-reporter", "spec", *(["--test-concurrency", "1"] if real else []), "--test", *files]


def parse(output):
    """The counts of node's final summary; {} when the run ended before printing one."""
    found = {k: re.findall(rf"^ℹ {k} (\d+)$", output, re.M) for k in COUNTS}
    return {k: int(v[-1]) for k, v in found.items()} if all(found.values()) else {}


def details(output):
    """The failing tests at the end of node's report, else the last lines of the output."""
    _, mark, failing = output.rpartition("✖ failing tests:")
    lines = (failing if mark else output).strip().split("\n")
    if len(lines) <= DETAIL_LINES:
        return "\n".join(lines)
    more = f"... ({len(lines) - DETAIL_LINES} more lines)"
    return "\n".join([*lines[:DETAIL_LINES], more] if mark else [more, *lines[-DETAIL_LINES:]])


class Run:
    def __init__(self, targets, files, real):
        self.files, self.real = files, real
        self.children, self.stopped = set(), False
        # The servers are this call's own: nobody else knows their owner.
        owner = f"tests-{secrets.token_hex(4)}"
        self.containers, self.ports = [], {}
        if real:
            self.containers = [probe.container_name(image, args, owner)
                               for _, image in targets for args in SERVERS.values()]
            pool = ThreadPoolExecutor(max_workers=len(self.containers))
            self.ports = {(name, var): pool.submit(lambda i, s: probe.ensure(i, s, owner, private=True)[1], image, args)
                          for name, image in targets for var, args in SERVERS.items()}

    def profile(self, target):
        """(ok, counts, seconds of the tests, output) of one profile."""
        name = target[0]
        env = {k: v for k, v in os.environ.items() if not k.startswith(("REDIS_", "TEST_", "FORCE_COLOR"))}
        env |= {"TEST_BACKEND": "real" if self.real else "mock", "REDIS_COMPAT": name.partition("@")[0]}
        try:
            if self.real:
                env["REDIS_STANDALONE_ONLY"] = "1"
                env |= {var: str(self.ports[name, var].result()) for var in SERVERS}
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as e:
            return False, {}, 0, f"no server: {e}"
        if self.stopped:
            return False, {}, 0, "stopped"
        t0 = time.time()
        child = subprocess.Popen(command(self.files, self.real), env=env, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, encoding="utf-8", errors="replace")
        self.children.add(child)
        out = child.communicate()[0]
        counts = parse(out)
        return child.returncode == 0 and bool(counts), counts, time.time() - t0, out

    def close(self):
        """Remove the servers, also those still starting."""
        wait(self.ports.values(), timeout=30)
        probe.remove(self.containers)

    def stop(self, signum, _frame):
        """The call itself was killed: end the tests and remove the servers."""
        self.stopped = True
        for child in list(self.children):
            child.terminate()
        self.close()
        os._exit(128 + signum)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--real", action="store_true", help="on real servers instead of the mock")
    p.add_argument("-p", "--profiles", default="all")
    p.add_argument("-j", "--jobs", type=int, default=min(4, os.cpu_count() or 1), help="profiles at a time")
    p.add_argument("files", nargs="+")
    a = p.parse_args(argv)
    targets = probe.resolve_profiles(a.profiles)
    for name, _ in targets:
        if name.partition("@")[0] not in probe.PROFILES or ("@" in name and not a.real):
            p.error(f"{name} is not a compatibility profile of the {'real' if a.real else 'mock'} test runs")
    if a.jobs < 1:
        p.error("-j must be 1 or more")

    t0, failed, logs = time.time(), [], None
    run = Run(targets, a.files, a.real)
    for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(s, run.stop)
    try:
        with ThreadPoolExecutor(max_workers=a.jobs) as ex:
            for (name, _), (ok, counts, seconds, out) in zip(targets, ex.map(run.profile, targets)):
                summary = " ".join(f"{k} {v}" for k, v in counts.items()) or "no test summary"
                print(f"{name:<11} {'ok' if ok else 'FAILED':<6} {summary} ({seconds:.1f} s)", flush=True)
                if not ok:
                    logs = logs or Path(tempfile.mkdtemp(prefix="profile-tests-"))
                    log = logs / f"{name}.log"
                    log.write_text(out, encoding="utf-8")
                    failed.append((name, log, details(out)))
    finally:
        run.close()
    for name, log, text in failed:
        print(f"\n## {name} failed (full output: {log})\n{text}")
    print(f"{len(targets) - len(failed)} of {len(targets)} profiles passed in {time.time() - t0:.1f} s")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
