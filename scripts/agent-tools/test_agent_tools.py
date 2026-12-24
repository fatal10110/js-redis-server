import json
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import probe  # noqa: E402
import profile_tests  # noqa: E402

TS = """\
import { x } from './x'

/** Doc of the constant. */
export const LIMIT = 'a;b'

export function twice(n: number): number {
  return n * 2
}

export class Session {
  private items: string[] = []

  /** Closes it. */
  close(): void {
    this.items = []
  }

  async run(arg: {
    a: number
  }): Promise<void> {
    await Promise.resolve(arg)
  }
}

export type Pair = {
  a: string
  b: string
}
"""

C = """\
static int helper(int a) {
    return a;
}

/* Main entry. */
void xreadCommand(client *c,
                  int flags) {
    if (c) {
        helper(1);
    }
}
"""


class LookTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "src").mkdir()
        (self.root / "src" / "session.ts").write_text(TS)
        self.env = dict(os.environ, LANES_ROOT=str(self.root / "lanes"))

    def tearDown(self):
        self.tmp.cleanup()

    def look(self, *specs):
        r = subprocess.run([sys.executable, str(HERE / "look.py"), "--root", str(self.root), *specs],
                           capture_output=True, text=True, env=self.env)
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout

    def test_ts_declarations(self):
        out = self.look("ts:src:LIMIT,twice,Session.close,Session.run,Pair")
        self.assertIn("== src/session.ts:3-4", out)
        self.assertIn("== src/session.ts:6-8", out)
        self.assertIn("== src/session.ts:13-16", out)
        self.assertIn("== src/session.ts:18-22", out)
        self.assertIn("== src/session.ts:25-28", out)

    def test_missing_declaration_and_range(self):
        out = self.look("ts:src/session.ts:nope", "src/session.ts:6-7")
        self.assertIn("== nope: no declaration under src/session.ts", out)
        self.assertIn("6\texport function twice", out)
        self.assertIn("7\t  return n * 2", out)

    def test_rg_paths_are_relative(self):
        out = self.look("rg:src:items", "rgl:src:Session")
        self.assertIn("src/session.ts:11:", out)
        self.assertIn("src/session.ts:1", out)

    def test_c_functions(self):
        import look
        path = self.root / "t.c"
        path.write_text(C)
        out = "\n".join(look.do_c(str(path), ["xreadCommand", "helper"], 50, "redis@x:t.c"))
        self.assertIn("== redis@x:t.c:5-11", out)
        self.assertIn("== redis@x:t.c:1-3", out)


class ProbeTest(unittest.TestCase):
    def test_reply_end(self):
        cases = [
            (b"+OK\r\n", 5),
            (b"$3\r\nabc\r\n", 9),
            (b"$-1\r\n", 5),
            (b"*2\r\n$1\r\na\r\n:1\r\n", 15),
            (b"%1\r\n+k\r\n*1\r\n_\r\n", 15),
            (b"|1\r\n+a\r\n+b\r\n:1\r\n", 16),
            (b"*-1\r\n", 5),
        ]
        for buf, end in cases:
            self.assertEqual(probe.reply_end(buf + b"+next\r\n"), end, buf)
        for partial in (b"+OK", b"$3\r\nab", b"*2\r\n$1\r\na\r\n", b">3\r\n+a\r\n"):
            self.assertIsNone(probe.reply_end(partial), partial)

    def test_frame_and_escapes(self):
        self.assertEqual(probe.frame([probe.decode("ECHO", True), probe.decode("a\\r\\x00b", True)]),
                         b"*2\r\n$4\r\nECHO\r\n$4\r\na\r\x00b\r\n")
        self.assertEqual(probe.decode("a\\rb", False), b"a\\rb")

    def test_profiles(self):
        self.assertEqual(probe.resolve_profiles("redis-7.2@7.2.16,valkey-9.0"),
                         [("redis-7.2@7.2.16", "redis:7.2.16"), ("valkey-9.0", "valkey/valkey:9.0.0")])
        self.assertEqual(len(probe.resolve_profiles("all")), 7)
        with self.assertRaises(SystemExit):
            probe.resolve_profiles("redis-5.0")

    def test_one_off_containers(self):
        self.assertTrue(probe.is_shared("redis:7.2.4", ""))
        self.assertTrue(probe.is_shared("valkey/valkey:8.1.0", " "))
        self.assertFalse(probe.is_shared("redis:7.2.16", ""))
        self.assertFalse(probe.is_shared("redis:7.2.4", "--requirepass pw"))
        self.assertIsNone(probe.one_off_note(probe.resolve_profiles("redis-7.2,valkey-9.0"), "", "wf-a"))
        note = probe.one_off_note(probe.resolve_profiles("redis-7.2,redis-8.0"), "--cluster-enabled yes", "wf-a")
        self.assertIn("probe.py down -p redis-7.2,redis-8.0 --args '--cluster-enabled yes' --owner wf-a", note)
        self.assertIn("down -p redis-7.2@7.2.16 --owner wf-a)",
                      probe.one_off_note(probe.resolve_profiles("redis-7.2@7.2.16"), "", "wf-a"))

    def test_container_names(self):
        # The shared default keeps its owner-free name (running containers are found by it).
        self.assertEqual(probe.container_name("redis:7.2.4", "", "wf-a"), probe.container_name("redis:7.2.4", ""))
        self.assertEqual(probe.container_name("redis:7.2.4", " "), probe.container_name("redis:7.2.4", ""))
        a = probe.container_name("redis:7.2.4", "--requirepass pw", "wf-a")
        b = probe.container_name("redis:7.2.4", "--requirepass pw", "review-a")
        self.assertNotEqual(a, b)
        self.assertTrue(a.startswith("wave-probe-redis-7.2.4-wf-a-"), a)
        self.assertEqual(a, probe.container_name("redis:7.2.4", " --requirepass pw ", "wf-a"))

    def test_owner_token(self):
        self.assertEqual(probe.owner_token("WF_Lane/x"), "wf-lane-x")
        with tempfile.TemporaryDirectory() as d:
            sub = Path(d) / "My Tree"
            sub.mkdir()
            with mock.patch.dict(os.environ, {"WAVE_OWNER": ""}):
                self.assertEqual(probe.owner_token(None, cwd=str(sub)), "my-tree")
            with mock.patch.dict(os.environ, {"WAVE_OWNER": "research-x"}):
                self.assertEqual(probe.owner_token(None, cwd=str(sub)), "research-x")

    def test_idle_containers(self):
        started = {"a": 0, "b": 0, "c": 5000}
        self.assertEqual(probe.idle_containers(started, {"b": 4000}, 6000, 2500), ["a"])
        self.assertEqual(probe.idle_containers(started, {}, 6000, 1000), ["a", "b", "c"])

    def test_count_connections(self):
        text = """  sl  local_address rem_address   st tx_queue
   0: 00000000:18EB 00000000:0000 0A 00000000:00000000
   1: 020011AC:18EB 010011AC:D2F4 01 00000000:00000000
   2: 020011AC:18EB 010011AC:D2F6 06 00000000:00000000
   3: 020011AC:3C3B 010011AC:18EB 01 00000000:00000000
"""
        self.assertEqual(probe.count_connections(text), 1)
        self.assertEqual(probe.count_connections(""), 0)


class StopTest(unittest.TestCase):
    """The stop signal of a lanewright run, with a stand-in for its CLI."""

    CLI = """\
const [, , , state, cmd, ...paths] = process.argv
if (cmd !== 'stopcheck' || !paths.some(p => p.startsWith(state.replace('/.lanewright', '/wf-a')))) process.exit(0)
console.log('### STOP: run r1 is stopping.')
process.exit(3)
"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.lane, self.other = self.root / "wf-a", self.root / "wf-b"
        self.run_dir = self.root / ".lanewright" / "r1"
        for d in (self.lane, self.other, self.run_dir):
            d.mkdir(parents=True)
        cli = self.root / "lw.mjs"
        cli.write_text(self.CLI)
        (self.root / ".lanewright" / "profile.json").write_text(json.dumps({"cli": str(cli)}))
        self.env = dict(os.environ, LANES_ROOT=str(self.root))

    def tearDown(self):
        self.tmp.cleanup()

    def heavy(self, cwd):
        return subprocess.run([str(HERE / "heavy.sh"), "echo", "ran"], cwd=cwd, env=self.env,
                              capture_output=True, text=True)

    def test_runs_without_a_stop(self):
        r = self.heavy(self.lane)
        self.assertEqual((r.returncode, r.stdout), (0, "ran\n"), r.stderr)

    def test_heavy_refuses_in_a_stopping_lane_only(self):
        (self.run_dir / "STOP").touch()
        r = self.heavy(self.lane)
        self.assertEqual(r.returncode, 3)
        self.assertTrue(r.stdout.startswith("### STOP"), r.stdout)
        self.assertEqual(self.heavy(self.other).stdout, "ran\n")

    def test_look_prints_the_banner(self):
        (self.run_dir / "STOP").touch()
        (self.lane / "a.txt").write_text("one\n")
        r = subprocess.run([sys.executable, str(HERE / "look.py"), "a.txt:1-1"], cwd=self.lane, env=self.env,
                           capture_output=True, text=True)
        self.assertTrue(r.stdout.startswith("### STOP"), r.stdout)
        self.assertIn("1\tone", r.stdout)

    def test_a_missing_cli_never_blocks_a_tool(self):
        (self.run_dir / "STOP").touch()
        (self.root / ".lanewright" / "profile.json").unlink()
        r = self.heavy(self.lane)
        self.assertEqual(r.stdout, "ran\n")
        self.assertIn("stop check skipped", r.stderr)


class HeavyLockTest(unittest.TestCase):
    """The slots of heavy.sh, in a directory of their own."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.procs = []

    def tearDown(self):
        (self.root / "go").touch()
        for p in self.procs:
            p.communicate(timeout=30)
        self.tmp.cleanup()

    def start(self, name, prefix=(), **env):
        """A heavy command that creates the file NAME, then runs until the file "go" exists."""
        script = f"touch {name}; until [ -e go ]; do sleep 0.05; done"
        base = {k: v for k, v in os.environ.items() if not k.startswith(("HEAVY_", "TEST_"))}
        p = subprocess.Popen([str(HERE / "heavy.sh"), *prefix, "bash", "-c", script], cwd=self.root, text=True,
                             env={**base, "LANES_ROOT": str(self.root), "HEAVY_MIN_FREE_MB": "0", **env},
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.procs.append(p)
        return p

    def started(self, name, within=20):
        deadline = time.time() + within
        while time.time() < deadline:
            if (self.root / name).exists():
                return True
            time.sleep(0.05)
        return False

    def finish(self, p):
        (self.root / "go").touch()
        return p.communicate(timeout=30)[1]

    def test_one_slot(self):
        self.start("a", HEAVY_SLOTS="1")
        self.assertTrue(self.started("a"))
        b = self.start("b", HEAVY_SLOTS="1")
        self.assertFalse(self.started("b", within=1.5))
        err = self.finish(b)
        self.assertTrue(self.started("b"))
        self.assertIn("waiting for a slot", err)
        waited = re.search(r"waited (\d+) s for the lock, slot 1 of 1", err)
        self.assertGreaterEqual(int(waited.group(1)), 1, err)

    def test_two_slots(self):
        a = self.start("a", HEAVY_SLOTS="2")
        self.assertTrue(self.started("a"))
        b = self.start("b", HEAVY_SLOTS="2")
        self.assertTrue(self.started("b"))
        c = self.start("c", HEAVY_SLOTS="2")
        self.assertFalse(self.started("c", within=1.5))
        self.assertIn("waited 0 s for the lock, slot 1 of 2", self.finish(a))
        self.assertIn("slot 2 of 2", self.finish(b))
        self.assertRegex(self.finish(c), r"waited [1-9]\d* s for the lock")
        self.assertTrue(self.started("c"))

    def test_the_first_slot_is_the_lock_of_older_copies(self):
        (self.root / ".tools").mkdir()
        self.procs.append(subprocess.Popen(["flock", str(self.root / ".tools" / "heavy.lock"), "bash", "-c",
                                            "touch old; until [ -e go ]; do sleep 0.05; done"], cwd=self.root))
        self.assertTrue(self.started("old"))
        self.start("one", HEAVY_SLOTS="1")
        self.start("two", HEAVY_SLOTS="2")
        self.assertTrue(self.started("two"))
        self.assertFalse(self.started("one", within=1))

    def test_a_second_command_needs_free_memory(self):
        self.start("a")
        self.assertTrue(self.started("a"))
        self.start("b", HEAVY_MIN_FREE_MB="999999999")
        self.assertFalse(self.started("b", within=1.5))

    def test_runs_on_the_shared_real_servers_go_one_at_a_time(self):
        self.start("a", prefix=("env", "TEST_BACKEND=real"))
        self.assertTrue(self.started("a"))
        self.start("b", TEST_BACKEND="real")
        self.start("c", prefix=("env", "TEST_BACKEND=mock"))
        self.assertTrue(self.started("c"))
        self.assertFalse(self.started("b", within=1))

    def test_exit_code_and_bad_settings(self):
        env = dict(os.environ, LANES_ROOT=str(self.root))
        run = lambda *cmd, **more: subprocess.run([str(HERE / "heavy.sh"), *cmd], cwd=self.root,  # noqa: E731
                                                  env={**env, **more}, capture_output=True, text=True)
        self.assertEqual(run("bash", "-c", "exit 7").returncode, 7)
        r = run("echo", "ran", HEAVY_SLOTS="many")
        self.assertEqual((r.returncode, r.stdout), (2, ""))


class ProfileTestsTest(unittest.TestCase):
    ONE_PROFILE_FAILS = """\
import { test } from 'node:test'
import assert from 'node:assert'
test('always passes', () => {})
test('fails on 7.2 only', () => assert.notStrictEqual(process.env.REDIS_COMPAT, 'redis-7.2'))
test('skipped', { skip: true }, () => {})
"""

    def test_mock_run_with_a_failure_on_one_profile(self):
        with tempfile.TemporaryDirectory() as d:
            file = Path(d) / "sample.test.mjs"
            file.write_text(self.ONE_PROFILE_FAILS)
            r = subprocess.run([sys.executable, str(HERE / "profile_tests.py"), "-p", "redis-6.2,redis-7.2,valkey-9.0",
                                str(file)], cwd=HERE.parent.parent, env=dict(os.environ, TMPDIR=d),
                               capture_output=True, text=True)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        rows = [line.split(" (")[0].split() for line in r.stdout.split("\n")[:3]]
        good = "tests 3 pass 2 fail 0 cancelled 0 skipped 1".split()
        self.assertEqual(rows, [["redis-6.2", "ok", *good],
                                ["redis-7.2", "FAILED", *"tests 3 pass 1 fail 1 cancelled 0 skipped 1".split()],
                                ["valkey-9.0", "ok", *good]])
        self.assertEqual(r.stdout.count("\n## "), 1)
        self.assertIn("## redis-7.2 failed (full output: ", r.stdout)
        self.assertIn("fails on 7.2 only", r.stdout)
        self.assertNotIn("always passes", r.stdout)
        self.assertIn("2 of 3 profiles passed", r.stdout)

    def test_no_summary_is_a_failure_with_the_last_lines(self):
        self.assertEqual(profile_tests.parse("SyntaxError: x\n"), {})
        out = "\n".join(f"line {i}" for i in range(100))
        self.assertTrue(profile_tests.details(out).endswith("line 99"))
        self.assertNotIn("line 0\n", profile_tests.details(out))

    def test_every_real_run_has_servers_of_its_own(self):
        targets = probe.resolve_profiles("redis-7.2,valkey-9.0")
        started, removed = [], []

        def ensure(image, args, owner, private):
            if "valkey" in image:
                raise RuntimeError("no docker")
            started.append(probe.container_name(image, args, owner))
            return started[-1], 7001 if "port" in args else 7002

        script = "console.log(process.env.REDIS_STANDALONE_PORT, process.env.REDIS_STANDALONE_AUTH_PORT)"
        with mock.patch.object(probe, "ensure", ensure), mock.patch.object(probe, "remove", removed.append), \
                mock.patch.object(profile_tests, "command", lambda files, real: ["node", "-e", script]):
            for _ in range(2):
                run = profile_tests.Run(targets, [], True)
                self.assertEqual(run.profile(targets[0])[3], "7001 7002\n")
                self.assertEqual(run.profile(targets[1]), (False, {}, 0, "no server: no docker"))
                run.close()
        self.assertEqual(len(set(started)), 4)  # two runs share no server
        self.assertNotIn(probe.container_name(targets[0][1], ""), started)  # nor one of other agents' probes
        self.assertEqual([len(names) for names in removed], [4, 4])
        self.assertLessEqual(set(started), {n for names in removed for n in names})
        # Several files on one server run one after the other.
        self.assertIn("--test-concurrency", profile_tests.command(["a"], True))
        self.assertNotIn("--test-concurrency", profile_tests.command(["a"], False))


if __name__ == "__main__":
    unittest.main()
