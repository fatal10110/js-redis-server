---
name: redis-implement
description: >
  Implement a fatal10110/js-redis-server issue: pin the real Redis / Valkey behavior per
  compatibility profile with probes, design the change, write the failing test first, verify in
  scope, document it and open the PR. Followed by lanewright's implementation agents; also for a
  single issue ("implement #123", "fix issue 123"). Not for reviewing a PR.
---

# Implementing a js-redis-server issue

The project goal is a mock that answers exactly like the real server of the selected
compatibility profile, byte for byte on the wire. Every behavior claim is settled by a real
server, never by memory of Redis or by what the issue text says.

Tools (`scripts/agent-tools/`; a lanewright lane calls them by the absolute path its prompt gives):
`probe.py` (exact replies of real servers), `look.py` (batched code and server-source lookups),
`heavy.sh` (at most two heavy local commands at a time), `profile_tests.py` (test files once per
profile, on the mock or, with `--real`, on real servers).

Priorities: the library stands in for Redis/Valkey in CI and tests. Functional parity and
per-version compatibility come first. Memory use, buffer retention, throughput and other
production hardening come last: do them only when cheap or when they would make a test run hang
or blow up, and never trade parity for them.

## 1. Pin the target behavior

- Read each issue and its comments once (`gh api repos/fatal10110/js-redis-server/issues/<n>` and
  `.../issues/<n>/comments`), or the lane brief that already holds them.
  Later comments often narrow or re-scope the body ("Still open: ..."); they win.
- Check the gap still exists on `origin/main`: reproduce it on the mock first (a failing test is
  the reproduction, see 3).
- Capture the real replies for every profile the issue touches with `probe.py run` (default: all
  seven profiles). Probe the edge cases too: wrong arity, wrong type, missing key, empty
  collections, RESP2 and RESP3 (`--resp 3`), inside MULTI, from a script
  (`EVAL "return redis.pcall(...)" 0`). Note where versions differ.
- Explain each difference from the server source at the version tags (`look.py
  redis@<tag>:src/<file>.c:fn:<function>`), so the gate lands on the release that changed it,
  not on the nearest profile you happened to probe. Profiles pin exact versions
  (`src/core/compatibility/profile.ts`): redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0, valkey 8.0.0,
  9.0.0.
- An issue already fixed on main, or stale: no code; comment the evidence (main SHA, file:line,
  the PR that fixed it) and close it as completed; leave it out of "Closes".

## 2. Design the change

- Read docs/ARCHITECTURE.md for the area you touch. Commands are pure `(args, ctx) => RedisResult`
  definitions (`src/commands/`), parsed through `schema` (`src/core/command-schema.ts`); routing,
  queueing and policies live in `src/core/` (executor, `execution-policies/`, `client-session.ts`);
  data in `src/state/`; the wire in `src/core/transports/`.
- Version differences are feature gates: add a `FeatureId` with its first redis / valkey version
  in `src/core/compatibility/feature-gates.ts` and test it with `ctx.server.profile.has(...)`.
  Never compare version strings in command code.
- A fixed message used from more than one place, or worded per profile, is a factory on the
  `errors` object (`src/core/redis-error.ts`); keep subclasses to the cases AGENTS.md lists.
- A new command follows AGENTS.md "Adding New Commands" (schema-derived arity, key specs from the
  captured command table via `scripts/capture-command-table.ts`, registration in
  `src/commands/index.ts`).
- Prefer the smallest change that makes every probed row match. Do not refactor beyond the lane.
  Performance is not a goal; correctness and Redis fidelity are.

## 3. Tests first

- Write the failing test before the fix, at the right tier (AGENTS.md "Client API Preference"):
  typed ioredis / node-redis client methods for client-visible behavior; `tests-integration/raw-tcp/`
  for exact bytes, protocol and wording; `tests-integration/compatibility/` for anything that
  varies by profile (expectations follow `REDIS_COMPAT` through `activeProfile`, so the same file
  runs against real servers of every version); `tests/` for pure units.
- Keys are unique per run (`randomKey()`); never assert on DBSIZE or a fixed key name. Cross-slot
  probes use `keyInAnotherSlot`.
- Prove each new integration test both ways: red on the mock before the fix, green on the mock
  after it, and green against the real server of each profile it covers:
  `heavy.sh python3 scripts/agent-tools/profile_tests.py --real [-p <profiles>] <files>`. It
  starts plain and requirepass servers of its own and removes them. `needsCluster` tests skip
  there: cluster suites run against real 8.0 only, in CI.
- Containers you start, you remove: a `probe.py run/up` with `--args` or `PROFILE@TAG` starts
  one-off containers of your own (owner: your worktree's name) and prints the
  `probe.py down -p ... --args ... --owner ...` line that removes them; run it once you are done
  with them and before you return. Leave the shared default containers (pinned versions, no
  `--args`) running.
- A test fixed by your change that is listed in `tests-integration/socketless/known-gaps.ts` must
  leave that list (the list is strict).
- Put new tests in new or small files where you can, to avoid conflicts with other lanes.

## 4. Verify (scoped; CI runs everything)

All through `heavy.sh` (it runs at most two heavy commands at once; waiting for a slot is normal):
- `npx tsc --noEmit`, `npx eslint <changed files>`, `npx prettier --check <changed files>`;
- the unit suite (`node --import tsx --no-warnings --test-timeout 60000 --test "./tests/**/*.test.ts"`, about 20 s);
- the integration files you added or changed, plus the files covering the code you touched,
  with `TEST_BACKEND=mock`, and under each profile you gated with
  `python3 scripts/agent-tools/profile_tests.py [-p <profiles>] <files>` (never a loop over the profiles);
- the real-server runs above for your new integration tests.
Never run the whole `test:integration:*` suites or anything against the shared docker-compose
stack (`clean:redis`, `test:integration:real*`): CI does that, and the stack is shared. CI's
`compatibility-real` job runs the compatibility and raw-tcp suites against a real server of every
profile, so a wrong expectation fails there: find it locally first.

## 5. Document and open the PR

- Never edit `CHANGELOG.md`: only the release PR does, from the merged PRs. The PR's
  Summary is its source, so name every user-visible change there (what now matches real Redis, per
  version) and mark breaking ones as CONTRIBUTING.md says.
- Update the page that describes what you changed:
  - `docs/COMMANDS.md`: a new command or option, and a "Differences from real Redis" entry your
    fix closes or narrows;
  - `docs/PROFILE-DIFFERENCES.md`: behavior that differs between profiles;
  - `docs/API.md`: exported functions, options and the CLI; `docs/TESTING.md`: the test mock;
    `docs/SOCKETLESS-MOCKS.md`: the client mocks and their known gaps;
  - `docs/ARCHITECTURE.md`: structure; `docs/TEST-INTEGRATION.md`: the test harness.
  Keep their style: short entries in plain English that say what a user sees, no history of the fix.
- Commit message: `fix: <what now matches> (#n, #m)` (or `feat:` / `refactor:` / `test:` /
  `docs:`), a body explaining the behavior per version and how it was verified, then a blank line
  and the Co-Authored-By trailer (a lane's instructions name it).
- Push the branch and open ONE ready-for-review PR into main (`gh api
  repos/fatal10110/js-redis-server/pulls -f title=... -f head=<branch> -f base=main -F
  body=@<file>`). Body sections: Summary (behavior per profile, what changed),
  Verification (the probes and real-server runs, with versions; the scoped tests you ran; "full
  suite: CI"), Decisions (where an issue offered options), Follow-ups (filed issues), then one
  `Closes #n` line per fully resolved issue and `Part of #n` for partial ones, and last
  `🤖 Generated with [Claude Code](https://claude.com/claude-code)`. No model names anywhere.
- Out-of-scope gaps you find: search open issues first (`gh api -X GET search/issues -f
  q='repo:fatal10110/js-redis-server is:issue is:open <terms>'`), amend a matching one with a comment, else file a new issue with
  real-server evidence and acceptance criteria, in the style of the existing issues.
