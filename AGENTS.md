# AGENTS.md

This file provides guidance to Codex (Codex.ai/code) when working with code in this repository.

## Development Commands

### Testing

```bash
# Run unit tests (all tests in tests/ directory)
npm test

# Run integration tests with mock backend (uses ioredis-mock)
npm run test:integration:mock

# Run integration tests with real Redis backend (requires Redis cluster)
npm run test:integration:real

# Run all tests (unit + both integration test suites)
npm run test:all

# Run a single test file
node --enable-source-maps --import tsx --no-warnings --test-timeout 60000 --test ./tests/path/to/test.test.ts

# Run integration tests sequentially (needed for real Redis backend)
TEST_BACKEND=real node --enable-source-maps --import tsx --no-warnings --test-concurrency 1 --test-timeout 30000 --test ./tests-integration/**/*.test.ts
```

Every `test*` npm script passes `--test-timeout` (60s; 30s for the real backend) to bound hung tests (#454). What that guarantees depends on the Node version:

- **Node 22:** the timeout bounds each test *file*. The file's child process is killed, so the run always moves on, but only the file is named. If you want a hang to name the test, give that test its own `{ timeout }`. That timer runs in-process, so it names an async hang but not a blocked main thread.
- **Node 24:** the timeout is enforced inside the test file's own process. A timed-out test is named, but the run can still stall in two cases: the test leaks a ref'd handle (socket, timer), or the main thread itself is blocked (a sync loop, or a V8 deadlock like nodejs/node#54918). In both cases the process never exits, and the CI job's `timeout-minutes` is the only backstop.

Don't add `--test-force-exit`: on Node 22 under macOS it drops whole files from the report.

### Building & Running

```bash
# Build TypeScript to JavaScript
npm run build

# Start the server (builds first)
npm start

# Lint code
npm run lint

# Format code with Prettier
npm run format

# Clean Redis data (useful between integration test runs)
npm run clean:redis
```

## Architecture Overview

For full diagrams and a request-lifecycle walkthrough, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — keep it in sync with any structural change.

### Core Architecture Pattern

Redis-compatible server (standalone + cluster modes) built as a layered pipeline. The **same** `CommandExecutor` pipeline drives standalone mode, cluster mode, `MULTI`/`EXEC` transactions, and Lua `EVAL` alike, so routing, queueing, and command semantics never diverge:

1. **Transport Layer** - Frames RESP bytes on/off the wire (`SocketConnectionTransport` over a `net.Socket`, or over one end of a `stream.duplexPair()` for the socketless path)
2. **Session Layer** - Per-connection state: selected DB, RESP version, transaction queue, `WATCH`ed keys (`ClientSession`)
3. **Execution Layer** - Looks up commands, parses args, extracts routing keys, runs composable policies (`CommandExecutor`, `CommandRegistry`, `ExecutionPolicy`)
4. **Command Layer** - Pure `(args, ctx) → RedisResult` implementations grouped by data type ([src/commands/](src/commands/))
5. **State Layer** - In-memory keyspace, mutation events, cluster topology, script cache, pub/sub ([src/state/](src/state/))

### Key Components

#### 1. RedisServerState & RedisDatabase ([src/state/server-state.ts](src/state/server-state.ts), [src/state/database.ts](src/state/database.ts))

- `RedisServerState` owns one or more `RedisDatabase` instances plus server-wide state: cluster topology, Lua script cache, pub/sub broker
- Each `RedisDatabase` owns its keyspace directly: a `Map<keyId, KeyspaceEntry>` of byte-safe `Buffer` keys → typed `RedisDataValue`s with an optional `expiresAt`. [src/state/keyspace.ts](src/state/keyspace.ts) holds only the data-model types (`KeyspaceEntry`, `SetOptions`, `ExpirationState`, `KeyspaceMutationTracker`)
- Expiration is lazy — `getLiveEntry` evicts expired keys on read and emits an `evict` mutation event so `WATCH` sees expiry like a real delete
- Reads come in two forms (#690). `read*()` (`read`, `readString`, `readHash`, ..., `readEntries`) hands out the stored value itself, typed read-only (`StoredView`): commands use it, and must finish with it before they write to the key or `await`. `get*()` and `entriesSnapshot()` return a private deep copy. A stored `Buffer` is never changed in place, because a queued reply may still hold it: a command that edits bytes (SETBIT, SETRANGE, PFADD, ...) edits a copy and stores that
- A stored sorted set's `members` Map is written only through `setZsetMember()` / `deleteZsetMember()` ([src/state/zset-order.ts](src/state/zset-order.ts)), which keep the rank order `getSortedMembers()` returns in step (#690). That array is the kept one: copy what you need before writing to the set
- Every mutation flows through `RedisMutationBus` ([src/state/mutation-events.ts](src/state/mutation-events.ts)), which gives each subscriber its own copy of the event (a write's value is cloned lazily, on the subscriber's first read). Global listeners (`KeyspaceNotifier`, wired in `RedisServerState` and a no-op until `notify-keyspace-events` is set) see every event; per-key listeners (`WATCH`, blocked clients) see only modified-key events, never a `notify`-only one — matching real Redis, which keeps `signalModifiedKey` and `notifyKeyspaceEvent` independent (#379)
- `FLUSHALL`/`FLUSHDB` clear keyspace data but **not** the script cache — only `SCRIPT FLUSH` does

#### 2. CommandExecutor & ExecutionPolicy ([src/core/command-executor.ts](src/core/command-executor.ts), [src/core/execution-policies/](src/core/execution-policies/))

- `CommandExecutor.plan()` resolves a `CommandDefinition` from the `CommandRegistry`, parses raw `Buffer` args through the command's `schema`, and extracts routing keys via `definition.keys(args)` — producing a shared `CommandPlan`
- `executePlan` is the normal async path (supports async commands); `executePlanSync` is a synchronous path used only by the Lua runtime for `redis.call`/`redis.pcall` — same registry/policies, and rejects anything that tries to go async
- An `ExecutionPolicy` guards every command with a single optional `beforeExecute` hook, which can short-circuit execution (queue/redirect/reject)
- `TransactionPolicy` ([src/core/execution-policies/transaction-policy.ts](src/core/execution-policies/transaction-policy.ts)) is always appended last; `ClusterPolicy` ([src/core/execution-policies/cluster-policy.ts](src/core/execution-policies/cluster-policy.ts)) is prepended only for cluster nodes — order matters because cluster routing must validate (and possibly redirect/reject) **before** a command is queued into a transaction
- There is no separate "cluster commander" type — cluster mode is the same `Resp2Server` + `CommandExecutor`, configured with one extra `CLUSTER` command and a `ClusterPolicy` bound to that node's id ([src/cluster.ts](src/cluster.ts))

#### 3. Command Architecture ([src/commands/](src/commands/))

Commands are grouped by Redis data type/concern: `strings`, `hashes`, `lists`, `sets`, `zsets`, `keys`, `scan`, `scripts`, `transactions`, `connection`, `cluster`, `introspection`. Each is a `CommandDefinition` ([src/core/command-definition.ts](src/core/command-definition.ts)) built via `defineCommand`:

```typescript
interface CommandDefinition<TArgs> {
  readonly name: string
  readonly schema: CommandSchema<TArgs> // arity/syntax — single source of truth, parsed via `t`
  readonly flags: readonly CommandFlag[] // 'readonly' | 'write' | 'transaction' | 'noscript' | ...
  keys(args: TArgs): readonly Buffer[] // routing keys for cluster slot calculation
  execute(
    args: TArgs,
    ctx: RedisExecutionContext,
  ): RedisResult | Promise<RedisResult>
}
```

Commands are pure `(args, ctx) → RedisResult` — they never touch the transport. That is what lets the _exact same_ command run standalone, inside a cluster node, inside `MULTI`/`EXEC`, and inside a Lua script without rewrites.

#### 4. Data Structures ([src/state/data-types.ts](src/state/data-types.ts))

`RedisDataValue` is a typed union: `string`, `hash`, `list`, `set`, `zset`, `stream` (stream values store entries, generated/deleted ID metadata, consumer groups, pending-entry lists, and consumer idle metadata).

#### 5. Transaction Support (MULTI/EXEC/WATCH)

- `ClientSession` ([src/core/client-session.ts](src/core/client-session.ts)) tracks transaction mode, queues already-parsed `CommandPlan`s, and replays them through the normal `executePlan` path on `EXEC`
- `TransactionPolicy` intercepts queued commands in `beforeExecute` and replies `+QUEUED` — parsing and key-extraction (and therefore early `CROSSSLOT`/`MOVED` errors) happen at **queue time**, not at `EXEC` time
- `WATCH` subscribes to per-key mutation events on the database; any write/delete/evict on a watched key marks the session dirty, checked via `isWatchDirty()` before `EXEC` runs the queue
- In cluster mode, the slot of the _first_ keyed command queued is pinned per-session so every subsequent queued command must hash to the same slot
- `DISCARD` cancels a transaction; `EXECABORT` is returned if the queue itself is dirty. Only what Redis's `processCommand` refuses dirties it: an unknown command or subcommand, or an argument count the command table rejects, from 7.0 the real `container|subcommand` entry's (`CommandExecutor.planForQueue`, `containerSubcommandArity`). Any other error the parser raises is the command's own argument check, so the command is queued as a plan carrying `deferredError` (raised after the policy chain at EXEC) and routed by the keys Redis's `getKeysFromCommand` finds in the raw arguments — the command's getkeys procedure (`CommandDefinition.rawKeys`) else the legacy key range (`src/core/key-specs.ts`)

#### 6. Integration Test Backends

The integration test suite supports three backends via `TEST_BACKEND` (see [tests-integration/test-config.ts](tests-integration/test-config.ts)):

- `mock` (default): spins up an in-process mock cluster via `createRedisCluster` — fast, no external dependencies
- `real`: uses an actual Redis cluster (validates real-world compatibility)
- `socketless`: runs the `ioredis/` and `node-redis/` suites against the socketless client mocks (`createIoredisMock`, `createNodeRedisMock`) via `npm run test:integration:socketless`. Cases they cannot pass yet are listed in [tests-integration/socketless/known-gaps.ts](tests-integration/socketless/known-gaps.ts), which is strict: delete an entry when a fix makes its test pass (see [docs/TEST-INTEGRATION.md](docs/TEST-INTEGRATION.md#socketless-backend))

Integration tests live in [tests-integration/](tests-integration/) with subdirectories for `ioredis/` and `node-redis/` clients.

**Key isolation is mandatory.** The real backend is a long-lived, shared Redis cluster that is *not* flushed between test files, so every key a test touches must be unique per run — derive it from `randomKey()` ([tests-integration/utils.ts](tests-integration/utils.ts)), either per test (`const tag = \`{feature:${randomKey()}}\``) or via a file-level `const RUN = randomKey()`. Never assert on a fixed literal key name, never assume a key is absent at start, and never assert on total `DBSIZE` (other suites' keys — including ones expiring mid-test — make it drift); count the suite's own keys with `assertKeyCount` / `assertNodeRedisKeyCount` instead. The suite must pass twice in a row with no flush in between (#420).

**Cross-slot probes pin both slots.** A test asserting `CROSSSLOT` needs two keys that genuinely hash apart. Two independently random hash tags collide about 1 run in 16384, so build the second key with `keyInAnotherSlot(first, () => ...)` (or keep fixed literals, as `ioredis/string/core.test.ts` does) rather than drawing both at random.

`npm run clean:redis` flushes every endpoint the real backend uses via [scripts/flush-redis.ts](scripts/flush-redis.ts) (ioredis, no `redis-cli` needed) and **exits non-zero** unless every one of them is *demonstrably* empty afterwards (#395). It never infers success from a command not erroring. `REDIS_CLUSTER_PORTS` are *seeds* — the harness's cluster clients discover every node from any one of them — so the flush reads `CLUSTER NODES` and covers the whole topology it finds, treating a listed-but-unreachable node as a failure rather than skipping it; flushing only the listed ports would leave unlisted masters full while exiting 0. Masters are re-checked with `DBSIZE`, replicas — which refuse `FLUSHALL` with `-READONLY` while potentially holding a stale keyspace — must belong to a master this run flushed and must themselves reach `DBSIZE 0`, and every cluster node must report `cluster_state:ok`, since `FLUSHALL`/`DBSIZE` are keyless and answer normally on a cluster whose next keyed command would return `-CLUSTERDOWN`. Endpoints come from [tests-integration/redis-endpoints.ts](tests-integration/redis-endpoints.ts), shared with the harness so the two cannot disagree about which nodes exist.

**One real-backend run per stack.** Because `test:integration:real*` flushes first, two concurrent runs against the same docker-compose stack would wipe each other's keys. `clean:redis` therefore takes a run lock (a named client connection on every endpoint) before it flushes, and refuses with a non-zero exit while another run holds it; the `test:integration:real*` scripts hold the lock until the suite exits (`flush-redis.ts -- <command>`, #542, see [docs/TEST-INTEGRATION.md](docs/TEST-INTEGRATION.md#the-run-lock)). A concurrent run (another worktree, checkout or agent) starts its own stack: set `COMPOSE_PROJECT_NAME`, `REDIS_CLUSTER_PORT_RANGE` (six consecutive ports, `first-last`), `REDIS_STANDALONE_PORT` and `REDIS_STANDALONE_AUTH_PORT` — `docker-compose.test.yml`, the harness and `clean:redis` all read them — then `docker compose -f docker-compose.test.yml up -d --wait` (see [docs/TEST-INTEGRATION.md](docs/TEST-INTEGRATION.md#running-a-private-stack)).

### Concurrency Model

Each `RedisServerState` owns one `SerialTurnQueue` ([src/core/turn-queue.ts](src/core/turn-queue.ts)) shared by all its databases. Every `session.execute()` waits for a turn before reaching the executor, so commands run to completion one at a time across every database — mirroring single-threaded Redis semantics (each cluster node has its own state, hence its own queue). `RedisExecutionContext` carries a `park` handler ([src/core/redis-context.ts](src/core/redis-context.ts)) so a command can release the single server-wide turn while waiting on something and re-acquire one with priority once it resolves. The blocking commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZMPOP`, `XREAD BLOCK`, ...) park this way, so a waiter on any database never stalls sessions on the others.

### Type System

Core protocol/result types live in [src/core/redis-value.ts](src/core/redis-value.ts) and [src/core/redis-result.ts](src/core/redis-result.ts):

- `RedisValue` - protocol-agnostic reply union (`simple-string`, `bulk-string`, `integer`, `array`, `map`, `error`, ...), encoded to RESP2/RESP3 wire bytes by [src/core/resp-encoder.ts](src/core/resp-encoder.ts)
- `RedisResult` - command outcome wrapper returned by `execute()`
- Server-initiated frames (pub/sub messages, `MONITOR` lines) are not a result type: commands enqueue them on the session push queue (`ClientSession.enqueuePush`), which the transport adapter writes between replies
- `CommandDefinition` / `CommandPlan` / `CommandSchema` - command shape, parsed invocation, and arg-parsing ([src/core/command-definition.ts](src/core/command-definition.ts), [src/core/command-schema.ts](src/core/command-schema.ts))
- `RedisExecutionContext` - per-call context (`db`, `server`, `session`, `executor`, `signal`, `park`) ([src/core/redis-context.ts](src/core/redis-context.ts))

### Error Handling

Custom errors in [src/core/redis-error.ts](src/core/redis-error.ts), all extending `RedisCommandError`:

- `UnknownRedisCommandError` - command not found
- `RedisMovedError` - cluster redirect (`-MOVED` response)
- `RedisCrossSlotError` - cross-slot operation in cluster mode (`-CROSSSLOT`)
- `RedisClusterDownError` - slot unassigned (`-CLUSTERDOWN`)
- `WrongNumberOfArgumentsError` - arity error, `WrongTypeRedisError` - `-WRONGTYPE` from the state layer, `NoAuthError` - `-NOAUTH` from `AuthPolicy`, `ExecCommandAbortError` - `-EXECABORT` for a malformed `EXEC`
- The rule for keeping a subclass: code tells it apart with `instanceof` (`WrongNumberOfArgumentsError`, `UnknownRedisCommandError`, `UnknownSubcommandError`), or it is one of the errors the pipeline raises outside any single command (cluster routing, the malformed-`EXEC` abort, `AuthPolicy`'s `NOAUTH`, the state layer's `WRONGTYPE`). A command may reuse `NoAuthError` / `WrongTypeRedisError` for the same condition (HELLO before auth, its own type check); every other error a command raises, whatever its code prefix (`WRONGPASS`, `NOSCRIPT`, `BUSYGROUP`, ...), is a plain `RedisCommandError`. A fixed message raised from more than one place, or one whose wording depends on the compatibility profile, is a factory on the `errors` object (`throw errors.syntax()`, `throw errors.noScript()`); a message raised from exactly one place may stay inline. Add a new message there rather than a new subclass
- The root and `/core` bundles, ESM and CJS, each carry their own copy of these classes, and an error one copy throws must be recognised by the others: every subclass calls `shareClass(this, '<name>')` in a `static` block ([src/core/shared-class.ts](src/core/shared-class.ts))
- Error responses follow RESP protocol format

## Code Style & Conventions

### Early Returns and Linear Flow

Use early returns to avoid nested conditions. Keep code flow linear and predictable:

```typescript
// Good
if (!option) {
  if (inVariadicSection) {
    variadicArgs.push(args[i].toString())
    continue
  }
  // ...
}

// Bad - nested logic
if (option) {
  if (option.type === 'flag') {
    // nested logic
  }
}
```

### Loop Patterns

- Prefer `for...of` with `Object.entries()` over `for...in`
- Use traditional `for` loops for index-based iteration

```typescript
// Good
for (const [, option] of Object.entries(this.optionTable)) {
  // ...
}

// Good for index-based
for (let i = 0; i < args.length; i++) {
  // ...
}
```

### Performance Considerations

Performance is **not** a priority — this is a mocking library for tests, not a production datastore. Prefer correctness, Redis compatibility, and code clarity over micro-optimizations. Defensive cloning, extra allocations, and readable-but-slower constructs are all acceptable. Only treat performance as a problem if it makes test suites impractically slow.

## Testing Requirements

### Test Style (Mandatory)

All tests MUST use Node.js built-in test runner and assertions:

```typescript
import { test, describe } from 'node:test'
import assert from 'node:assert'

describe('MyFeature', () => {
  test('should do something', () => {
    assert.strictEqual(1 + 1, 2)
  })

  test('should throw error', () => {
    assert.throws(() => {
      throw new Error('fail')
    }, Error)
  })
})
```

**DO NOT use:**

- Jest (`it()`, `expect()`, `toBe()`, `toEqual()`)
- Mocha
- Chai or other assertion libraries

**DO use:**

- `test()` for individual test cases
- `describe()` for grouping tests
- `assert.strictEqual()` for strict equality
- `assert.deepStrictEqual()` for deep equality
- `assert.throws()` for error assertions

### Test Organization

- Unit tests: [tests/](tests/) directory
- Integration tests: [tests-integration/](tests-integration/) directory
  - `ioredis/` - Tests using ioredis client
  - `node-redis/` - Tests using node-redis client
  - `raw-tcp/` - Tests that write raw RESP frames over a bare socket (`RawRedisConnection`) and assert the exact reply bytes

### Client API Preference (integration tests)

A client integration test exists to prove the **client behaves identically against mock and real** — so the client's arg-encoding and reply-parsing must be in the loop. Pick the lowest-numbered option that can express the test:

1. **Typed client method** — `redis.set(...)`, `redis.zrange(key, 0, -1, 'WITHSCORES')`, `redis.client('SETNAME', x)`. **Always prefer this.** It exercises the client's transformation, which is the whole point of a client test. This includes most "error" tests: a typed method that forwards bad option/value args still surfaces the server's `-ERR`, so `assert.rejects(() => redis.zadd(key, 'abc', 'm'), ...)` is fine.
2. **Raw TCP (`raw-tcp/`)** — when the behavior under test **cannot go through a typed method** and is **slot-independent**: malformed frames, wrong-arity (`wrong number of arguments`) replies a client can't even put on the wire, `HELLO`/RESP-version negotiation, pure protocol-error wording. These are bytes-in/bytes-out server tests; the client adds nothing, so use `RawRedisConnection` against a standalone server.
3. **Custom command caller** (`.call(...)` in ioredis, `.sendCommand(...)` in node-redis) — **last resort**, only when neither fits: the test needs raw, interleaved commands a typed API can't drive **and** requires cluster context the standalone `raw-tcp` harness can't give. Examples: driving raw `MULTI`/`EXEC`/`WATCH` to test server transaction state (ioredis `.multi()` is a client-side pipeline, not interleavable), injecting an unknown command to force `EXECABORT`, or `HELLO`/`AUTH` handshake on a slot-pinned connection. Do **not** reach for `.call`/`.sendCommand` when a typed method exists — it bypasses the client transformation and turns a client test into a misplaced wire test.

## Adding New Commands

1. Implement a `CommandDefinition` — `name`, `schema` (via `t` from [src/core/command-schema.ts](src/core/command-schema.ts)), `flags`, `keys(args)`, and `execute(args, ctx)` — using `defineCommand` ([src/core/command-definition.ts](src/core/command-definition.ts)) in the matching [src/commands/<type>.ts](src/commands/) file
   - `COMMAND`/`COMMAND INFO` arity and legacy key positions are derived from `schema`, not hand-written: use `t.key()` only for actual key arguments (never for members/fields/values — use `t.bulk()` there), and give a hand-written `t.custom()` parser a `layout` (or attach one with `t.withLayout()`) so its arity/key reporting is accurate
   - Flags, ACL categories, tips and key specs come from the real command table ([src/core/compatibility/command-table-data.ts](src/core/compatibility/command-table-data.ts)), captured from real servers with `scripts/capture-command-table.ts` (one server per preset profile); rerun it when you add a command, or `tests/core/command-table.test.ts` fails. Declare them in `introspection` only for commands the real table does not have
2. Register it in [src/commands/index.ts](src/commands/index.ts) (and re-export it if other modules need direct access)
3. Add unit tests in [tests/](tests/); add integration coverage under [tests-integration/](tests-integration/) if it has client-visible wire behavior worth checking against a real client
4. Set `flags` correctly — `'readonly'` marks it safe for replicas, `'noscript'` excludes it from Lua, `'transaction'` controls MULTI/EXEC eligibility

Because commands are pure `(args, ctx) → RedisResult` functions that never touch the transport, a correctly-implemented command automatically works standalone, in a cluster, inside `MULTI`/`EXEC`, and inside Lua — no special-casing needed.

## Cluster Slot Routing

When implementing commands that operate on keys:

1. Implement `keys(args)` to extract all routing keys from the parsed arguments
2. `ClusterPolicy` computes a slot for those keys via `RedisClusterTopology.calculateSlotForKeys` ([src/state/cluster-topology.ts](src/state/cluster-topology.ts))
3. If the keys span ≥2 slots, it throws `RedisCrossSlotError` (`-CROSSSLOT`)
4. If the slot is owned by another master, it throws `RedisMovedError` (`-MOVED (slot) (host):(port)`); if the slot is unassigned, `RedisClusterDownError` (`-CLUSTERDOWN`)
5. Replicas never "own" a slot for routing — a keyed command sent directly to a replica is redirected to its master, except a non-write from a `READONLY` client and shard pub/sub. A keyless write, or a script's write, on a replica is `-READONLY` (`isWriteCommand`, [src/core/write-command.ts](src/core/write-command.ts))
6. A slot open for resharding (`CLUSTER SETSLOT ... MIGRATING|IMPORTING`, per node in `RedisClusterTopology`) is decided by which keys the node holds: `RedisAskError` (`-ASK`) / `RedisTryAgainError` (`-TRYAGAIN`) on the source, served after `ASKING` (or for an `asking`-flagged command) on the target

## Shipping Many Issues with lanewright

Multi-PR work runs on the [lanewright](https://github.com/fatal10110/lanewright) plugin: its `plan` skill groups issues into lanes (one PR each), its `run` skill implements, reviews and merges them. Everything project-specific is in this repo:

- [.lanewright/profile.json](.lanewright/profile.json) and [.lanewright/prompts/](.lanewright/prompts/): required CI checks, worktree setup, helpers, and the rules every lane agent gets
- [.claude/skills/](.claude/skills/) `redis-implement`, `redis-review`, `redis-review-comments`: the procedures lanes follow (also usable for a single issue or PR); [.claude/agents/redis-researcher.md](.claude/agents/redis-researcher.md): the real-behavior helper
- [.claude/settings.json](.claude/settings.json): allows the merge call lanewright's merge agent makes for PRs that passed review and CI
- [scripts/agent-tools/](scripts/agent-tools/): `probe.py` (exact replies of real servers per profile, needs docker), `look.py` (batched code and server-source lookups), `heavy.sh` (one heavy local run at a time). After changing them, run `python3 -m unittest scripts/agent-tools/test_agent_tools.py`

After changing the profile or a prompt, resolve it with `node <plugin>/cli/lw.mjs profile --file .lanewright/profile.json`; it reports any error.

### Planning lanes

- Order the backlog: (1) existing behavior that diverges from real Redis/Valkey; (2) only then new commands or features; (3) production-only concerns (memory retention, throughput, hardening) last or left out, unless they make test runs hang or blow up.
- Leave out issues that need an owner decision, are blocked on another repo (lua-redis-wasm engine issues), or are epics/trackers: put them in the plan's `exclusions` and list them for the user. Later comments often re-scope an issue or say it was fixed: read them.
- Nearly every lane edits `CHANGELOG.md` and `src/core/compatibility/feature-gates.ts`, and conflicts there are mechanical. Keep both out of `touches` and `hot`, and declare files rather than `src/core/` or `src/core/compatibility/`, or every lane waits for every other one.
- Label a lane `tests`, `documentation` or `mechanical` only when it changes no behavior: the profile's `laneModels` rule then implements it on a cheaper model. Behavior lanes and every review stay on the session model.
- After a run, `python3 scripts/agent-tools/probe.py down --all` removes every probe container (`probe.py gc` while another run is still going).

## grepai - Semantic Code Search

**IMPORTANT: Use grepai as the primary tool for code exploration and semantic search.**

### When to Use grepai (REQUIRED)

Use `grepai search` instead of `grep`, `glob`, or `find` for:

- Understanding what code does or where functionality lives
- Finding implementations by intent (e.g., "authentication logic", "error handling")
- Exploring unfamiliar parts of the codebase
- Any search where you describe WHAT the code does rather than exact text

### When to Use Standard Tools

Use standard text tools only when you need:

- Exact text matching (variable names, imports, specific strings)
- File path patterns (e.g., `**/*.go`)

### Fallback

If grepai is unavailable, the index is empty, or the command errors, fall back to standard text search.

### Setup / Health Check

Before relying on grepai for exploration:

1. Run `grepai status --no-ui`
2. If the index is empty or stale, initialize or refresh it with `grepai init --yes`
3. Make sure the watcher is running with `grepai watch`

Current repo state: grepai is installed, the watcher is running, and the index should be checked before semantic search if results look incomplete.

### Usage

```bash
# Use English intent queries; combine with --json and --compact for agent-friendly output
grepai search "user authentication flow" --json --compact --limit 10
grepai search "error handling middleware" --json --compact
grepai search "database connection pool" --json --compact
grepai search "API request validation" --json --compact
```

### Query Tips

- Use English queries for better semantic matching.
- Describe intent, not implementation: "handles user login" instead of "func Login".
- Be specific: "JWT token validation" is better than "token".
- Prefer `--json` for programmatic consumption and `--compact` when you only need file paths and scores.

### Call Graph Tracing

Use `grepai trace` to understand function relationships:

- Finding all callers of a function before modifying it
- Understanding what functions are called by a given function
- Visualizing the complete call graph around a symbol

#### Trace Commands

Use `--json` when you want machine-readable output.

```bash
# Find all functions that call a symbol
grepai trace callers "HandleRequest" --json

# Find all functions called by a symbol
grepai trace callees "ProcessOrder" --json

# Build complete call graph (callers + callees)
grepai trace graph "ValidateToken" --depth 3 --json
```

### Workflow

1. Start with `grepai search` to find relevant code by intent.
2. Use `grepai trace` to understand callers, callees, and the surrounding call graph.
3. Open the returned files to inspect the implementation details.
4. Use exact-text search only when you already know the literal symbol or string you need.

## OpenMemory - Durable Agent Memory

OpenMemory MCP is wired into this project as the persistent memory layer for stable context that should survive across turns and tasks. Server: `http://localhost:8080`. Always use `openmemory_*` MCP tools directly — do not invent a custom persistence layer.

Do **not** pass a `user_id` (or any tenant/owner argument) to `openmemory_*` tools. The tenant is resolved automatically from the configured API key — overriding it routes memories to the wrong tenant.

### MCP Tools Available

- `openmemory_store` — store a memory (text only; tenant comes from the API key)
- `openmemory_query` — semantic/keyword search
- `openmemory_list` — list recent memories
- `openmemory_get` — fetch by ID
- `openmemory_delete` — remove by ID
- `openmemory_reinforce` — boost salience of a recalled memory

### When to Use OpenMemory

Store:

- architectural decisions and the reasoning behind them
- non-obvious bug root causes and fix patterns
- recurring project conventions and constraints
- durable user/project preferences and long-lived task context
- summaries of completed phases/features

Do not store:

- transient debug notes or raw command output
- speculative ideas likely to be discarded
- secrets or credentials

### Session Protocol

1. **Session start**: query OpenMemory for context relevant to the current task before asking the user to repeat anything.
2. **After decisions**: store architectural choices, design constraints, and non-obvious patterns.
3. **After bug fixes**: store root cause + fix pattern if non-obvious.
4. Keep entries short, factual, and durable — outcome/rule, not full discussion.

### Practical Rules

- Always use this OpenMemory integration instead of inventing a custom persistence layer.
- If OpenMemory is unavailable, continue without it — do not block the task.
- If the server is down, start it: `cd ~/workspace/OpenMemory && colima start && docker-compose up -d`
