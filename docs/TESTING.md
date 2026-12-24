# Testing guide

[Back to the quick start](../README.md)

Install the optional client package shown in each example (`ioredis@5` or
`redis`). TypeScript examples require your test runner's TypeScript setup.
See the [README](../README.md) for runnable JavaScript examples.

## Use as a Redis mock in tests

`createRedisMock()` owns the whole lifecycle: it starts a standalone server
(16 databases, random free port) or a cluster. Connect your real client, then
use `seed()` and `flush()` explicitly when needed; data is not reset automatically.

`RedisMock` surface:

| Member                  | Description                                                                         |
| :---------------------- | :---------------------------------------------------------------------------------- |
| `host` / `port` / `url` | Connection coordinates of the (first) node.                                         |
| `addresses()`           | `{ host, port }[]` — one entry standalone, every node for cluster. Client-agnostic. |
| `seed(entries)`         | Preload data (see [Seeding](#seeding)).                                             |
| `flush()`               | Clear all keyspace data between tests.                                              |
| `reset()`               | `flush()`, plus `CONFIG SET` values back to those at startup (a moved `port` included), the script cache emptied, the `ACL SETUSER` users removed, a `CLIENT PAUSE` lifted, a moved clock back at the real time and `failNext()` / `delay()` and the recorded `commands()` forgotten. |
| `advanceTime(ms)`, `setTime(time)` | Move the clock of the mock: see [Moving time without waiting](#moving-time-without-waiting). |
| `failNext(command, error)`, `delay(command, ms)` | Make a command fail once, or answer late: see [Failing and delaying commands](API.md#failing-and-delaying-commands). |
| `commands()`, `on('command', listener)` | The commands the clients sent: see [Recording commands](API.md#recording-commands). |
| `waitForBlocked(key)`, `blockedClients()`, `watchedKeys()` | Who waits for what: see [Waiting for blocked clients](API.md#waiting-for-blocked-clients). |
| `disconnectClients()`   | Drop every connection; the mock keeps listening and keeps its data.                 |
| `restart()`             | Close and start again on the same port(s), [data kept](API.md#disconnecting-and-restarting). |
| `close()`               | Shut down the server / cluster, dropping clients still connected.                   |
| `state` / `nodes`       | Escape hatches to the underlying `RedisServerState` / node handles.                 |

### Connecting your client

A mock is a real server on a random free port, so connect any standard client
to `mock.addresses()` / `mock.url`:

```typescript
// ioredis
import { Redis } from 'ioredis'
const redis = new Redis(mock.addresses()[0])

// node-redis
import { createClient } from 'redis'
const client = createClient({ url: mock.url })
await client.connect()
```

Connections start on RESP2 and upgrade to RESP3 when the client asks for it
(for example, node-redis supports a `RESP: 3` option). RESP3 support and
configuration depend on the client and version; the `ioredis@5` examples here
use RESP2.

### node:test

```typescript
import { test, beforeEach, afterEach } from 'node:test'
import assert from 'node:assert'
import { Redis } from 'ioredis'
import { createRedisMock, type RedisMock } from 'js-redis-server'

let mock: RedisMock
let client: Redis

beforeEach(async () => {
  mock = await createRedisMock()
  client = new Redis(mock.addresses()[0])
})

afterEach(async () => {
  client.disconnect()
  await mock.close()
})

test('basic set/get operations', async () => {
  await client.set('foo', 'bar')
  assert.strictEqual(await client.get('foo'), 'bar')
})
```

### vitest / jest

```typescript
import { beforeEach, afterEach, test, expect } from 'vitest' // or '@jest/globals'
import { Redis } from 'ioredis'
import { createRedisMock, type RedisMock } from 'js-redis-server'

let mock: RedisMock
let client: Redis

beforeEach(async () => {
  mock = await createRedisMock()
  await mock.seed([{ key: 'counter', type: 'string', value: 1 }])
  client = new Redis(mock.addresses()[0])
})

afterEach(async () => {
  client.disconnect()
  await mock.close()
})

test('increments a seeded counter', async () => {
  expect(await client.incr('counter')).toBe(2)
})
```

Prefer a fresh `createRedisMock()` per test for full isolation; to reuse one
instance across a file, call `await mock.flush()` in `afterEach` instead, or
`await mock.reset()` when tests also change the config or load scripts.

### Cluster mocks

Same facade — pass `cluster`, then point a cluster client at every node via
`mock.addresses()`:

```typescript
const mock = await createRedisMock({ cluster: { masters: 3, replicas: 1 } })
```

```typescript
// ioredis
const cluster = new Redis.Cluster(mock.addresses())
```

```typescript
// node-redis
import { createCluster } from 'redis'
const cluster = createCluster({
  rootNodes: mock
    .addresses()
    .map(n => ({ url: `redis://${n.host}:${n.port}` })),
})
await cluster.connect()
```

Slots are computed exactly as Redis computes them. That includes a key whose
first hash tag is empty, such as `{}{foo}`: Redis hashes the whole key (slot
2263), and so does node-redis from 6.3 on. ioredis, and node-redis before 6.3,
route with the `cluster-key-slot` package, which hashes `{foo` instead (slot
13308). When those two slots belong to different masters, the client sends the
key to the wrong one and gets `MOVED`, against the mock and a real cluster
alike. ioredis follows the redirect. node-redis before 6.3 looks the slot up
again, reaches the same master each time, and fails with the `MOVED` error once
its redirections run out: there, avoid keys whose first `{...}` is empty.

### Compatibility profiles

By default the mock exposes the newest implemented Redis behavior. Pass
`compatibility` when a test needs to match an older Redis or Valkey target:

```typescript
const redis62 = await createRedisMock({ compatibility: 'redis-6.2' })

const valkeyCluster = await createRedisMock({
  cluster: { masters: 3 },
  compatibility: 'valkey-9.0',
})
```

Profiles gate implemented commands, subcommands, options, and known behavioral
differences. For example, `EXPIRETIME key` is unavailable under `redis-6.2` but
available under newer Redis profiles. Unsupported commands remain unsupported
regardless of profile. See the current gate matrix in
[Compatibility Profiles](API.md#compatibility-profiles).

A new preset or gate also goes into the
[compatibility matrix](COMPATIBILITY-MATRIX.md): `tests/compatibility/matrix.test.ts`
checks its tables against the code, and `tests/compatibility/preset-lists.test.ts`
checks every list of presets (CI, npm scripts, tools, docs).

Supported presets: `redis-6.2`, `redis-7.0`, `redis-7.2`, `redis-7.4`,
`redis-8.0`, `valkey-8.0`, and `valkey-9.0`. The Valkey presets target one
release each, not a release line: see
"Valkey preset targets" in
[Compatibility Profiles](API.md#compatibility-profiles).

Suites that pin version-dependent wording follow `REDIS_COMPAT` through
`activeProfile` and the shared wording helpers in
`tests-integration/profile-wording.ts` (script error decoration, `NOSCRIPT`,
unknown-subcommand and arity errors). `npm run test:integration:profiles:mock`
runs the script, `COMMAND`, subcommand-error and MONITOR suites once per preset
(the `profile-suites-mock` CI job), the GEO error suites included. The
`compatibility-real` CI job runs `tests-integration/compatibility/**` and
`tests-integration/raw-tcp/**` against a real standalone server of every
profile's pinned version with the matching `REDIS_COMPAT`
(`npm run test:integration:compatibility:real`, see
[TEST-INTEGRATION.md](TEST-INTEGRATION.md#environment-variable-control)); a
row that needs a cluster takes `needsCluster` from `test-config.ts`, and a row
that only exists on some versions skips the others.
`npm test` also type-checks `scripts/` and `tests/` with `tsconfig.check.json`.

Valkey profiles model the Redis 7.0-era gates as enabled:

| Profile      | Redis 7.0 command/subcommand/option gates | Valkey-only modeled gate  |
| ------------ | ----------------------------------------- | ------------------------- |
| `valkey-8.0` | enabled                                   | cluster multi-DB disabled |
| `valkey-9.0` | enabled                                   | cluster multi-DB enabled  |

### Moving time without waiting

`mock.advanceTime(ms)` moves the clock of a mock ahead, so a test does not
sleep:

```typescript
const mock = await createRedisMock()
const redis = new Redis(mock.addresses()[0])

await redis.set('session', 'alice', 'EX', 3600)
await mock.advanceTime(3_600_000)
assert.strictEqual(await redis.get('session'), null)
```

`mock.setTime(time)` moves it to a Unix time in milliseconds or a `Date`. Both
move one clock, shared by every node of a cluster, and it runs on from there:

- keys and hash fields expire. The active sweep has run once the promise
  resolves, so `expired` events are out;
- blocking commands (`BLPOP`, `XREAD BLOCK`, `WAIT`, ...) and `CLIENT PAUSE` time
  out;
- idle times grow: `XPENDING`, `XCLAIM`, `XAUTOCLAIM`, `XINFO`, `CLIENT LIST`,
  `OBJECT IDLETIME`;
- `TIME`, `XADD *` ids, `LASTSAVE`, `ACL LOG` and `MONITOR` lines show it.

To the mock it is a step of the system clock: deadlines keep their absolute
time, so moving back puts them further away. `mock.reset()` returns to the real
time, `mock.flush()` does not; a command still blocked at the reset keeps the
time it had left. What takes real time still does: `DEBUG SLEEP`, the
connections of `MIGRATE` and a cluster's `replicaUpdateDelayMs`.

A blocking command times out only if it has reached the mock before the move.
[Wait until it has](API.md#waiting-for-blocked-clients):

```typescript
const pending = redis.blpop('jobs', 30)
await mock.waitForBlocked('jobs')
await mock.advanceTime(30_000)
assert.strictEqual(await pending, null)
```

The [socketless mocks](#experimental-socketless-client-mocks) below return a
client, which has only the methods of the real one. Create a `MockClock` and pass
it as `clock` to `createInMemoryClient`, `createInMemoryRedis`,
`createIoredisMock` or `createNodeRedisMock`, standalone or cluster. Its
`advanceTime()` and `setTime()` do the same as the mock's. Ask a second client
whether a command is blocked:

```typescript
import { createIoredisMock, MockClock } from 'js-redis-server'

const clock = new MockClock()
const redis = await createIoredisMock({ clock })
const other = redis.duplicate()

await redis.set('session', 'alice', 'EX', 3600)
await clock.advanceTime(3_600_000)
assert.strictEqual(await redis.get('session'), null)

const pending = redis.blpop('jobs', 30)
while (!(await other.info('clients')).includes('blocked_clients:1')) {}
await clock.advanceTime(30_000)
assert.strictEqual(await pending, null)
```

Several mocks may share one clock: moving it moves them all, and a mock built
after a move starts at the moved time. `clock.setTime(Date.now())` returns to the
real time.

All mocks read the time from `Date`, so
[`mock.timers`](https://nodejs.org/api/test.html#class-mocktimers) from
`node:test` moves TTLs too, but it ends no blocking command and no
`CLIENT PAUSE`. Fake `Date` only (`apis: ['Date']`): faking other timers is not
covered here.

### Seeding

`seed()` takes an explicit entries array — you supply keys, types, values, and
optional `ttlMs` / `db`; the mock owns placement (including cluster slot
routing) and the internal value conversion.

```typescript
const mock = await createRedisMock()

await mock.seed([
  { key: 'user:1', type: 'string', value: 'alice' },
  { key: 'counter', type: 'string', value: 42 },
  { key: 'h:1', type: 'hash', value: { name: 'bob', age: 30 } },
  { key: 'l:1', type: 'list', value: ['a', 'b', 1] },
  { key: 's:1', type: 'set', value: ['x', 'y'] },
  { key: 'z:1', type: 'zset', value: { a: 1, b: 2 } },
  { key: 'ttl:1', type: 'string', value: 'temp', ttlMs: 50_000 },
  { key: 'in-db-3', type: 'string', value: 'scoped', db: 3 },
])

// any client connected to the mock now sees the seeded keys
// (e.g. new Redis(mock.addresses()[0]) — GET user:1 → 'alice')
```

Each entry's shape is checked against its `type`:

```typescript
type SeedEntry =
  | {
      key: string
      type: 'string'
      value: string | number
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'hash'
      value: Record<string, string | number>
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'list'
      value: (string | number)[]
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'set'
      value: (string | number)[]
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'zset'
      value: Record<string, number>
      ttlMs?: number
      db?: number
    }
```

The whole batch is checked first: an entry that does not fit its type, a `NaN`
score, or a `ttlMs` that is not a positive whole number rejects the call, and
nothing is written. Each entry replaces its key, value and TTL, whatever the key
held, so seeding the same batch again gives the same state. The last entry for a
key wins, and an empty collection leaves no key.

`db` selects the logical database (standalone mocks). Streams are not seedable
yet. For anything beyond these shapes, drive your client directly or reach for
the `mock.state` escape hatch.

### `createRedisMock` options

```typescript
createRedisMock(options?: CreateRedisMockOptions): Promise<RedisMock>
```

| Parameter       | Type                                     | Default       | Description                                                  |
| :-------------- | :--------------------------------------- | :------------ | :----------------------------------------------------------- |
| `cluster`       | `{ masters: number; replicas?: number }` | `undefined`   | When set, builds a cluster mock instead of a standalone one. |
| `host`          | `string`                                 | `'127.0.0.1'` | Address to bind; `0.0.0.0` accepts other machines.           |
| `databaseCount` | `number`                                 | `16`          | Standalone-only: logical database count.                     |
| `databasesPerNode` | `number`                              | `1`           | Cluster-only: databases per node.                            |
| `enableDebugCommand` | `'no' \| 'local' \| 'yes'` | `'no'` | Who may run `DEBUG`; Redis 6.2 ignores it. |
| `compatibility` | `CompatibilitySpec`                      | `'redis-8.0'` | Redis / Valkey compatibility profile.                        |
| `availabilityZone` | `string` | `''` | Zone CONFIG GET and HELLO report (Valkey 8.0+). |
| `requirepass` | `string` | `undefined` | Password clients must `AUTH` with; `CONFIG SET requirepass` changes it. |
| `luaInstructionLimit` | `number` | `50000000` | Lua instructions a script may run before it is ended with an error. |
| `randomSeed` | `number` | `undefined` | Makes `SPOP`, `SRANDMEMBER`, `math.random`, ... repeatable ([details](API.md#random-seed)). |
| `recordCommands` | `boolean` | `false` | Keep the commands clients send, for [`commands()`](API.md#recording-commands). |
| `port`          | `number`                                 | `0`           | Standalone bind port (`0` = OS-assigned).                    |
| `basePort`      | `number`                                 | `0`           | Cluster base port (`0` = each node OS-assigned).             |
| `logger`        | `Pick<Logger, 'error'>`                  | `undefined`   | Internal errors; else `console.error`.                       |

## Experimental: socketless client mocks

> **Experimental.** These return a client object directly — no socket, no
> port — so they skip the real network round-trip and (in some cases) real RESP
> encoding. They need no `addresses()` wiring, but skip operating-system networking,
> and their surfaces are still evolving. Prefer [`createRedisMock`](#use-as-a-redis-mock-in-tests) + a real
> client unless you have a specific reason not to.

Three flavours, depending on which client you want to look like:

| Helper                 | Looks like      | How                                                        |
| :--------------------- | :-------------- | :--------------------------------------------------------- |
| `createIoredisMock`    | `ioredis`       | the **real** ioredis client over a fake `net.Socket`       |
| `createNodeRedisMock`  | `node-redis`    | a hand-written facade mirroring node-redis' public surface |
| `createInMemoryClient` | our own bespoke | a thin client that returns native JS replies, no RESP      |

How far each one goes is measured by this repo's integration suites, which
also run against the socketless clients (`npm run test:integration:socketless`).
`createIoredisMock` passes the whole ioredis suite, and `createNodeRedisMock`
the node-redis one, except for the files that need a TCP port of their own
([`tests-integration/socketless/known-gaps.ts`](../tests-integration/socketless/known-gaps.ts)).

All three take the same `compatibility` option as `createRedisMock()`, for a
standalone server or a cluster: `createIoredisMock({ compatibility: 'redis-6.2' })`.

`createNodeRedisMock()` starts on the protocol the installed node-redis
negotiates by default: RESP3 on v6 (and when `redis` is not installed), RESP2
on v4 and v5. Its `RESP: 2 | 3` option picks one explicitly, as node-redis'
own `RESP` client option does. `createInMemoryClient()` starts on RESP2. Both
follow a `HELLO` the way a real connection does, so every
reply whose shape the protocol decides changes with it — RESP2 has no map,
double, boolean, big-number or pair type, and these clients hand back what a
real client reads off the wire at each version:

| reply                      | RESP2                    | RESP3                      |
| :------------------------- | :----------------------- | :------------------------- |
| `ZRANGE … WITHSCORES`      | `['a', '1', 'b', '2']`   | `[['a', 1], ['b', 2]]`     |
| `HRANDFIELD … WITHVALUES`  | `['f1', 'v1']`           | `[['f1', 'v1']]`           |
| `HGETALL`, `CONFIG GET`    | `['f1', 'v1']`           | `{ f1: 'v1' }`             |
| `XREAD`                    | `[['s', […]]]`           | `{ s: […] }`               |
| `ZSCORE`, `ZINCRBY`        | `'2.5'`                  | `2.5`                      |

Only the pair *shape* is shared between the first two rows: a `WITHSCORES`
score is a double, so it is a string at RESP2 and a number at RESP3, while a
`WITHVALUES` hash value is a bulk string at both.

A Lua script can return two more of these kinds. A `{big_number=…}` table is a
digit string at RESP2 and a `bigint` at RESP3. A boolean is `1` / `0` at RESP2
and `true` / `false` at RESP3 — but only from a script that has called
`redis.setresp(3)`, since without it real Redis converts a Lua `true` to the
integer `1` and `false` to nil. The typed tables (`{double=…}`,
`{big_number=…}`, `{map=…}`, `{set=…}`, `{verbatim_string=…}`) convert
whether or not the script called it, except on the `redis-6.2` profile, where
`{big_number=…}` and `{verbatim_string=…}` are not typed yet and reply `[]`,
as Redis 6.2 does. After `redis.setresp(3)`, `redis.call` also
hands the script RESP3 replies — `HGETALL` as a `{map=…}` table, `ZSCORE` as a
`{double=…}` table — so returning one gives the client a map or a double.

After `redis.setresp(3)` a set reply (`SMEMBERS`, `SINTER`, `SUNION`,
`SDIFF`, `SPOP` with a count) reaches the script as a `{set=…}` table, as in
Redis. The script gaps that are still open (an error inside an array reply to
`redis.call`, which Valkey 9.0's `HPERSIST` gives for a wrong type and which
aborts the script here, the function a 6.2 script gets for a verbatim reply
after `redis.setresp(3)`, the order of the fields of a `{verbatim_string=…}`
table, and `math.randomseed` with a seed outside int32) are tracked in
[#540](https://github.com/fatal10110/js-redis-server/issues/540).

`createIoredisMock` drives the real `ioredis` you installed, and creates it
with that client's default protocol options. `ioredis@5` speaks RESP2, so it
returns the left column. `ioredis@6` speaks RESP3, and its default
`replyMapping: 'legacy'` hands the replies of its typed methods, in pipelines
too, back in the RESP2 shapes. Through `call()` three of them differ:
`ZRANGE … WITHSCORES` and `HRANDFIELD … WITHVALUES` stay nested pairs (the
score still a string), and `XREAD` is a flat `['s', […]]` list of names and
entries.

The *curated* methods on the node-redis facade
are protocol-independent where node-redis' own `transformReply` is: `hGetAll()`
returns an object at RESP2 as well, because the real client builds that object
from the flat array itself. As there, the configured `RESP` picks the
`transformReply`, so a raw `HELLO` afterwards makes such a method misread its
reply; pass `RESP` instead. The facade's raw paths follow the table:
`sendCommand()`, `eval()` (real node-redis gives `EVAL` no `transformReply`),
and `multi().addCommand(…).exec()`.

### `createIoredisMock` — virtual-socket ioredis client

`createIoredisMock()` is an option for tests otherwise using
[`ioredis-mock`](https://www.npmjs.com/package/ioredis-mock), but is not a
constructor-compatible or universally drop-in replacement. It returns a **real**
`ioredis` client wired to the
in-memory pipeline over a fake `net.Socket` — no TCP port, no loopback. Because
it's the genuine client speaking RESP, its command encoding and reply parsing
remain involved. The server's implemented commands, virtual transport and
lifecycle still have compatibility limits; validate your application's tests. `ioredis` is an optional peer
dependency, imported lazily — install `ioredis` yourself to use this helper.

```typescript
import { createIoredisMock } from 'js-redis-server'

const redis = await createIoredisMock() // 16 logical DBs by default

await redis.set('k', 'v')
await redis.get('k') // 'v'
await redis.hset('h', 'f1', 'a', 'f2', 'b')
await redis.hgetall('h') // { f1: 'a', f2: 'b' }

await redis.quit() // tears down the in-memory state
```

A `duplicate()` shares the keyspace and closes on its own: the in-memory state
goes with the last client that is still open, so close every duplicate too. A
`connect()` after that finds the data again, and expired keys are removed again.

Pass `cluster` for a real `Cluster` client; keyed commands follow `MOVED`
in-process across the synthetic nodes:

```typescript
const cluster = await createIoredisMock({
  cluster: { masters: 3, replicas: 1 }, // replicas optional
})

await cluster.set('alpha', '1') // routed to its owning master
await cluster.get('alpha') // '1'

await cluster.quit()
```

Preload data with a `seed` array (same [`SeedEntry`](#seeding) shapes as
`createRedisMock().seed()`). The keyspace is populated before the client
connects, so it's ready on the first command. In cluster mode each key is
routed to its slot-owning master:

```typescript
const redis = await createIoredisMock({
  seed: [
    { key: 'user:1', type: 'string', value: 'alice' },
    { key: 'h:1', type: 'hash', value: { name: 'bob', age: 30 } },
    { key: 'temp', type: 'string', value: 'x', ttlMs: 50_000 },
  ],
})

await redis.get('user:1') // 'alice'

// cluster: createIoredisMock({ cluster: { masters: 3 }, seed: [...] })
```

### `createNodeRedisMock` — node-redis in-memory mock

node-redis exposes no socket hook, so this can't drive the real client over a
virtual socket the way `createIoredisMock` does. Instead `createNodeRedisMock()`
returns a **facade** that mirrors node-redis' public surface and routes every
command through the same in-memory pipeline. Its command methods are node-redis'
own ([#490](https://github.com/fatal10110/js-redis-server/issues/490)): every
entry of the installed node-redis' (5 or 6) `@redis/client` command map, in both
spellings (`zScore`, `ZSCORE`), builds its arguments with that command's
`parseCommand` and shapes the reply with its `transformReply` for the client's
configured `RESP`, just as `RedisClient` does, so `zScore()` is a number,
`xRange()` a list of `{ id, message }` and `hScan()` `{ cursor, entries }` at
either protocol, and malformed arguments fail with node-redis' own errors. The
client methods that are not commands are hand-written: pub/sub, `watch`,
`multi`, `close()`, `select()` (it resolves `undefined` and is selected again
after a reconnect), the scan iterators and so on. `sendCommand()` is the generic
escape hatch, which decodes replies to native JS. With `redis` absent, or on
node-redis 4, only a few dozen hand-written command methods exist (`get`, `set`,
`del`, `mSet`, `hSet`, `zAdd`, `zRange`, `eval`, ...). The generated methods are
typed loosely (`(...args: any[]) => Promise<any>`); cast the client to
`RedisClientType` for node-redis' own signatures.

```typescript
import { createNodeRedisMock } from 'js-redis-server'

const client = await createNodeRedisMock() // 16 logical DBs by default

await client.set('k', 'v')
await client.get('k') // 'v'
await client.zAdd('z', { score: 2.5, value: 'm' })
await client.zScore('z', 'm') // 2.5, node-redis' own ZSCORE
await client.multi().zScore('z', 'm').incr('n').exec() // [2.5, 1]
await client.sendCommand(['HSET', 'h', 'f1', 'a']) // escape hatch

await client.quit() // tears down the in-memory state
```

The facade follows node-redis **6.4.0**. What it takes from the installed
`redis` follows that version instead: the command methods, the error classes,
the default protocol and, from 6.2 on, how a cluster client spreads commands
over the nodes ([below](#node-redis-cluster-commands)). The rest is 6.4's
whatever is installed, so with an older 6.x the real client differs from the
facade in these points:

| node-redis | The real client, unlike the facade                                                                                                                                                                                   |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| before 6.4 | `multi()` ignores an `abortSignal`, and a type mapping does not reach the replies of `exec()` or of a cluster's `execAsPipeline()`, only their transforms                                                            |
| before 6.4 | a queued `select()` is selected again after a reconnect only if the whole pipeline succeeded, or, in a transaction, even if it was refused itself; a `SELECT` sent with `addCommand()` never is                      |
| before 6.4 | the cluster client has no scan iterators                                                                                                                                                                             |
| before 6.2.1 | a RESP3 double is added up digit by digit, often an ulp or more off: `0.30000000000000004` reads as `0.3000000000000001`                                                                                             |
| before 6.3 | a cluster key whose first hash tag is empty can fail with `MOVED` ([cluster mocks](#cluster-mocks))                                                                                                                  |
| before 6.2 | `hScanValuesIterator()` yields the fields, not the values                                                                                                                                                            |

Like a real client, the facade opens at node-redis' default protocol (RESP3
on node-redis 6) unless given `RESP`. `duplicate()` copies that option, and
the facade's pub/sub session always runs at the client's current protocol,
following a `HELLO` sent before or while subscribed. Like node-redis,
`duplicate()` returns the new client synchronously; unlike node-redis it is
already open (`isOpen` is true), so its `connect()` resolves at once and both
`duplicate()` + `await connect()` and using it directly work:

```typescript
const resp2 = await createNodeRedisMock({ RESP: 2 })
await resp2.sendCommand(['ZSCORE', 'z', 'm']) // '2.5' (RESP3: 2.5)
```

`withTypeMapping()` and `withCommandOptions()` return a view of the client, as
node-redis' do: the same connection and state, with other command options.
Replies then go through node-redis' own decoder. `commandOptions` sets the
defaults, and `sendCommand(args, options)` takes them for one call. As in
node-redis, a cluster's `withCommandOptions()` replaces the options where the
standalone client's adds to them. An `abortSignal` aborted before the
`setImmediate` that follows the call rejects the command with `AbortError`, and
the command is not run; a later abort changes nothing. A `multi()` takes the
options too: an abort drops the whole batch. `timeout` and `asap` are accepted
and change nothing, and node-redis 6.4's `rejectInFlight` is not supported:

```typescript
import { RESP_TYPES } from 'redis'

const binary = client.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer })
await binary.get('k') // <Buffer 76>

for await (const keys of client.scanIterator({ MATCH: 'user:*' })) {
  // one array of keys per SCAN reply; also hScanIterator, sScanIterator, ...
}
```

The commands take node-redis' argument forms
([#490](https://github.com/fatal10110/js-redis-server/issues/490)) and send the
argument list node-redis would: an array for the variadic ones (`sAdd(key,
['a', 'b'])`, `del`, `exists`, `lPush`, `rPush`, `watch`, `subscribe`,
`pSubscribe`, `unsubscribe`, `pUnsubscribe`; the facade also still takes them
as rest arguments), an object, `Map` or tuples for `hSet(key, fields)` and
`mSet(toSet)`, `set(key, value, { expiration: { type: 'EX', value: 10 }, NX:
true, GET: true })`, `expire(key, seconds, 'NX')`, `zAdd(key, members, { XX,
GT, CH })` and weighted `zUnionStore(dest, [{ key, weight }], { AGGREGATE })`.
`unsubscribe(channel, listener)` removes just that listener, and unsubscribes
the channel only once it has none left. The pub/sub methods take node-redis'
last argument, `bufferMode`: `subscribe(channel, listener, true)` delivers the
message and the channel as `Buffer`s. `sSubscribe()` / `sUnsubscribe()` do the
same for shard channels (Redis 7.0+).
Like node-redis, `mSet()` does not stringify numbers: a number key or value
rejects with the encoder's `"arguments[N]" must be of type "string | Buffer",
got number instead.` (`set()` and `hSet()` values do accept numbers). Inside
`multi()`, such a command is left out, the rest and EXEC still run, and
`exec()` rejects with that `TypeError`.

`multi().execAsPipeline()` (or `exec(true)`) sends the queue without MULTI/EXEC
and, as in node-redis, rejects with the first command's error; the other
commands still run. On a cluster the whole pipeline goes to one node, and a key
of another node rejects with its `MOVED`. The queue is kept, so calling `exec()`
or `execAsPipeline()` again runs it again. `multi().discard()` is the facade's own
and ends that `multi()`.

`zRange()` and `zRangeWithScores()` take node-redis' `{ BY, REV, LIMIT }`
options and send them the way node-redis does, so `zRange(key, 5, 2, { BY:
'SCORE', REV: true })` is a reverse score range, not an index range.

#### Close path

The **single client's** close path follows real node-redis v6:

| | behaviour |
| --- | --- |
| `quit()` | resolves `'OK'`; **graceful** — commands already issued still run; `'end'` fires just before it resolves |
| `disconnect()` | resolves `undefined`; an alias for `destroy()` (real node-redis' is `Promise.resolve(this.destroy())`) |
| `destroy()` | returns `undefined` synchronously; flushes every command not yet answered — queued **or executing** — with `DisconnectsClientError`; `'end'` fires before it returns |
| `'end'` | emitted exactly **once** per close |
| `'error'` | never emitted by a clean close |
| any call on a closed client | throws `ClientClosedError` (`'The client is closed'`) — a rejection from `quit()`, but **synchronous** from `destroy()` *and* `disconnect()` |
| pub/sub call on a closed client | `subscribe()` / `pSubscribe()` / `unsubscribe()` / `pUnsubscribe()` do **not** throw: they wait for the next `connect()` and run after the re-subscribe, as node-redis queues them; never re-opened, they stay pending (without holding the event loop). A listener added to an already-subscribed channel resolves at once |

That last row matters for teardown code: because a redundant `disconnect()`
throws before any promise exists, `client.disconnect().catch(...)` does **not**
catch it — against the real client or the facade. Use `try`/`catch`, exactly as
you would against the real client:

```typescript
import { ClientClosedError } from 'redis'

try {
  await client.quit()
} catch (err) {
  if (!(err instanceof ClientClosedError)) throw err
}
```

**Graceful, then forced.** While a `quit()` is still draining — say behind a
`BLPOP 0` that will never be answered — the client is *closing*: new commands and
another `quit()` get `ClientClosedError`, but `destroy()` or `disconnect()` can
still force it. As in real node-redis v6, that rejects the pending `quit()` and
every command still pending with `DisconnectsClientError` — and the forcing
`destroy()`/`disconnect()` call **itself still throws `ClientClosedError`**
synchronously, and no `'end'` is emitted. (Real node-redis flushes its queue
first, then reaches a socket the pending `quit()` already marked closed.) Real
node-redis also leaks the socket on that path, so the process never exits; the
facade deliberately does not reproduce that, and tears everything down.

That `instanceof` works because the facade throws the `redis` package's *own*
error classes (the same mechanism behind `WatchError` / `ErrorReply` /
`SimpleError` / `MultiErrorReply`). Server errors are `SimpleError` — a subclass
of `ErrorReply` — exactly as real node-redis v5+ decodes them, so both
`instanceof ErrorReply` and `instanceof SimpleError` hold; on redis 4.1–4.x,
which has no `SimpleError`, they are plain `ErrorReply`, again as that version
throws. The classes are resolved lazily, the first time a facade client is
constructed or an error is decoded — importing `js-redis-server` never loads
`redis`, so ioredis-only users don't pay for it.

They are resolved one at a time, and the facade follows the installed version:
a class it does not export costs only that class, never the ones that do exist.
Before redis 4.6.12 there is no `MultiErrorReply`, and — as on those releases —
`exec()` then resolves with a failed command's `ErrorReply` inline in the reply
array instead of throwing. A command that fails to *queue* (wrong arity, an
unknown command) is different on every version: `exec()` rejects with that first
command's own error — not `EXECABORT`, and not a `MultiErrorReply` — because
node-redis pipelines MULTI, the commands and EXEC and awaits them together. An
error nested in an array or map reply (`EVAL "return {1,
redis.error_reply('x')}" 0`) is returned in place as a `SimpleError`; only a
top-level error rejects. redis 4.0.x exports no `ErrorReply` at all, so server
errors there are a local look-alike that is not `instanceof` anything you can
import; match on `err.message` on 4.0.x. The same look-alikes (matching node-redis
v6 in message, `name` and `constructor.name`) are used if `redis` cannot be
required at all.

**Re-opening:** `connect()` on a closed client re-opens it, as real node-redis
does ([#440](https://github.com/fatal10110/js-redis-server/issues/440)): a new
connection to the same in-memory server (the keyspace survived the close) at the
configured `RESP` and database, `'connect'` and `'ready'` again, and a second
`'end'` on the next close. Like the real client it counts as open as soon as
`connect()` is called, so a command issued right after it runs on the new
connection; called while a `quit()` still drains, it waits for that close. A
`watch()` from before the reconnect fails the next `exec()` with
`WatchError('Client reconnected after WATCH')`, as on node-redis. The pub/sub
listeners survive the close, whether `quit()`, `destroy()` or `disconnect()`,
and the re-open subscribes every channel and pattern that still has one again
(one `SUBSCRIBE`, one `PSUBSCRIBE`) before `'ready'`, as node-redis' reconnect
does ([#600](https://github.com/fatal10110/js-redis-server/issues/600)); one
unsubscribed before the close stays unsubscribed. A pub/sub call made while
closed runs after that re-subscribe. Real node-redis 6 never settles a bare
`unsubscribe()` (`pUnsubscribe()`) while patterns (channels) are still
subscribed, on an open client or queued while closed, because it waits for an
unsubscribe reply whose count is 0; the facade resolves it.
`connect()` on an open client
stays a no-op (real node-redis rejects `Socket already opened`).

The **cluster** client closes on node-redis' own, quite different, cluster
terms: `quit()` / `disconnect()` / `destroy()` all resolve `undefined`, they
emit `'disconnect'` (never `'end'`) once per close *call* — after `quit()` and
`disconnect()` return but before their promise settles, and in-line from the
synchronous `destroy()` — and a redundant close is a silent no-op rather than a
throw. `quit()` closes each node's client gracefully, so commands already sent
finish first, a blocked one included. A command issued on a closed cluster
throws `ClientClosedError`, as in node-redis from 6.2 on (before, it crashes
with an internal `TypeError` from its own reset slot map); so does `scan()`,
where node-redis says `SCAN: no master nodes available`.

#### node-redis cluster commands

Pass `cluster` for a cluster facade. As in node-redis 6.2 and later, whose own
routing code it runs, a command goes to the nodes its policy names:

- A command with keys goes to the owner of the first one's slot.
- `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` and `TOUCH` with keys of several
  slots are split into one command per slot and their replies merged, so they do
  not fail with `CROSSSLOT`, and are not atomic. Any other command whose keys
  span slots (`MSETNX`, `RENAME`, `SUNION`, ...) is refused with it, and so is
  `MGET` in a `multi()`.
- Cluster-wide commands go to every master (`DBSIZE`, `KEYS`, `FLUSHALL`,
  `PING`, `SCRIPT EXISTS`, `WAIT`, ...) or every node (`CONFIG SET`,
  `SCRIPT LOAD`, `SCRIPT FLUSH`, ...), with one reply made of theirs: the sum for
  `DBSIZE`, all the keys for `KEYS`.
- `SCAN` walks the masters one after the other. Its cursors are the client's own,
  so any other one is refused by the client: `SCAN: unknown cursor "7". ...`.
- Any other command without a key (`INFO`, `CLUSTER MYID`, `PUBSUB`, ...) goes to
  one node, another one each time, whatever `firstKey` it is sent with.
  node-redis starts at a random node, the facade at the first master.

To see the answer of one server (its `CROSSSLOT`, its `DBSIZE`, its own cursors),
send the command to a node: `(await cluster.nodeClient(node)).sendCommand(args)`.
With node-redis 6.0 and 6.1 installed the facade sends each command to one node,
as those do: a multi-key one across slots fails with `CROSSSLOT`, and a keyless
one goes to `firstKey`'s owner when it has one.

The cluster facade has node-redis' cluster surface too:
`sendCommand(firstKey, isReadonly, args)` (with a `firstKey` of another node than
the command's keys it fails with `MaxCommandRedirectionsError`, as in
node-redis), the scan iterators, `masters` (`{ id, host, port, address, readonly }`
nodes, at synthetic ports from 7000 that nothing listens on), `slots` (16384
`{ master }` shards), `nodeByAddress`, `nodeClient(node)`, `isOpen`, `close()`, `multi(routing?)` (the transaction runs on the owner of
`routing`, else of the first queued command's key; its raw command is
`addCommand(firstKey, isReadonly, args)`), and a synchronous
`duplicate()`: a second client on the same nodes
and keyspace with its own connection per node, whose close leaves the nodes to
the client that built them:

```typescript
const cluster = await createNodeRedisMock({
  cluster: { masters: 3, replicas: 1 },
})

await cluster.set('alpha', '1')
await cluster.get('alpha') // '1'
await cluster.sendCommand('alpha', true, ['GET', 'alpha']) // '1'

const second = cluster.duplicate() // same keyspace, own connections
await second.get('alpha') // '1'
await second.quit()

// One node: another node's keys are MOVED there. It is the connection the
// cluster client itself uses; duplicate() it for one of its own.
const node = await cluster.nodeClient(cluster.masters[0])
await node.info('clients')

await cluster.quit()
```

`cluster: { masters: 3, replicas: 1, useReplicas: true }` is node-redis'
`useReplicas`: `replicas`, `nodeByAddress` and the `replicas` of each `slots`
shard then list the replicas, and read-only commands, or a `multi()` of only such
commands, go to the nodes of a shard in turn. As in node-redis they are hidden without it.

`subscribe()`, `pSubscribe()` and `sSubscribe()` work on the cluster facade too,
each on connections of their own as in node-redis: one for channels and patterns
(`pubSubNode`) and one per master for the shard channels of its slots. They
subscribe again after a reconnect, on the new owner if the slot moved meanwhile.

#### When the server closes the connection

`QUIT` or `SHUTDOWN` through `sendCommand()`, a `CLIENT KILL` of the client (its
own or another client's) and `POST` / `Host:` make the server close the
connection, and the facade then does what node-redis does
([#774](https://github.com/fatal10110/js-redis-server/issues/774)). `QUIT` and
`CLIENT KILL` are answered first; a command that gets no reply, and whatever was
issued behind it, rejects with `SocketClosedUnexpectedlyError`. The client emits
`'error'` (as in node-redis, an uncaught exception without a listener), then
`'reconnecting'`, `'connect'` and `'ready'`: the selected database and the
subscriptions are restored, and a `WATCH` from before fails the next transaction.
With node-redis' `reconnectStrategy: false`, or a function returning `false` or
an `Error`, it emits a second `'error'` instead and is closed:

```typescript
const client = await createNodeRedisMock({
  socket: { reconnectStrategy: false },
})
client.on('error', () => {})
await client.sendCommand(['QUIT']) // 'OK', then isOpen is false
```

A cluster client stays open and emits `'node-error'` and `'node-reconnecting'`;
with `reconnectStrategy: false` commands to that node reject with
`ClientClosedError`.

Three things differ from node-redis. The in-memory server goes on after a
`SHUTDOWN`, so the reconnect succeeds at once. A command issued just before a
`POST` in the same tick keeps its reply, which a real server drops with the
connection. And `quit()` called before the client saw the connection close
resolves, where node-redis' never settles.

### `createInMemoryClient` — our own socketless client

If you don't need to look like any particular client library,
`createInMemoryClient()` returns an in-process client with its **own** keyspace
that drives the command pipeline directly — no TCP loopback, no RESP encoding —
and resolves to native JS replies. An `-ERR` reply rejects with a
`RedisCommandError`, as the exported subclass when there is one
(`WrongTypeRedisError`, `UnknownRedisCommandError`, ...). An error inside a reply
stays in its place: `EXEC` with one failing command resolves to
`['OK', WrongTypeRedisError, 2]`. Standalone only.

```typescript
import { createInMemoryClient } from 'js-redis-server'

const client = await createInMemoryClient({
  // databaseCount?, database?, returnBuffers?, seed?, randomSeed?, clock?
})

await client.command('SET', 'k', 'v')
await client.command('GET', 'k') // 'v'
await client.command('INCR', 'n') // 1 (number)
await client.command('HGETALL', 'h') // ['field', 'value', ...] — RESP2 shape
await client.command('HELLO', 3)
await client.command('HGETALL', 'h') // { field: 'value', ... } — RESP3 shape

client.close() // tears down its keyspace
```

After `close()`, a `QUIT` or a `CLIENT KILL` of the connection, every command
rejects with `InMemoryRedisClient is closed`, one still waiting for its reply
included. A command the server does not answer (`CLIENT REPLY OFF` / `SKIP`)
resolves to `undefined`.

It takes the same `seed` array as `createRedisMock().seed()` to pre-populate its
keyspace before the first command. Need to drive an existing `createRedisMock()`'s
keyspace instead of an independent one? Construct `InMemoryRedisClient` directly
with that mock's `state` and an executor from `js-redis-server/core`:

```typescript
import { createRedisMock, InMemoryRedisClient } from 'js-redis-server'
import { createRedisCommandExecutor } from 'js-redis-server/core'

const mock = await createRedisMock()
const client = new InMemoryRedisClient({
  server: mock.state,
  executor: createRedisCommandExecutor(),
})
```

### `createInMemoryRedis` — several socketless connections

`createInMemoryClient()` is one connection to a keyspace of its own. When a test
needs several connections to the same keyspace (pub/sub, `MONITOR`, a `BLPOP`
that another connection wakes), create the instance and call `connect()` for
each of them:

```typescript
import { createInMemoryRedis } from 'js-redis-server'

const redis = await createInMemoryRedis({
  // databaseCount?, seed?, randomSeed?, clock?, enableDebugCommand?,
  // compatibility?
})
const consumer = redis.connect() // { database?, returnBuffers? }
const producer = redis.connect()

const job = consumer.command('BLPOP', 'jobs', 0)
await producer.command('RPUSH', 'jobs', 'a')
await job // ['jobs', 'a']

producer.close() // closes this connection only
redis.close() // tears down the keyspace
```
