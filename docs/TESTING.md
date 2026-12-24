# Testing guide

[Back to the quick start](../README.md)

`createRedisMock()` starts an in-memory Redis server for your tests. It listens
on a real port, so you connect the same client library that your application
uses.

- [Use as a Redis mock in tests](#use-as-a-redis-mock-in-tests)
- [Connecting your client](#connecting-your-client)
- [node:test](#nodetest)
- [vitest / jest](#vitest--jest)
- [Clearing data between tests](#clearing-data-between-tests)
- [Seeding](#seeding)
- [Cluster mocks](#cluster-mocks)
- [Compatibility profiles](#compatibility-profiles)
- [Moving time without waiting](#moving-time-without-waiting)
- [What the mock can do](#what-the-mock-can-do)
- [`createRedisMock` options](#createredismock-options)
- [Experimental: socketless client mocks](#experimental-socketless-client-mocks)

## Use as a Redis mock in tests

Install the package and the client that you use, for example
`npm install --save-dev js-redis-server ioredis`. Then create a mock, connect a
client, and close both when you are done:

```typescript
import { Redis } from 'ioredis'
import { createRedisMock } from 'js-redis-server'

const mock = await createRedisMock()
const redis = new Redis(mock.url)

await redis.set('greeting', 'hello')
console.log(await redis.get('greeting')) // hello

redis.disconnect()
await mock.close()
```

By default this is a standalone server with 16 databases on a free port. Pass
`cluster` to get a [cluster](#cluster-mocks) instead.

Close your clients before the mock. `mock.close()` drops the clients that are
still connected, and those then try to reconnect.

The later examples leave out imports and cleanup that you have already seen.

## Connecting your client

`mock.url` is the address as a URL. `mock.addresses()` gives the same as a list
of `{ host, port }`.

```typescript
// ioredis
import { Redis } from 'ioredis'
const redis = new Redis(mock.addresses()[0])

// node-redis
import { createClient } from 'redis'
const client = createClient({ url: mock.url })
await client.connect()
```

A connection starts on RESP2 and switches to RESP3 when the client asks for it.
ioredis 6 and node-redis 6 ask for RESP3 by default. ioredis 5 uses RESP2.

If your application connects as soon as it is imported, create the mock first
and give the application `mock.url` before you import it.

## node:test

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

## vitest / jest

This example also [seeds](#seeding) a key before each test:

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

## Clearing data between tests

A new `createRedisMock()` for each test gives full isolation. You can also share
one mock between the tests of a file. The mock never clears data by itself, so
call one of these in `afterEach`:

- `await mock.flush()` removes the keys of every database, on every node.
- `await mock.reset()` does the same and also undoes what tests changed on the
  server.

`reset()` undoes all of this:

- `CONFIG SET` values, a moved `port` included, go back to those at startup;
- the script cache is emptied;
- users made with `ACL SETUSER` are removed, and their connections closed;
- a `CLIENT PAUSE` ends;
- a [moved clock](#moving-time-without-waiting) goes back to the real time;
- `failNext()`, `delay()` and the recorded `commands()` are forgotten.

Neither of them removes function libraries. Use `FUNCTION FLUSH` for those.

## Seeding

`seed()` writes keys without a client:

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
```

Each entry is a `SeedEntry`:

| Field   | Content                                                       |
| :------ | :------------------------------------------------------------ |
| `key`   | The key, a string                                             |
| `type`  | `'string'`, `'hash'`, `'list'`, `'set'` or `'zset'`           |
| `value` | The data, see the next table                                  |
| `ttlMs` | Optional time to live, a positive whole number of milliseconds |
| `db`    | Optional database number, `0` by default                      |

| `type`     | `value`                            |
| :--------- | :--------------------------------- |
| `'string'` | `string \| number`                 |
| `'hash'`   | `Record<string, string \| number>` |
| `'list'`   | `(string \| number)[]`             |
| `'set'`    | `(string \| number)[]`             |
| `'zset'`   | `Record<string, number>`, member to score |

- In a cluster, each key goes to the master that owns its slot.
- An entry replaces the key with its value and TTL. Seeding the same entries
  again gives the same state.
- If one entry is invalid, the call rejects and writes nothing.
- If a key appears twice, the last entry wins. An empty collection leaves no key.
- Streams cannot be seeded yet. Add them with your client.

## Cluster mocks

Pass `cluster`, and give your client all the addresses:

```typescript
const mock = await createRedisMock({ cluster: { masters: 3, replicas: 1 } })
```

```typescript
// ioredis
import { Cluster } from 'ioredis'
const cluster = new Cluster(mock.addresses())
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

`replicas` is the number of replicas of each master, `0` by default. Everything
else on this page works the same for a cluster: `flush()`, `reset()`, `seed()`
and the clock act on all nodes.

**Keys that start with an empty hash tag.** Some clients compute another slot
than Redis for a key such as `{}{foo}`. They then get `MOVED`, from the mock and
from a real cluster alike:

- ioredis follows the redirect, so you notice nothing.
- node-redis before 6.3 can fail with the `MOVED` error. Avoid such keys there.
- node-redis 6.3 and later compute the right slot.

## Compatibility profiles

The mock behaves like Redis 8.0 by default. Pass `compatibility` to test against
an older Redis or against Valkey:

```typescript
const redis62 = await createRedisMock({ compatibility: 'redis-6.2' })

const valkeyCluster = await createRedisMock({
  cluster: { masters: 3 },
  compatibility: 'valkey-9.0',
})
```

Supported presets are `redis-6.2`, `redis-7.0`, `redis-7.2`, `redis-7.4`,
`redis-8.0`, `valkey-8.0`, and `valkey-9.0`. Each Valkey preset targets one
release, not a whole release line.

A profile decides which commands, subcommands and options exist, and how those
that changed between versions behave. For example, `EXPIRETIME` is an unknown
command under `redis-6.2`. A command that the mock does not implement stays
unknown under every profile.

- [Compatibility Profiles](API.md#compatibility-profiles) explains the presets
  and how to pin an exact version.
- The [compatibility matrix](COMPATIBILITY-MATRIX.md) lists the differences
  between the presets.
- [Supported commands](COMMANDS.md) lists what is implemented.

## Moving time without waiting

`mock.advanceTime(ms)` moves the clock of the mock ahead, so a test of a TTL does
not sleep:

```typescript
const mock = await createRedisMock()
const redis = new Redis(mock.addresses()[0])

await redis.set('session', 'alice', 'EX', 3600)
await mock.advanceTime(3_600_000)
assert.strictEqual(await redis.get('session'), null)
```

`mock.setTime(time)` moves the clock to a `Date` or a Unix time in milliseconds.
The clock runs on from the new time. All nodes of a cluster share it.

After a move:

- keys and hash fields that are due have expired, and their `expired` events are
  sent;
- blocking commands (`BLPOP`, `XREAD BLOCK`, `WAIT`, ...) and `CLIENT PAUSE` time
  out;
- idle times have grown, for example in `XPENDING`, `XCLAIM`, `XAUTOCLAIM`,
  `XINFO`, `CLIENT LIST` and `OBJECT IDLETIME`;
- `TIME`, the ids of `XADD *`, `LASTSAVE`, `ACL LOG` and `MONITOR` show the new
  time.

You can also move back in time. Expiry times stay where they are, so keys then
live longer. `mock.reset()` returns to the real time; `mock.flush()` does not. A
command that is still blocked at the reset keeps the time it had left.

Some things still take real time: `DEBUG SLEEP`, the connections of `MIGRATE`,
the `replicaUpdateDelayMs` of a cluster, and `mock.delay()`.

### Blocking commands

A blocking command only times out if it reached the mock before the move. Use
[`waitForBlocked()`](API.md#waiting-for-blocked-clients) to be sure:

```typescript
const pending = redis.blpop('jobs', 30)
await mock.waitForBlocked('jobs')
await mock.advanceTime(30_000)
assert.strictEqual(await pending, null)
```

### Fake timers of your test runner

The mock reads the time from `Date`. So
[`mock.timers`](https://nodejs.org/api/test.html#class-mocktimers) of
`node:test` moves TTLs too, but it does not end blocking commands or a
`CLIENT PAUSE`. Fake only `Date` (`apis: ['Date']`). Other faked timers are not
tested with this package.

The [socketless mocks](SOCKETLESS-MOCKS.md#moving-time) take a `MockClock`
instead.

## What the mock can do

These are the members of the `RedisMock` that `createRedisMock()` returns:

| Member | What it does |
| :-- | :-- |
| `host`, `port`, `url` | Where the mock listens; the first node of a cluster |
| `addresses()` | `{ host, port }` of every node |
| `seed(entries)` | [Writes keys](#seeding) |
| `flush()` | [Removes all keys](#clearing-data-between-tests) |
| `reset()` | [Removes all keys and undoes server changes](#clearing-data-between-tests) |
| `advanceTime(ms)`, `setTime(time)` | [Move the clock](#moving-time-without-waiting) |
| `failNext(command, error)` | [Makes the next such command fail](API.md#failing-and-delaying-commands) |
| `delay(command, ms)` | [Makes the reply of a command late](API.md#failing-and-delaying-commands) |
| `commands()`, `on('command', listener)` | [Which commands the clients sent](API.md#recording-commands) |
| `waitForBlocked(key)` | [Waits until a client is blocked on the key](API.md#waiting-for-blocked-clients) |
| `blockedClients()`, `watchedKeys()` | [Who is blocked, and which keys are watched](API.md#waiting-for-blocked-clients) |
| `disconnectClients()` | [Drops every connection](API.md#disconnecting-and-restarting), to test how you reconnect |
| `restart()` | [Restarts on the same ports](API.md#disconnecting-and-restarting) and keeps the data |
| `close()` | [Stops the mock](API.md#closing) and drops the clients that are still connected |
| `state` | The `RedisServerState` behind a standalone mock |
| `nodes` | The node handles behind a cluster mock |

After `CONFIG SET port`, `addresses()` gives the new port. `port` and `url` stay
as they were at startup.

`state` and `nodes` are for what the other members do not cover. See
[Server & Low-Level API](API.md).

## `createRedisMock` options

```typescript
createRedisMock(options?: CreateRedisMockOptions): Promise<RedisMock>
```

`createValkeyMock` is another name for the same function. It has the same
defaults, so pass `compatibility` to get Valkey behavior.

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `compatibility` | `CompatibilitySpec` | `'redis-8.0'` | [Which Redis or Valkey](#compatibility-profiles) to behave like |
| `host` | `string` | `'127.0.0.1'` | [Address to bind](API.md#bind-host); `0.0.0.0` accepts other machines |
| `requirepass` | `string` | none | Password that clients must give |
| `randomSeed` | `number` | none | Makes random replies [repeatable](API.md#random-seed) |
| `recordCommands` | `boolean` | `false` | Keeps what clients send, for [`commands()`](API.md#recording-commands) |
| `enableDebugCommand` | `'no' \| 'local' \| 'yes'` | `'no'` | Who may run `DEBUG`; always allowed on `redis-6.2` |
| `availabilityZone` | `string` | `''` | Zone that `CONFIG GET` and `HELLO` report (Valkey 8.0+) |
| `luaInstructionLimit` | `number` | `50000000` | Lua instructions after which a script ends with an error |
| `logger` | `Pick<Logger, 'error'>` | `console.error` | Where internal errors are written |

For a standalone mock only:

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `port` | `number` | `0` | Port to bind; `0` picks a free one |
| `databaseCount` | `number` | `16` | Number of databases |

For a cluster mock only:

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `cluster` | `{ masters: number; replicas?: number }` | none | Makes the mock a cluster |
| `basePort` | `number` | `0` | Port of the first node; `0` picks free ones |
| `databasesPerNode` | `number` | `1` | Databases of each node; more than one needs `valkey-9.0` |

No address or URL carries the password of `requirepass`, so give it to your
client yourself. `CONFIG SET requirepass` changes it.

## Experimental: socketless client mocks

Some helpers return a client object that talks to the in-memory server directly,
without a port or a network connection:

| Helper | What you get |
| :-- | :-- |
| `createIoredisMock()` | The real ioredis client |
| `createNodeRedisMock()` | A stand-in with the methods of a node-redis client |
| `createInMemoryClient()` | A small client with one method, `command()` |
| `createInMemoryRedis()` | Several such small clients on the same data |

They are experimental, and their API may still change. Prefer `createRedisMock()`
with a real client unless your tests cannot open a port, or you replace a client
mock such as `ioredis-mock`.

See [Socketless client mocks](SOCKETLESS-MOCKS.md) for examples, options and the
differences from the real clients.
