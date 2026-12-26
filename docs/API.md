# API reference

How to run a server or a cluster, from the command line or from your code, and
every function and option that the package exports.

- New here? Start with the [README](../README.md).
- Writing tests? The [testing guide](TESTING.md) shows how to set up a mock, seed
  data and move time.
- Want a client without a network connection? See
  [socketless client mocks](SOCKETLESS-MOCKS.md).

## Contents

- [Running a standalone server](#running-a-standalone-server)
- [Running a cluster](#running-a-cluster)
- [CLI](#cli)
- [Compatibility Profiles](#compatibility-profiles)
- Options explained: [bind host](#bind-host), [password](#password),
  [random seed](#random-seed), [closing](#closing)
- Controlling a mock: [disconnecting and restarting](#disconnecting-and-restarting),
  [failing and delaying commands](#failing-and-delaying-commands),
  [recording commands](#recording-commands),
  [waiting for blocked clients](#waiting-for-blocked-clients)
- [Package entry points](#package-entry-points)
- [Functions of `js-redis-server`](#functions-of-js-redis-server)
  - [`createRedisServer`](#createredisserver)
  - [`createRedisCluster`](#createrediscluster)
  - [`RedisCluster`](#rediscluster)
  - [`seedStandalone` and `seedCluster`](#seedstandalone-and-seedcluster)
  - [`resolveCompatibilityProfile` and version gates](#resolvecompatibilityprofile-and-version-gates)
  - [Error classes](#error-classes)
- [Functions of `js-redis-server/core`](#functions-of-js-redis-servercore)
  - [Assembling a server by hand](#assembling-a-server-by-hand)
  - [`RedisServerState`](#redisserverstate)
  - [`createRedisCommandExecutor`](#createrediscommandexecutor)
  - [`defineCommand`](#definecommand)
  - [`Resp2Server`](#resp2server)
  - [`createVirtualConnection`](#createvirtualconnection)

## Running a standalone server

```typescript
import { createRedisServer } from 'js-redis-server'

const server = await createRedisServer({ port: 6379 })
console.log(`Listening on ${server.host}:${server.port}`)

await server.close()
```

- Without `port`, the server takes a free one. Read it from `server.port`.
- It accepts connections from the same machine only. See [bind host](#bind-host)
  to change that.
- All options are under [`createRedisServer`](#createredisserver).

In a test suite, prefer
[`createRedisMock()`](TESTING.md#use-as-a-redis-mock-in-tests). It starts the
same server and adds seeding, resetting and [faults](#failing-and-delaying-commands).

## Running a cluster

Pass `cluster` to the same function. It builds and starts every node:

```typescript
import { createRedisServer } from 'js-redis-server'

const cluster = await createRedisServer({
  cluster: { masters: 3, replicas: 1 },
  basePort: 30000,
})
console.log(cluster.nodes.map(node => `${node.host}:${node.port}`))

await cluster.close()
```

- `replicas` counts the replicas of each master. This cluster has six nodes, on
  the ports 30000 to 30005.
- Without `basePort`, every node takes a free port.
- To build a cluster now and start it later, use
  [`createRedisCluster`](#createrediscluster).

### Cluster node ids

`nodes[i].id` is the id to pass to a `CLUSTER` subcommand:

```typescript
import { Redis } from 'ioredis'

const [source, target] = cluster.nodes // the first master owns slot 3300
const client = new Redis(source.port, source.host)
await client.cluster('SETSLOT', 3300, 'MIGRATING', target.id)
```

- An id is 40 hexadecimal digits and random, as on a real server. `CLUSTER MYID`,
  `NODES`, `SLOTS` and `SHARDS` report the same id.
- `nodes` lists the masters first, then the replicas of the first master, then
  those of the second, and so on.
- `restart()` keeps the ids. With the same [`randomSeed`](#random-seed) and the
  same number of nodes, two clusters have the same ids.
- Do not write names such as `master-0` in your code. Older versions of this
  package used them, and now they are unknown.

## CLI

```bash
# A single server on port 6379
npx js-redis-server

# Another port
npx js-redis-server --port 6380

# Accept connections from other machines or containers
npx js-redis-server --host 0.0.0.0

# A cluster with 3 masters and a replica for each
npx js-redis-server --cluster --masters 3 --slaves 1

# Behave like Redis 6.2
npx js-redis-server --compat redis-6.2
```

Press Ctrl+C to stop the server.

**Mode**

| Option | Default | What it does |
| --- | --- | --- |
| `--single` | yes | Runs a single server |
| `--cluster` | no | Runs a cluster |
| `--mode <single\|cluster>` | `single` | The same choice, as a value |

**Single server**

| Option | Default | What it does |
| --- | --- | --- |
| `--port <number>` | `6379` | Port to listen on; `0` takes a free one |

**Cluster**

| Option | Default | What it does |
| --- | --- | --- |
| `--masters <number>` | `3` | Number of masters |
| `--slaves <number>` | `0` | Number of replicas for each master |
| `--base-port <number>` | `30000` | Port of the first node; the others follow |

**Both modes**

| Option | Default | What it does |
| --- | --- | --- |
| `--host <address>` | `127.0.0.1` | [Address to bind](#bind-host); `0.0.0.0` is every interface |
| `--compat <preset>` | `redis-8.0` | [Compatibility profile](#compatibility-profiles) |
| `--enable-debug-command <no\|local\|yes>` | `no` | Who may run `DEBUG`. Redis 6.2 always allows it |
| `--availability-zone <zone>` | none | Zone that a Valkey profile reports |
| `--requirepass <password>` | none | Password that clients must send with `AUTH` |
| `--lua-instruction-limit <number>` | `50000000` | Lua instructions that one script may run |
| `-d`, `--debug` | off | Prints debug logs, and stack traces of errors |
| `-h`, `--help` | | Prints the options |

- The environment variable `REDIS_COMPAT` sets the profile too. `--compat` wins
  when both are given.
- An option that does not exist, or a port that is taken, ends the command with
  exit code 1.

## Compatibility Profiles

A profile makes the server answer like one release of Redis or Valkey. Pick the
one that you run in production:

```typescript
import { createRedisServer } from 'js-redis-server'

const server = await createRedisServer({ compatibility: 'redis-6.2' })
```

Supported presets are `redis-6.2`, `redis-7.0`, `redis-7.2`, `redis-7.4`,
`redis-8.0`, `valkey-8.0` and `valkey-9.0`.
The default is `redis-8.0`. Every function that creates a server, a mock or a
socketless client takes the `compatibility` option, and the CLI has `--compat`.

### What a profile changes

- **Which commands exist.** `EXPIRETIME` is an unknown command on `redis-6.2`.
- **Which subcommands and options exist.** `EXPIRE key 10 NX` needs `redis-7.0`.
- **What replies look like.** `ZSCORE` answers `0.10000000000000001` on
  `redis-7.0` and `0.1` from `redis-7.2`.
- **How errors read.** The errors of Lua scripts differ most.

A profile does not add commands that this package does not implement. See
[command coverage](COMMANDS.md) for those.

Two pages have the details:

- [What changes between profiles](PROFILE-DIFFERENCES.md): the differences by
  command family, in words. Read this one to see what a profile means for you.
- [Compatibility matrix](COMPATIBILITY-MATRIX.md): a yes / no table of every
  gated command, subcommand and behavior.

### Valkey preset targets

A preset stands for one release, not for a release line. `valkey-8.0` is Valkey
8.0.0 and `valkey-9.0` is Valkey 9.0.0. There is no preset for 8.1 or 9.1.

- What a later release added is missing. `valkey-9.0` has no `HGETDEL`, `MSETEX`
  or `CLUSTERSCAN`, as these are new in Valkey 9.1.
- What Redis 7.0 added is there, as Valkey started from Redis 7.2.
- A preset does not have everything that its release has. `COMMANDLOG`, for
  example, is
  [not implemented yet](https://github.com/fatal10110/js-redis-server/issues/300).

### Other versions

Pass a flavor and a version to get a release that has no preset, down to the
patch:

```typescript
const server = await createRedisServer({
  compatibility: { flavor: 'valkey', version: '9.0.5' },
})
```

- `flavor` is `'redis'` or `'valkey'`, and `'redis'` when you leave it out.
  `version` is `'8.0.0'` when you leave it out.
- You need this for [behavior that came in a patch
  release](PROFILE-DIFFERENCES.md#behavior-that-depends-on-the-patch-release)
  after the preset's version.
- It turns on only the differences that this package knows. `9.1.0` adds
  `HGETDEL`, but not `MSETEX`, `CLUSTERSCAN`, `HSETEX ... NX` or `CLUSTER KEYSLOT`
  on a standalone server.

## Bind host

By default a server accepts connections from its own machine only. Set `host`, or
`--host` on the command line, to bind another address:

```typescript
const server = await createRedisServer({ host: '0.0.0.0', port: 6379 })
console.log(server.host) // 127.0.0.1
```

- The server reports the host that you set, and cluster nodes announce it.
- `0.0.0.0` and `::` accept connections on every interface, but no client can
  connect to them. So `host`, `url`, `addresses()` and cluster nodes give the
  loopback address instead, `127.0.0.1` or `::1`.

## Password

```typescript
const server = await createRedisServer({ requirepass: 'secret' })
const client = new Redis(server.port, server.host, { password: 'secret' })
```

- Clients must send the password with `AUTH`, or get `NOAUTH`. No address or URL
  of a server or mock contains it.
- In a cluster, every node has the same password.
- `CONFIG SET requirepass` changes it while the server runs.

## Random seed

`SPOP`, `SRANDMEMBER`, `RANDOMKEY`, `HRANDFIELD`, `ZRANDMEMBER` and `math.random`
in Lua answer at random. With `randomSeed`, they answer the same on each run:

```typescript
const mock = await createRedisMock({ randomSeed: 42 })
```

Two servers with the same seed give the same answers when they get the same
commands in the same order. The seed is an integer from 0 to 4294967295. Every
function that creates a server, a mock or a socketless client takes it. Do not
mix it up with `seed`, which loads keys.

- `VRANDMEMBER`, the counter of `OBJECT FREQ`, `LOLWUT` of Valkey 9.0 and the
  [ids of cluster nodes](#cluster-node-ids) follow the seed too.
- `CLUSTER MYSHARDID`, `master_replid` in `INFO` and `ACL GENPASS` do not.
- `mock.flush()` and `mock.reset()` do not start the sequence again. A new mock
  does.
- Each node of a cluster has its own sequence.
- `ioredis` sends a command without a key, such as `RANDOMKEY`, to a node that it
  picks at random itself.
- A new version of this package may pick other members for the same seed.

`math.random` starts as after `math.randomseed(randomSeed)`. On `redis-6.2` that
happens before every script, and on later profiles once for the server. Without
`randomSeed` it gives the same numbers on each run, as on a real server that has
just started. The exception is a `redis-6.2` script that calls
`redis.replicate_commands()` before it writes: other numbers follow each call, and
only `randomSeed` makes them repeat.

## Closing

```typescript
await server.close()
```

- `close()` stops listening and drops every client, blocked ones included. It
  never waits for clients to leave.
- Calling it again is harmless.
- A mock also accepts `close({ force: true })`. It does the same, and only makes
  the intent visible in your test.

## Disconnecting and restarting

A [`createRedisMock()`](TESTING.md) handle can break connections, so you can test
how your application reconnects:

```typescript
import { Redis } from 'ioredis'
import { createRedisMock } from 'js-redis-server'

const mock = await createRedisMock()
const client = new Redis(mock.url)

const reconnected = new Promise(resolve => client.once('ready', resolve))
await mock.disconnectClients() // or mock.restart()
await reconnected
```

- `disconnectClients()` drops every connection. The server keeps listening and
  keeps its data, so clients can reconnect at once.
- `restart()` closes the mock and starts it on the same ports, so `url` stays
  valid. It also starts a mock that you closed.
- `restart()` rejects, and leaves the mock closed, when another process took a
  port in the meantime.

Both work for a standalone mock and for a cluster.

> **Wait for the client before you send the next command.** It notices the lost
> connection a moment later, and a command sent before that may fail. Do not wait
> with `events.once()`: it rejects when the client emits `error` first, as
> node-redis does.

`restart()` keeps what a real server with its default configuration keeps when it
is shut down cleanly:

| Kept | Lost |
| --- | --- |
| Keys and their TTLs | Connections, with their transactions and subscriptions |
| Functions | Scripts: `EVALSHA` answers `NOSCRIPT` |
| Slots and node ids of a cluster | Parameters set with `CONFIG SET`, also a changed `port` |
| The options of the mock | Users made with `ACL SETUSER` |
| A clock moved by `advanceTime()` or `setTime()` | |

- To restart without the data, as after a crash with nothing saved, call
  `mock.flush()` first.
- The counters of `INFO` and the client ids go on after a restart.

## Failing and delaying commands

A `createRedisMock()` handle, standalone or cluster, can make commands fail or
answer late, so you can test how your application copes.

### `failNext(command, error)`

The next such command gets `error` instead of running. It may come from any
client, on any node. Calls add up: here the third attempt succeeds.

```typescript
async function getWithRetry(client: Redis, key: string, attempts = 3) {
  for (;;) {
    try {
      return await client.get(key)
    } catch (err) {
      const loading = (err as Error).message.startsWith('LOADING')
      if (!loading || --attempts === 0) throw err
    }
  }
}

const mock = await createRedisMock()
const client = new Redis(mock.url) // ioredis
await mock.seed([{ key: 'greeting', type: 'string', value: 'hello' }])

const loading = 'LOADING Redis is loading the dataset in memory'
mock.failNext('GET', loading)
mock.failNext('GET', loading)
assert.strictEqual(await getWithRetry(client, 'greeting'), 'hello')
```

- `error` is the code and the message, as in the reply. An error that does not
  start with a code in capitals gets `ERR`.
- In `MULTI`, the command is not queued, and `EXEC` answers `EXECABORT`. A command
  that was already queued fails inside `EXEC`: its error is in the array, and the
  other commands run.
- In a script or function, `redis.call()` raises the error and `redis.pcall()`
  returns it.
- A command that the server refuses for another reason does not count. Examples
  are `NOAUTH`, `NOPERM`, `MOVED` and a wrong number of arguments.

### `delay(command, ms)`

Every such command gets its reply `ms` milliseconds late:

```typescript
const client = new Redis(mock.url, { commandTimeout: 100 })
mock.delay('INCR', 60_000)
await assert.rejects(client.incr('hits'), /Command timed out/)
mock.delay('INCR', 0) // no delay any more
```

- The command itself runs at once. Above, `hits` is 1 after the timeout.
- Errors and `QUEUED` are late too.
- Other clients are not held up. Later commands of the same connection wait,
  because replies keep their order. Messages to that connection wait as well.
- `delay(command, 0)` ends the delay and sends the replies that it holds back. So
  does a second `delay()` for the same command, which replaces the first.
- Commands that run inside a script or `EXEC` are not delayed. Delay `EVAL` or
  `EXEC` instead.
- The delay is real time: `advanceTime()` does not shorten it.

### For both

- The command name may be in any case. `'CONFIG|GET'` names one subcommand.
- A command that the mock does not have throws an error.
- `reset()` removes all failures and delays. `flush()`, `disconnectClients()` and
  `restart()` keep them.

## Recording commands

A `createRedisMock()` handle, standalone or cluster, can tell which commands your
application sent.

### `commands()`

Create the mock with `recordCommands: true`. Without it, `commands()` throws.

```typescript
const mock = await createRedisMock({ recordCommands: true })
const client = new Redis(mock.url, { connectionName: 'cache' }) // ioredis
await client.set('greeting', 'hello', 'EX', 60)

const sets = mock.commands().filter(({ command }) => command === 'SET')
assert.deepStrictEqual(sets[0].args, ['greeting', 'hello', 'EX', '60'])
assert.strictEqual(sets[0].client.name, 'cache')
```

Each entry has:

| Field | Content |
| --- | --- |
| `command` | The name in upper case: `SET`, `CONFIG` |
| `args` | The arguments as strings; a subcommand is the first one |
| `rawArgs` | The arguments as `Buffer`s, for binary values |
| `database` | The database that the client had selected |
| `client.id` | The `CLIENT ID`; each node counts its own |
| `client.name` | The name set with `CLIENT SETNAME`, or `null` |
| `client.address` | The client's end of the connection, `host:port` |
| `client.nodePort` | The port of the node |

- The list has everything that clients sent: refused and unknown commands, and
  what a client library sends by itself, such as `HELLO` and `INFO`. Filter it by
  `command` or `client`.
- It also has `AUTH`, **with its password**.
- A command queued in `MULTI` is there once. Commands that a script runs are not.
- The commands are in the order in which the mock took them, over all nodes.
- `reset()` empties the list. `flush()`, `disconnectClients()` and `restart()`
  keep it.

### `on('command', listener)`

Calls `listener` with the same kind of entry, just before the command runs. It
needs no option, and returns a function that removes the listener:

```typescript
const stop = mock.on('command', ({ command, args }) => {
  console.log(command, ...args)
})
await client.get('greeting') // prints: GET greeting
stop()
```

- `reset()` keeps the listeners.
- An error that a listener throws is an uncaught exception, which fails the test.
  The command still runs.

## Waiting for blocked clients

A `createRedisMock()` handle, standalone or cluster, knows who waits for what. All
three methods cover every node and every database.

### `waitForBlocked(key)`

Resolves once a client is blocked on `key`. Your test can then write to the key,
without sleeping first:

```typescript
const job = consumer.blpop('jobs', 0)
await mock.waitForBlocked('jobs')
await producer.rpush('jobs', 'a')
assert.deepStrictEqual(await job, ['jobs', 'a'])
```

- It resolves at once if a client is already blocked on the key.
- It has no timeout of its own.
- It rejects when the mock is closed, or closes while it waits. `restart()` does
  not end it.
- A blocking command in `MULTI` or in a script does not block, so it does not
  count. Neither does a client that `CLIENT PAUSE` holds.

### `blockedClients()`

`await mock.blockedClients()` lists the clients that are blocked now. Each entry
has `command`, `keys`, `database` and `client`, as in
[recorded commands](#commands). `keys` is empty for `WAIT` and `WAITAOF`.

### `watchedKeys()`

`mock.watchedKeys()` lists the keys under `WATCH`, one entry for each client and
key. Each entry has `key`, `database` and `client`.

- A write to a watched key takes its client off the list. Its `EXEC` can only
  fail, so the server drops all its watches.
- After `mock.flush()`, `FLUSHALL`, `FLUSHDB` or `SWAPDB` the `EXEC` fails too,
  but the client stays on the list until then.

## Package entry points

The package has an ES module and a CommonJS build, each with type declarations.
There are two import paths:

```typescript
// What most users need
import { createRedisMock, RedisCommandError } from 'js-redis-server'

// The building blocks, to add commands or assemble a server yourself
import { defineCommand, Resp2Server } from 'js-redis-server/core'
```

**`js-redis-server`** has the functions that create servers, mocks and socketless
clients, seeding, compatibility helpers and the error classes. From the core it
has only the types that these functions use, such as `RedisServerState`.

**`js-redis-server/core`** has the parts that these functions are made of: the
server state, the command executor, transports, execution policies, the Lua
runtime and the command schema builder `t`. It also has every command definition
by name, such as `getCommand` and `hsetCommand`, and all of them as
`redisCommandDefinitions`.

The package is also published as `js-valkey-server`, with the same functions
under `js-valkey-server` and `js-valkey-server/core`.

## Functions of `js-redis-server`

| Function or class | What it creates | Documented in |
| --- | --- | --- |
| `createRedisMock` | A server or cluster for tests | [Testing guide](TESTING.md#createredismock-options) |
| `createValkeyMock` | The same function under another name | [Testing guide](TESTING.md#createredismock-options) |
| `createRedisServer` | A server or cluster that runs until you close it | [below](#createredisserver) |
| `createRedisCluster` | A cluster that you start yourself | [below](#createrediscluster) |
| `createIoredisMock` | An ioredis client without a network connection | [Socketless mocks](SOCKETLESS-MOCKS.md#createioredismock) |
| `createNodeRedisMock` | A node-redis client without a network connection | [Socketless mocks](SOCKETLESS-MOCKS.md#createnoderedismock) |
| `createInMemoryClient` | A small client of our own | [Socketless mocks](SOCKETLESS-MOCKS.md#createinmemoryclient) |
| `createInMemoryRedis` | Several of these clients on the same data | [Socketless mocks](SOCKETLESS-MOCKS.md#createinmemoryredis) |
| `MockClock` | A clock to move, for socketless mocks | [Socketless mocks](SOCKETLESS-MOCKS.md#moving-time) |

`createValkeyMock` also defaults to `redis-8.0`. Pass `compatibility` to get a
Valkey profile.

### `createRedisServer`

```typescript
createRedisServer(options?: CreateRedisServerOptions): Promise<RedisServerHandle>
createRedisServer(options: CreateRedisServerClusterOptions): Promise<RedisCluster>
```

Starts a server, or a whole cluster when you pass `cluster`. It is listening when
the promise resolves. See the examples for a
[standalone server](#running-a-standalone-server) and a
[cluster](#running-a-cluster).

**Options of a standalone server**

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `port` | `number` | `0` | Port to listen on; `0` takes a free one |
| `databaseCount` | `number` | `16` | Number of databases |

**Options of a cluster**

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `cluster` | `{ masters: number; replicas?: number }` | none | Builds a cluster; `replicas` is per master, 0 by default |
| `basePort` | `number` | `0` | Port of the first node; `0` takes a free one for each |
| `databasesPerNode` | `number` | `1` | Databases of each node; more than one needs Valkey 9.0 |

#### Common options

Both forms take these:

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `host` | `string` | `'127.0.0.1'` | [Address to bind](#bind-host) |
| `compatibility` | `CompatibilitySpec` | `'redis-8.0'` | [Which release to behave like](#compatibility-profiles) |
| `requirepass` | `string` | none | [Password](#password) that clients must send |
| `enableDebugCommand` | `'no' \| 'local' \| 'yes'` | `'no'` | Who may run `DEBUG` |
| `availabilityZone` | `string` | `''` | Zone that the server reports, on Valkey profiles only |
| `luaInstructionLimit` | `number` | `50000000` | Lua instructions that one script may run |
| `randomSeed` | `number` | none | Makes [random replies repeatable](#random-seed) |
| `logger` | `Pick<Logger, 'error'>` | `console.error` | Receives internal errors |

- `enableDebugCommand: 'local'` allows clients that connect from the same machine.
  Redis 6.2 has no such setting, so `redis-6.2` always allows `DEBUG`.
- `availabilityZone` shows in `CONFIG GET` on every Valkey profile, and in `HELLO`
  from Valkey 8.1. Setting it on a Redis profile throws an error.
- `luaInstructionLimit` takes 1 to 4294967295. A script that goes past it ends
  with an error. Real servers have no such limit.

**What a standalone server returns**

| Member of `RedisServerHandle` | What it is |
| --- | --- |
| `host`, `port` | Where to connect |
| `close()` | [Stops the server](#closing) |
| `state` | The data and settings, a [`RedisServerState`](#redisserverstate) |
| `server` | The TCP listener, a [`Resp2Server`](#resp2server) |

A cluster returns a [`RedisCluster`](#rediscluster).

### `createRedisCluster`

```typescript
import { createRedisCluster } from 'js-redis-server'

const cluster = createRedisCluster({ masters: 3, basePort: 0 })
await cluster.listen()

await cluster.close()
```

Builds a cluster without starting it. Use it when you want to decide when
`listen()` runs, or to delay the replicas. Otherwise use
[`createRedisServer`](#running-a-cluster) with `cluster`.

```typescript
createRedisCluster(options: RedisClusterOptions): RedisCluster
```

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `masters` | `number` | **required** | Number of masters |
| `basePort` | `number` | **required** | Port of the first node; `0` takes a free one for each |
| `replicasPerMaster` | `number` | `0` | Number of replicas for each master |
| `databasesPerNode` | `number` | `1` | Databases of each node; more than one needs Valkey 9.0 |
| `replicaUpdateDelayMs` | `number` | `0` | How late replicas apply a write, in milliseconds |

It also takes the [common options](#common-options) of `createRedisServer`: `host`, `compatibility`, `requirepass`, `enableDebugCommand`,
`availabilityZone`, `luaInstructionLimit`, `randomSeed` and `logger`.

### `RedisCluster`

What `createRedisCluster()` returns, and `createRedisServer()` for a cluster.

| Member | What it does |
| --- | --- |
| `nodes` | The nodes, [masters first](#cluster-node-ids) |
| `listen()` | Starts every node, also after `close()` |
| `close()` | [Stops every node](#closing) |
| `restart()` | Closes and starts again, and [keeps the data](#disconnecting-and-restarting) |
| `disconnectClients()` | Drops every connection to every node |
| `getAddresses()` | The nodes as `host:port` strings |
| `topology` | The slot map of the cluster |

Each node has `id`, `role` (`'master'` or `'replica'`), `host`, `port` and
`server`. Here `server` is the [`RedisServerState`](#redisserverstate) of the node.

To find out which slots a master gets, call
`computeSlotRange(masterIndex, masters)`. It returns the first and the last slot:
`computeSlotRange(0, 3)` is `[0, 5460]`.

### `seedStandalone` and `seedCluster`

```typescript
import { createRedisServer, seedStandalone } from 'js-redis-server'

const server = await createRedisServer()
await seedStandalone(server.state, [
  { key: 'greeting', type: 'string', value: 'hello' },
])
```

They load keys into a server that is not a mock. A mock has
[`mock.seed()`](TESTING.md#seeding), which takes the same entries.

```typescript
seedStandalone(state: RedisServerState, entries: readonly SeedEntry[]): Promise<void>
seedCluster(cluster: RedisCluster, entries: readonly SeedEntry[]): Promise<void>
```

`seedCluster` writes each key to the master that owns its slot. The replicas of
that master get it too.

### `resolveCompatibilityProfile` and version gates

These helpers tell what a [profile](#compatibility-profiles) has. Use them to
skip a test, or to expect another reply:

```typescript
import { resolveCompatibilityProfile } from 'js-redis-server'

const profile = resolveCompatibilityProfile('redis-7.2')
profile.version // '7.2.4'
profile.has('hscan.novalues') // false
```

- `resolveCompatibilityProfile(spec?)` returns a profile with `flavor`, `version`,
  `versionNum` and `has(feature)`. An unknown preset or an invalid version throws.
- The feature ids are the rows of the
  [matrix](COMPATIBILITY-MATRIX.md#behavior-gates).
- `FEATURE_GATES` maps each feature id to a `VersionGate`.
- `gateSatisfied(gate, profile)` checks a gate of your own.

A `VersionGate` names the first version that has a behavior, for each flavor:

| Gate | Who has the behavior |
| --- | --- |
| `{ redis: '7.0.0', valkey: '7.2.0' }` | Redis from 7.0.0, Valkey from 7.2.0 |
| `{ valkey: '9.0.0' }` | Valkey from 9.0.0, and no Redis |
| `{ redis: ['7.2.16', '7.4.11', '8.2.9'] }` | Patch releases, see below |

The last form is for a change that came to several release lines at once. Redis
7.2 has it from 7.2.16, 7.4 from 7.4.11 and 8.2 from 8.2.9. Every line after the
last one in the list has it too, such as 8.4. An older line that is not listed
never has it, such as 8.0.

### Error classes

```typescript
import { createInMemoryClient, WrongTypeRedisError } from 'js-redis-server'

const client = await createInMemoryClient()
await client.command('SET', 'greeting', 'hello')
try {
  await client.command('LPUSH', 'greeting', 'a')
} catch (err) {
  err instanceof WrongTypeRedisError // true
}
```

An error reply of `createInMemoryClient()` is an instance of `RedisCommandError`,
with the error code in `code`. Real client libraries throw their own error
classes. These errors have a subclass:

| Class | Error reply |
| --- | --- |
| `NoAuthError` | `NOAUTH` |
| `WrongTypeRedisError` | `WRONGTYPE` |
| `ExecCommandAbortError` | `EXECABORT` |
| `RedisMovedError`, `RedisAskError` | `MOVED`, `ASK` |
| `RedisCrossSlotError`, `RedisTryAgainError` | `CROSSSLOT`, `TRYAGAIN` |
| `RedisClusterDownError` | `CLUSTERDOWN` |
| `UnknownRedisCommandError` | `ERR unknown command ...` |
| `UnknownSubcommandError` | `ERR unknown subcommand ...` |
| `WrongNumberOfArgumentsError` | `ERR wrong number of arguments ...` |

## Functions of `js-redis-server/core`

You need these only to add your own commands or policies, or to use another
transport. [Architecture](ARCHITECTURE.md) explains how the parts work together.

A name to watch out for: a `RedisServerState` is called `state` in some places and
`server` in others.

| Name | Where |
| --- | --- |
| `state` | `RedisServerHandle`, `RedisMock`, options of `attachSession` and `createVirtualConnection` |
| `server` | Nodes of a `RedisCluster`, options of `Resp2Server`, `ClientSession`, `InMemoryRedisClient` |

`RedisServerHandle.server` is the exception: it is the `Resp2Server`.

### Assembling a server by hand

```typescript
import {
  RedisServerState,
  createRedisCommandExecutor,
  Resp2Server,
} from 'js-redis-server/core'

const compatibility = 'redis-7.2'
const state = new RedisServerState({ compatibility, databaseCount: 16 })
const executor = createRedisCommandExecutor({ compatibility })
const server = new Resp2Server({ server: state, executor })

await server.listen(6379)
console.log(`Listening on ${server.getAddress()}`)

await server.close()
```

This is what `createRedisServer()` does for you. Give the state and the executor
the same `compatibility`.

### `RedisServerState`

```typescript
new RedisServerState(options?: RedisServerStateOptions)
```

Holds the databases, settings, users and scripts of one server.

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `databaseCount` | `number` | `1` | Number of databases |
| `clusterTopology` | `RedisClusterTopology` | none | The cluster of this node; needs `clusterNodeId` |
| `clusterNodeId` | `string` | none | Which node of `clusterTopology` this is |
| `replica` | `boolean` | `false` | A replica: its keys expire when its master deletes them |
| `activeExpiryIntervalMs` | `number \| false` | `100` | How often expired keys are removed; `false` turns it off |
| `clock` | `ServerClock` | real time | The time that the server goes by |

It also takes `compatibility`, `requirepass`, `enableDebugCommand`,
`availabilityZone`, `luaInstructionLimit` and `randomSeed`, with the
[same meaning and defaults](#common-options) as `createRedisServer`.

With `activeExpiryIntervalMs: false`, an expired key is still gone when a command
reads it.

### `createRedisCommandExecutor`

```typescript
createRedisCommandExecutor(options?: {
  compatibility?: CompatibilitySpec
  extraCommands?: readonly CommandDefinition[]
  policies?: readonly ExecutionPolicy[]
}): CommandExecutor
```

Runs commands on a `RedisServerState`.

| Option | Default | What it does |
| --- | --- | --- |
| `compatibility` | `'redis-8.0'` | Which commands exist; use the same value as for the state |
| `extraCommands` | none | [Your own commands](#definecommand); an existing name throws |
| `policies` | none | Checks that run before each command, after the ACL and cluster checks |

### `defineCommand`

```typescript
import {
  createRedisCommandExecutor,
  defineCommand,
  RedisResult,
  RedisValue,
  t,
  type CommandDefinition,
} from 'js-redis-server/core'

const greet = defineCommand({
  name: 'greet',
  schema: t.object({ name: t.bulk() }),
  flags: ['readonly'],
  keys: () => [],
  execute: ({ name }) =>
    RedisResult.create(RedisValue.simpleString(`Hello ${name.toString()}`)),
})

const executor = createRedisCommandExecutor({
  extraCommands: [greet as CommandDefinition<unknown>],
})
```

- `schema` describes the arguments and `keys` returns the keys among them, for
  cluster routing. `execute` gets the parsed arguments and the context of the
  call.
- The name is lowercased for you.
- It takes an object literal only. A variable or a class instance does not
  compile, and a class instance also throws a `TypeError` when it runs.
- For a class instance, call `CommandRegistry.register()`. It stores the object
  itself, whose `name` must be lowercase.

### `Resp2Server`

```typescript
new Resp2Server(options: Resp2ServerOptions)
```

The TCP listener. It speaks RESP2, and RESP3 to clients that ask for it.

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `server` | `RedisServerState` | **required** | The data to serve |
| `executor` | `CommandExecutor` | **required** | What runs the commands |
| `host` | `string` | `'127.0.0.1'` | [Address to bind](#bind-host) |
| `logger` | `Pick<Logger, 'error'>` | `console.error` | Receives internal errors |
| `onPortChange` | `(port: number) => void` | none | Called when `CONFIG SET port` moved the listener |

| Method | What it does |
| --- | --- |
| `listen(port?)` | Starts listening; without a port it takes a free one |
| `close()` | [Stops](#closing) and drops every client |
| `restart()` | Closes, then listens on the same port again |
| `disconnectClients()` | Drops every client and keeps listening |
| `getPort()`, `getAddress()` | The port, and `host:port` |

### `createVirtualConnection`

```typescript
import { createVirtualConnection } from 'js-redis-server/core'

const { clientSocket, done, close } = createVirtualConnection({
  state,
  executor,
})
```

Connects a client to a server without a TCP connection. `clientSocket` looks like
a `net.Socket`, and you hand it to a client library. `createIoredisMock` is built
on it.

| Option | Type | Default | What it does |
| --- | --- | --- | --- |
| `state` | `RedisServerState` | **required** | The data to serve |
| `executor` | `CommandExecutor` | **required** | What runs the commands |
| `logger` | `Pick<Logger, 'error'>` | `console.error` | Receives internal errors |
| `remoteAddress` | `string` | `'127.0.0.1'` | Address that the client library sees |
| `remotePort` | `number` | `6379` | Port that the client library sees |

`done` resolves once the session of the connection has ended. `close()` ends it.

The connection differs from TCP in three ways. ioredis and node-redis do not
notice, but code that reads the stream itself may:

- When the client ends first, its events come as `data`, `finish`, `end`,
  `close`. Over TCP, `finish` comes first.
- A client that ends its side and never reads can leave the session open until
  the stream closes.
- It uses `readable.iterator({ destroyOnReturn })`, which is experimental in
  Node.js.

See [known limits of the in-process
transport](ARCHITECTURE.md#known-limits-of-the-in-process-transport).
