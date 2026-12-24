# Socketless client mocks

[Back to the testing guide](TESTING.md)

These helpers return a client object that talks to an in-memory Redis server
directly. There is no port, no network connection and no process to start.

> **Experimental.** The API of these helpers may still change. Prefer
> [`createRedisMock()`](TESTING.md) with a real client unless you have a reason
> not to: it also tests your connection options and your network code.

- [Which one do I need?](#which-one-do-i-need)
- [`createIoredisMock`](#createioredismock)
- [`createNodeRedisMock`](#createnoderedismock)
  - [Commands](#commands), [pub/sub](#pubsub), [`multi()`](#multi),
    [command options](#command-options)
  - [Close path](#close-path) and [closing by the server](#when-the-server-closes-the-connection)
  - [Cluster commands](#node-redis-cluster-commands)
  - [Differences from node-redis](#differences-from-node-redis)
- [`createInMemoryClient`](#createinmemoryclient)
- [`createInMemoryRedis`](#createinmemoryredis)
- [Common options](#common-options)
- [Moving time](#moving-time)
- [Reply shapes in RESP2 and RESP3](#reply-shapes-in-resp2-and-resp3)

## Which one do I need?

| Your code uses | Use | What it is |
| :-- | :-- | :-- |
| ioredis | `createIoredisMock()` | The real ioredis client over a fake socket |
| node-redis | `createNodeRedisMock()` | A stand-in with the methods of the node-redis client |
| Neither, one connection | `createInMemoryClient()` | A small client with a `command()` method |
| Neither, several connections | `createInMemoryRedis()` | A server object; each `connect()` gives such a client |

| | Cluster | `seed` option | Goes through RESP |
| :-- | :-- | :-- | :-- |
| `createIoredisMock()` | yes | yes | yes |
| `createNodeRedisMock()` | yes | no | no |
| `createInMemoryClient()` | no | yes | no |
| `createInMemoryRedis()` | no | yes | no |

All of them run the same commands as the TCP server and take the same
[compatibility profiles](TESTING.md#compatibility-profiles).

## `createIoredisMock`

This returns a **real** `ioredis` client. Only its network socket is replaced, so
your tests still run the command encoding, the reply parsing, pipelines and
pub/sub of ioredis. Install `ioredis` (5 or 6) yourself; it is an optional peer
dependency.

```typescript
import { createIoredisMock } from 'js-redis-server'

const redis = await createIoredisMock() // 16 logical DBs by default

await redis.set('k', 'v')
await redis.get('k') // 'v'
await redis.hset('h', 'f1', 'a', 'f2', 'b')
await redis.hgetall('h') // { f1: 'a', f2: 'b' }

await redis.quit() // tears down the in-memory state
```

Pass `cluster` for a real ioredis `Cluster` client:

```typescript
const cluster = await createIoredisMock({
  cluster: { masters: 3, replicas: 1 }, // replicas optional
})

await cluster.set('alpha', '1') // routed to its owning master
await cluster.get('alpha') // '1'

await cluster.quit()
```

`seed` writes keys before the client connects. It takes the same entries as
[`mock.seed()`](TESTING.md#seeding):

```typescript
const redis = await createIoredisMock({
  seed: [
    { key: 'user:1', type: 'string', value: 'alice' },
    { key: 'h:1', type: 'hash', value: { name: 'bob', age: 30 } },
    { key: 'temp', type: 'string', value: 'x', ttlMs: 50_000 },
  ],
})

await redis.get('user:1') // 'alice'
```

### Several ioredis clients

`redis.duplicate()` makes a second client on the same data:

- Each client closes on its own, so close every duplicate too. The in-memory
  server stops with the last open client.
- A client that connects after that finds the data again.

There is no option for ioredis' own options such as `keyPrefix`. Pass them to
`duplicate()`:

```typescript
const prefixed = redis.duplicate({ keyPrefix: 'app:' })
```

### Options of `createIoredisMock`

These come on top of the [common options](#common-options):

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `cluster` | `{ masters: number; replicas?: number }` | none | Makes a cluster; `replicas` counts per master |
| `databaseCount` | `number` | `16` | Number of databases, standalone only |
| `seed` | `SeedEntry[]` | none | Keys to write before the client connects |

`cluster.replicasPerMaster` is the older name of `replicas`.

### Differences from a real connection

- It is not a constructor like that of
  [`ioredis-mock`](https://www.npmjs.com/package/ioredis-mock). `await` the
  function and hand the client to your code.
- The client does not reconnect. When the server closes its connection, for
  example after `CLIENT KILL`, the client ends and later commands fail with
  `Connection is closed.`

## `createNodeRedisMock`

node-redis has no way to replace its socket, so this returns a **stand-in** (a
facade) with the same methods. With node-redis 5 or 6 installed, the command
methods take their arguments and shape their replies with node-redis' own code.
`redis` is an optional peer dependency, so install it yourself.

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

The client is already connected when you get it. Calling `connect()` on it again
does nothing, so code that calls `connect()` works too. The same goes for
`client.duplicate()`: it returns a second, open client on the same data.

### Options of `createNodeRedisMock`

These come on top of the [common options](#common-options):

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `cluster` | `{ masters, replicas?, useReplicas? }` | none | Makes a [cluster](#node-redis-cluster-commands) client |
| `databaseCount` | `number` | `16` | Number of databases, standalone only |
| `RESP` | `2 \| 3` | as node-redis | Protocol: 3 with node-redis 6 or none installed, else 2 |
| `socket` | `{ reconnectStrategy? }` | reconnects | [What to do](#when-the-server-closes-the-connection) when the server closes the connection |
| `commandOptions` | `object` | none | Default [command options](#command-options) |

There is no `seed` option. Write your data with the client.

The protocol decides the shape of some raw replies:

```typescript
const resp2 = await createNodeRedisMock({ RESP: 2 })
await resp2.sendCommand(['ZSCORE', 'z', 'm']) // '2.5' (RESP3: 2.5)
```

Set the protocol with `RESP`, not by sending `HELLO`. After a raw `HELLO`, some
methods misread their replies, as in node-redis.

### Commands

Each command of the installed node-redis has its method, in both spellings
(`zScore` and `ZSCORE`). Arguments, replies and argument errors are those of
node-redis:

```typescript
await client.hSet('user:1', { name: 'alice', age: 30 })
await client.set('k', 'v', { expiration: { type: 'EX', value: 10 }, NX: true })
await client.sAdd('tags', ['a', 'b'])
await client.zAdd('z', [
  { score: 2, value: 'a' },
  { score: 5, value: 'b' },
])
await client.zRange('z', 5, 2, { BY: 'SCORE', REV: true }) // ['b', 'a']

for await (const keys of client.scanIterator({ MATCH: 'user:*' })) {
  // one array of keys per SCAN reply
}
```

- `hScanIterator()`, `hScanValuesIterator()`, `hScanNoValuesIterator()`,
  `sScanIterator()` and `zScanIterator()` exist too.
- `sendCommand(args)` runs any command and returns the plain reply.
- `mSet()` rejects numbers with a `TypeError`, as in node-redis. `set()` and
  `hSet()` accept them as values.
- `eval()` returns the plain reply, as in node-redis.
- `select(db)` resolves to `undefined`. The client selects that database again
  after a reconnect.

In TypeScript most command methods are typed loosely, as
`(...args: any[]) => Promise<any>`. Cast the client to `RedisClientType` for the
types of node-redis.

### Pub/sub

`subscribe()`, `pSubscribe()` and `sSubscribe()` work as in node-redis, and so do
`unsubscribe()`, `pUnsubscribe()` and `sUnsubscribe()`. Shard channels
(`sSubscribe()`) need a profile of Redis 7.0 or later, or Valkey.

- `unsubscribe(channel, listener)` removes only that listener. The channel is
  unsubscribed with its last listener.
- `subscribe(channel, listener, true)` gives the listener `Buffer`s. The last
  argument is `bufferMode`.

### `multi()`

`exec()` handles errors as node-redis does:

| What went wrong | What `exec()` does |
| :-- | :-- |
| A command failed while it ran | Rejects with a `MultiErrorReply`; the other commands ran |
| A command was refused when queued, such as an unknown one | Rejects with the error of that command; nothing ran |
| An argument could not be encoded, such as a number in `mSet()` | Rejects with a `TypeError`; the other commands ran |
| A watched key changed, or the client reconnected after `watch()` | Rejects with a `WatchError`; nothing ran |

- `execAsPipeline()`, or `exec(true)`, sends the commands without a transaction.
  It rejects with the first error, and the other commands still run.
- The queue is kept, so a second `exec()` runs the same commands again.
- `discard()` ends the `multi()` without running it. node-redis does not have
  this method.

### Command options

`withTypeMapping()` and `withCommandOptions()` return the same client with other
options:

```typescript
import { RESP_TYPES } from 'redis'

const binary = client.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer })
await binary.get('k') // <Buffer 76>
```

| Option | Effect |
| :-- | :-- |
| `typeMapping` | Decodes replies to other types; needs node-redis 5 or later |
| `abortSignal` | Rejects a command, or a whole `multi()`, with `AbortError` if aborted before it is sent |
| `timeout`, `asap` | Accepted, no effect |

- A command counts as sent at the next `setImmediate`. A later abort changes
  nothing.
- `rejectInFlight` of node-redis 6.4 is not supported.
- The `commandOptions` option of `createNodeRedisMock()` sets defaults.
  `sendCommand(args, options)` takes them for one call.
- On a cluster client `withCommandOptions()` replaces all earlier options. On a
  standalone client it adds to them. Both are as in node-redis.

### Close path

This section is about the standalone client. A
[cluster client](#closing-a-cluster-client) closes differently.

| Call | Commands still waiting | Result | On a closed client |
| :-- | :-- | :-- | :-- |
| `quit()` | Finish first | Resolves to `'OK'` | Rejects |
| `close()` | Finish first | Resolves to `undefined` | Rejects |
| `destroy()` | Reject with `DisconnectsClientError` | Returns `undefined` at once | Throws |
| `disconnect()` | Reject with `DisconnectsClientError` | Resolves to `undefined` | Throws, does not reject |

- Each close emits `'end'` once. A clean close emits no `'error'`.
- Any command on a closed client rejects with `ClientClosedError`.
- A pub/sub call on a closed client does not fail. It waits, and runs after the
  next `connect()`.

**Closing twice in a teardown.** `disconnect()` on a closed client throws before
it returns a promise. So `client.disconnect().catch(...)` does not catch the
error, in node-redis and here. Use `try` / `catch`:

```typescript
import { ClientClosedError } from 'redis'

try {
  await client.quit()
} catch (err) {
  if (!(err instanceof ClientClosedError)) throw err
}
```

**Forcing a `quit()` that hangs.** A `quit()` behind a `BLPOP` that nobody
answers waits forever. Call `destroy()` to end it:

1. The blocked command and the pending `quit()` reject with
   `DisconnectsClientError`.
2. `destroy()` itself throws `ClientClosedError`, so catch it.
3. No `'end'` is emitted.

node-redis before 6.3 does the same. From 6.3 on, its `destroy()` does not throw
here, and it emits `'end'`.

**Opening again.** `connect()` opens a closed client again:

- The data is still there. The selected database is selected again.
- Channels and patterns that still have a listener are subscribed again before
  `'ready'`.
- You can send commands right after calling `connect()`, without waiting for it.
- If `quit()` is still waiting, `connect()` waits for it.
- A `watch()` from before makes the next `exec()` reject with a `WatchError`.

### Errors

Errors are instances of the classes that `redis` exports, so
`err instanceof ErrorReply` works in your code. A server error is a `SimpleError`,
which is also an `ErrorReply`. If `redis` is not installed, the classes have the
same names and messages, but you cannot import them: compare `err.message`.

An error inside an array or map reply stays in its place as an `Error` object.
Only an error that is the whole reply rejects.

### When the server closes the connection

`QUIT` or `SHUTDOWN` through `sendCommand()`, or a `CLIENT KILL` from any client,
makes the server close the connection. The client then does what node-redis does:

1. Commands without a reply reject with `SocketClosedUnexpectedlyError`.
2. The client emits `'error'`. Without a listener this is an uncaught exception,
   as in node-redis.
3. It reconnects and emits `'reconnecting'`, `'connect'` and `'ready'`. The
   database and the subscriptions are restored.

Turn reconnecting off with node-redis' `reconnectStrategy`, either `false` or a
function that returns `false` or an `Error`. The client then emits a second
`'error'` and is closed:

```typescript
const client = await createNodeRedisMock({
  socket: { reconnectStrategy: false },
})
client.on('error', () => {})
await client.sendCommand(['QUIT']) // 'OK', then isOpen is false
```

A cluster client stays open and emits `'node-error'` and `'node-reconnecting'`
instead. With `reconnectStrategy: false`, commands to that node reject with
`ClientClosedError`.

### node-redis cluster commands

Pass `cluster` for a cluster client:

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

**Where a command runs.** The rules are those of node-redis 6.2 and later:

| Command | Runs on |
| :-- | :-- |
| With keys of one slot | The master of that slot |
| `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS`, `TOUCH` | The master of each slot; the replies are merged |
| Other commands with keys of several slots, such as `RENAME` or `MSETNX` | Fail with `CROSSSLOT` |
| `DBSIZE`, `KEYS`, `FLUSHALL`, `PING`, `SCRIPT EXISTS`, `WAIT`, ... | Every master; the replies are merged |
| `CONFIG SET`, `SCRIPT LOAD`, `SCRIPT FLUSH`, ... | Every node |
| `SCAN` | One master after the other |
| Any other command without a key, such as `INFO` | One node, another one each time |

- A command that is split over slots is not atomic. Inside `multi()` it is not
  split, so there it fails with `CROSSSLOT`.
- `SCAN` cursors belong to the client that got them. It refuses any other cursor
  except `0`.
- To ask one server, use its own client:
  `(await cluster.nodeClient(node)).sendCommand(args)`.
- With node-redis 6.0 or 6.1 installed, each command goes to one node, as in
  those versions. Commands with keys of several slots then fail with `CROSSSLOT`.

**Members of the cluster client:**

| Member | What it is |
| :-- | :-- |
| `sendCommand(firstKey, isReadonly, args)` | Runs any command; `firstKey` picks the node |
| `multi(routing?)` | A transaction on the node that owns `routing`, else the first key |
| `masters`, `replicas` | Lists of nodes: `{ id, host, port, address, readonly }` |
| `slots` | 16384 entries, each with the `master` of the slot |
| `nodeByAddress` | A `Map` from `host:port` to the node |
| `nodeClient(node)` | A promise of the client of one node |
| `duplicate()` | A second client on the same data, already open |
| `pubSubNode` | The node and the client that hold the subscriptions, if any |
| `isOpen` | `false` after a close |

- If `firstKey` belongs to another node than the keys in `args`, `sendCommand()`
  rejects with `MaxCommandRedirectionsError`.
- The `multi()` of a cluster takes raw commands as
  `addCommand(firstKey, isReadonly, args)`. Its `execAsPipeline()` runs on one
  node, so a key of another node rejects with `MOVED`.
- Nothing listens on the ports of the nodes (7000 and up).
- The scan iterators and the pub/sub methods work as on the standalone client.

**Reading from replicas.** With
`cluster: { masters: 3, replicas: 1, useReplicas: true }`, read-only commands go
to the master and the replicas of a slot in turn. A `multi()` with only read-only
commands does so too. Without `useReplicas`, `replicas` is empty and the other
members do not list the replicas.

#### Closing a cluster client

- `quit()`, `close()`, `disconnect()` and `destroy()` all give `undefined`.
  `destroy()` is synchronous.
- `quit()` and `close()` wait for the commands that are already sent, a blocked
  one included.
- Each call emits `'disconnect'`, never `'end'`.
- Closing twice is fine. It does not throw.
- Commands on a closed cluster client reject with `ClientClosedError`.
- `connect()` does not open a closed cluster client again. Create a new one.
- Close every `duplicate()` before the client that you created first. That one
  owns the nodes.

### Differences from node-redis

The facade follows node-redis **6.4.0**. These things differ:

- **Not available:** `monitor()`, `createPool()`, `legacy()`, `ref()`, `unref()`,
  `withAbortSignal()`, `asap()`, client-side caching, the module commands
  (`json`, `ft`, `ts`, `bf`, ...), and the `scripts`, `functions` and `modules`
  options.
- **`connect()` on an open client** does nothing. node-redis rejects with
  `Socket already opened`.
- **`duplicate()`** returns an open client. In node-redis you must connect it.
- **Lists as separate arguments** work: `del('a', 'b')` deletes both keys.
  node-redis ignores all but the first, so write `del(['a', 'b'])`.
- **Commands on a subscribed client** always work. With `RESP: 2`, a real client
  gets an error for most of them, as RESP2 needs a second connection for that.
- **`destroy()` during a waiting `quit()`** throws `ClientClosedError`. From
  node-redis 6.3 on it does not.
- **`SHUTDOWN`** does not stop the in-memory server, so the client reconnects at
  once.
- **`quit()` after the server closed the connection** resolves. In node-redis it
  never settles if the client has not noticed the close yet.
- **A cluster command without a key** first goes to the first master. node-redis
  starts at a random node.

**With another node-redis version installed.** The command methods, the error
classes, the default protocol and the cluster routing follow the version that you
installed. These follow from that:

| Installed | Effect on the facade |
| :-- | :-- |
| None, or 4.x | Only the common commands have methods; use `sendCommand()` for others |
| 4.x | Server errors are `ErrorReply`, because `SimpleError` does not exist |
| Before 4.6.12 | `exec()` resolves with the errors inside the array of replies |
| 4.0.x | `ErrorReply` cannot be imported; compare `err.message` |

The rest behaves like 6.4.0, whatever you installed. If you use an older 6.x, your
real client differs from the facade here:

| Your version | What the real client does |
| :-- | :-- |
| Before 6.4 | `multi()` ignores an `abortSignal` |
| Before 6.4 | A type mapping does not reach the replies of `exec()`, only the conversions of the methods |
| Before 6.4 | A `select()` queued in `multi()` is not always restored after a reconnect |
| Before 6.4 | The cluster client has no scan iterators |
| Before 6.3 | A cluster key with an [empty first hash tag](TESTING.md#cluster-mocks) can fail with `MOVED` |
| Before 6.3 | `unsubscribe()` without arguments never settles while the client has patterns |
| Before 6.2.1 | RESP3 doubles can be off in the last digits |
| Before 6.2 | `hScanValuesIterator()` gives the fields, not the values |

## `createInMemoryClient`

Use this when your test needs Redis commands but no particular client library. It
returns an `InMemoryRedisClient`: one connection to a server of its own. Replies
are plain JavaScript values.

```typescript
import { createInMemoryClient } from 'js-redis-server'

const client = await createInMemoryClient()

await client.command('SET', 'k', 'v')
await client.command('GET', 'k') // 'v'
await client.command('INCR', 'n') // 1 (number)
await client.command('HSET', 'h', 'field', 'value')
await client.command('HGETALL', 'h') // ['field', 'value'] — RESP2 shape
await client.command('HELLO', 3)
await client.command('HGETALL', 'h') // { field: 'value' } — RESP3 shape

client.close() // stops its server
```

| Member | What it does |
| :-- | :-- |
| `command(name, ...args)` | Runs a command; arguments are strings, numbers or `Buffer`s |
| `send(name, ...args)` | The same as `command()` |
| `pushes(signal?)` | Iterates over [messages](#messages-and-monitor) that the server sends |
| `streaming` | `true` while the client is subscribed or runs `MONITOR` |
| `close()` | Closes the connection and stops the server |

### Options of `createInMemoryClient`

These come on top of the [common options](#common-options):

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `database` | `number` | `0` | Database to select first |
| `databaseCount` | `number` | `16` | Number of databases |
| `returnBuffers` | `boolean` | `false` | Returns `Buffer`s instead of strings |
| `seed` | `SeedEntry[]` | none | [Keys to write](TESTING.md#seeding) first |

### Errors and closing

- An error reply rejects with a `RedisCommandError`, or with a subclass such as
  `WrongTypeRedisError` or `UnknownRedisCommandError`.
- An error inside a reply stays in its place. An `EXEC` with a failed command
  resolves to, for example, `['OK', WrongTypeRedisError, 2]`.
- After `close()`, `QUIT` or a `CLIENT KILL`, every command rejects with
  `InMemoryRedisClient is closed`. So does one that was still waiting.
- After `CLIENT REPLY OFF` or `SKIP`, a command without a reply resolves to
  `undefined`.

### Using the data of a `createRedisMock()`

To run commands on a mock that you already have, build the client yourself:

```typescript
import { createRedisMock, InMemoryRedisClient } from 'js-redis-server'
import { createRedisCommandExecutor } from 'js-redis-server/core'

const mock = await createRedisMock()
const client = new InMemoryRedisClient({
  server: mock.state!, // set on a standalone mock
  executor: createRedisCommandExecutor(),
})
```

## `createInMemoryRedis`

Use this when a test needs several connections to the same data: pub/sub,
`MONITOR`, or a `BLPOP` that another connection wakes. Each `connect()` returns an
`InMemoryRedisClient`, described above.

```typescript
import { createInMemoryRedis } from 'js-redis-server'

const redis = await createInMemoryRedis()
const consumer = redis.connect()
const producer = redis.connect()

const job = consumer.command('BLPOP', 'jobs', 0)
await producer.command('RPUSH', 'jobs', 'a')
await job // ['jobs', 'a']

consumer.close() // closes this connection only
producer.close()
redis.close() // stops the server
```

It takes the [common options](#common-options), `databaseCount` and `seed`.
`connect()` takes `database` and `returnBuffers`. `redis.close()` does not close
the connections, so close them too.

### Messages and MONITOR

After `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` or `MONITOR`, read what the server
sends with `pushes()`. The loop ends when the connection closes or the optional
`AbortSignal` is aborted:

```typescript
const subscriber = redis.connect()
await subscriber.command('SUBSCRIBE', 'news')
await redis.connect().command('PUBLISH', 'news', 'hello')

for await (const message of subscriber.pushes()) {
  console.log(message) // ['message', 'news', 'hello']
  break
}
```

If you subscribe to several channels at once, `command()` resolves to the first
confirmation. The others come through `pushes()`, before any message.

## Common options

All four helpers take these:

| Option | Type | Default | Meaning |
| :-- | :-- | :-- | :-- |
| `compatibility` | `CompatibilitySpec` | `'redis-8.0'` | [Which Redis or Valkey](TESTING.md#compatibility-profiles) to behave like |
| `clock` | `MockClock` | real time | A clock that your test can [move](#moving-time) |
| `randomSeed` | `number` | none | Makes random replies [repeatable](API.md#random-seed) |
| `enableDebugCommand` | `'no' \| 'local' \| 'yes'` | `'no'` | Who may run `DEBUG` |

## Moving time

Create a `MockClock` and pass it as `clock`. Its `advanceTime()` and `setTime()`
do the same as [those of `createRedisMock()`](TESTING.md#moving-time-without-waiting):

```typescript
import { createIoredisMock, MockClock } from 'js-redis-server'

const clock = new MockClock()
const redis = await createIoredisMock({ clock })

await redis.set('session', 'alice', 'EX', 3600)
await clock.advanceTime(3_600_000)
assert.strictEqual(await redis.get('session'), null)
```

A blocking command only times out if it reached the server before the move. Ask a
second client whether it did:

```typescript
const other = redis.duplicate()

const pending = redis.blpop('jobs', 30)
while (!(await other.info('clients')).includes('blocked_clients:1')) {}
await clock.advanceTime(30_000)
assert.strictEqual(await pending, null)
```

Several mocks can share one clock, and then move together. A mock that you create
after a move starts at the moved time. `clock.setTime(Date.now())` goes back to
the real time.

## Reply shapes in RESP2 and RESP3

RESP2 has no type for maps, doubles or booleans, so some raw replies change with
the protocol. This matters for `createInMemoryClient()`, and for `sendCommand()`,
`eval()` and `multi().addCommand()` of `createNodeRedisMock()`:

| Reply | RESP2 | RESP3 |
| :-- | :-- | :-- |
| `HGETALL`, `CONFIG GET` | `['f1', 'v1']` | `{ f1: 'v1' }` |
| `ZSCORE`, `ZINCRBY` | `'2.5'` | `2.5` |
| `ZRANGE ... WITHSCORES` | `['a', '1', 'b', '2']` | `[['a', 1], ['b', 2]]` |
| `HRANDFIELD ... WITHVALUES` | `['f1', 'v1']` | `[['f1', 'v1']]` |
| `XREAD` | `[['s', [...]]]` | `{ s: [...] }` |

- `createInMemoryClient()` and `createInMemoryRedis()` start on RESP2. Send
  `HELLO 3` to switch.
- `createNodeRedisMock()` starts on the protocol of its `RESP` option. The
  command methods, such as `hGetAll()` and `zScore()`, give the same value on
  both.
- `createIoredisMock()` gives the RESP2 column, with ioredis 5 and with the
  default settings of ioredis 6.

### Lua scripts

A script can return more types:

| The script returns | RESP2 | RESP3 |
| :-- | :-- | :-- |
| `true` or `false` after `redis.setresp(3)` | `1` or `0` | `true` or `false` |
| `true` or `false` otherwise | `1` or `null` | `1` or `null` |
| `{double=2.5}` | `'2.5'` | `2.5` |
| `{big_number='123'}` | `'123'` | `123n` |
| `{map={...}}` | A flat array | An object |

- `{set={...}}` and `{verbatim_string={...}}` work too.
- On the `redis-6.2` profile, `{big_number=...}` and `{verbatim_string=...}`
  reply `[]`, as Redis 6.2 does.
- After `redis.setresp(3)`, `redis.call()` gives the script RESP3 replies. For
  example, `HGETALL` is a `{map=...}` table, `ZSCORE` a `{double=...}` table and
  `SMEMBERS` a `{set=...}` table.

Some script details still differ from a real server, on every kind of mock
([#540](https://github.com/fatal10110/js-redis-server/issues/540)):

- An error inside an array reply to `redis.call()` ends the script. This happens
  with `HPERSIST` on a key of the wrong type under `valkey-9.0`.
- `pairs()` over a `{verbatim_string=...}` table gives its fields in another
  order.
- `math.randomseed()` with a seed outside the signed 32-bit range gives other
  random numbers.
- Under `redis-6.2`, a verbatim reply such as that of `INFO` after
  `redis.setresp(3)` is a table. In Redis 6.2 it is a function.
