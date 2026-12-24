# js-redis-server

[![npm: js-redis-server](https://img.shields.io/npm/v/js-redis-server?label=js-redis-server&logo=npm)](https://www.npmjs.com/package/js-redis-server)
[![npm: js-valkey-server](https://img.shields.io/npm/v/js-valkey-server?label=js-valkey-server&logo=npm)](https://www.npmjs.com/package/js-valkey-server)
[![npm downloads](https://img.shields.io/npm/dm/js-redis-server)](https://www.npmjs.com/package/js-redis-server)
[![Node.js version](https://img.shields.io/node/v/js-redis-server?logo=nodedotjs)](https://nodejs.org)
[![Types included](https://img.shields.io/npm/types/js-redis-server)](https://www.npmjs.com/package/js-redis-server)
[![CI](https://github.com/fatal10110/js-redis-server/actions/workflows/ci.yml/badge.svg)](https://github.com/fatal10110/js-redis-server/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/npm/l/js-redis-server)](LICENSE)

**An in-memory Redis and Valkey server written in TypeScript, for tests and
local development.** It needs no Redis binary and no Docker: install it from npm
and connect your usual client.

[Try it in the browser](https://fatal10110.github.io/js-redis-server/) ·
[Supported commands](https://github.com/fatal10110/js-redis-server/blob/main/docs/COMMANDS.md) ·
[Testing guide](https://github.com/fatal10110/js-redis-server/blob/main/docs/TESTING.md) ·
[API reference](https://github.com/fatal10110/js-redis-server/blob/main/docs/API.md) ·
[Changelog](https://github.com/fatal10110/js-redis-server/blob/main/CHANGELOG.md)

- **Works with real clients.** It speaks RESP2 and RESP3 over TCP, so ioredis,
  node-redis and others connect to it unchanged.
- **Answers like the version you run.** Pick a profile from Redis 6.2 to 8.0, or
  Valkey 8.0 and 9.0.
- **Covers more than strings.** Hashes, lists, sets, sorted sets, streams,
  geo, vector sets, pub/sub, transactions, Lua scripts, functions, ACLs and
  cluster mode.
- **Built for tests.** Seed data, move time, drop connections, and make a
  command fail or answer late.

> This is a separate implementation, not the Redis or Valkey engine. Do not use
> it as a production datastore, and keep some tests against a real server for
> persistence, failover and performance.

## Install

Requires **Node.js 22.6 or newer**.

```bash
npm install --save-dev js-redis-server
```

The same code is also published as
[`js-valkey-server`](https://www.npmjs.com/package/js-valkey-server), with a
`js-valkey-server` command. Install either one: the version and the API are the
same.

## Choose how to run it

| You want                                | Use                   | Opens a TCP port |
| --------------------------------------- | --------------------- | ---------------- |
| A local server for development          | `npx js-redis-server` | Yes              |
| A server in your tests                  | `createRedisMock()`   | Yes              |
| A server in your own program            | `createRedisServer()` | Yes              |
| A client for tests that must stay off the network | `createIoredisMock()` | No     |

The examples below are ES modules. Save them as `.mjs` files.

### From the command line

```bash
npx js-redis-server --port 6380
```

Connect to `redis://127.0.0.1:6380`, and press Ctrl+C to stop. Without `--port`
it listens on 6379.

```bash
npx js-redis-server --compat valkey-9.0
npx js-redis-server --cluster --masters 3 --base-port 30000
npx js-redis-server --help
```

See [all CLI options](https://github.com/fatal10110/js-redis-server/blob/main/docs/API.md#cli).

### In tests

`createRedisMock()` starts a real TCP server on a free port and gives you its
URL. This test uses ioredis (`npm install --save-dev ioredis`). Save it as
`redis.test.mjs` and run `node --test redis.test.mjs`:

```javascript
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { Redis } from 'ioredis'
import { createRedisMock } from 'js-redis-server'

test('stores a value', async t => {
  const mock = await createRedisMock()
  const client = new Redis(mock.url)
  t.after(async () => {
    client.disconnect()
    await mock.close()
  })

  await client.set('greeting', 'hello')
  assert.equal(await client.get('greeting'), 'hello')
})
```

Create one mock per test, or share one and call `await mock.flush()` between
tests. Disconnect your clients before you close the mock, or they will try to
reconnect.

The mock also helps with the cases that are hard to reach with a real server:

| Method                                    | What it does                                      |
| ----------------------------------------- | ------------------------------------------------- |
| `mock.seed([...])`                        | Loads keys before the test                        |
| `mock.flush()` / `mock.reset()`           | Clears the data / the data and all settings       |
| `mock.advanceTime(ms)`                    | Expires keys and ends timeouts without sleeping   |
| `mock.failNext('GET', error)`             | Makes the next matching command fail              |
| `mock.delay('GET', ms)`                   | Makes a command answer late                       |
| `mock.disconnectClients()` / `mock.restart()` | Tests how your application reconnects         |
| `mock.waitForBlocked(key)`                | Waits until a consumer is blocked on a key        |
| `mock.on('command', listener)`            | Shows the commands your application sends         |

The [testing guide](https://github.com/fatal10110/js-redis-server/blob/main/docs/TESTING.md)
covers node-redis, Vitest, Jest, cluster mocks and seeding.

### In your own program

`createRedisServer()` starts a server and keeps it running until you close it:

```javascript
import { once } from 'node:events'
import { createRedisServer } from 'js-redis-server'

const server = await createRedisServer({ port: 6380 })
console.log(`Listening on redis://${server.host}:${server.port}`)

await once(process, 'SIGINT')
await server.close()
```

It accepts connections from this machine only. Pass `host: '0.0.0.0'` to accept
them from other machines, and leave out `port` to use a free one.

### Without a network connection

`createIoredisMock()` returns a real ioredis client that is wired straight to
the in-memory server, with no port and no TCP connection:

```javascript
import { createIoredisMock } from 'js-redis-server'

const client = await createIoredisMock()

await client.set('greeting', 'hello')
console.log(await client.get('greeting')) // hello

await client.quit()
```

There is a node-redis counterpart, `createNodeRedisMock()`, and two clients that
need no Redis package at all. These socketless mocks are **experimental**. See
[how to choose between them](https://github.com/fatal10110/js-redis-server/blob/main/docs/SOCKETLESS-MOCKS.md).

## Choose a Redis or Valkey version

The server behaves like Redis 8.0 unless you ask for another version. Match the
one you run in production:

```javascript
const mock = await createRedisMock({ compatibility: 'redis-7.2' })
```

The presets are `redis-6.2`, `redis-7.0`, `redis-7.2`, `redis-7.4`, `redis-8.0`,
`valkey-8.0` and `valkey-9.0`. A profile decides which commands exist, what they
reply and how their errors read. Read more about
[compatibility profiles](https://github.com/fatal10110/js-redis-server/blob/main/docs/API.md#compatibility-profiles).

## Documentation

| Page | Read it for |
| ---- | ----------- |
| [Testing guide](https://github.com/fatal10110/js-redis-server/blob/main/docs/TESTING.md) | Test frameworks, clients, seeding, time, cluster mocks |
| [Socketless mocks](https://github.com/fatal10110/js-redis-server/blob/main/docs/SOCKETLESS-MOCKS.md) | Client mocks that open no port |
| [API reference](https://github.com/fatal10110/js-redis-server/blob/main/docs/API.md) | Every function and option, and the CLI |
| [Supported commands](https://github.com/fatal10110/js-redis-server/blob/main/docs/COMMANDS.md) | What each command supports, and where it differs from a real server |
| [Profile differences](https://github.com/fatal10110/js-redis-server/blob/main/docs/PROFILE-DIFFERENCES.md) | What changes between versions |
| [Compatibility matrix](https://github.com/fatal10110/js-redis-server/blob/main/docs/COMPATIBILITY-MATRIX.md) | Which commands exist in which version |
| [Why not ioredis-mock?](https://github.com/fatal10110/js-redis-server/blob/main/docs/why-not-ioredis-mock.md) | How this differs from an API-level mock |
| [Changelog](https://github.com/fatal10110/js-redis-server/blob/main/CHANGELOG.md) | What changed in each release |

## Contributing

Bug reports and pull requests are welcome. Start with
[CONTRIBUTING.md](https://github.com/fatal10110/js-redis-server/blob/main/CONTRIBUTING.md);
the [architecture page](https://github.com/fatal10110/js-redis-server/blob/main/docs/ARCHITECTURE.md)
explains how the code is organised.

## License

MIT, see [LICENSE](LICENSE). The replies of `COMMAND DOCS` are copied from Redis
and Valkey under their own licenses, listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
