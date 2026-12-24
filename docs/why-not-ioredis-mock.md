# Why I built a real in-memory Redis server instead of mocking the client

If you've worked on a Node.js project that uses Redis, you've probably reached
for [`ioredis-mock`](https://github.com/stipsan/ioredis-mock) at some point —
or wished there were an official equivalent for `node-redis`
([people have asked for one](https://github.com/redis/node-redis/issues/2546)).
Such a mock fakes the **client API**, not the **protocol**. That choice causes
most of the pain people run into.

`js-redis-server` takes the other path: it's a real RESP2/RESP3 server that
runs in-memory, in-process, with no external services to install. Your client talks
to it exactly like it would talk to real Redis, because both speak the same
protocol.

## The problem with mocking the client

`ioredis-mock` re-implements `ioredis`'s JS-facing API surface: same method
names, same return shapes, in-memory storage underneath. That's a reasonable
bet when it works, but it means:

- **You're locked to one client.** A mock of the `ioredis` API is useless if your
  code (or a library you depend on) uses `node-redis` or raw `net` sockets.
  There's no shortcut: someone has to write a second whole mock from scratch.
- **Edge cases drift from real Redis.** Error message formats, type-mismatch
  errors (`WRONGTYPE`), expiry semantics — every one of these has to be
  hand-replicated in the mock's command implementations. In `ioredis-mock` 9.0.0,
  for example, `INCR` on a string that is not a number returns `NaN`. Real Redis
  answers `ERR value is not an integer or out of range`.
- **Cluster and Lua are hard to fake.** `ioredis-mock` calls its cluster support
  experimental and minimal: an `MGET` across two slots succeeds, where a real
  cluster answers `CROSSSLOT`. Its Lua scripts run in
  [Fengari](https://github.com/fengari-lua/fengari), a JavaScript implementation
  of Lua 5.3, while Redis runs Lua 5.1. Redirects and slot routing are protocol-
  and topology-level behaviors. They only make sense when something is actually
  speaking RESP and routing by slot.
- **Maintenance burden scales with the client's API**, not with Redis's
  protocol. Every new `ioredis` method needs a matching mock method, forever.

## What "speak the protocol, not the client" buys you

`js-redis-server` is a TCP server that implements RESP2 and RESP3 directly.
Practically, that means:

- **Client-agnostic** — works with `ioredis`, `node-redis`, `redis-cli`, or
  anything else that opens a socket and speaks RESP. Switch clients, switch
  nothing else.
- **Standalone *and* cluster mode** — `createRedisServer({ cluster })` and
  `createRedisMock({ cluster })` start a multi-node topology with slot routing,
  `MOVED`/`ASK` redirects, and cross-slot validation, so you
  can test cluster-aware code paths without Docker or a real cluster.
- **Real Lua scripting** — `EVAL`/`EVALSHA` run actual Lua via WebAssembly
  ([`lua-redis-wasm`](https://www.npmjs.com/package/lua-redis-wasm)), so
  scripts run in the same language version as on real Redis, with libraries such
  as `cjson` available.
- **Per-session RESP2/RESP3 negotiation** via `HELLO`, matching how real Redis
  and real clients negotiate protocol versions.
- **Errors that match the wire format** — `WRONGTYPE`, `MOVED`, `CROSSSLOT`,
  etc. are real RESP error replies. Your client parses them and raises its own
  error types, as it does in production. They are not JS exceptions shaped to
  look like them.
- **A version to match** — a
  [compatibility profile](API.md#compatibility-profiles) makes the server behave
  like a given Redis or Valkey version, from Redis 6.2 to Valkey 9.0.
- **In-process, no external services** — no Docker, no real Redis install,
  spins up and tears down in milliseconds inside your test suite. Its one
  runtime npm dependency is `lua-redis-wasm`, which runs Lua scripts.

## What it is not

`js-redis-server` is a separate implementation, not the Redis engine. Its test
suite checks it against real Redis and Valkey servers, but some differences
remain. Keep a few tests against the real server you deploy, for persistence,
failover and timing above all.

If your tests cannot open a port, the package also has
[socketless client mocks](SOCKETLESS-MOCKS.md). `createIoredisMock()` is the real
ioredis client on an in-memory connection. `createNodeRedisMock()` is a hand-written
client with node-redis' methods, so part of the criticism above applies to it too.
Both run the same commands as the TCP server.

## Who this is for

- Anyone currently fighting `ioredis-mock` edge-case mismatches
- `node-redis` users who want to test with their real client
- Anyone testing cluster-mode code, Lua scripts, or RESP3-specific behavior
  that client-side mocks structurally can't reproduce
- Library authors who want client-agnostic Redis test coverage instead of
  coupling their tests to one client's mock

## Try it

```bash
npm install --save-dev js-redis-server
```

```typescript
import { createRedisServer } from 'js-redis-server'

const server = await createRedisServer({ port: 6379 })
// point ioredis, node-redis, or redis-cli at 127.0.0.1:6379

await server.close()
```

In a test suite, use `createRedisMock()` instead. It adds a connection URL,
seeding, and a reset between tests. The [testing guide](TESTING.md) has complete
examples.

Repo: https://github.com/fatal10110/js-redis-server

Feedback, reports of missing commands, and PRs are welcome. The fastest way to
find what's missing is people trying it against their real test suites.
