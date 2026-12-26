# Architecture

This page is for contributors. It shows where things live, how a command
travels from the socket to its reply, and what to change to add a command or a
version-specific behavior.

The server is a Redis protocol interpreter built in layers: transport, session,
execution, commands and state. One pipeline runs every command. A standalone
server, a cluster node, `MULTI`/`EXEC` and a Lua script all use it, so routing,
queueing and command behavior are written once.

## Contents

- [Overview](#overview)
  - [Layers](#layers)
  - [Where do I look for X?](#where-do-i-look-for-x)
- [Request lifecycle](#request-lifecycle)
- [Command execution pipeline](#command-execution-pipeline)
- [Execution policies](#execution-policies)
  - [Transactions — MULTI / EXEC / WATCH](#transactions--multi--exec--watch)
  - [Cluster routing](#cluster-routing)
- [State & data model](#state--data-model)
  - [Reading and writing values](#reading-and-writing-values)
  - [Mutation events](#mutation-events)
  - [Expiration](#expiration)
  - [Encodings](#encodings)
  - [Clock and randomness](#clock-and-randomness)
  - [DUMP, RESTORE and the RDB file](#dump-restore-and-the-rdb-file)
- [Concurrency model](#concurrency-model)
- [Protocol & transports (RESP2 / RESP3)](#protocol--transports-resp2--resp3)
  - [Known limits of the in-process transport](#known-limits-of-the-in-process-transport)
- [Cluster mode](#cluster-mode)
- [Backend](#backend)
- [Test-mock facade](#test-mock-facade)
- [Lua scripting](#lua-scripting)
- [Compatibility profiles](#compatibility-profiles)
- [Adding a command](#adding-a-command)
- [Adding a behavior gate](#adding-a-behavior-gate)

## Overview

```mermaid
flowchart LR
    C(["Client"]) <-- "RESP bytes" --> T["Transport<br/>src/core/transports"]
    T <-- "command + args / result" --> S["ClientSession<br/>one per connection"]
    S --> E["CommandExecutor<br/>lookup, parse, policies"]
    E --> M["Command<br/>src/commands"]
    M <--> D[("RedisDatabase<br/>src/state")]
```

### Layers

| Layer | What it does | Start reading at |
| :-- | :-- | :-- |
| Transport | Moves bytes, decodes requests, encodes replies | [`src/core/transports/`](../src/core/transports/) |
| Session | Holds the state of one connection and takes turns | [`client-session.ts`](../src/core/client-session.ts) |
| Execution | Finds the command, parses its arguments, runs the policies | [`command-executor.ts`](../src/core/command-executor.ts) |
| Command | Implements each command as `(args, ctx) → RedisResult` | [`src/commands/`](../src/commands/) |
| State | Holds the keys and everything else one server remembers | [`server-state.ts`](../src/state/server-state.ts) |

Three rules hold the layers together:

- A command never touches the transport. It returns a `RedisResult`.
- A command keeps no state of its own. It uses `ctx.db`, `ctx.server` and
  `ctx.session`.
- Code that differs between Redis versions asks the compatibility profile. It
  never compares version numbers itself.

### Where do I look for X?

| I want to find | Look in |
| :-- | :-- |
| The public exports of the package | [`src/index.ts`](../src/index.ts) |
| The exports of `js-redis-server/core` | [`src/internal.ts`](../src/internal.ts) |
| The command-line program | [`src/cli.ts`](../src/cli.ts) |
| `createRedisServer`, `createRedisMock` | [`src/mock.ts`](../src/mock.ts) |
| `createRedisCluster` | [`src/cluster-server.ts`](../src/cluster-server.ts) |
| The code behind every factory | [`src/backend.ts`](../src/backend.ts) |
| The ioredis and node-redis mocks | [`src/client-mocks/`](../src/client-mocks/) |
| A command | [`src/commands/`](../src/commands/), one file or directory per group |
| The list of all commands | [`src/commands/index.ts`](../src/commands/index.ts) |
| Argument parsing (`t.key()`, `t.integer()`, ...) | [`command-schema.ts`](../src/core/command-schema.ts) |
| Error replies | [`redis-error.ts`](../src/core/redis-error.ts) |
| Reply values and their RESP encoding | [`redis-value.ts`](../src/core/redis-value.ts), [`resp-encoder.ts`](../src/core/resp-encoder.ts) |
| Auth, ACL, `MULTI` and cluster checks | [`src/core/execution-policies/`](../src/core/execution-policies/) |
| Versions and behavior gates | [`src/core/compatibility/`](../src/core/compatibility/) |
| Keys, values and expiration | [`src/state/database.ts`](../src/state/database.ts) |
| Keyspace notifications | [`keyspace-notifier.ts`](../src/state/keyspace-notifier.ts) |
| Blocking commands | [`src/commands/blocking.ts`](../src/commands/blocking.ts) |
| Lua | [`lua-runtime.ts`](../src/core/lua-runtime.ts), [`src/commands/scripts.ts`](../src/commands/scripts.ts) |
| Cluster topology and replication | [`cluster-topology.ts`](../src/state/cluster-topology.ts), [`src/cluster.ts`](../src/cluster.ts) |
| Unit tests | [`tests/`](../tests/) |
| Tests through real clients | [`tests-integration/`](../tests-integration/) |
| Tests of the built package | [`tests-package/`](../tests-package/) |

## Request lifecycle

This is what happens to `SET foo bar`:

1. **Bytes arrive.** The [`Resp2SessionAdapter`](../src/core/transports/resp2/session-adapter.ts)
   of the connection reads them from its transport.
2. **They become a command.** The adapter asks its
   [`Resp2CommandDecoder`](../src/core/transports/resp2/decoder.ts) for one frame
   and calls `ClientSession.execute`.
3. **The session waits for its turn.** One command runs at a time on a server.
   See the [concurrency model](#concurrency-model).
4. **The executor plans the command.** It looks the name up, checks the number of
   arguments, parses them and finds the keys.
5. **The policies run.** One of them can answer instead of the command, for
   example with `QUEUED` or `MOVED`.
6. **The command runs.** It reads or writes `ctx.db` and returns a
   `RedisResult`.
7. **The adapter encodes the reply** as RESP2 or RESP3, whichever the connection
   negotiated, and writes it.

```mermaid
sequenceDiagram
    participant Cl as Client
    participant SA as Resp2SessionAdapter
    participant CS as ClientSession
    participant CE as CommandExecutor
    participant EP as Execution policies
    participant Cmd as Command
    participant DB as RedisDatabase

    Cl->>SA: RESP frame, e.g. SET foo bar
    SA->>CS: execute(command, args)
    CS->>CS: turnQueue.waitTurn()
    CS->>CE: executeRaw(command, args, ctx)
    CE->>CE: planForQueue(): lookup, arity, parse, keys
    CE->>EP: beforeExecute(plan, ctx, dispatch)
    alt a policy answers (QUEUED / MOVED / NOAUTH / ...)
        EP-->>CE: RedisResult
    else no policy answers
        CE->>Cmd: execute(args, ctx)
        Cmd->>DB: read / write
        DB-->>Cmd: stored value
        Cmd-->>CE: RedisResult
    end
    CE-->>CS: RedisResult
    CS-->>SA: RedisResult
    SA->>SA: encode for the RESP version of the session
    SA-->>Cl: reply bytes
```

Frames the server sends on its own (pub/sub messages, `MONITOR` lines,
invalidations) go through the push queue of the session. The adapter writes them
between replies.

## Command execution pipeline

[`CommandExecutor`](../src/core/command-executor.ts) turns a name and raw
arguments into a reply. It works in two steps: plan, then execute.

**Main types**

| Type | What it is |
| :-- | :-- |
| [`CommandDefinition`](../src/core/command-definition.ts) | One command: name, schema, flags, `keys`, `execute` |
| [`CommandRegistry`](../src/core/command-registry.ts) | The commands the profile of the server has |
| [`CommandPlan`](../src/core/command-definition.ts) | One parsed call: definition, arguments, keys |
| [`RedisExecutionContext`](../src/core/redis-context.ts) | The `ctx` of `execute`: `db`, `server`, `session`, `park`, ... |
| [`RedisResult`](../src/core/redis-result.ts) | The reply value, plus options such as "close the connection" |

**Planning.** `executeRaw` calls `planForQueue`, which:

1. finds the definition in the registry,
2. checks the subcommand of a container command such as `CONFIG`, from Redis 7.0
   and on Valkey
   ([`subcommand-gates.ts`](../src/core/compatibility/subcommand-gates.ts)),
3. checks the number of arguments against the real command table,
4. parses the arguments with the schema and gets the keys from
   `definition.keys(args)`.

**Executing.** A plan can run in two ways:

- `executePlan` is asynchronous. Client commands and `EXEC` use it.
- `executePlanSync` is for `redis.call` and `redis.pcall` in Lua. It runs the same
  policies, and refuses a command or policy that returns a promise.

**Rules a change must respect**

- Only an unknown command or a wrong number of arguments fails while planning. Any
  other argument error waits in the plan as `deferredError` and is raised after
  the policies. Real Redis works in this order, so a cluster node answers `MOVED`
  before it reports a bad argument.
- Throw a `RedisCommandError` for an error reply. The `errors` helpers in
  [`redis-error.ts`](../src/core/redis-error.ts) build the common ones. Any other
  exception counts as a bug in this server. It is logged and answered with
  `-ERR internal server error: <message>`, and the connection stays open.
- Never copy a context with `{ ...ctx }`. Contexts inherit from one another through
  their prototype, so a copy loses fields.
- Describe special behavior on the definition instead of checking command names in
  the executor. For example, `monitor.redactArgs` hides a password from `MONITOR`.

**Details worth knowing**

- `checkBeforeLookup` on a definition is for a command that refuses an argument
  before it looks at its key. It runs just before the hits and misses are counted
  ([`keyspace-read-lookups.ts`](../src/core/keyspace-read-lookups.ts)).
- INFO statistics are counted around the policies and `execute`, in
  [`command-stats-accounting.ts`](../src/core/command-stats-accounting.ts).
- `CLUSTER SLOT-STATS` (Valkey 8.0+) is counted in
  [`slot-stats-accounting.ts`](../src/core/slot-stats-accounting.ts). A reply whose
  length Redis fills in last must be marked with
  [`deferredLength`](../src/core/deferred-length.ts).
- From 7.0, a client that sends `POST` or `Host:` as a command is dropped with
  nothing sent. This is Redis's guard against HTTP requests. On 6.2 the two names
  are registered commands instead.

The executor also feeds `MONITOR`:

- A command appears after it ran, or when it blocks. `EVAL`, `FCALL` and the other
  commands with the `skip_monitor` table flag appear before the commands they run.
- Commands in a transaction appear when `EXEC` runs them. Commands of a script
  appear with `lua` as their source.
- Not shown: unknown commands, wrong argument counts, administrative commands,
  cluster redirects, and commands refused by a policy marked `rejectsBeforeCall`.
  A refused `EXEC` is shown.
- A command that fails its own argument check, or fails while it runs, is shown.

## Execution policies

A policy is a check that runs before a command, for every command. Policies
implement what Redis does in `processCommand`: authentication, ACL, cluster
routing, queueing in `MULTI`.

**Main types and files.** [`ExecutionPolicy`](../src/core/execution-policies/index.ts)
has a `name`, the flag `rejectsBeforeCall` and four optional hooks:

| Hook | When it runs |
| :-- | :-- |
| `beforeExecute(plan, ctx, dispatch)` | Before a command. A returned `RedisResult` replaces the command |
| `onLookupError(definition, ctx)` | When lookup fails. It can answer with its own error |
| `refuseRerun(plan, ctx, peek)` | When a waiting command goes on, to check it again |
| `onRerunRefused(plan, ctx)` | After any policy refused such a command |

[`createRedisCommandExecutor`](../src/commands/index.ts) builds the chain. The
policies run in this order:

| # | Policy | What it refuses or does |
| :-- | :-- | :-- |
| 1 | [`createProtectedCommandPolicy`](../src/core/execution-policies/protected-command-policy.ts) | `DEBUG`, unless `enable-debug-command` allows it |
| 2 | [`createAuthPolicy`](../src/core/execution-policies/auth-policy.ts) | `NOAUTH` for a client that has not authenticated |
| 3 | [`createNoMultiPolicy`](../src/core/execution-policies/no-multi-policy.ts) | Commands that are not allowed inside `MULTI` |
| 4 | [`createAclPolicy`](../src/core/execution-policies/acl-policy.ts) | `NOPERM` for a command, key or channel |
| 5 | [`createClusterPolicy`](../src/core/execution-policies/cluster-policy.ts) | `MOVED`, `ASK`, `CROSSSLOT`, `READONLY` and so on |
| 6 | [`createMinReplicasPolicy`](../src/core/execution-policies/min-replicas-policy.ts) | `NOREPLICAS` for a write while `min-replicas-to-write` is not met |
| 7 | The `policies` option of the caller | Extension point of `js-redis-server/core` |
| 8 | [`createSubscribedModePolicy`](../src/core/execution-policies/subscribed-policy.ts) | What a subscribed RESP2 client may not send |
| 9 | [`createMonitorClientPolicy`](../src/core/execution-policies/monitor-client-policy.ts) | Keyspace commands of a `MONITOR` connection |
| 10 | [`createClientPausePolicy`](../src/core/execution-policies/client-pause-policy.ts) | Holds commands back during `CLIENT PAUSE` |
| 11 | [`createClusterCommandPolicy`](../src/core/execution-policies/cluster-policy.ts) | `MOVE`, `SELECT 1` and others that cluster mode forbids |
| 12 | [`createTransactionPolicy`](../src/core/execution-policies/transaction-policy.ts) | Queues commands inside `MULTI` |

**Rules a change must respect**

- The order copies `processCommand`. It decides which error a client sees when two
  checks fail, so check real servers before you move a policy.
- Cluster routing must stay ahead of the transaction policy. Redis refuses a
  `MOVED` key when the command is queued, not at `EXEC`.
- A policy tells the executor something about one command through `dispatch`
  ([`CommandDispatch`](../src/core/execution-policies/index.ts)). Do not keep it on
  the policy.
- A policy hook that a Lua call reaches must not return a promise.

**Details worth knowing**

- On Valkey 9.0 the authentication check comes first, ahead of
  `createProtectedCommandPolicy`. It also comes before the unknown-command and
  arity errors, through `onLookupError`.
- An unauthenticated client may send `AUTH`, `HELLO` and `QUIT`, and from 7.0
  `RESET`.
- The ACL is checked when a command is sent, again when `EXEC` runs it, and again
  when a waiting command goes on. The users are in
  [`AclUsers`](../src/state/acl-users.ts), refusals in
  [`AclLog`](../src/state/acl-log.ts).
- `createNoMultiPolicy` reads the `no_multi` flag of the command table, for example
  on `CLIENT REPLY` of Valkey 9.0.

### Transactions — MULTI / EXEC / WATCH

`MULTI` puts the session in transaction mode. From then on the transaction policy
stores each `CommandPlan` on the session and answers `QUEUED`. `EXEC` runs the
stored plans in order.

```mermaid
sequenceDiagram
    participant Cl as Client
    participant CS as ClientSession
    participant CE as CommandExecutor
    participant TP as Transaction policy

    Cl->>CS: MULTI
    CS->>CS: beginTransaction()
    CS-->>Cl: OK

    Cl->>CS: SET a 1
    CS->>CE: executeRaw(SET, [a, 1], ctx)
    CE->>TP: beforeExecute(plan, ctx, dispatch)
    TP->>CS: queueTransaction(plan)
    TP-->>CE: QUEUED
    CE-->>CS: QUEUED
    CS-->>Cl: QUEUED

    Cl->>CS: EXEC
    CS->>CE: executeRaw(EXEC, [], ctx)
    CE->>CS: drainTransaction()
    CS->>CS: executeTransaction(plans)
    CS-->>Cl: array with one reply per command
```

**Main files.** [`src/commands/transactions.ts`](../src/commands/transactions.ts)
has the commands. [`client-session.ts`](../src/core/client-session.ts) has the
queue and the watches.
[`transaction-policy.ts`](../src/core/execution-policies/transaction-policy.ts)
does the queueing.

`EXEC` checks these in order, and the first match decides the reply:

1. In a cluster, the whole queue is routed again. A queue that spans slots gets
   `CROSSSLOT`.
2. A command was refused while queueing: `EXECABORT`.
3. A watched key changed or expired: a null reply.
4. Otherwise the queue runs.

**Rules a change must respect**

- Only what Redis refuses while queueing may spoil the transaction: an unknown
  command or subcommand, a wrong number of arguments, or an error from a policy.
- A command with any other argument error is queued. Its error fills its slot in
  the `EXEC` reply.
- Commands that control the transaction need the `transaction` flag. They run at
  once instead of being queued.
- A write must emit a mutation event, or `WATCH` does not see it. See
  [mutation events](#mutation-events).

**Details worth knowing**

- `EXEC` with extra arguments (`EXEC foo`) discards the transaction at once and
  answers `EXECABORT`.
- A blocking command inside `EXEC` never waits. It answers as if its timeout had
  passed.
- A queued `HELLO` can change the RESP version halfway. `executeTransaction` then
  encodes each reply with the version that was active after its command.
- From 7.0, `WATCH` on a key that had already expired ignores the removal of that
  key (gate `watch.ignores-expired-key`).
- `SWAPDB` emits no mutation event. It reaches watched keys through
  `RedisDatabase.subscribeKeySwap`.

### Cluster routing

The cluster policy decides whether this node may run a command. On a standalone
server it does nothing.

```mermaid
flowchart TD
    P["CommandPlan<br/>(definition, args, keys)"] --> CP{"Cluster policy<br/>beforeExecute"}
    CP -->|"no keys<br/>(e.g. PING, INFO)"| OK1[run the command]
    CP -->|"keys in two or more slots"| XS["-CROSSSLOT"]
    CP -->|"slot owned by this node"| OK2[run the command]
    CP -->|"slot owned by another master"| MV["-MOVED slot host:port"]
    CP -->|"slot not assigned,<br/>or the cluster is down"| DN["-CLUSTERDOWN"]
    CP -->|"slot MIGRATING here,<br/>keys missing"| ASK["-ASK slot host:port<br/>or -TRYAGAIN"]
    CP -->|"slot IMPORTING here,<br/>after ASKING"| OK3[run the command]

    style XS fill:#fbb,stroke:#900
    style MV fill:#ffe9a8,stroke:#a70
    style DN fill:#fbb,stroke:#900
```

**Main types and files**

- [`cluster-policy.ts`](../src/core/execution-policies/cluster-policy.ts) follows
  Redis's `getNodeByQuery`.
- [`RedisClusterTopology`](../src/state/cluster-topology.ts) knows which node owns
  which slot, and which slots are open for migration. All nodes share one topology.
- [`keyHashSlot`](../src/state/cluster-topology.ts) computes the slot of a key.
- [`isWriteCommand`](../src/core/write-command.ts) tells whether a call is a write.

**What replicas do**

- A replica answers `MOVED` for a command with keys. The exceptions are a non-write
  after `READONLY`, and shard pub/sub.
- It answers `READONLY` for a write without keys (`FLUSHALL`), and for any write a
  script makes.

**Rules a change must respect**

- `definition.keys(args)` must return every key of the command. Routing, ACL and
  `COMMAND GETKEYS` depend on the keys.
- Commands with keys in different slots are each `QUEUED` inside `MULTI`. `EXEC`
  refuses the queue as a whole.
- `EXEC` routes its queue once. The queued commands are not routed again when they
  run. The calls of a script are routed.

**Details worth knowing**

- A key with an empty first hash tag, such as `{}{foo}`, is hashed whole, as in
  Redis. Some clients get this wrong and receive a `MOVED`. See the
  [testing guide](TESTING.md#cluster-mocks).
- `ASKING` counts for the next command only, except that it stays set until the end
  of a transaction. It is `ClientSession.clusterAsking`.
- From Valkey 8.0, a replica also follows the open slots of its master for a `READONLY`
  client ([`open-slots.ts`](../src/core/open-slots.ts)).
- From Valkey 8.0, a refused command or a touched `WATCH` empties the queue, so
  `EXEC` has nothing to route.
- A command that waited is routed again before it goes on. This covers one held back
  by `CLIENT PAUSE`, and from 7.2 one that a key woke.

**Moving slots**

- `CLUSTER SETSLOT ... NODE` changes the owner for every node at once. The old owner
  then drops its shard subscribers, answers `MOVED` to clients blocked on those
  keys, and deletes the keys it still has.
- That code is in
  [`cluster-slot-owner.ts`](../src/commands/cluster-slot-owner.ts). Each other node
  does its part in a turn of its own, after the command.
- `CLUSTER ADDSLOTS`, `DELSLOTS` and `FLUSHSLOTS` are in
  [`cluster-slot-assignment.ts`](../src/commands/cluster-slot-assignment.ts). They
  change the owner for every node at once too. A node reads whether the cluster is up
  from `RedisServerState.clusterState`. For the node asked, it stays as it was until
  the command, or the `EXEC` or script around it, is over.
- `CLUSTER MIGRATESLOTS` (Valkey 9.0) is in
  [`cluster-slot-migration.ts`](../src/commands/cluster-slot-migration.ts). A job
  takes a turn of both nodes, always in topology order, so two nodes that trade slots
  cannot deadlock.
- [`cluster-slot-import.ts`](../src/commands/cluster-slot-import.ts) encodes each
  moved value again, under the limits of the target node.

## State & data model

[`RedisServerState`](../src/state/server-state.ts) is everything one server knows.
It owns the databases and the state that belongs to no single database. A cluster
has one `RedisServerState` per node.

```mermaid
flowchart LR
    SS[RedisServerState] --> RD["RedisDatabase<br/>one per database number"]
    SS --> CT[RedisClusterTopology]
    SS --> SC[RedisScriptCache]
    SS --> PB[RedisPubSubBroker]
    SS --> MF[RedisMonitorFeed]

    RD --> ME["key → value, expiresAt"]
    ME --> DT["RedisDataValue<br/>string · hash · list · set<br/>zset · stream · vectorset"]
    RD -- "every change" --> MB[RedisMutationBus]

    MB --> KN["KeyspaceNotifier<br/>→ keyspace notifications"]
    MB --> TR["Client tracking<br/>→ invalidations"]
    MB --> RL["Replication links<br/>→ replicas"]
    MB -- "changes of one key" --> WL["WATCH and blocked clients"]
```

**Main types and files**

| Type or file | What it holds |
| :-- | :-- |
| [`RedisDatabase`](../src/state/database.ts) | The keys of one database, and every way to read or change them |
| [`RedisDataValue`](../src/state/data-types.ts) | The seven value types |
| [`keyspace.ts`](../src/state/keyspace.ts) | Types only: `KeyspaceEntry`, `SetOptions`, `ExpirationState` |
| [`tracked-values.ts`](../src/state/tracked-values.ts) | Helpers that change a hash, list, set, zset, stream or vector set |
| [`mutation-events.ts`](../src/state/mutation-events.ts) | `RedisMutationEvent` and `RedisMutationBus` |
| [`script-cache.ts`](../src/state/script-cache.ts), [`function-registry.ts`](../src/state/function-registry.ts) | Lua scripts and function libraries |
| [`pubsub-broker.ts`](../src/state/pubsub-broker.ts) | Channel, pattern and shard subscriptions |
| [`client-tracking.ts`](../src/state/client-tracking.ts) | Client-side caching (`CLIENT TRACKING`) |
| [`server-stats.ts`](../src/state/server-stats.ts) | The counters behind INFO |

Keys, values and arguments are `Buffer`s, so everything is byte-safe.

### Reading and writing values

Commands use `ctx.db`. It has two kinds of reads and several ways to write:

| Method | Use it to |
| :-- | :-- |
| `readString`, `readHash`, `readList`, ... | Read. Returns the stored value itself, as a read-only `StoredView` |
| `getString`, `getHash`, `getList`, ... | Get a private deep copy. Slower |
| `setString`, `set` | Store a whole value |
| `updateHash`, `updateList`, `updateSet`, ... | Change a collection in place |
| `delete`, `expire`, `persist` | Remove a key or change its deadline |

**Rules a change must respect**

- Prefer `read*`. Finish with the value before you write to the key or `await`.
- Never change the bytes of a stored `Buffer`. A reply that is not encoded yet may
  still hold it. Change a copy and store that.
- Change collections only through the `Tracked*` helper that `update*` gives you,
  for example `TrackedHashData.setField`. The helpers record that the key changed.
- Do not remove an empty collection yourself. `update*` deletes the key.
- Do not check types by hand. `readHash` and the others throw `WRONGTYPE`.
- Write the members of a sorted set only with `setZsetMember` and
  `deleteZsetMember` ([`zset-order.ts`](../src/state/zset-order.ts)). They keep the
  rank order correct.

**Details worth knowing**

- `ctx.db` is a view of the database made by `withOrigin`. It stamps the name of
  the command on every event. Do not assign fields on `this` in a `RedisDatabase`
  method, because `this` can be such a view.
- A command that writes to another database (`MOVE`, `COPY ... DB`) makes the view
  for that database itself.
- Some writes mark the key as changed even when the value stays the same, as in
  Redis (`LTRIM key 0 -1`). They pass `forceDirty`.
- A definition with `noTouch: true` (`OBJECT`, `TTL`, `TYPE`, `EXISTS`) does not
  count as an access for `OBJECT IDLETIME` and `OBJECT FREQ`
  ([`key-access.ts`](../src/state/key-access.ts)).
- `FLUSHALL` clears the keys but not the scripts. Only `SCRIPT FLUSH` does that.

### Mutation events

Every change of a database emits a `RedisMutationEvent` on its
`RedisMutationBus`. Keyspace notifications, client tracking, replication, `WATCH`
and blocked clients all listen to it. A command does not call any of them.

| Event | Meaning |
| :-- | :-- |
| `write`, `delete`, `expire`, `persist` | A command changed a key |
| `evict` | A key expired |
| `flush` | A database was emptied |
| `notify` | Something to announce that does not count as changing the key |
| `propagate` | Something to replicate that does not count as changing the key |
| `new`, `keymiss` | A key was created, or a read found no key. Only announced |
| `signal` | Only tells the clients that track the key |

`WATCH` and blocked clients listen to one key. They receive only the first three
rows. The other listeners receive every event.

**Rules a change must respect**

- The name of the event is the name of the command by default. If Redis uses
  another name, set `notifyEvent`, `notifyDeleteEvent` or `notifyGeneric` on the
  definition, or write through `ctx.db.withOrigin(...)`. A definition that is
  `unannounced` emits no notification.
- A change that Redis announces but that must not break a `WATCH` uses
  `markCommitted` in the `Tracked*` helper. One that is only replicated uses
  `markPropagated`. Consumer-group commands of streams are the example.
- A replica builds hashes, lists, sets and sorted sets under its own limits. So a
  new `Tracked*` method for one of them must record its step, and a `set` whose
  encoding depends on the limits must pass `onReplica`
  ([`replica-replay.ts`](../src/state/replica-replay.ts)).

**Details worth knowing**

- Each listener gets its own copy of the event. The value of a `write` is copied
  only when a listener reads it, so read it at once if you need it.
- `SWAPDB` emits no event, because Redis announces nothing for it.
- A replica emits the events again on its own bus, so it announces them under its
  own `notify-keyspace-events` setting.
- Redis sometimes replicates another command than the one that ran, for example
  `INCRBYFLOAT` as `SET`. The event then carries `replicaEvents`.
- Tracking invalidations go out before or after the notification, depending on the
  command and version. [`signal-order.ts`](../src/state/signal-order.ts) has the
  list. Those of a client's own write go out after its reply, before the clients
  it unblocked are served.
- `SET ... EX` announces `set` and then `expire`. `GETEX` announces only `expire`.
- From Valkey 8.0, `SET` with a deadline in the past writes nothing and deletes the
  key. From Valkey 8.1 such a deletion is announced as `expired`
  (`RedisDatabase.expireNow`).

### Expiration

Expired keys disappear in two ways. An active sweep looks for them every 100 ms,
under a turn of the server. A read that meets one before the sweep removes it. Both
emit an `evict` event.

Single hash fields can expire too. Their removal is announced as `hexpired`, and as
`del` when the hash becomes empty.

**Details worth knowing**

- A replica removes nothing itself. An expired key reads as missing there and stays
  stored until the deletion of its master arrives.
- In Valkey's import mode the sweep does nothing either. What a command does with an
  expired key then depends on its client and on whether it looks the key up for
  writing (`RedisDatabase.expiryPolicy`).
- `DBSIZE`, INFO, `MEMORY STATS` and `CLUSTER COUNTKEYSINSLOT` count an expired key
  that is still stored, as in Redis.
- The sweep keeps the earliest deadline, so it walks no keys when nothing is due.

### Encodings

`OBJECT ENCODING` must answer what a real server answers, and scans and `DUMP`
depend on the encoding too. In Redis the encoding can depend on the history of a
value, not only on its content. So hashes, lists, sets and sorted sets carry their
encoding.

| Type | File in `src/state/` | Encodings |
| :-- | :-- | :-- |
| String | [`string-encoding.ts`](../src/state/string-encoding.ts) | `int`, `embstr`, `raw` |
| Hash | [`hash-encoding.ts`](../src/state/hash-encoding.ts) | `listpack`, `hashtable` |
| List | [`list-encoding.ts`](../src/state/list-encoding.ts) | `listpack`, `quicklist` |
| Set | [`set-encoding.ts`](../src/state/set-encoding.ts) | `intset`, `listpack`, `hashtable` |
| Sorted set | [`zset-encoding.ts`](../src/state/zset-encoding.ts) | `listpack`, `skiplist` |

**Rules a change must respect**

- Pass the limits in as rules. `hashEncodingRules`, `listEncodingRules`,
  `setEncodingRules` and `zsetEncodingRules` build them from the CONFIG values and
  the profile. [`encoding-rules.ts`](../src/commands/encoding-rules.ts) combines
  them.
- The encoding files never read the configuration themselves.

**Details worth knowing**

- Redis 6.2 has ziplists instead of listpacks. `OBJECT ENCODING` changes the name when
  it answers ([`object.ts`](../src/commands/object.ts)).
- A set keeps its members in the order Redis stores them, so `SMEMBERS` and `SORT`
  simply walk the map.
- A small collection is answered whole by its scan. A bigger one is paged by a hash
  of each element, so a cursor stays valid while the value changes
  ([`scan.ts`](../src/commands/scan.ts)).
- Streams keep the layout of their nodes
  ([`stream-nodes.ts`](../src/state/stream-nodes.ts)), because trimming with `~`
  removes whole nodes only.
- Vector sets have no HNSW graph. `VSIM` compares the stored vectors directly. The
  math is in [`vector-set.ts`](../src/state/vector-set.ts), the commands in
  [`vectors.ts`](../src/commands/vectors.ts), and `VSIM ... FILTER` in
  [`vector-filter.ts`](../src/commands/vector-filter.ts).

### Clock and randomness

Tests can move the time and repeat random answers, so both have one source:

- [`ServerClock`](../src/core/clock.ts) (`ctx.server.clock`, `ctx.db.clock`) gives
  the time. `mock.advanceTime()` and `mock.setTime()` move it. All nodes of a cluster
  share one. A socketless mock can take a [`MockClock`](../src/mock-clock.ts) instead.
- [`RandomSource`](../src/core/random-source.ts) (`ctx.server.random`) gives random
  numbers. The `randomSeed` option makes them repeat.

**Rules a change must respect**

- ESLint refuses `Date.now()` and `Math.random()` in `src/`. Use the two sources.
- Code that waits with a timer must subscribe with `clock.onMove()` and set the
  timer again when the clock moves.
- Take a `fork()` of the random source for draws that must not shift the ones a test
  sees.

### DUMP, RESTORE and the RDB file

[`src/state/rdb/`](../src/state/rdb/) converts values to and from the binary format
of Redis. [`payload.ts`](../src/state/rdb/payload.ts) serves `DUMP`, `RESTORE` and
`MIGRATE`. The RDB version follows the profile.

[`file.ts`](../src/state/rdb/file.ts) saves and loads a whole server for `SAVE`,
`BGSAVE` and `DEBUG RELOAD`. With save points configured, `FLUSHALL` saves too. The
"file" is an object in memory. The server never writes to the disk.

## Concurrency model

Redis runs one command at a time, and so does this server. Every command waits for a
turn, runs, and gives the turn back.

**Main types and files**

- [`SerialTurnQueue`](../src/core/turn-queue.ts) hands out the turns. Each
  `RedisServerState` has one, shared by all its databases. Each cluster node has its
  own, so nodes run independently.
- `ctx.park` ([`redis-context.ts`](../src/core/redis-context.ts)) lets a command give
  its turn away while it waits.
- [`blocking.ts`](../src/commands/blocking.ts) has the helpers. `blockOnKeys` waits
  for keys, `parkUntil` waits for a condition (`WAIT`, `WAITAOF`).

**How a blocking command works**

1. `BLPOP` finds no element and calls `blockOnKeys`.
2. The helper subscribes to the keys and parks, which gives the turn away.
3. A write to one of the keys wakes the command.
4. The command takes a turn ahead of all queued commands and tries again.

**Rules a change must respect**

- Never `await` something slow while you hold the turn. Other clients would wait too.
  Use `ctx.park`.
- After a park, read everything again. Other commands ran in between.
- Work that starts outside a command, such as a timer or a mock method, must use
  `RedisServerState.runInTurn`.
- Build blocking commands on `blockOnKeys`. It keeps the order in which Redis serves
  blocked clients.

**Details worth knowing**

- Clients blocked on one key are served in the order they blocked. One that wakes and
  finds nothing keeps its place.
- Only a key that now holds the right type wakes a command. `XREADGROUP` wakes on
  every change of its keys, so it can report a deleted or overwritten stream.
- From 7.2 a woken command runs again over all its keys. Before that it is served
  from the ready key alone (gate `blocking.reexecute-on-wake`,
  [`ready-streams.ts`](../src/commands/streams/ready-streams.ts)).
- `XGROUP DESTROY` wakes blocked readers with `RedisDatabase.signalKeyReady`, which is
  not a mutation and does not touch `WATCH`.
- In a script or in `EXEC` a blocking command never waits. It answers as after a
  timeout.

## Protocol & transports (RESP2 / RESP3)

A transport moves bytes. The session adapter turns them into commands and turns
results back into bytes. TCP and in-process connections use the same code.

**Main types and files**

| Type | What it does |
| :-- | :-- |
| [`ConnectionTransport`](../src/core/transports/connection-transport.ts) | The interface: `read`, `write`, `close`, `signal` |
| [`SocketConnectionTransport`](../src/core/transports/socket-connection-transport.ts) | Its implementation for any Node.js `Duplex` stream |
| [`createVirtualConnection`](../src/core/transports/virtual-connection.ts) | A connection inside the process, without a port |
| [`attachSession`](../src/core/transports/attach-session.ts) | Joins a transport, a `ClientSession` and an adapter |
| [`Resp2SessionAdapter`](../src/core/transports/resp2/session-adapter.ts) | The read and write loop of one connection |
| [`Resp2CommandDecoder`](../src/core/transports/resp2/decoder.ts) | Decodes RESP arrays and inline commands |
| [`Resp2Server`](../src/core/transports/resp2/server.ts) | The TCP listener |
| [`encodeRedisResult`](../src/core/resp-encoder.ts) | Encodes a reply as RESP2 or RESP3 |

The names say `Resp2`, but these classes serve RESP3 connections too.

**Replies.** A command builds a [`RedisValue`](../src/core/redis-value.ts), which
does not depend on the protocol. Each connection starts with RESP2, and `HELLO 3`
switches it to RESP3. The encoder then picks the form:

| `RedisValue` | RESP3 | RESP2 |
| :-- | :-- | :-- |
| `map` | Map | Flat array of keys and values |
| `mapPairs` | Map | Array of `[key, value]` pairs |
| `set` | Set | Array |
| `double`, `bigNumber`, `verbatim` | Their own type | Bulk string |
| `boolean` | Boolean | Integer `1` or `0` |
| `push` | Push | Array |

The [testing guide](TESTING.md#connecting-your-client) shows the client side of this.

**Rules a change must respect**

- The adapter decodes one frame at a time, after the previous command ran. A
  `CONFIG SET proto-max-bulk-len` therefore counts for the very next command. Do not
  decode ahead.
- Every close goes through the adapter, which first writes the replies it still
  holds. Only `RedisResult.dropConnection()` drops them.
- Format a double with [`formatRedisDouble`](../src/core/double-format.ts). The text
  depends on the version.

**Details worth knowing**

- Replies to a pipeline leave in one write. The adapter writes earlier at 64 KB, or
  when a command blocks.
- While a command is blocked, the adapter keeps reading, so it sees at once that the
  client hung up.
- Before a client has authenticated, the adapter also copies how much Redis lets it pile
  up. It hands the decoder the input in the portions Redis would read, tracks what the
  reply buffer of Redis would hold, and drops the connection when either is too much.
- The decoder copies the limits of Redis. It refuses a request once more than 64 KB
  arrived without the line end it waits for. It also refuses a big request from a
  client that has not authenticated.
- `CLIENT KILL` of another client ends its session at once and drops its output.
- `SRANDMEMBER`, `HRANDFIELD` and `ZRANDMEMBER` with a negative count can ask for a
  huge reply. `RedisValue.randomPicks` draws it in chunks while it is written.
- `Resp2Server` listens on `127.0.0.1` unless it gets a `host`. `close()` ends every
  connection, and `listen()` starts the server again with the same data.
- `CONFIG SET port` moves the listener. Open connections stay open.

### Known limits of the in-process transport

[`SocketConnectionTransport`](../src/core/transports/socket-connection-transport.ts)
carries both TCP connections and in-process ones from
[`createVirtualConnection`](../src/core/transports/virtual-connection.ts). It has
three known limits:

1. **Event order when the client ends first.** With a pipelined reply, the client end
   of an in-process connection emits `data, finish, end, close`. Real TCP emits
   `finish, data, end, close`.
2. **A bounded stream can stay parked.** The transport notices that the client is gone
   only while it reads. If it is stuck writing to a client that stopped reading, it
   stays parked until the stream closes. The same holds over TCP for a client that
   half-closes without reading. The in-process connection itself never gets stuck, so
   this needs a size-limited stream of your own.
3. **It depends on an experimental Node.js API,**
   `readable.iterator({ destroyOnReturn })`. A Node.js release that changes or removes
   it needs a change in `SocketConnectionTransport`.

None of this affects ioredis or node-redis, which always read. It matters only if you
use `js-redis-server/core` directly.

## Cluster mode

A cluster is several servers in one process. Each node has its own
`RedisServerState`, so the data is really split. All nodes share one
`RedisClusterTopology` and one `CommandExecutor`. There is no separate cluster
server type.

**Main types and files**

- [`buildClusterNodes`](../src/cluster.ts) splits the 16384 slots as
  `redis-cli --cluster create` does, builds the nodes and links the replicas to their
  masters.
- [`createRedisCluster`](../src/cluster-server.ts) opens one TCP listener per node.
- [`cluster.ts`](../src/commands/cluster.ts) has the `CLUSTER` command, `READONLY`,
  `READWRITE` and `ASKING`.
- The [cluster policy](#cluster-routing) does the redirects.

**Rules a change must respect**

- Get the node and its role from `ctx.server.clusterNode` and `ctx.server.nodeRole`.
  Do not store them, because `CLUSTER FAILOVER` and `REPLICATE` change the role.
- The executor is shared, so nothing about one node may live on it or on a policy
  option.
- Put cluster restrictions of a command in `capabilities.clusterMode` on its
  definition.

**Details worth knowing**

- `SELECT 0` works in a cluster. `MOVE` and any other `SELECT` are refused, except on
  Valkey 9.0, whose clusters can have several databases. `SWAPDB` is always refused.
- Replicas follow the mutation events of their master. `replicaUpdateDelayMs` delays
  them. Function libraries replicate too. Scripts replicate only on 6.2.
- Every node has a `ReplicationLink`, a master too, because a failover makes it a
  replica. `takeOver()` and `follow()` of `RedisServerState` change the roles, and
  [`cluster-failover.ts`](../src/commands/cluster-failover.ts) decides when.
- `PUBLISH` reaches the other nodes, and each delivers it in a turn of its own.

## Backend

[`createBackend`](../src/backend.ts) builds a server or a cluster without a transport.
It is the one place that turns options into states, an executor, a topology and
replication links. A standalone server is a backend with one node.

A `Backend` can `seed`, `flush`, `reset`, `moveTime`, `close` and `reopen` its nodes.
Every public factory puts something in front of one:

| Factory | What it adds |
| :-- | :-- |
| `createRedisServer`, `createRedisMock`, `createRedisCluster` | A `Resp2Server` for each node |
| `createIoredisMock` | An ioredis connector that opens virtual connections |
| `createNodeRedisMock` | Sessions on the nodes, routed by the topology |
| `createInMemoryRedis` | Sessions on the one node, without any encoding |

**Rules a change must respect**

- Add a new server option here, not in one factory. All factories then have it.
- `backend.ts` must not import `Resp2Server` or a client library. The socketless
  factories run in a browser, where there is no TCP.

**Details worth knowing**

- `reset` goes further than `flush`. It also clears the scripts, the `CONFIG` changes, the
  ACL users, `CLIENT PAUSE` and the moved clock.
- `restart()` of a mock closes the listeners and the backend, and opens both again. The
  data stays. `forgetProcessState` drops what a real server loses with its process:
  scripts, `CONFIG` changes and ACL users.

## Test-mock facade

[`createRedisMock`](../src/mock.ts) returns a `RedisMock`: a running server plus the
methods tests need. The [API reference](API.md) documents them. This is where they
live:

| Methods | Implemented by |
| :-- | :-- |
| `seed` | [`src/seed.ts`](../src/seed.ts) |
| `flush`, `reset`, `advanceTime`, `setTime` | [`Backend`](../src/backend.ts) |
| `failNext`, `delay` | [`MockFaults`](../src/mock-faults.ts) |
| `commands`, `on`, `waitForBlocked`, `blockedClients`, `watchedKeys` | [`MockInspector`](../src/mock-inspector.ts) |
| `disconnectClients`, `restart`, `close` | [`Resp2Server`](../src/core/transports/resp2/server.ts) and `Backend` |
| `state`, `nodes` | Direct access to the `RedisServerState` of each node |

**Rules a change must respect**

- A method that touches the data runs under the turn of the server
  (`RedisServerState.runInTurn`). It then never interleaves with a command.
- A test feature must cost nothing while it is unused. `MockFaults` adds its policy
  with `insertPolicy` only while a failure is pending. `MockInspector` sets
  `onCommand` and `onBlock` only while somebody listens.

**Details worth knowing**

- `seed` checks and converts the whole batch before it writes. An invalid entry leaves
  the data untouched. In a cluster each key goes to the master of its slot.
- `delay` holds the reply back after the command ran and gave its turn back, so other
  clients go on.
- [`createInMemoryClient`](../src/in-memory-client.ts) calls `ClientSession` directly
  and decodes replies into JavaScript values. `SUBSCRIBE` and `MONITOR` return their
  first reply, and later messages come from `client.pushes()`.

## Lua scripting

`EVAL`, `FCALL` and their relatives run in `lua-redis-wasm`, a Lua engine compiled to
WebAssembly. A `redis.call` goes through the same executor and the same policies as a
client command.

**Main types and files**

| File | What it does |
| :-- | :-- |
| [`scripts.ts`](../src/commands/scripts.ts) | The commands: `EVAL`, `SCRIPT`, `FCALL`, `FUNCTION`, ... |
| [`lua-runtime.ts`](../src/core/lua-runtime.ts) | `RedisLuaRuntime`: the engine, `redis.call`, error texts |
| [`lua-library.ts`](../src/core/lua-library.ts) | Loads function libraries and calls their functions |
| [`lua-random-state.ts`](../src/core/lua-random-state.ts) | Reads and sets the state of `math.random` |
| [`script-shebang.ts`](../src/core/script-shebang.ts) | Parses the `#!lua flags=...` line |
| [`script-cache.ts`](../src/state/script-cache.ts) | The scripts `EVALSHA` can find |

Each `RedisServerState` creates its own runtime when the first script runs
(`getLuaRuntime`), so the nodes of a cluster never share Lua state. Functions get a
second runtime, as in Redis, because their `redis` table has fewer members. Both draw
`math.random` from one sequence.

**What `redis.call` does**

1. Plans the command with `planForQueue`, like a client command.
2. Refuses commands with the `noscript` flag of the command table.
3. Checks the ACL, and refuses writes in a read-only script.
4. Runs the plan with `executePlanSync`.

**Rules a change must respect**

- Lua cannot wait. A command that returns a promise is refused in a script, so keep
  commands synchronous unless they must block.
- Whether a script may call a command comes from the real command table of the
  version. The flags of the definition count only for a name the table does not have.
- Error texts differ between versions. Add them to
  [`redis-error.ts`](../src/core/redis-error.ts), and let `renderScriptError` in the
  runtime build the reply.

**Details worth knowing**

- A script that runs more than `luaInstructionLimit` instructions (50,000,000 by
  default) ends with an error. Nothing else could stop an endless loop, because the
  script holds the thread. Real servers have no such limit.
- If the engine crashes, the command gets an error and the next script gets a fresh
  runtime. Scripts and libraries survive.
- A script is cached only when it compiles. `SCRIPT LOAD` refuses invalid Lua.
- From 7.0 a shebang line can declare flags. `no-writes`, `no-cluster` and
  `allow-cross-slot-keys` are enforced.
- On a cluster node, a script with a shebang must keep to one slot unless it declares
  `allow-cross-slot-keys`. The first slot is pinned as `scriptSlot` on the context.
- What a script prints on 6.2 goes to stderr, so it does not mix with test output.
- Each `FCALL` runs its library again, so state a library keeps between calls is lost
  ([#694](https://github.com/fatal10110/js-redis-server/issues/694)).

## Compatibility profiles

A profile says which server version is imitated, for example `redis-7.2` or
`valkey-9.0`. The default is `redis-8.0`. The
[API reference](API.md#compatibility-profiles) lists them.

**Main types and files**, all in
[`src/core/compatibility/`](../src/core/compatibility/):

| File | What it holds |
| :-- | :-- |
| [`profile.ts`](../src/core/compatibility/profile.ts) | The profiles and the `FeatureId` list of behavior gates |
| [`feature-gates.ts`](../src/core/compatibility/feature-gates.ts) | `FEATURE_GATES`: the versions that have each behavior |
| [`subcommand-gates.ts`](../src/core/compatibility/subcommand-gates.ts) | The subcommands of container commands, by version |
| [`command-table.ts`](../src/core/compatibility/command-table.ts) | Reads the captured command table |
| [`command-table-data.ts`](../src/core/compatibility/command-table-data.ts) | Flags, ACL categories and key specs captured from real servers |
| [`command-docs.ts`](../src/core/compatibility/command-docs.ts) | What `COMMAND DOCS` answers |

There are three ways to depend on the version:

- **A whole command**: `since` and `until` on its definition.
- **A subcommand**: its entry in `subcommand-gates.ts`.
- **Anything else**: a behavior gate, read with
  `ctx.server.profile.has('<feature id>')`. A schema reads it from the `profile` of its
  parse context.

The [compatibility matrix](COMPATIBILITY-MATRIX.md) shows every gate for every
profile. A test compares it with the code.

## Adding a command

This walkthrough follows a real small command, `DELIFEQ key value` of Valkey 9.0. It
deletes a key if it holds the given string.

**1. Find out what real servers do.** Try the command on every version that has it:
the normal reply, a missing key, a wrong type, bad arguments, and use inside `MULTI`
and Lua. Real servers decide what is correct.

**2. Write the definition** in the matching file of
[`src/commands/`](../src/commands/). This one is in
[`strings.ts`](../src/commands/strings.ts):

```ts
export const delifeqCommand = defineCommand({
  name: 'delifeq',
  since: { valkey: '9.0.0' },
  schema: t.object({ key: t.key(), value: t.bulk() }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existing = ensureStringOrMissing(ctx.db, args.key)
    if (existing === null || !existing.equals(args.value)) {
      return integer(0)
    }
    ctx.db.delete(args.key)
    return integer(1)
  },
})
```

| Field | What to put there |
| :-- | :-- |
| `since`, `until` | The versions that have the command. Leave out if all do |
| `schema` | The arguments. `t.key()` for keys only, `t.bulk()` for other values |
| `flags` | `readonly` or `write`, plus what real servers report |
| `keys` | Every key of the command |
| `execute` | The work. Reply with a helper from [`helpers.ts`](../src/commands/helpers.ts) |

If the schema needs a parser of its own (`t.custom()`), give it a `layout`, or wrap it
in `t.withLayout()`. `COMMAND INFO` derives the arity and key positions from it.

**3. Register it.** Add the definition to the array of its group at the end of the
file, here `stringsCommands`. Then export it by name from
[`src/commands/index.ts`](../src/commands/index.ts). A new group array also goes into
`redisCommandDefinitions` there.

**4. Add its command table entry.** Flags, ACL categories and key specs come from real
servers. Start one server per profile and run the capture script. Its header shows
the arguments:
[`scripts/capture-command-table.ts`](../scripts/capture-command-table.ts).

Use exactly the server versions the header names.

`COMMAND DOCS` needs nothing. The documentation of every real command is already
there, generated by
[`scripts/generate-command-docs.ts`](../scripts/generate-command-docs.ts).

**5. Add tests.**

- Unit tests go in [`tests/`](../tests/).
- Add a sample call to `SAMPLES` in
  [`tests/commands-info-derivation.test.ts`](../tests/commands-info-derivation.test.ts)
  if the command has a `t.key()` argument.
- What differs between versions goes in
  [`tests-integration/compatibility/`](../tests-integration/compatibility/).
- What a client sees goes in [`tests-integration/`](../tests-integration/), under
  `ioredis/`, `node-redis/` or `raw-tcp/`.

**6. Update the documentation.** Add the command to [COMMANDS.md](COMMANDS.md). If it
has `since` or `until`, also update the matrix, and fill in the Issue cell of the new
row:

```sh
UPDATE_MATRIX=1 node --import tsx --test tests/compatibility/matrix.test.ts
```

**7. Run the checks.**

```sh
npm run lint
npm test
npm run test:integration:mock
npm run test:integration:compatibility:mock
```

The unit tests catch most forgotten steps:

| Failing test | What is missing |
| :-- | :-- |
| `tests/public-exports.test.ts` | The export in `src/commands/index.ts` |
| `tests/core/command-table.test.ts` | The command table entry |
| `tests/commands-info-derivation.test.ts` | The `SAMPLES` entry, or on `redis-8.0` the snapshot of `COMMAND INFO` |
| `tests/compatibility/matrix.test.ts` | The row in the matrix |

For a command on the default profile, renew that snapshot with
[`scripts/capture-command-info-fixture.ts`](../scripts/capture-command-info-fixture.ts)
and a real Redis 8.0.

Nothing special is needed for a cluster, `MULTI` or Lua. They work once `keys` and the
command table entry are right.

**Special cases**

- **A subcommand of a container command** (`CONFIG`, `CLIENT`, ...) also needs an entry
  in [`subcommand-gates.ts`](../src/core/compatibility/subcommand-gates.ts).
- **Keys that depend on the arguments** in a way the key specs cannot express need
  `rawKeys`. It finds the keys in the raw arguments, like the "getkeys" functions of
  Redis.
- **A blocking command** uses `blockOnKeys`. See the
  [concurrency model](#concurrency-model).
- **A command that hits or misses keys unlike others** needs an entry in
  [`keyspace-read-lookups.ts`](../src/core/keyspace-read-lookups.ts). By default a
  `readonly` command reads all its keys and a write command reads none.

## Adding a behavior gate

Use a gate when a command exists in two versions but behaves differently.

1. Find the exact versions. Probe real servers, and check the server sources for
   changes that were backported to patch releases.
2. Add a name to the `FeatureId` type in
   [`profile.ts`](../src/core/compatibility/profile.ts). Name the behavior, for example
   `set.nx-get` (`SET` accepts `NX` together with `GET`).
3. Add its versions to `FEATURE_GATES` in
   [`feature-gates.ts`](../src/core/compatibility/feature-gates.ts), with a comment that
   says how you checked them:

   ```ts
   'set.nx-get': { redis: '7.0.0', valkey: '7.2.0' },
   ```

4. Read it where the behavior differs, as `SET` does in its schema:

   ```ts
   if (
     args.condition === 'NX' &&
     args.get &&
     !ctx.profile.has('set.nx-get')
   ) {
     throw errors.syntax()
   }
   ```

   Inside `execute` it is `ctx.server.profile.has('set.nx-get')`.

5. Test both sides of the gate. Unit tests can create a server with a
   `compatibility` option. Tests in
   [`tests-integration/compatibility/`](../tests-integration/compatibility/) run once
   per profile, and `REDIS_COMPAT=redis-6.2` picks one.
6. Update the matrix with the command from step 6 [above](#adding-a-command), and fill
   in the Issue cell.

**How a version gate is read**

- `{ redis: '7.0.0' }` means 7.0.0 and later. A flavor that is not listed never has
  the behavior.
- A list such as `['7.2.16', '7.4.11', '8.2.9']` is for backports. Within each listed
  branch it starts at that patch. Branches newer than the last one have it, and
  branches that are not listed before it do not.
