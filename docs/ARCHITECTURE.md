# Architecture

`js-redis-server` is a small **Redis protocol interpreter** wrapped in
pluggable layers — transport, session, execution (with composable policies),
commands, and state. The same executor pipeline drives standalone mode,
cluster mode, `MULTI`/`EXEC` transactions, and Lua `EVAL` alike, so routing,
queueing, and command semantics never diverge between them.

## Contents

- [Request lifecycle](#request-lifecycle)
- [Layers](#layers)
- [Command execution pipeline](#command-execution-pipeline)
- [Execution policies](#execution-policies)
  - [Transactions — MULTI / EXEC / WATCH](#transactions--multi--exec--watch)
  - [Cluster routing](#cluster-routing)
- [State & data model](#state--data-model)
- [Concurrency model](#concurrency-model)
- [Protocol & transports (RESP2 / RESP3)](#protocol--transports-resp2--resp3)
  - [Known limits of the in-process transport](#known-limits-of-the-in-process-transport)
- [Cluster mode](#cluster-mode)
- [Test-mock facade](#test-mock-facade)
- [Lua scripting](#lua-scripting)
- [Adding a command](#adding-a-command)

## Request lifecycle

```mermaid
flowchart LR
    A(["Client<br/>(ioredis / node-redis / redis-cli)"])
    B[ConnectionTransport]
    C["Resp2SessionAdapter<br/>(decoder + encoder)"]
    D[ClientSession]
    F[CommandExecutor]
    G[(CommandRegistry)]
    H[[Execution Policies<br/>cluster · transaction]]
    I["Command<br/>execute(args, ctx)"]
    J[(RedisServerState<br/>→ RedisDatabase)]

    A -- "TCP (RESP bytes)" --> B
    B --> C
    C -- "command, args" --> D
    D -- "executeRaw(cmd, args, ctx)" --> F
    F -. "plan(): lookup + parse + keys" .-> G
    F -. "beforeExecute" .-> H
    F -- "execute(args, ctx)" --> I
    I <--> J
    I -- "RedisResult" --> F
    F -- result --> D
    D -- "encode (RESP2 or RESP3)" --> C
    C --> B
    B -- TCP --> A
```

A frame arrives as raw bytes on a [`ConnectionTransport`](../src/core/transports/connection-transport.ts),
gets decoded into `(command, args)` by the
[`Resp2CommandDecoder`](../src/core/transports/resp2/decoder.ts), and is handed
to the connection's [`ClientSession`](../src/core/client-session.ts). The
session asks the [`CommandExecutor`](../src/core/command-executor.ts) to look
up and run it; the executor returns a `RedisResult`, which the session adapter
encodes back to wire bytes using
the protocol version (`RESP2`/`RESP3`) negotiated for that connection. A
`RedisResult` can also carry pre-encoded bytes for protocol-sensitive composite
replies such as `EXEC` crossing an in-transaction `HELLO`. While executing a
valid command plan, the `CommandExecutor` publishes a cloned command event to the
server-level monitor feed when `MONITOR` clients are listening.
Unknown commands and arity/syntax failures are skipped; execution errors from
successfully planned commands are still published, matching Redis. Cluster
redirects and pre-execution cluster errors are skipped because the command is not
executed on that node. Commands with monitor skip metadata are skipped, sensitive
authentication arguments are redacted, transaction commands are emitted when
`EXEC` replays them, and Lua `redis.call` / `redis.pcall` commands are emitted
with the `lua` source. A command is stamped after it ran, or as it parks when it
blocks (once: not again on its wake or timeout), except the ones the
real command table flags `skip_monitor` (`EVAL`, `EVALSHA`, `FCALL`, ...),
which Redis feeds from inside the command and the executor stamps at dispatch.
A short-circuit from a policy marked `rejectsBeforeCall` (auth, ACL, subscribed
mode, the monitor connection's keyspace refusal) is not published, as Redis
rejects those in `processCommand`, before `call()`; a refused `EXEC` still is, as
Redis's `execCommandAbort` feeds the monitors itself. Every subscriber, the
sending connection included, receives each event; a monitoring session holds
its own command's lines, then every later push, until the reply is written. Credential-bearing commands
declare their own monitor redaction metadata in the command definition, and
Redis-invisible commands declare monitor skip metadata there too, so the
executor does not need command-specific argument knowledge.

## Layers

```mermaid
graph TD
    subgraph "Transport layer"
        ST["SocketConnectionTransport<br/>(net.Socket or duplexPair)"]
        SA[Resp2SessionAdapter]
        DEC[Resp2CommandDecoder]
        ENC["resp-encoder<br/>encodeResp2 / encodeResp3"]
    end

    subgraph "Session layer"
        CS[ClientSession]
    end

    subgraph "Execution layer"
        CE[CommandExecutor]
        CR[CommandRegistry]
        AP[AuthPolicy]
        TP[TransactionPolicy]
        CP[ClusterPolicy]
    end

    subgraph "Command layer — src/commands/*"
        CMD["strings · hashes · lists · sets · zsets<br/>keys · scan · scripts · transactions<br/>connection · monitor · cluster · introspection"]
    end

    subgraph "State layer — src/state/*"
        SS[RedisServerState]
        TQ["SerialTurnQueue<br/>(one per server)"]
        RD["RedisDatabase ×N<br/>(owns the keyspace map)"]
        MB[RedisMutationBus]
        CT[RedisClusterTopology]
        SCC[RedisScriptCache]
        PB[RedisPubSubBroker]
        MF[RedisMonitorFeed]
    end

    ST --> SA
    SA --> DEC
    SA --> ENC
    SA --> CS
    CS --> TQ
    CS --> CE
    CE --> CR
    CE --> TP
    CE --> CP
    CE --> CMD
    CMD --> RD
    SS --> TQ
    SS --> RD
    SS --> CT
    SS --> SCC
    SS --> PB
    SS --> MF
    RD --> MB
```

| Layer         | Responsibility                                                                                                     | Key types                                                                                                                                                                                                                                                                                                                          |
| :------------ | :----------------------------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Transport** | Frames bytes on/off the wire; decouples the core from `net.Socket`                                                 | [`ConnectionTransport`](../src/core/transports/connection-transport.ts), [`SocketConnectionTransport`](../src/core/transports/socket-connection-transport.ts), [`createVirtualConnection`](../src/core/transports/virtual-connection.ts), [`Resp2SessionAdapter`](../src/core/transports/resp2/session-adapter.ts) |
| **Session**   | Per-connection state: selected DB, RESP version, transaction queue, `WATCH`ed keys, client id and attributes (`CLIENT SETNAME`, ...), abort signal, turn acquisition | [`ClientSession`](../src/core/client-session.ts)                                                                                                                                                                                                                                                                                   |
| **Execution** | Looks up commands, parses args, extracts keys, and runs composable policies around `execute`                       | [`CommandExecutor`](../src/core/command-executor.ts), [`CommandRegistry`](../src/core/command-registry.ts), [`ExecutionPolicy`](../src/core/execution-policies/index.ts)                                                                                                                                                           |
| **Command**   | Pure `(args, ctx) → RedisResult` implementations grouped by data type                                              | [`src/commands/`](../src/commands/)                                                                                                                                                                                                                                                                                                |
| **State**     | In-memory keyspace, mutation events, cluster topology, script cache, connected clients, pub/sub, monitor feed      | [`RedisServerState`](../src/state/server-state.ts), [`RedisDatabase`](../src/state/database.ts)                                                                                                                                                                                                                                    |

Commands never touch the transport — they return a `RedisResult` and let the
executor/session/adapter chain handle delivery. Server-initiated frames (pub/sub
messages, `MONITOR` lines) go through the session's push queue, which the
adapter writes between replies; a multi-channel `SUBSCRIBE` is one reply
pre-encoded with every confirmation frame. That is what lets the _exact same_ command run
standalone, inside a cluster node, inside `MULTI`/`EXEC`, and inside a Lua
script without rewrites.

## Command execution pipeline

```mermaid
sequenceDiagram
    participant Cl as Client
    participant SA as Resp2SessionAdapter
    participant CS as ClientSession
    participant CE as CommandExecutor
    participant EP as Execution Policies
    participant Cmd as Command
    participant DB as RedisDatabase

    Cl->>SA: RESP frame, e.g. SET foo bar
    SA->>CS: execute(command, args)
    CS->>CS: turnQueue.waitTurn()
    CS->>CE: executeRaw(command, args, ctx)
    CE->>CE: plan(): registry lookup, schema parse, keys()
    CE->>EP: beforeExecute(plan, ctx, dispatch)
    alt policy short-circuits (QUEUED / MOVED / CROSSSLOT / ...)
        EP-->>CE: RedisResult
        CE-->>CS: short-circuited result
    else continue
        CE->>Cmd: execute(args, ctx)
        Cmd->>DB: read / write keyspace
        DB-->>Cmd: RedisDataValue
        Cmd-->>CE: RedisResult
    end
    CE-->>CS: RedisResult
    CS-->>SA: result
    SA->>SA: write pre-encoded result, or encode via session.protocolVersion
    SA-->>Cl: encoded reply
```

[`CommandExecutor.plan()`](../src/core/command-executor.ts) resolves a
`CommandDefinition` from the registry, parses raw `Buffer` args through the
command's [schema](../src/core/command-schema.ts) (single source of truth for
arity/syntax), and extracts routing keys via `definition.keys(args)` — the
result is a `CommandPlan` that policies and the executor share. On Redis
7.0+/Valkey profiles, `plan()` also resolves a container command's first
argument against the real subcommand tables right after the registry lookup,
before parsing (see
[`subcommand-gates.ts`](../src/core/compatibility/subcommand-gates.ts)),
throwing `UnknownSubcommandError` for a name the profile doesn't have.

Two execution paths share this same plan:

- [`executePlan`](../src/core/command-executor.ts) — the normal async path
  used for client-issued commands and `MULTI`/`EXEC` playback. Supports async
  commands.
- [`executePlanSync`](../src/core/command-executor.ts) — a synchronous path
  used exclusively by the Lua runtime for `redis.call`/`redis.pcall`. It runs
  the **same** policies and registry, and rejects any command or policy hook
  that tries to go async — so a script can never bypass cluster
  routing or transaction rules.

## Execution policies

An [`ExecutionPolicy`](../src/core/execution-policies/index.ts) guards every
command with two optional hooks:

```ts
beforeExecute(plan, ctx, dispatch) // can short-circuit with a RedisResult (queue, redirect, reject)
onLookupError(definition, ctx) // can answer its own refusal instead of the lookup error
```

`onLookupError` runs when the lookup refuses a client's command (unknown command
or subcommand, wrong arity), so there is no plan for `beforeExecute`;
`definition` is `undefined` for an unknown command.

`dispatch` is the executor's record of this one command, where a policy that
lets it run notes what the executor must know: the `CLIENT PAUSE` policy sets
`dispatch.postponed`, and some versions then leave the command out of `MONITOR`.

[`createRedisCommandExecutor`](../src/commands/index.ts) always puts
[`ProtectedCommandPolicy`](../src/core/execution-policies/protected-command-policy.ts)
and [`AuthPolicy`](../src/core/execution-policies/auth-policy.ts) first and appends
[`TransactionPolicy`](../src/core/execution-policies/transaction-policy.ts)
last. The [`createClusterPolicy`](../src/core/execution-policies/cluster-policy.ts) policy sits
between them in every executor and does nothing on a standalone server; the caller's own
`policies` come right after it.
Order matters: `ProtectedCommandPolicy` refuses `DEBUG` unless
`enable-debug-command` allows it, even before the password check (after it on
Valkey 9.0), and `AuthPolicy` rejects unauthenticated clients with `NOAUTH`
before any routing or queueing happens (only `AUTH`/`HELLO`/`RESET`/`QUIT` pass
when the default user has a password or is off and the session is
unauthenticated, `RESET` only from 7.0; on Valkey 9.0 also ahead of the lookup's unknown-command and arity errors,
through the policy's `onLookupError` hook), then
[`NoMultiPolicy`](../src/core/execution-policies/no-multi-policy.ts) refuses,
inside MULTI, a command the profile's command table flags `no_multi` (the
entry it resolves to, `container|subcommand` from 7.0, such as Valkey 9.0's
`client|reply`; dirtying the transaction),
[`AclPolicy`](../src/core/execution-policies/acl-policy.ts) answers `NOPERM` for
a command, key or channel the session's user
([`AclUsers`](../src/state/acl-users.ts), one per server state) is not allowed,
when it is sent, again when `EXEC` replays it, and again when a waiting command
goes on (`refuseRerun`: held back by `CLIENT PAUSE`, or from 7.2 blocked and
woken by a key; the Lua runtime makes the same check for `redis.call`, with its
own wording; each refusal, and each failed AUTH, goes in the server's
[`AclLog`](../src/state/acl-log.ts), which `ACL LOG` lists), and cluster
routing must validate (and possibly redirect/reject) **before** a command is
queued into a transaction — exactly like real Redis Cluster refuses a `MOVED`
key, or a command whose own keys span slots, at queue time. Queued commands
in different slots are each `+QUEUED`; `EXEC` refuses the queue as a whole
with a bare `-CROSSSLOT` and discards the transaction, as Redis's
`getNodeByQuery` does for `EXEC`.

The other checks follow the order of `processCommand` too: routing and a
replica's `READONLY`, then
[`SubscribedModePolicy`](../src/core/execution-policies/subscribed-policy.ts)
(what a subscribed RESP2 client may send, and Valkey 8.0's `NOSUB`), the MONITOR
client's check and `CLIENT PAUSE`. `createClusterCommandPolicy` comes after them:
the refusals of cluster mode that real Redis has in the command's own proc
(`MOVE`, `SELECT 1`), so a subscribed client gets `Can't execute 'move'` first.

### Transactions — MULTI / EXEC / WATCH

```mermaid
sequenceDiagram
    participant Cl as Client
    participant CS as ClientSession
    participant TP as TransactionPolicy
    participant CE as CommandExecutor

    Cl->>CS: MULTI
    CS->>CS: beginTransaction() → mode = "transaction"
    CS-->>Cl: +OK

    Cl->>CS: SET a 1
    CS->>CE: executeRaw(SET, [a, 1], ctx)
    CE->>TP: beforeExecute
    TP->>CS: queueTransaction(plan)
    TP-->>CE: +QUEUED
    CE-->>Cl: +QUEUED

    Cl->>CS: EXEC
    CS->>CE: executeRaw(EXEC, [], ctx)
    Note over CE,CS: queue dirty (e.g. unknown cmd) → discard, EXECABORT<br/>(takes precedence over WATCH)<br/>else WATCH dirty → discard, reply *-1<br/>EXEC itself malformed (e.g. `EXEC foo`) → discard immediately,<br/>EXECABORT "Transaction discarded because of: &lt;reason&gt;"
    CE->>CS: drainTransaction() → plans[]
    CS->>CS: executeTransaction(plans)<br/>runs each plan through the executor, in order
    CS-->>Cl: array of per-command replies
```

While a session is in `'transaction'` mode,
[`TransactionPolicy`](../src/core/execution-policies/transaction-policy.ts)
intercepts every non-control command in `beforeExecute`, queues its
already-parsed `CommandPlan` on the session, and replies `+QUEUED` — so parsing
and key-extraction (and therefore a command's own `CROSSSLOT`/`MOVED` errors)
happen at queue time, not at `EXEC` time; in a cluster, `EXEC` then refuses a
queue whose commands touch different slots (`-CROSSSLOT`, transaction
discarded). Only what Redis refuses at queue time dirties
the transaction there (an unknown command or subcommand, a count the command
table's arity rejects, or an error a policy returns, for the control commands
too: `DISCARD` answered `NOPERM`); a command whose own argument check fails is
queued as a plan carrying the error as `deferredError`, which `executePlan` raises after
the policy chain when `EXEC` runs it; its cluster routing keys are the ones Redis's
`getKeysFromCommand` finds in the raw arguments without running the parser —
the command's getkeys procedure (`CommandDefinition.rawKeys`), else the legacy
first/last/step key range (`CommandExecutor.planForQueue`,
[`key-specs.ts`](../src/core/key-specs.ts)). `EXEC` drains the queue and replays each plan
through [`ClientSession.executeTransaction`](../src/core/client-session.ts),
which reuses the normal `executePlan` path per command. When a queued `HELLO`
changes the session RESP version, `executeTransaction` captures each element's
wire bytes with the protocol version active after that element runs, then returns
a pre-encoded outer array so earlier replies are not retroactively re-encoded.

`WATCH` subscribes to per-key mutation events on the database
([`ClientSession.watch`](../src/core/client-session.ts)); any write,
delete, or lazy-eviction on a watched key marks the session dirty and drops its
watches, and a dirty session registers no more; a flush only marks it. Before
running the queue `EXEC` checks `isTransactionDirty()` first — a bad queued
command aborts with `EXECABORT` regardless of WATCH state — then
`isWatchDirty()`, which replies `*-1` only when the queue is otherwise clean
(matching real Redis `CLIENT_DIRTY_EXEC` over `CLIENT_DIRTY_CAS` precedence;
see [State & data model](#state--data-model) for how mutation events propagate).
`hasExpiredWatch()` gives the same `*-1` for a watched key past its deadline that
nothing has removed yet. From 7.0 a registration also remembers that its key had
already expired when `WATCH` ran, and ignores that key's removal
(`watch.ignores-expired-key`). A `SWAPDB` is no mutation event: it marks the
session dirty through its own signal (`RedisDatabase.subscribeKeySwap`) when
either database holds the key, except, from 7.0, where the key is logically
missing before and after.

### Cluster routing

```mermaid
flowchart TD
    P["CommandPlan<br/>(definition, args, keys[])"] --> CP{ClusterPolicy.beforeExecute}
    CP -->|"no routable keys<br/>(e.g. PING, INFO)"| OK1[continue to command]
    CP -->|"keys span ≥ 2 slots"| XS["throw RedisCrossSlotError<br/>→ -CROSSSLOT"]
    CP -->|"slot owned by this node"| OK2[continue to command]
    CP -->|"slot owned by another master"| MV["throw RedisMovedError<br/>→ -MOVED (slot) (host):(port)"]
    CP -->|"slot unassigned"| DN["throw RedisClusterDownError<br/>→ -CLUSTERDOWN"]
    CP -->|"slot MIGRATING here,<br/>keys missing"| ASK["throw RedisAskError / RedisTryAgainError<br/>→ -ASK (slot) (host):(port) / -TRYAGAIN"]
    CP -->|"slot IMPORTING here,<br/>after ASKING"| OK3[continue to command]

    style XS fill:#fbb,stroke:#900
    style MV fill:#ffe9a8,stroke:#a70
    style DN fill:#fbb,stroke:#900
```

The cluster policy
([`createClusterPolicy`](../src/core/execution-policies/cluster-policy.ts)) computes
a slot for the plan's keys via
[`RedisClusterTopology.calculateSlotForKeys`](../src/state/cluster-topology.ts)
and either lets the command through, redirects with `MOVED`, or rejects with
`CROSSSLOT`/`CLUSTERDOWN`. Slots come from
[`keyHashSlot`](../src/state/cluster-topology.ts), a port of Redis's own
function: a key with an empty first hash tag (`{}{foo}`) hashes whole. The
`cluster-key-slot` package that ioredis, and node-redis before 6.3, route with
does not do that, so those clients get a `MOVED` for such keys, as from a real
cluster ([testing guide](TESTING.md#cluster-mocks)). Replicas never "own" a slot for
routing purposes — a keyed command sent directly to a replica is redirected to
its master, unless the client sent `READONLY` and the command is not a write, or
it is a shard pub/sub command. A keyless write (`FLUSHALL`, `FUNCTION LOAD`), and
any write a script on a replica makes, is refused with `-READONLY`; whether a
call is a write is
[`isWriteCommand`](../src/core/write-command.ts), which reads the real command
table and the flags a script or function declares. Function libraries replicate
to the replicas like the keyspace does ([`src/cluster.ts`](../src/cluster.ts)), and
on 6.2 so do `SCRIPT LOAD` and `SCRIPT FLUSH`. Inside
a transaction, the queued commands are kept per-session in a `WeakMap`, with the
slot of each, for EXEC's own check.

A slot being resharded (`CLUSTER SETSLOT`) is open on two nodes: each node's
MIGRATING / IMPORTING state lives in the shared topology, keyed by node id,
while slot ownership is shared, so `SETSLOT NODE` is seen by every node at
once. For an open slot the policy follows Redis's `getNodeByQuery`: it looks
the keys up (`RedisDatabase.peekExists`, which neither expires nor counts)
and answers `ASK` or `TRYAGAIN` on the source, and serves the target only
after `ASKING` (`ClientSession.clusterAsking`, cleared after the next
command unless that leaves the client in MULTI) or for an `asking`-flagged
command (RESTORE-ASKING). A Valkey 8.0 replica goes by its master's open slots
for a `READONLY` client ([`openSlotsNode`](../src/core/open-slots.ts)). EXEC
routes its whole queue again before running it, unless Valkey 8.0 emptied the
queue on a refused command or a touched WATCH; the queued commands themselves are
not routed a second time. A command the server processes again, one `CLIENT PAUSE`
held back or, from 7.2, a blocked one that a ready key woke, is routed again too
(`refuseRerun`).

`SETSLOT NODE` also settles the slot's clients: its shard subscribers are
unsubscribed (`RedisServerState.dropShardSubscribers`), and clients blocked on
its keys are answered `MOVED` (`redirectBlockedClients`,
[`src/commands/blocking.ts`](../src/commands/blocking.ts)). An old owner that was
not the node asked deletes the keys it still holds
(`dropLostKeysAfterThisCommand`,
[`src/commands/cluster-slot-owner.ts`](../src/commands/cluster-slot-owner.ts)).
Each node does so in a turn of its own (`runInTurn`), after the command, as a
real one does from its cron or once gossip tells it; only the node asked
unsubscribes at once.

`MIGRATESLOTS` (Valkey 9.0,
[`src/commands/cluster-slot-migration.ts`](../src/commands/cluster-slot-migration.ts))
logs its jobs (`RedisServerState.slotMigrations`) and answers. Each job then
holds a turn of both nodes, taken in the order of the topology so that two nodes
trading slots cannot deadlock, and copies the keys (`RedisDatabase.takeOver`),
assigns the slots, settles their clients as above and drops the keys
(`RedisDatabase.handOver`). A real target gets a key as commands, so
[`src/commands/cluster-slot-import.ts`](../src/commands/cluster-slot-import.ts)
encodes its value anew, under the target's limits.

While `cluster-slot-stats-enabled` is on (Valkey 8.0+), the policy also tells
the executor the slot a command counts for (`CommandDispatch.slot`), and
[`accountSlotStats`](../src/core/slot-stats-accounting.ts) adds its time and
bytes to the node's `ClusterSlotStats`, which `CLUSTER SLOT-STATS` reads. A
push sent with `sendPush` counts too, with the reply of the command it falls in
or of the client's next one (`outputBytes`). A command whose length the server
fills in last marks its reply with
[`deferredLength`](../src/core/deferred-length.ts), since Valkey 8.0 leaves that
header out.

Every command is also counted for INFO: around the policies and `execute`,
[`accountCommandStats`](../src/core/command-stats-accounting.ts) decides whether
it was called, failed or rejected and adds to the server's
[`ServerStats`](../src/state/server-stats.ts), which CONFIG RESETSTAT resets.
`noteKeyLookups` ([keyspace-read-lookups.ts](../src/core/keyspace-read-lookups.ts))
counts the keyspace hits and misses and publishes `keymiss`, just before
`execute`. A command that refuses an argument ahead of its lookup says so with
`checkBeforeLookup`, which runs first; a check in `execute` comes after it.

A client's command is always planned the way MULTI queues one
(`CommandExecutor.planForQueue` from `executeRaw`): Redis's `processCommand`
refuses only an unknown command or a bad argument count before `call()`, and
the command checks its own arguments inside `call()`, after the policies. So a
parse error waits in the plan behind the policy chain, and MONITOR shows the
command (`EVAL s -1 a`). A script's `redis.call` is planned that way too:
Redis routes a command after the arity check and before the command checks its
own arguments, so on a cluster node `EVAL s 1x k` with `k` on another node is
`MOVED`. MOVE's "not allowed in cluster
mode" refusal comes after routing too, as it lives in Redis's `moveCommand`
(`createClusterCommandPolicy`).

## State & data model

```mermaid
flowchart LR
    SS[RedisServerState] --> RD0["RedisDatabase #0"]
    SS --> RD1["RedisDatabase #N"]
    SS --> CT[RedisClusterTopology]
    SS --> SCC["RedisScriptCache<br/>(server-wide, survives FLUSHALL)"]
    SS --> PB[RedisPubSubBroker]
    SS --> MF[RedisMonitorFeed]

    RD0 --> ME["Map&lt;keyId, KeyspaceEntry&gt;<br/>{ key, value, expiresAt? }"]
    ME --> DT["RedisDataValue<br/>string · hash · list · set · zset · stream"]
    RD0 -- "emit on write/delete/expire/<br/>persist/evict/flush/notify" --> MB[RedisMutationBus]

    MB -- "global listeners (all events)" --> KN["KeyspaceNotifier<br/>→ PubSubBroker (keyspace/keyevent)"]
    MB -- "per-key listeners (never notify)" --> WL["ClientSession WATCH<br/>→ marks session dirty"]
```

[`RedisServerState`](../src/state/server-state.ts) owns one or more
[`RedisDatabase`](../src/state/database.ts) instances plus the state that
is server-wide rather than per-DB: the cluster topology, the Lua
[`RedisScriptCache`](../src/state/script-cache.ts) (so `FLUSHALL`/`FLUSHDB`
clear keyspace data but **not** cached scripts — only `SCRIPT FLUSH` does),
a registry of connected client sessions for `CLIENT LIST` / `CLIENT KILL`, and the
[`RedisPubSubBroker`](../src/state/pubsub-broker.ts) used by client Pub/Sub
commands for channel and pattern fan-out within that server state
(`RedisServerState.publish()` also hands a `PUBLISH` to the other nodes of a
cluster, each of which delivers it under a turn of its own queue), plus the
[`RedisMonitorFeed`](../src/state/monitor-feed.ts) used by `MONITOR` to fan out
cloned command events without any command writing directly to a transport.

Each database _is_ its keyspace — [`RedisDatabase`](../src/state/database.ts)
owns the `Map<keyId, KeyspaceEntry>` directly, with
[`src/state/keyspace.ts`](../src/state/keyspace.ts) holding only the data-model
types (`KeyspaceEntry`, `SetOptions`, `ExpirationState`,
`KeyspaceMutationTracker`). The map holds byte-safe `Buffer` keys and typed
[`RedisDataValue`](../src/state/data-types.ts)s (`string`, `hash`, `list`,
`set`, `zset`, `stream`). Hash values store byte-safe field entries and can
attach an `expiresAt` timestamp to individual fields for the hash-field TTL
commands. Expired fields are dropped as a mutation of their own, published as
`hexpired` (then `del` if the hash empties) — never under the name of the
command that touched the key: by the active sweep, which scans a hash only
once the lower bound `RedisDatabase` keeps on its earliest field deadline is
due (so an ordinary hash write costs O(1)), and lazily by `updateHash` for a
field that expired since the last tick. The keyspace
removes the hash key when the last live field disappears. Set values keep
their members `Map` in the order Redis stores them, with an `intset` flag:
ascending by value while the set would be an intset, insertion order
otherwise. [`src/state/set-encoding.ts`](../src/state/set-encoding.ts)
mirrors `t_set.c`'s conversions (an intset gaining a non-integer or passing
`set-max-intset-entries`, SADD's 7.2+ size hint), so every reader, from
`SMEMBERS` to `SORT`, just walks the map. A `hashtable` flag tells a hashtable
from a listpack, for `SSCAN`. The limits and the profile's
`set.listpack-encoding` gate reach the state layer as `SetEncodingRules`,
built per command by `setEncodingRules()` in
[`src/commands/sets.ts`](../src/commands/sets.ts); the
`set.union-diff-hashtable` gate, which only decides how a non-`STORE`
`SUNION` / `SDIFF` result starts, is read there too. Sorted-set values carry
an `encoding` field, `listpack` or `skiplist`, kept by
[`src/state/zset-encoding.ts`](../src/state/zset-encoding.ts) the way
`t_zset.c` converts (ZADD's size and member-length hints, a 129th or a long
member, SORT, the STORE commands' convert-if-it-fits); `ZSCAN` reads it for
its order and score spelling, and a listpack stores `-0` as `0` from 7.0.
Its `ZsetEncodingRules` come from `zsetEncodingRules()` in
[`src/commands/zsets/helpers.ts`](../src/commands/zsets/helpers.ts). Hash
values carry an `encoding` too, `listpack` or `hashtable`, kept by
[`src/state/hash-encoding.ts`](../src/state/hash-encoding.ts) with the rules
`hashEncodingRules()` in [`src/commands/hashes.ts`](../src/commands/hashes.ts)
builds. List values record their quicklist nodes (length and size) and a
`quicklist` flag, kept by
[`src/state/list-encoding.ts`](../src/state/list-encoding.ts) the way
`t_list.c` and `quicklist.c` change them: from 7.2 a small list is one
listpack, and whether it still is depends on the writes it has seen, not on
its elements alone. `listEncodingRules()` in
[`src/commands/lists/helpers.ts`](../src/commands/lists/helpers.ts) builds its
rules. String values carry an `encoding` only when the command that wrote them
decides it (`APPEND` leaves `raw`);
[`src/state/string-encoding.ts`](../src/state/string-encoding.ts) derives
`int`, `embstr` or `raw` from the value otherwise, and holds the 64-byte rule
of Valkey 8.1+, where a string shares its object with its key
(`object.embedded-key`). `OBJECT ENCODING` reports all of these. The keyed
scans read the hash, set and sorted-set encodings: a compact value is answered
whole, any other is paged by a hash of each element
([`src/commands/scan.ts`](../src/commands/scan.ts)), so a cursor stays valid
while the value changes. Stream values store ordered entries plus consumer groups, per-group
pending-entry lists, and consumer idle metadata.

Each stored entry also has its last access and LFU counter
([`src/state/key-access.ts`](../src/state/key-access.ts)), for `OBJECT
IDLETIME` / `FREQ`. The view `withOrigin()` gives a command counts its lookups
in `accessedKeys`, so a command is one access to a key however often it reads
it. The view of a command defined with `noTouch: true` (`OBJECT`, `TTL`,
`TYPE`, `EXISTS`), or run under `CLIENT NO-TOUCH` (except `TOUCH` itself), has
no such set, and its lookups are no access.

Every deadline, idle time and timestamp is read from the server's
[`ServerClock`](../src/core/clock.ts) (`server.clock`, `db.clock`), one per server
and shared by the nodes of a cluster: `Date.now()` plus the offset
`mock.advanceTime()` / `setTime()` change, or those of the
[`MockClock`](../src/mock-clock.ts) given to a socketless mock. After a move
`sweep()` expires what is due on every open server of the clock. Waits with a
timer (the park handler, `ClientPauseState`) subscribe with `onMove()` to set it
again. ESLint refuses `Date.now()` elsewhere in `src/`, except where real time is
meant.

Every random answer is drawn from the server's
[`RandomSource`](../src/core/random-source.ts) (`server.random`): `Math.random()`,
or a sequence of its own with the `randomSeed` option. ESLint refuses
`Math.random()` elsewhere in `src/`. Draws that must not shift the others (picks
drawn while a reply is written, LFU counters) come from a `fork()`, and so do
the node ids of a cluster. Lua's `math.random` has its own sequence in the
engine, which the runtime seeds.

Key (and hash-field) expiration is handled by
both an active sweep and a lazy fallback. `RedisServerState` runs a
background active-expiry pass that sweeps every database under one turn of
the server's `SerialTurnQueue`; a cluster replica's databases (`replica: true`)
expire nothing: a key or field past its deadline reads as missing there, and
stays until the master's deletion arrives. On a master, `getLiveEntry` still calls
[`evictIfExpired`](../src/state/database.ts) on reads that encounter an
expired key before the next sweep. Either path deletes the entry and emits an
`evict` mutation event so `WATCH` observes expiry exactly like a real delete.
What only counts keys (`size()`, `keyspaceStats()`, `storedEntries()`: DBSIZE,
INFO, MEMORY STATS, CLUSTER COUNTKEYSINSLOT) counts an expired key that is still
stored, and leaves it there.
The sweep keeps a lower bound on the earliest key deadline and on each hash's
earliest field deadline, so a tick with nothing due walks no key.
Commands look values up with `RedisDatabase.read*()`, which returns the stored
value itself behind a read-only type (`StoredView`); `get*()` returns a deep
copy. A stored `Buffer` is replaced, never changed in place, so a reply can
hold it until it is encoded (#690).
A sorted set's members are a Map in insertion order; their rank order is built on
the first ordered read and then follows the writes
([`src/state/zset-order.ts`](../src/state/zset-order.ts)), and stream entries,
sorted by id, are found by binary search.
A `flush` reaches the per-key listeners of the keys it removed only.
Every mutation (`write`/`delete`/`expire`/`persist`/`evict`/`flush`/`notify`/`propagate`/`signal`)
flows through [`RedisMutationBus.emit`](../src/state/mutation-events.ts),
which gives each subscriber its own copy of the event — a `write`'s value is
cloned on the subscriber's first read of it (most never read it; each write
also carries `valueType`), so subscribers can never mutate shared state and an
unread value costs nothing. `SWAPDB` is the exception: it bypasses the bus,
because real Redis neither notifies nor invalidates for it, and reaches watchers
and blocked clients through
[`RedisDatabase.subscribeKeySwap`](../src/state/key-signals.ts).
`notify` is the odd one out: it is the keyspace-notification signal on its own
(real Redis' `notifyKeyspaceEvent` without `signalModifiedKey`), so the bus
delivers it only to global listeners, never to the per-key listeners `WATCH`
and blocked clients use (#379). `propagate` is its replication counterpart
(real Redis' `alsoPropagate` without `signalModifiedKey` or a notification):
it carries the key's whole new value, cloned lazily like a `write`'s, goes to
global listeners only, publishes nothing, and the cluster replication link
stores it on the replica like a `write` (#495). A replica applies each event of
its master with `RedisDatabase.applyReplicated`, which emits it again on the
replica's own bus, so the replica publishes it under its own
`notify-keyspace-events` (#752). Real Redis names it after the command the
master propagated, so where that is another one (`INCRBYFLOAT` as `SET`, `SPOP`
as `SREM`s) the event carries `replicaEvents` (`announceOnReplica` in an
`update*` mutator); an expiry becomes a `del`. The first event of a command
that is propagated as it is carries `missedKeys`, the read lookups the replica
misses too (`keymiss`). An `unpropagated` event is not replicated at all.
A real replica also encodes a value by its own CONFIG limits and by what the
value went through there, so a hash, list, set or zset write carries `replay`
([`src/state/replica-replay.ts`](../src/state/replica-replay.ts)): the steps an
`update*` mutator recorded, which the replica repeats on its own value, or the
`onReplica` function of a `set()`, which builds the value under the replica's
rules (#930). A `Tracked*` method that changes such a value has to record its
step. A full resync passes the values through the RDB format instead. The last
`flush` of a `FLUSHALL` is marked `endsFlushall`, on which a replica with save
points saves (#906). The
[`KeyspaceNotifier`](../src/state/keyspace-notifier.ts) subscribes to this
bus and republishes mutations as Redis keyspace/keyevent notifications through
the `RedisPubSubBroker` when `notify-keyspace-events` is enabled. The clients
that track the key (`CLIENT TRACKING`) are told before or after that, where the
command calls `signalModifiedKey` (`invalidationPoint`, #927):
[`src/state/signal-order.ts`](../src/state/signal-order.ts) lists the events
whose change is not signalled first, per profile, `RedisDatabase.signalling`
overrides it for one command, and the event carries it as `signal`. A `signal`
mutation (`RedisDatabase.signalTracking`) is that signal alone, where it belongs
to no single event (RENAME, a trimming XADD). Lifecycle
events (`del`/`expire`/`persist`/`expired`) come straight from the mutation
type; write event names (`set`/`lpush`/…) come from `event.command`, stamped
by the `CommandExecutor`, which hands each command a `ctx.db` view
(`RedisDatabase.withOrigin`) that tags every event it emits with that
command's name (#444) — a prototype-linked view rather than a mutable flag on
the database, so a parked command (`BLPOP`) can't leak its name onto another
command's writes when it resumes. A command whose event real Redis names after
the underlying operation rather than the command mutates through its own
`withOrigin` view at the call site: blocking / multi-key / move-style pops use
`lpop`/`rpop`/`zpopmin`/`zpopmax` (and `lpush`/`rpush`, `srem`/`sadd` on the
other key of a move), XGROUP subcommands `xgroup-<subcommand>`, the 8.x
hash-field commands `hdel`/`hexpire`/`hpersist`, and `SORT ... STORE`
`sortstore`. The executor tags only the selected database, so `MOVE` and
`COPY ... DB` tag the database they write into themselves. A command whose
events are not the default says so on its definition (`notifyEvent`,
`notifyDeleteEvent`, `notifyGeneric`), which the view stamps on its events too:
MOVE's delete and write become `move_from`/`move_to` of the generic class, and
COPY's write `copy_to` (#445). A write that sets a TTL (`SET ... EX`,
`SETEX`, `PSETEX`) passes `expireEvent` to `RedisDatabase.set`, which follows
the write with an `expire` mutation, as Redis notifies `set` then `expire`;
`GETEX` changes only the TTL, so it emits `expire` (or `del` for a time already
past) and no write (#380). On Valkey 8.0+ a `SET` with a deadline already past
writes nothing and deletes the key if it exists, and on Valkey 8.1+ every such
past-deadline deletion goes through `RedisDatabase.expireNow`, an `evict`
mutation published as `expired`, instead of `delete` (#527).
In-place collection updates run through a mutation tracker owned by
`RedisDatabase.update` and
typed helpers such as `TrackedHashData.setField()` and
`TrackedListData.trim()`. Dirty tracking is operation-based rather than a
before/after value diff: effective helper operations mark the key dirty as they
run, even if a later operation restores the same final value. Commands pass an
explicit `forceDirty` flag for Redis-compatible semantics where a successful
write dirties `WATCH` even when no helper operation changed the final value, such
as identical STORE rewrites or `LTRIM key 0 -1`. Conversely, stream
consumer-group, pending-entry, and last-id mutations (`XREADGROUP`, `XCLAIM`,
`XAUTOCLAIM`, `XGROUP SETID`, `XSETID`, `XACK`, `XGROUP
CREATE`/`DESTROY`/`CREATECONSUMER`/`DELCONSUMER`) deliberately leave a `WATCH` on
the stream key intact — matching real Redis, where only entry-set changes
(`XADD`/`XDEL`/…) touch it. All of those except `XACK`/`XREADGROUP`/`XCLAIM`/`XAUTOCLAIM`
commit through `markCommitted()`, which persists the value, dirties `WATCH`
only when the key is brand-new (coming into existence is itself a write), and
otherwise emits a `notify` so the change is still announced as a keyspace
notification — matching real Redis, which fires `notifyKeyspaceEvent` for
these without calling `signalModifiedKey` — followed by a `propagate` that
carries the new value to replicas. `XACK`/`XREADGROUP`/`XCLAIM`/`XAUTOCLAIM`
call `markPropagated()` instead when they change the PEL, the last-delivered
id or create a consumer: no notification, no `WATCH` dirtying, only the
`propagate` (real Redis propagates them as `XACK` and idempotent `XCLAIM` /
`XGROUP SETID` / `XGROUP CREATECONSUMER`). When `XREADGROUP`/`XCLAIM`/
`XAUTOCLAIM` name a consumer that does not exist yet, they create it the same
way, as its own `xgroup-createconsumer` notification: up front from Redis 7.2,
and on 6.2 / 7.0 only once there is something to deliver or claim, or on
any `XREADGROUP` history read (the `stream.consumer-active-time` gate).

[`src/state/rdb/`](../src/state/rdb/payload.ts) turns a `RedisDataValue` into
the RDB object DUMP returns and back (RESTORE, and MIGRATE after it): CRC-64,
LZF, listpack / ziplist / intset codecs and `createDumpPayload` /
`verifyDumpPayload` / `deserializeValue`, parameterized by an `RdbFormat`
derived from the profile's `rdb.version-*` gates. DUMP writes the
nodes a list records. Before 7.2 a list records none (every list is a quicklist
there), so DUMP derives them from its content and the CONFIG encoding limits.
RESTORE records the nodes of the payload.

[`src/state/rdb/file.ts`](../src/state/rdb/file.ts) saves and loads the whole
server that way for `SAVE`, `BGSAVE`, `DEBUG RELOAD` and, with `save` points,
`FLUSHALL`. The result is an object on `RedisServerState`
(`persistence.rdbFile`), never a file on disk.

A vector set (Redis 8.0's vectorset module) is a map of elements to normalized,
quantized vectors ([`src/state/vector-set.ts`](../src/state/vector-set.ts) has
the float32 math) with no HNSW graph, so
[`src/state/rdb/vector-set.ts`](../src/state/rdb/vector-set.ts) writes nodes
without links and drops those it reads. Its commands
([`src/commands/vectors.ts`](../src/commands/vectors.ts)) are module commands:
`COMMAND` spells them in upper case (`introspection.name`), their arity is
checked by the command itself, and their definitions are `unannounced`, so
their writes are signalled without a keyspace event. `VSIM ... FILTER` compiles
its expression in
[`src/commands/vector-filter.ts`](../src/commands/vector-filter.ts).

A stream value keeps the layout of its listpack nodes next to its entries
([`src/state/stream-nodes.ts`](../src/state/stream-nodes.ts)): `~` trimming
removes whole nodes only, and their bounds depend on past deletions and byte
sizes, not just on the entries left. DUMP still packs nodes from the live
entries.

## Concurrency model

Each `RedisServerState` owns one [`SerialTurnQueue`](../src/core/turn-queue.ts)
shared by all of its databases. Every `session.execute()` call waits for a turn
before reaching the executor and releases it in a `finally` block — so commands
run to completion one at a time across every database, mirroring
single-threaded Redis. A queued `SELECT` inside `MULTI`/`EXEC` therefore needs
no turn handoff: the EXEC already holds the only turn. Each cluster node has its
own `RedisServerState`, so nodes still run independently of one another.

The turn handle also exposes `suspend(waitFor)`, and `RedisExecutionContext`
carries a `park` handler
([`createDefaultParkHandler`](../src/core/redis-context.ts)): a command can
release its turn while waiting on something, then re-acquire one with priority
once it resolves — without deadlocking the queue. This is the plumbing the
[refactor](../src/core/redis-context.ts) was designed around for blocking
commands. `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`/`BZPOPMAX`, `BZMPOP`,
`XREAD BLOCK` and `XREADGROUP BLOCK` all park through one helper,
[`blockOnKeys`](../src/commands/blocking.ts), without special session or queue
code.

Resumed turns run before **all** queued commands, and FIFO among themselves.
`blockOnKeys` subscribes to its keys once for the whole command, so a waiter
woken to find nothing ready re-parks at its original place. Woken waiters are
served as in real Redis' `handleClientsBlockedOnKeys`: the first one to resume
walks the server's ready keys in the order they became ready, and each key's
waiters in the order they blocked; the others find their reply when their turn
comes. Only a write or a `SWAPDB` (`RedisDatabase.subscribeKeySwap`) that leaves
a key holding the waiter's type wakes it, and the key must still hold that type
when the waiter is served. `XREADGROUP` is the
exception: it wakes on every change to its keys, so a stream overwritten with
another type unblocks it with WRONGTYPE, and one deleted unblocks it with
NOGROUP, as in real Redis. `XGROUP DESTROY` wakes it and `XREAD` too, through
`RedisDatabase.signalKeyReady` (real Redis' `signalKeyAsReady`): a wake that is
not a mutation, so no WATCH is dirtied. That is 7.2+, where a woken command is
re-executed over all its keys. Before it (no `blocking.reexecute-on-wake`),
every waiter is served from the ready key alone; `XREAD` and `XREADGROUP` go
through [`blockOnReadyStreams`](../src/commands/streams/ready-streams.ts), with
6.2's and 7.0's own replies for a lost key or group. The wake is reported
synchronously (`ParkRequest.onWake`), so the resume takes its place in line
while the writer still holds the turn. Together, several clients blocked on
one key are served in the order they blocked, as in real Redis.

## Protocol & transports (RESP2 / RESP3)

[`ConnectionTransport`](../src/core/transports/connection-transport.ts) is a
minimal duplex-byte-stream interface (`read`/`write`/`close`/`signal`) with a
single implementation: [`SocketConnectionTransport`](../src/core/transports/socket-connection-transport.ts),
which wraps any `Duplex`. That is a real `net.Socket` for TCP connections, and
one end of a [`stream.duplexPair()`](https://nodejs.org/api/stream.html#streamduplexpairoptions)
for the socketless path ([`createVirtualConnection`](../src/core/transports/virtual-connection.ts)) —
so tests and programmatic embedding exercise the same framing and teardown code
as the wire. [`Resp2Server`](../src/core/transports/resp2/server.ts)
wires a transport to a fresh `ClientSession` per connection through a
[`Resp2SessionAdapter`](../src/core/transports/resp2/session-adapter.ts), which
owns a [`Resp2CommandDecoder`](../src/core/transports/resp2/decoder.ts)
(handles both RESP multibulk arrays and inline commands, including quoted/escaped
inline arguments) for the request side. The adapter pulls one frame at a time
(`push(chunk)` then `next()`) so each command has run before the next is
parsed — which is what lets the decoder enforce the *live*
`proto-max-bulk-len` on every bulk header, refusing an oversized argument with
`Protocol error: invalid bulk length` and closing the connection before any
command handler sees it, exactly as Redis does. While a command is parked
(`BLPOP`, `XREAD BLOCK`, ...) the adapter keeps reading the socket and
buffers what arrives without parsing it, as Redis keeps reading a blocked
client, so a client that hangs up while blocked is seen at once:
`ClientSession.endInput()` aborts the park and the session closes. After a
`QUIT` or a protocol error whose reply `CLIENT REPLY` dropped
(`ClientSession.closePending`) it reads on in the same way, only to see the
hang-up, and drops the input. A `CLIENT KILL` by another client goes through `ClientSession.kill()`, which ends
the session at once and drops the output not written yet. The adapter also hands the
decoder the server's compatibility profile, which picks the multibulk
element-count bound (`1024*1024` on 6.2, `INT_MAX` on 7.0+) and the few other
framing rules that differ by version. Like Redis, the decoder refuses a request
once more than 64KB is buffered without the line it is waiting for: the
newline of an inline request, or the CR of a `*<count>` or `$<length>` header.
It splits inline arguments byte for byte as `sdssplitargs` does. It parses
incrementally, keeping its place in a partly received multibulk (the element
count left and the current bulk length, as Redis keeps on the client), so a
large request split across many reads costs linear time. Its memory follows
Redis' query buffer: a bulk of 32KB or more gets a buffer of exactly its size
and becomes the argument without a copy, a buffer left holding only a small
unread tail is compacted, and no more than 32KB is kept once everything is
parsed. With `requirepass`, the adapter also tells the decoder, per header,
whether the connection still has to authenticate; until it has, a multibulk
count above 10 or a bulk length above 16384 is a protocol error, as in Redis.

The adapter buffers the replies to the commands of one read, and the pushes
made meanwhile, and hands them to the transport in one write once every
complete frame is answered, as Redis fills a client's output buffer and writes
it before it sleeps. It writes earlier in two cases: at 64KB (Redis'
`NET_MAX_WRITES_PER_EVENT`), and when the batch does not finish within the
current turn of the event loop, so a command that blocks never holds back the
replies before it. A close, whoever asks for it, goes through the adapter and
sends what is buffered first. The one exception is a result with `dropOutput`
(`RedisResult.dropConnection()`), Redis' cross-protocol guard: a client that
sends `POST` or `Host:` as a command is dropped with nothing sent, as
`freeClientAsync` does. The executor returns it when lookup fails (7.0+); 6.2
registers the two names as commands.

`Resp2Server` binds `127.0.0.1` unless given a `host`, and sets `TCP_NODELAY`
on accepted sockets. It tracks them, so `close()` destroys every connection and
settles without waiting for clients to leave. `listen()` after `close()` starts
the server again on the same state (`RedisServerState.reopen()`); a
`RedisCluster` resyncs its replicas and follows the masters again. The mock's
`restart()` does both on the startup ports, and in between
`Backend.forgetProcessState()` drops what a real server loses with its process.
`CONFIG SET port` moves the listener through `RedisServerState.listener`: a new
`net.Server` replaces the old one, whose connections stay open; a cluster node
announces the new port, and `reset()` moves it back.

A command that throws anything but a `RedisCommandError` has hit a bug in this
server. [`handleInternalError`](../src/core/internal-error.ts) logs it (the
session's `logger`, else `console.error`) and answers
`-ERR internal server error: <message>`, the same standalone, in its EXEC slot
and through `redis.call`; the connection stays open.

On the reply side, [`encodeRedisValue`](../src/core/resp-encoder.ts)
serializes the protocol-agnostic [`RedisValue`](../src/core/redis-value.ts)
union (`simple-string`, `bulk-string`, `integer`, `double`, `boolean`,
`big-number`, `verbatim`, `array`, `set`, `map`, `map-pairs`, `push`, `null`, `error`, ...)
to either RESP2 or RESP3 wire bytes. [`encodeRedisResult`](../src/core/resp-encoder.ts)
writes a `RedisResult`'s pre-encoded buffer verbatim when one is present. Each
connection starts on RESP2; sending `HELLO 3` switches that single session to
RESP3 — `RedisValue.map`/`mapPairs`/`set`/`double`/`boolean`/`bigNumber`/`push`
then encode as their native RESP3 types (`%`, `%`, `~`, `,`, `#`, `(`, `>`)
instead of being downgraded to arrays/bulk-strings. `map` downgrades to a flat
RESP2 key/value array, while `mapPairs` downgrades to a RESP2 array of
`[key, value]` pairs for commands like `XREAD`. A `double`'s text depends on
the server's compatibility profile — `%.17g` on Redis 6.2 / 7.0, `d2string()`
(exact integers, else a port of Redis's Grisu2 `fpconv_dtoa`) on 7.2+ and
Valkey — so the encoder takes the profile alongside the RESP version, and the
socketless decoders and the Lua bridge share the same
[`formatRedisDouble`](../src/core/double-format.ts). See the
[testing guide's "Connecting your client" section](TESTING.md#connecting-your-client)
for the client-facing view of this negotiation.

A negative `SRANDMEMBER` / `HRANDFIELD` / `ZRANDMEMBER` count asks for any number
of picks, so `RedisValue.randomPicks` / `randomPairs` hold only the choices and
the count. `encodeRedisResultChunks` draws and encodes the picks in 64 KB chunks,
and `Resp2SessionAdapter` waits for each write before it takes the next one, so a
reply of any size needs little memory. `items` / `entries` of such a value build
the whole array when first read, for the readers that are not the wire (the Lua
bridge, the in-memory client).

### Known limits of the in-process transport

[`SocketConnectionTransport`](../src/core/transports/socket-connection-transport.ts)
(used for TCP sockets and for the `stream.duplexPair()` wire of
[`createVirtualConnection`](../src/core/transports/virtual-connection.ts)) has
three known differences from a real TCP connection, documented as limits
rather than fixed:

1. **Event order when the client ends first.** With a pipelined reply, the
   in-process wire emits `data, finish, end, close` on the client end; real TCP
   emits `finish, data, end, close`.
2. **A bounded `Duplex` can stay parked.** The client's EOF is only seen while
   the read loop is reading. A size-limited stream that is blocked writing an
   ordinary reply to a client that stopped reading stays parked until the
   stream closes. The same holds over TCP for a client that half-closes without
   reading. The virtual wire itself cannot back up, so this needs a bounded
   stream supplied by the consumer.
3. **`readable.iterator({ destroyOnReturn })` is experimental in Node.** The
   TCP and virtual read paths depend on it, so a Node release that changes or
   removes it needs a change in `SocketConnectionTransport`.

None of this affects ioredis or node-redis, which always read; it matters only
to direct `js-redis-server/core` consumers.

## Cluster mode

[`buildClusterNodes`](../src/cluster.ts), which `createBackend` (see
[Backend](#backend)) calls for a cluster, computes a slot-range topology
([`RedisClusterTopology`](../src/state/cluster-topology.ts), 16384 slots
split across masters as `redis-cli --cluster create` does, with optional
replicas), then builds the nodes — each with its **own** `RedisServerState` (so
data is genuinely partitioned) but **sharing** the topology object and **one**
`CommandExecutor`. [`createRedisCluster`](../src/cluster-server.ts) puts one
`Resp2Server` on each.

A node's identity is on its [`RedisServerState`](../src/state/server-state.ts): the
`clusterNodeId` it is built with names its entry in the topology (`clusterNode`),
and `nodeRole` is that entry's role (`master` on a standalone server). It is read
live, as `CLUSTER REPLICATE NO ONE` changes it. What acts on it takes it from
`ctx.server`:

- the cluster commands ([`clusterCommands`](../src/commands/cluster.ts)): `CLUSTER`
  (`CLUSTER INFO`/`MYID`/`MYSHARDID`/`NODES`/`SHARDS`/`SLOTS`), `READONLY`,
  `READWRITE` and `ASKING`. On a standalone server they answer
  `This instance has cluster support disabled` where a real
  `cluster-enabled no` server does, and
- the [`createClusterPolicy`](../src/core/execution-policies/cluster-policy.ts) policy,
  so each node independently validates ownership and redirects
  with `MOVED`/`CROSSSLOT`/`CLUSTERDOWN` (see [Cluster routing](#cluster-routing)).

There is no separate "cluster commander" type — cluster mode is the same
`Resp2Server` + `CommandExecutor` core on a state with a cluster topology.
`SELECT 0` is accepted as a no-op in cluster mode (Redis Cluster only exposes
database 0); any non-zero index is rejected. Multi-database commands such as
`MOVE` are rejected in cluster mode.

## Backend

[`createBackend`](../src/backend.ts) (internal) builds a server without a
transport: the nodes of a cluster, or a standalone server as the one node of a
`Backend` whose topology is empty. It is the one place that turns factory
options into states, an executor, a topology and replication links, and it
resolves the compatibility profile once for all of them. The `Backend` seeds,
flushes, resets and moves the clock of its nodes, and its `close()` ends the
replication and releases every state (`reopen()` undoes it).

Every factory is a front end on one:

- `createRedisServer`, `createRedisMock` and `createRedisCluster` put a
  `Resp2Server` on each node; the CLI goes through `createRedisServer`. A
  `RedisCluster` closes and reopens its backend along with its listeners.
- `createIoredisMock` gives ioredis a connector that opens a virtual connection
  to `backend.resolve(host, port)`.
- `createNodeRedisMock` runs sessions on the nodes, routed by
  `backend.topology`.
- `createInMemoryRedis` runs sessions on the one node.

`backend.ts` imports neither `Resp2Server` nor a client library, so the
socketless factories load no TCP listener (the browser demo runs on them).

## Test-mock facade

[`createRedisMock`](../src/mock.ts) is the public entry point for using the
server as a test mock. The returned `RedisMock` exposes connection helpers
(`addresses()`, `url`), `flush()` (→ `state.flushAllDatabases()` on every node),
`reset()` (the same, plus the script cache, `resetConfig`, `CLIENT PAUSE` and
the clock), `advanceTime()` / `setTime()` (move the shared `ServerClock`, then
sweep every node), and `state`/`nodes` escape hatches. The `Backend` does the
work, under each server's turn (`state.runInTurn`).

`failNext()` and `delay()` are [`MockFaults`](../src/mock-faults.ts). It adds a
policy to the shared executor (`insertPolicy`, ahead of `client-pause`) while a
failure is pending, and sets the executor's `holdReply` while a delay is: the
session awaits it after the command has run and released its turn. Unused, the
policy chain is as it was.

`commands()`, `on('command')` and `waitForBlocked()` are
[`MockInspector`](../src/mock-inspector.ts), which sets two more hooks of the
shared executor while they are needed: the session calls `onCommand` before it
runs a client's command and `onBlock` when one parks. `blockedClients()` and
`watchedKeys()` read the connected sessions when they are called.

[`createInMemoryClient`](../src/in-memory-client.ts) returns an
`InMemoryRedisClient` — a socketless client (the bespoke-client sibling of
`createIoredisMock` / `createNodeRedisMock`) that drives the **same** pipeline by
holding a [`ClientSession`](../src/core/client-session.ts) and calling
`session.execute` directly, bypassing both the TCP loopback and RESP
encode/decode. Replies are decoded from `RedisValue` into native JS (integers
narrowed to `number` when safe; `-ERR` surfaced as `RedisCommandError` or the
subclass for that reply, in place when nested in an array). It honours the
reply options a transport does: `close` / `disconnect` close the client,
`omitReply` resolves to `undefined`.
Push-mode commands (`SUBSCRIBE`, `MONITOR`) return their immediate reply;
later frames come from `client.pushes()`. It owns its own `RedisServerState` + executor
(built internally from `databaseCount`/`seed`), so `client.close()` tears them
down. To drive an existing mock's keyspace instead, construct
`InMemoryRedisClient` directly with that mock's `state` and a
`createRedisCommandExecutor()` from `js-redis-server/core`.

[`seed`](../src/seed.ts) converts a public `SeedEntry[]` into keyspace writes:
the whole batch is checked and converted first, then written, so an invalid entry
leaves the keyspace untouched. Each value is built in a scratch `RedisDatabase`
with the tracked `updateHash`/`updateList`/… helpers (so the conversion stays in
one place), then stored whole with `set`, which replaces the key; `ttlMs` becomes
its expiration and `db` selects the logical database. In cluster mode each key's
slot owner is resolved via the topology and written to as a master, letting the
normal replication links propagate to replicas. A server's writes share one
`SerialTurnQueue` turn, so seeding never interleaves with an in-flight command.

## Lua scripting

Each [`RedisServerState`](../src/state/server-state.ts) owns its own
[`RedisLuaRuntime`](../src/core/lua-runtime.ts), created lazily and
memoized via [`getLuaRuntime()`](../src/state/server-state.ts) on first
`EVAL`/`EVALSHA`. The runtime is **not** a process-wide singleton — scoping it
per server state keeps each logical node's `LuaEngine` and script
re-entrancy guard isolated, so concurrent `EVAL`s on independent
server/cluster nodes never share Lua state.

A run is ended with an error once it has used up its instruction budget, the
`luaInstructionLimit` option (50,000,000 by default). Nothing else could end
an endless loop: a script holds the thread. It is not `lua-time-limit`, a time
after which real servers answer other clients `BUSY` and which ends no script.

Since lua-redis-wasm 2.0 an exception that escapes the WASM module (a
`WasmFault`, an Emscripten abort, a trap) leaves the engine unusable. The
runtime notices (`RedisLuaRuntime.usable`), the command that hit the fault
gets an `ERR` reply, and the next `getLuaRuntime()` replaces the runtime with
a fresh one. The script cache and the function libraries live on the server
state, so they survive the swap (#539).

`RedisLuaRuntime` wraps `lua-redis-wasm` and exposes `redis.call`/`redis.pcall`
to scripts via a host callback
([`runRedisCommand`](../src/core/lua-runtime.ts)) that:

1. builds a `CommandPlan` with `ctx.executor.plan(name, args)` — the _exact_
   same lookup/parse/key-extraction the normal path uses,
2. rejects commands flagged `noscript` with the standard Redis script error.
   The flag is read from the real command table of the profile's version
   (the definition's own `flags` only for a name that table lacks), so it
   follows each version: on 7.0+ profiles a container's subcommand is looked
   up first, mirroring Redis's per-subcommand flags (`HELP` is exempt and an
   unknown subcommand gets the unknown-command error), and from 7.2 the
   blocking pops are allowed. A blocking command called from a script never
   parks: like Redis's `CLIENT_DENY_BLOCKING`, it answers its timeout reply
   at once (`blockOrTimeOut` in `src/commands/blocking.ts`), and
3. runs the plan through [`executePlanSync`](../src/core/command-executor.ts)
   — the same registry and policies as a client-issued command, so cluster
   slot validation and transaction-flag rules apply _inside_ scripts too
   (a script that must keep to one slot carries a `scriptSlot` pin on its
   context, which `ClusterPolicy` checks once the keys are known local), and
   any command/policy that tries to go async or stream is rejected outright
   (Lua cannot await).

The engine is created with the Lua profile closest to the server's
compatibility profile (`toLuaCompat`), which picks the sandbox (`print`, `os`,
the `server` alias), the error model and the version-specific wording, and
with the `redis.*` members the engine leaves to the host (`luaRedisProps`:
`REPL_*`, `REDIS_VERSION`, Valkey's `VALKEY_VERSION`, ...; `set_repl`,
`replicate_commands` and `acl_check_cmd` call back into the runtime). The
engine hands every script-aborting error back with metadata (`line`, `sha`, a
`kind` for its own errors, `compile` for a script that is not valid Lua, and a
`source` when 6.2's error handler itself failed); [`renderScriptError`](../src/core/lua-runtime.ts)
turns it into the profile's wire form. The host callback also receives the
calling Lua frame, which Redis 6.2's script-level rejections name
(`@user_script: <line>: `). What a 6.2 script `print`s goes to stderr
(`withPrintOnStderr`), not to the stdout of the process that runs the tests.

`EVAL`/`EVALSHA`/`SCRIPT LOAD`/`SCRIPT EXISTS`/`SCRIPT FLUSH` are implemented in
[`src/commands/scripts.ts`](../src/commands/scripts.ts); compiled scripts live
in the server-wide [`RedisScriptCache`](../src/state/script-cache.ts). A script
is cached only once it compiles: `EVAL` caches it after the run unless it was
a compile error, and `SCRIPT LOAD` compiles it first (`RedisLuaRuntime.compile`)
and refuses invalid Lua, as Redis does.

From 7.0 a script may open with a `#!lua [flags=...]` shebang
([`parseScriptShebang`](../src/core/script-shebang.ts)). The engine accepts
one itself since lua-redis-wasm 2.2, but the host still does the work (#894):
it checks the shebang with Redis's wording, hands the engine the body with
that line blanked (its line feed kept, so line numbers count it) and renders
errors with the SHA of the script the client sent. The declared flags are checked like Redis's
`scriptPrepareForRun`: `no-writes` runs the script read-only (refusing
writes and Redis's `may-replicate` commands), `EVAL_RO` refuses a script
without it, `no-cluster` refuses to run on a cluster node, and a shebang
script or function keeps to one slot on a cluster node unless it declares
`allow-cross-slot-keys`. `FUNCTION LOAD` reads the library's metadata line
as Redis's `functionExtractLibMetaData` does and compiles the library the
same way before running it, naming the chunk `user_function` as Redis does.

[`src/core/lua-library.ts`](../src/core/lua-library.ts) runs a library: a Lua
runner builds the library API (`redis.register_function`, `redis.log`, the
version constants), loads the code with it in place of the global `redis`, and
returns what was registered (`FUNCTION LOAD`, `FUNCTION RESTORE`) or calls one
callback (`FCALL`). The engine has no way to take globals away from a script, so
the globals Redis hides from a library (all of them while it loads, `KEYS` and
`ARGV` in a call) are renamed in its source, token by token, and named back in
the error. The engine also cannot keep a Lua function between two evaluations,
so each `FCALL` runs the library again and its state is lost (#694).

## Adding a command

1. Implement [`CommandDefinition`](../src/core/command-definition.ts) —
   `name`, `schema` (via [`t`](../src/core/command-schema.ts)), `flags`,
   `keys(args)`, and `execute(args, ctx)` — in the matching
   [`src/commands/<type>.ts`](../src/commands/) file, using
   [`defineCommand`](../src/core/command-definition.ts).
   `COMMAND INFO`'s arity and legacy first/last/step key range are derived
   from `schema` rather than hand-written, so `t.key()` must mark only actual
   key arguments (use `t.bulk()` for members/fields/values), and a
   hand-written `t.custom()` parser needs a `layout` (or `t.withLayout()`) to
   report correctly. Its flags, ACL categories, tips and key specs come from
   the real command table (`commandTableEntry` in
   [`src/core/compatibility/command-table.ts`](../src/core/compatibility/command-table.ts)):
   regenerate it with `scripts/capture-command-table.ts` against one real
   server per preset profile, or `tests/core/command-table.test.ts` fails.
   `COMMAND DOCS` needs nothing: the documentation of every real command is
   already in
   [`src/core/compatibility/command-docs.ts`](../src/core/compatibility/command-docs.ts)
   (`commandDocsEntry`), generated from the servers' `src/commands/*.json` by
   `scripts/generate-command-docs.ts` (the few of versions without a preset are
   in `command-docs-uncaptured.ts`).
   Those key specs drive `COMMAND GETKEYS` and the legacy key range, so a
   spec the command cannot answer from (`variable_flags`, `unknown`) needs a
   getkeys procedure (`rawKeys`), as in Redis.
2. Register it in [`src/commands/index.ts`](../src/commands/index.ts) (and
   re-export it if other modules need direct access).
3. Add unit tests under [`tests/`](../tests/) using the project's
   [Node test-runner conventions](../CONTRIBUTING.md), and integration coverage
   under [`tests-integration/`](../tests-integration/) if the command has
   client-visible wire behavior worth checking against a real client.

Because commands are pure `(args, ctx) → RedisResult` functions that never touch
the transport, a correctly-implemented command automatically works standalone,
in a cluster, inside `MULTI`/`EXEC`, and inside Lua — no special-casing needed.
