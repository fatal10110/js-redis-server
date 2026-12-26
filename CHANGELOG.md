# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The package publishes two entry points and they are treated differently here:

- **`js-redis-server`** — the curated consumer facade (`src/index.ts`). Changes
  here affect everyone.
- **`js-redis-server/core`** — the hand-wiring subpath (`src/internal.ts`):
  command definitions, schema parsing, execution policies, transports, state,
  Lua. It is smaller but still published API, so removals from it are marked
  **BREAKING (`/core`)** below and are not folded into "internal refactor".

The same content ships under the `js-valkey-server` name; the subpath is
`js-valkey-server/core`.

Entries are written in the release pull request, from the pull requests merged
since the last release. Numbers in brackets link to the issue or pull request
with the details.

## [Unreleased]

## [0.7.0] - 2026-12-26

**In short:** cluster tests can now change the cluster itself, with
`CLUSTER FAILOVER`, `REPLICATE`, `ADDSLOTS` and `DELSLOTS`; writes can be refused
with `min-replicas-to-write`; Valkey's import mode works; and more replies match
the real servers.

### Before you upgrade

No export was removed or renamed. These changes can still affect code that worked
with 0.6.0.

- **A client that has not authenticated can be disconnected** ([#574]). On a
  server with a password, a long pipeline sent before `AUTH` (31 commands or more
  that answer `NOAUTH`) now closes the connection, as on real servers. This
  applies to `redis-8.0`, which is the default, `redis-7.4` and `valkey-9.0`.
- **`CONFIG GET databases` on a cluster node answers `1`** instead of `16` on
  `redis-7.2`, `redis-7.4`, `redis-8.0` and `valkey-8.0` ([#952]).
- **`redis.replicate_commands`, `redis.breakpoint` and `redis.debug` are `nil`
  inside functions** called with `FCALL`, as on real servers ([#943]). Scripts run
  with `EVAL` keep them.

For code that uses `js-redis-server/core`:

- **BREAKING (`/core`)** A custom `RedisClientSession` needs `hasQueuedWrite`
  ([#978]), and its `attributes` need `importSource` ([#961]).
- **BREAKING (`/core`, types only)** The client that `RedisDatabase.withOrigin()`
  takes, and `originClient`, are typed `OriginClient` instead of `object`
  ([#961]).
- **BREAKING (`/core`)** `RedisServerState.following` is now `replicationLink`
  ([#960]).

### Added

#### Cluster

- **Failover**: `CLUSTER FAILOVER`, with `FORCE` and `TAKEOVER`, makes a replica
  the master of its slots. The old master answers `MOVED`, the data stays, and
  ioredis and node-redis cluster clients go on writing ([#960]).
- `CLUSTER REPLICATE <node-id>` gives a replica, or an empty master without slots,
  another master ([#960]).
- With `useReplicas`, the `masters`, `replicas` and `nodeClient()` of a node-redis
  mock cluster follow the roles after a failover ([#960]).
- **Slots without an owner**: `CLUSTER ADDSLOTS`, `DELSLOTS`, `FLUSHSLOTS`, and
  `ADDSLOTSRANGE` and `DELSLOTSRANGE` from Redis 7.0 and on Valkey. While a slot
  has no owner, the cluster answers `CLUSTERDOWN`, on the node-redis mock too
  ([#960]).
- `CLUSTER BUMPEPOCH`, `SET-CONFIG-EPOCH` and `SAVECONFIG` ([#960]).
  `CLUSTER FORGET`, `MEET` and `RESET` are still missing.
- The `cluster-require-full-coverage` parameter: with `no`, a node goes on serving
  the slots that have an owner ([#960]).

#### Configuration

- `min-replicas-to-write` and `min-replicas-max-lag`, also under their `min-slaves`
  names. Writes answer `NOREPLICAS` while a master has fewer replicas than the
  setting. A standalone server has none, so there `CONFIG SET
  min-replicas-to-write 1` is a simple way to test refused writes ([#978]).
- `import-mode`, on `valkey-9.0`. While it is on, no key expires by itself, and a
  client that sent `CLIENT IMPORT-SOURCE ON` sees and changes expired keys
  ([#961]).
- `cluster-databases`, on `valkey-9.0` ([#952]).

### Fixed

#### Cluster

- On the Valkey profiles, `CLUSTER NODES` on a replica lists the open slots of its
  master, and the old owner of a moved slot no longer shows it as migrating
  ([#957], [#948]).
- On `redis-6.2`, `CLUSTER SHARDS` is unknown, and an extra argument to
  `CLUSTER SLOTS`, `NODES`, `INFO` or `MYID` gets the error of that version
  ([#962]).
- On `valkey-9.0`, `CLUSTER FLUSHSLOT` publishes `del` for a key that has expired
  but is still stored ([#966]), and `CLUSTER REPLICATE NO ONE` saves the emptied
  dataset when save points are set ([#954]).
- A replica's `INFO replication` reports the `master_replid` of its master, and on
  `redis-7.0` `CLUSTER SHARDS` lists the master of a shard first ([#960]).

#### Transactions and blocking commands

- From Redis 7.0 and on Valkey, deleting a key that had already expired when it was
  watched no longer aborts `EXEC` ([#966]).
- A blocking command whose timeout is over before it starts to wait counts as
  blocked in `CLUSTER SLOT-STATS` and in the latency statistics ([#946]).
- On `redis-7.0`, a blocking command that finds nothing inside `MULTI` appears in
  `LATENCY HISTOGRAM` and `INFO latencystats` ([#965]).
- Clients blocked through the package root and through `/core` on one shared state
  are served in the order in which they blocked ([#969]).

#### Notifications

- A client that writes a key it tracks gets the invalidation before the clients
  blocked on that key are served. On Redis 7.2+ and Valkey, the keyspace events of
  an `EXEC` also come before those of the clients it unblocked ([#973]).

#### Scripts

- On `redis-6.2`, `redis.replicate_commands()` gives `math.random` a new seed, so
  the numbers after it differ on each run. With `randomSeed` they stay repeatable
  ([#945]).

#### node-redis mock

- With `useReplicas`, a write that a cluster client sends as read-only reaches the
  master instead of failing with `MaxCommandRedirectionsError` ([#975]).

## [0.6.0] - 2026-12-24

**In short:** new tools for testing failures, timeouts and reconnects; vector
sets, ACL users and most of the administration commands that were missing; and
many replies corrected to match the real servers.

### Before you upgrade

These changes can break code that worked with 0.5.0.

- **Servers listen on `127.0.0.1` only** ([#689]). They used to accept
  connections on every network interface. If clients connect from another machine
  or container, pass `host: '0.0.0.0'` (CLI: `--host 0.0.0.0`). The `host` of
  `createRedisCluster` is now the address the nodes bind too, so it must be local
  to the machine.
- **BREAKING: cluster nodes have real node ids** ([#858]). They are 40 random hex
  characters instead of `master-0` or `replica-0-master-0`. Read `nodes[i].id`
  where you used such a name. The order of `nodes` is unchanged: masters first,
  then the replicas of each master in turn.
- **BREAKING: `multi().addCommand(args)` on a `createNodeRedisMock()` cluster
  throws a `TypeError`** ([#896]). Use node-redis' own form,
  `addCommand(firstKey, isReadonly, args)`. `cluster.multi()` now has the type
  `NodeRedisMockClusterMulti`.
- **`seed()` replaces a key that already exists** ([#716]). It used to append to a
  list and to merge a hash, set or sorted set. It also checks the whole batch
  before it writes anything, and refuses invalid entries it used to skip.
- **Errors inside a reply are returned, not thrown,** by
  `createInMemoryClient()` and `createInMemoryRedis()` ([#710]). `EXEC` with a
  failing command resolves to `['OK', WrongTypeRedisError, 2]`.
- **`SCAN` no longer returns elements in insertion order** when it pages
  ([#685]). See "Scanning" below.
- **Ports must be integers** ([#718]). `port: '7777'` is refused: convert it with
  `Number()`. The CLI takes plain decimal numbers only.
- **Lua `print` writes to stderr** instead of stdout, on `redis-6.2` ([#784]).

For code that uses `js-redis-server/core`:

- **BREAKING (`/core`)** Expiry times and stream delivery counters are typed
  `number | bigint`; a `bigint` appears only past the safe integer range
  ([#704], [#665]). `t.bigInteger()` without bounds refuses values outside int64.
- **BREAKING (`/core`)** A custom `RedisClientSession` needs
  `logInternalError(err)` ([#717]), `clientId` and `attributes` ([#767]).
- **BREAKING (`/core`)** `defineCommand` takes only an object literal ([#390]).
  Use `defineCommand({ ...definition })` for a definition held in a variable, and
  `CommandRegistry.register(instance)` for a class instance.
- **BREAKING (`/core`)** `CommandRegistry.register` refuses a name that is not
  lowercase, and its `override` option is gone ([#365]).
- **BREAKING (`/core`)** `RedisFunctionRegistry` changed ([#694]): `restore()`
  takes the libraries to restore instead of a payload, `findFunction()` returns
  `{ fn, source }`, and `source` replaces the functions' `script`.
- **BREAKING (`/core`)** `RedisServerStateOptions` no longer has `monitorFeed`,
  `pubsubBroker`, `scriptCache` and `functionRegistry` ([#372]). The state always
  creates them; its properties of those names stay.
- **BREAKING (`/core`)** Wiring a cluster by hand is simpler ([#367]):

  | In 0.5.0                                             | Now                                                       |
  | ---------------------------------------------------- | --------------------------------------------------------- |
  | `new RedisServerState({ clusterTopology })`          | Also needs `clusterNodeId`                                |
  | `createClusterCommands(id)`                          | Removed: every executor has the cluster commands          |
  | `createClusterPolicy({ localNodeId, topology })`     | `createClusterPolicy()`, already part of every executor   |
  | `nodeRole` option of servers, sessions, connections  | Removed: read from the server state                       |
  | `ctx.nodeRole` in a custom command                   | `ctx.server.nodeRole`                                     |
  | `extraCommands` that replace `cluster` or `readonly` | Refused, as for any other built-in name                   |

- **BREAKING (`/core`, types only)** `FeatureId` has `docs.argument-display-text`
  in place of `docs.summary-7.2-wording` ([#520]).

### Added

#### Testing tools

- **Move time instead of sleeping**: `mock.advanceTime(ms)` and
  `mock.setTime(time)` drive expiry, blocking timeouts, `CLIENT PAUSE` and idle
  times ([#722]). The socketless mocks take a `clock: new MockClock()` for the same
  purpose ([#877]).
- **Test failures**: `mock.failNext(command, error)` makes the next matching
  command fail, and `mock.delay(command, ms)` makes it answer late ([#723]).
- **Test reconnects**: `mock.disconnectClients()` drops every connection, and
  `mock.restart()` restarts the server on the same port with its data ([#723]).
- **See what your application sends**: `mock.commands()` with the
  `recordCommands` option, `mock.on('command', listener)`, `mock.blockedClients()`,
  `mock.watchedKeys()`, and `mock.waitForBlocked(key)` ([#723]).
- **Repeatable random answers**: the `randomSeed` option fixes the results of
  `SPOP`, `SRANDMEMBER`, `RANDOMKEY`, Lua's `math.random` and other random
  commands ([#724]).

#### Server and mock options

- `host`, and `--host` on the CLI ([#689]).
- `requirepass`, and `--requirepass` on the CLI ([#725]).
- `luaInstructionLimit`, and `--lua-instruction-limit` on the CLI: how long a
  script may run ([#719]).
- `enableDebugCommand`, and `--enable-debug-command` on the CLI ([#119]).
- `availabilityZone`, and `--availability-zone` on the CLI ([#653]).
- `compatibility` on `createIoredisMock()` and `createNodeRedisMock()` ([#712]).
- `replicas` on `createIoredisMock({ cluster })`, and `databasesPerNode` on
  `createRedisMock({ cluster })` ([#368]).

#### Commands

- **ACL users** ([#342], [#343], [#344]): `ACL SETUSER`, `GETUSER`, `LIST`, `USERS`,
  `DELUSER`, `CAT`, `LOG`, `GENPASS`, `SAVE` and `LOAD`. Rules are enforced for
  commands, keys and channels, in transactions and scripts too. Scripts have
  `redis.acl_check_cmd()` from Redis 7.0 ([#866]).
- **Vector sets**, on `redis-8.0` ([#346]): `VADD`, `VREM`, `VCARD`, `VDIM`,
  `VEMB`, `VGETATTR`, `VSETATTR`, `VISMEMBER`, `VRANDMEMBER`, `VINFO`, `VLINKS`, and
  `VSIM` with `FILTER`. `VLINKS` is an approximation.
- **Replication**: `WAIT`, `WAITAOF`, `ROLE`, `REPLICAOF`, `SLAVEOF` and `FAILOVER`.
  Cluster replicas report their real role ([#120], [#340], [#616]).
- **Inspection**: `OBJECT` ([#117]), `MEMORY` ([#336]), `LATENCY` ([#337]) and
  `LOLWUT` ([#338]).
- **Saving**: `SAVE`, `BGSAVE` and `BGREWRITEAOF` answer as real servers do;
  nothing is written to disk ([#216]).
- **Debugging**: `DEBUG SLEEP`, `RELOAD`, `OBJECT` and `HELP` ([#119], [#832]),
  `PFDEBUG` and `PFSELFTEST` ([#345]).
- `SWAPDB` ([#339]), `CLIENT UNBLOCK` ([#725]), and `HEXPIRETIME` / `HPEXPIRETIME`
  on Redis 7.4+ and Valkey 9.0 ([#651]).
- **Cluster**: `CLUSTER MYSHARDID` ([#864]), `REPLICAS`, `SLAVES`, `LINKS`,
  `COUNT-FAILURE-REPORTS` and `HELP` ([#923]).
- **On both Valkey profiles**: `SCRIPT SHOW` ([#644]), `CLIENT CAPA` ([#842]),
  `CLUSTER SLOT-STATS` and `CLUSTER SETSLOT ... TIMEOUT` ([#652]).
- **On `valkey-9.0`**: `SET ... IFEQ` ([#871]), `GEOSEARCH ... BYPOLYGON`
  ([#646]), more `CLIENT LIST` and `CLIENT KILL` filters ([#647]),
  `CLIENT IMPORT-SOURCE` ([#923]), `SHUTDOWN SAFE` and `FAILOVER` ([#655], [#829]),
  `CLUSTER FLUSHSLOT` and `REPLICATE NO ONE` ([#652]), and slot migration with
  `CLUSTER MIGRATESLOTS`, `GETSLOTMIGRATIONS` and `CANCELSLOTMIGRATIONS` ([#845]).

#### Server information

- `INFO` counts commands, errors, latencies, hits, misses and key sizes, and
  `CONFIG RESETSTAT` clears them ([#725]). `LATENCY HISTOGRAM` answers from the
  same data ([#916]).
- `COMMAND DOCS` answers the real documentation of each version, and
  `COMMAND INFO` knows every `CLUSTER` and `CLIENT` subcommand ([#520], [#864]).
- `CONFIG` knows more parameters: `requirepass`, `lua-time-limit`,
  `protected-mode`, `io-threads`, `acl-pubsub-default`, `latency-tracking`,
  `latency-monitor-threshold`, `hll-sparse-max-bytes`, `appendfsync`, `bind` and
  others. `CONFIG SET port` moves the listener, and `CONFIG SET maxclients` is
  enforced ([#725], [#728], [#648], [#653], [#866], [#861], [#916], [#664],
  [#714]).

#### node-redis mock

- `createNodeRedisMock()` gained node clients, `useReplicas`, sharded pub/sub, type
  mappings, `commandOptions` and scan iterators ([#490]).
- It follows node-redis 6.4: with node-redis 6.2 or later
  installed, a cluster splits `MGET`,
  `MSET`, `DEL` and similar commands by slot, and sends `DBSIZE`, `KEYS` or
  `FLUSHALL` to every master ([#885], [#889]).

#### Types and exports

- `createIoredisMock()` and `createNodeRedisMock()` return the exact client type
  their options ask for, so no cast is needed ([#712]).
- The root exports `FEATURE_GATES` and the types its functions use. `/core`
  exports every command definition by name ([#719]).

### Fixed

#### Servers and connections

- Pipelines, `MULTI` blocks and concurrent commands no longer wait about 40 ms
  each over TCP ([#686]).
- `close()` finishes while clients are still connected, can be called more than
  once, and the CLI exits on the first Ctrl+C ([#688]). `listen()` starts a closed
  server again ([#718]).
- An internal error of the mock no longer closes the connection. The client gets
  `ERR internal server error: ...`, and the error is always logged ([#717]).
- Each server counts its own client ids from 1 ([#767]).
- Killed, closing and muted clients (`CLIENT KILL`, `QUIT`, `CLIENT REPLY OFF`) get
  exactly what a real server still sends them ([#731], [#744], [#760], [#802],
  [#806]).
- `mock.reset()` also restores `CONFIG SET` values and clears cached scripts
  ([#716]).
- A server from the package root and one from `/core` can share a state: they
  recognise each other's errors and use one configuration ([#711], [#811], [#902]).

#### Speed

- Reads no longer copy or sort the whole value ([#690]). `HGET` and `ZSCORE` cost
  the same whatever the size of the key, `ZRANGE z 0 9` on 100,000 members takes
  about 0.1 ms instead of 22, and a full `SCAN` of 20,000 keys about 4 seconds
  instead of 40.
- Patterns with many `*` no longer block the server ([#692]), and a huge negative
  count of `SRANDMEMBER` no longer exhausts memory ([#706]).
- Clients blocked in `BLPOP` no longer slow down writes to their keys ([#691]),
  and closed connections that used `CLIENT TRACKING` are released ([#715]).

#### Scanning

- `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` return every element that stays for the
  whole scan. Deleting each batch while scanning used to skip about half of them
  ([#685]).
- Small collections come back whole with cursor `0`, as on a real server
  ([#657]). Cursors are read as each version reads them ([#869], [#883]).

#### Numbers and arguments

- Integer arguments take the whole 64-bit range, and expiry times and delivery
  counters stay exact ([#704]).
- When several arguments are wrong, the error is the one the real server picks
  ([#868], [#707], [#780]). Repeated options, such as `EX 10 EX 20`, are read as
  real servers read them ([#702]).
- `LSET`, `LREM`, `DECRBY`, `ZRANK ... WITHSCORE` and the commands that take a
  random count follow each version at the edges ([#704], [#870], [#872]).

#### Strings, bitmaps and HyperLogLogs

- `BITCOUNT`, `BITPOS`, `SETBIT` and `BITFIELD` were corrected for ranges, empty
  strings, saturation and writes that change nothing ([#658], [#703]).
- HyperLogLogs are stored in the real format, so `PFCOUNT` gives the real estimate
  and values can be exchanged with a real server ([#664]).

#### Hashes, sets and sorted sets

- `DUMP` writes the encoding a real server would hold, including hashes with field
  TTLs ([#732], [#734]).
- The hash field TTL commands follow Valkey 9.0's own rules, limits and wording on
  that profile ([#651], [#665], [#780], [#808]).
- Lexicographic ranges over members with different scores, and the order of tied
  elements in `GEOSEARCH ... COUNT` and `SORT ... LIMIT`, match real servers
  ([#790], [#745]).
- `HRANDFIELD` and `ZRANDMEMBER` keep the server's order when the count covers the
  whole collection ([#706]).

#### Geo

- Geo commands work on sorted sets with any score ([#687]), and searches near the
  antimeridian match real servers ([#707]). About 0.3% of `STOREDIST` scores still
  differ in the last digit ([#746]).

#### Streams

- `XADD` and `XTRIM` trim as real servers do, with `~`, `=` and `LIMIT`
  ([#700]).
- Stream ids, ranges, `XSETID` and `XPENDING` are checked as in each version
  ([#701], [#735], [#741], [#782]).
- Blocked `XREAD` and `XREADGROUP` clients get each version's answer when the
  stream or group disappears ([#701], [#737]).

#### Transactions and blocking commands

- `WATCH` follows key expiry as real servers do, and `FLUSHALL` aborts `EXEC`
  only when a watched key existed ([#699]).
- Clients blocked on several keys are served in the order the keys became ready
  ([#708]).
- A refused `DISCARD`, `WATCH`, `MULTI` or `RESET` aborts the transaction
  ([#938]), and `CLIENT PAUSE WRITE` holds back only the transactions a real
  server holds back ([#821], [#823]).

#### Scripts and functions

- `FUNCTION LOAD` runs the library, so local callbacks, computed names and the
  table form work ([#693]). Function errors, names and `FUNCTION LIST` match real
  servers ([#694]), and a library that never finishes loading times out ([#754]).
- Script replies keep the script's exact bytes ([#717]). Lua errors, number
  arguments, `redis.set_repl` and `redis.replicate_commands` match each version
  ([#838], [#894]).

#### Cluster

- `PUBLISH` reaches the subscribers of every node ([#695]).
- Replicas refuse every write and serve the reads and scripts real replicas serve
  ([#696]). They publish the right keyspace events ([#752]) and encode values by
  their own limits ([#930]). `XINFO GROUPS` on a replica reports what real Redis 7.0
  and 7.2 replicas do ([#814]).
- Moving a slot behaves as on a real cluster: subscribers and blocked clients are
  redirected, open slots answer `ASK` or `TRYAGAIN`, and the old owner deletes its
  keys ([#850], [#807], [#846], [#884], [#890], [#900]).
- Routing errors come in the real order inside `MULTI`, in subscribed mode and
  with `WATCH` ([#762], [#765], [#766]).

#### Authentication

- `NOAUTH`, `HELLO` and `AUTH` errors match each version, also inside `MULTI`
  ([#649], [#668], [#778]).
- `CLIENT SETINFO` and `CLIENT SETNAME` check their values as real servers do, and
  `RESET` keeps the library name ([#843], [#810], [#879]).

#### Monitoring and notifications

- `MONITOR` shows blocking commands when they block, hides `MIGRATE` credentials,
  and leaves out commands postponed by `CLIENT PAUSE` where the real version does
  ([#713], [#776]).
- Keyspace events have the real names and come in the real order, `keymiss`
  included ([#705], [#813], [#860]). `CLIENT TRACKING` invalidations come in the
  right place among them ([#927]).
- `DBSIZE` and `INFO` count expired keys that are still stored, as Redis does
  ([#887]).
- `CLIENT LIST` takes `TYPE` and `ID`, `INFO` has the sections of each version, and
  `COMMAND LIST FILTERBY` takes ACL categories and full patterns ([#714], [#749]).

#### Socketless client mocks

- Arguments and replies are copies, so reusing a `Buffer` no longer changes stored
  data ([#709]).
- Closing one ioredis mock client no longer closes its duplicates ([#712]), and
  keys expire again after it reconnects ([#936]). `subscribe` works on an ioredis
  cluster mock ([#697]), and ioredis 5.0 to 5.2.4 are supported ([#757]).
- The node-redis mock follows a connection the server closes, as the real client
  does ([#774]). `multi().execAsPipeline()`, `select()` errors and `Buffer`
  subscriptions work ([#640], [#712]), and RESP3 numbers have the real client's
  digits ([#636]).
- The errors of `createInMemoryClient()` are instances of the exported error
  classes ([#710]).

### Documentation

- Every page was reviewed and rewritten to be easier to read. The
  [socketless mocks](https://github.com/fatal10110/js-redis-server/blob/main/docs/SOCKETLESS-MOCKS.md)
  and the
  [differences between profiles](https://github.com/fatal10110/js-redis-server/blob/main/docs/PROFILE-DIFFERENCES.md)
  have pages of their own.

## [0.5.0] - 2026-11-01

**In short:** client-side caching (`CLIENT TRACKING`), `DUMP`, `RESTORE` and
`MIGRATE` with real payloads, slot migration in clusters, `LCS`, and node-redis'
own command methods on `createNodeRedisMock()`. The breaking changes are under
"Changed".

### Fixed

- `CLUSTER INFO` prints the line set of the profile's version ([#604]): no
  `total_cluster_links_buffer_limit_exceeded` line on redis 6.2, and valkey
  9.0's `cluster_nodes_pfail`, `cluster_nodes_fail`,
  `cluster_voting_nodes_pfail` and `cluster_voting_nodes_fail` after
  `cluster_slots_fail`. New `FeatureId` members
  `cluster.info-links-buffer-line` and `cluster.info-node-fail-counts`.
- A script command whose key's slot has no owner answers `Script attempted to
  access a slot not served` on redis 7.4+ and valkey 8.0+, and the "non local
  key" error on redis 7.0 / 7.2, instead of `CLUSTERDOWN Hash slot not
  served` ([#604]). On redis 6.2 that error, and the one for a key on another
  node, take 6.2's `@user_script: <line>: Lua script attempted to access a
  non local key in a cluster node` form with no error code. New `FeatureId`
  member `script.cluster-slot-not-served`.
- Cluster routing answers `CLUSTERDOWN Hash slot not served` when a command's
  first key is in an unserved slot, even if a later key is in another slot,
  as redis and valkey 8.x do; valkey 9.0 answers `CROSSSLOT` there ([#604]).
  `ZUNIONSTORE`, `ZINTERSTORE` and `ZDIFFSTORE` are routed by their source
  keys first and the destination last, as Redis lists them. New `FeatureId`
  member `cluster.crossslot-before-unserved`.
- LPOP, RPOP and SPOP now answer `value is out of range, must be positive`
  for any count that is not an integer, as every Redis and Valkey version
  does ([#610]); they used to answer `value is not an integer or out of
  range`. The count is read as a C `long`, so counts up to
  9223372036854775807 are accepted. ZPOPMIN and ZPOPMAX follow the profile:
  from Redis 7.0 (and on every Valkey) a bad or negative count answers the
  positive wording, while on Redis 6.2 a non-integer answers the integer
  error and a count of 0 or less answers an empty array before the key's
  type is checked. The new `zset.pop-count-positive` feature gate records
  the change.
- Sorted sets track whether a real server would hold them as a listpack or a
  skiplist ([#512]), and the replies that depend on it match. `ZSCAN` on a
  skiplist spells every score `%.17Lg` on every version (`0.1` is
  `0.10000000000000001`, `-0` stays `-0`) and on a listpack walks the set in
  (score, member) order, as Redis does, instead of insertion order. A set
  becomes a skiplist past `zset-max-listpack-entries` or with a member longer
  than `zset-max-listpack-value`, and stays one when it shrinks, so a `-0`
  added to a shrunk skiplist is kept from 7.0 as well. `SORT` and `SORT_RO`
  convert a zset to a skiplist in place, as Redis does. From 7.2 a `ZADD` (or
  `GEOADD`) of more pairs than the entry limit makes a skiplist up front, and
  on Valkey 8.0+ a `ZADD` member longer than the value limit does too, even
  one `XX` skips. `ZRANGESTORE` builds its result member by member (a
  listpack to start with for `BYSCORE` / `BYLEX`, always a skiplist on Redis
  7.2.0-7.2.4) and `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE` and the GEO
  `STORE` forms make it a listpack when it fits. New `FeatureId` members
  `zset.add-size-hint`, `zset.add-longest-member-hint`,
  `zset.rangestore-unknown-length-skiplist` and
  `zset.rangestore-unknown-length-listpack`; the encoding is the `encoding` field of
  `RedisSortedSetData`, for a later `OBJECT ENCODING` (#117).
- `INCRBYFLOAT` and `HINCRBYFLOAT` add in an x86-64 80-bit `long double`, as
  Redis does on amd64 ([#512]): `0.1` + `0.2` is `0.3` (it was
  `0.30000000000000004`), `1234.5678` + `0` is `1234.56779999999999997`, and
  integers above 2^53 keep their digits. Values past the `double` range and
  inside the `long double` one are accepted: `INCRBYFLOAT k 1e400` replies
  its 401 digits (it was `value is not a valid float`) and `1e308` + `1e308`
  is a 309-digit number (it was `increment would produce NaN or Infinity`).
- GEOSEARCH and GEOSEARCHSTORE accept FROMMEMBER / FROMLONLAT, BYRADIUS /
  BYBOX and their options in any order, as every Redis and Valkey version
  does ([#607]); they used to answer `syntax error` unless FROM came first
  and BY second. Each clause is read where it stands: FROMMEMBER is looked
  up at its position (only when the key exists), and a repeated FROM or BY
  clause is allowed, the last one winning. After the arguments come, in
  order, the GEOSEARCHSTORE WITH* error, `exactly one of FROMMEMBER or
  FROMLONLAT can be specified for <command>`, `exactly one of BYRADIUS and
  BYBOX can be specified for <command>` (the command named as sent) and the
  ANY check. ANY is now a flag anywhere in GEOSEARCH, GEOSEARCHSTORE,
  GEORADIUS and GEORADIUSBYMEMBER (`ANY COUNT 1` is valid), and an
  incomplete FROM clause answers `syntax error` instead of a
  wrong-number-of-arguments error.
- Cluster replicas now receive in-place stream consumer-group and last-id
  changes, as real Redis propagates them ([#495]): XGROUP CREATE, DESTROY,
  CREATECONSUMER, DELCONSUMER and SETID, XSETID, XACK, XREADGROUP, XCLAIM and
  XAUTOCLAIM on an existing stream, and the consumer XREADGROUP / XCLAIM /
  XAUTOCLAIM create implicitly (on redis 6.2 too). A replica used to see the
  group's last-delivered id, consumers and pending entries only after the
  next XADD, XDEL or XTRIM. Replies, keyspace notifications and WATCH are
  unchanged.
- MONITOR now shows the non-admin CLUSTER and CONFIG subcommands on redis
  7.0+ and valkey ([#613]): CLUSTER INFO, KEYSLOT, HELP, MYID, NODES, SLOTS,
  SHARDS, COUNTKEYSINSLOT, GETKEYSINSLOT, LINKS and CONFIG HELP, also when
  queued in MULTI or called from a script. Admin subcommands (CLUSTER MEET,
  SETSLOT, COUNT-FAILURE-REPORTS, CONFIG GET / SET, ...) stay hidden, and so
  do ACL SETUSER, GETUSER, USERS and CLIENT UNBLOCK, which used to be shown.
  Redis 6.2 still hides every CLUSTER and CONFIG call.
- The node-redis facade's `connect()` on a closed client subscribes again
  every channel and pattern that still has a listener, before `'ready'`, as
  node-redis' reconnect does ([#600]). The listeners now survive `quit()`,
  `destroy()` and `disconnect()`; a re-opened client used to start with no
  subscriptions.
- The node-redis facade's curated methods take node-redis' argument forms
  ([#490]): arrays for `sAdd`, `del`, `exists`, `lPush`, `rPush`, `watch`,
  `subscribe`, `pSubscribe`, `unsubscribe` and `pUnsubscribe`; an object,
  `Map`, tuples or a flat list for `hSet(key, fields)`; tuples, a flat list or
  an object for `mSet` (an empty list throws `empty toSet Argument`); the
  `set` options object (`expiration`, `EX` / `PX` / `EXAT` / `PXAT` /
  `KEEPTTL`, `condition` + `matchValue`, `NX`, `XX`, `GET`); the `expire`
  mode; `zAdd` options (`NX` / `XX`, `LT` / `GT`, `CH`; an infinite score is
  sent as `+inf`); `zUnionStore` with one key, weighted keys and `AGGREGATE`;
  and `set` / `del` / `hSet` in `multi()`. They used to reject them with
  `"arguments[N]" must be of type "string | Buffer"` (and a flat `mSet` list
  wrote `undefined` values). `unsubscribe(channel, listener)` /
  `pUnsubscribe(pattern, listener)` remove just that listener.
- The node-redis facade's `duplicate()` returns the client synchronously, as
  node-redis does, instead of a Promise ([#490]); both facades have `isOpen`
  (and the standalone one `isReady`). The cluster facade has node-redis'
  `slots`, `masters` and a synchronous `duplicate()` sharing the keyspace with
  its own connection per node, and its nodes get synthetic ports from 7000 (a
  distinct `host:port` each, as in CLUSTER SLOTS / NODES and MOVED) instead
  of all port 0.
- ZPOPMIN, ZPOPMAX and SPOP with more than one argument after the key now
  answer `syntax error`, as every Redis and Valkey version does ([#619]);
  they used to answer `wrong number of arguments`. The check runs before the
  count is parsed and before the key is looked up, so a bad count, a missing
  key or a key of another type answers `syntax error` too, also when queued
  in MULTI or called from a script. `COMMAND INFO` still reports arity -2,
  and LPOP / RPOP keep `wrong number of arguments`. New schema combinator
  `t.optionalLast` in `js-redis-server/core`.
- XREADGROUP with an id other than `>` (a history read) now bumps the
  delivery count and resets the idle time of every pending entry it
  re-delivers, as every Redis and Valkey version does ([#624]), so XPENDING
  and XINFO STREAM FULL show the new count and delivery time. An entry
  deleted from the stream keeps its count and time, and now comes back as
  `[id, *-1]` (a null array) in RESP2 instead of a null bulk string. The
  bump is not propagated to replicas, as in real Redis.
- A command run from a script whose own keys hash to different slots answers
  the scripting layer's error instead of `CROSSSLOT Keys in request don't
  hash to the same slot` ([#618]): `Command '<name>' in script attempted to
  access keys that don't hash to the same slot` on redis 7.4+ and valkey
  8.0+, the "non local key" error on redis 7.0 / 7.2, and on redis 6.2
  `@user_script: <line>: Lua script attempted to access a non local key in a
  cluster node` with no error code. `redis.call` aborts the script with it and
  `redis.pcall` returns it, as for the other script cluster errors. New
  `FeatureId` member `script.cluster-crossslot-command-wording`.
- The first EVAL on an in-memory client or client mock no longer stalls the
  process for good on Node 22 ([#541], [#454]). Loading the Lua engine
  waits on WebAssembly compilation, which holds nothing in the event loop;
  with no socket open the loop emptied and Node's blocking platform-task
  drain could deadlock with a concurrent optimizing compile waiting for a
  GC (nodejs/node#54918). The engine load now keeps a referenced timer
  until it settles.
- BRPOPLPUSH is implemented on every profile ([#495]); it used to answer
  `unknown command`. It is the deprecated form of `BLMOVE source destination
  RIGHT LEFT timeout` and answers like it: the moved element, a null array
  (`*-1`, RESP3 `_`) on timeout, `WRONGTYPE` on either key, the same keyspace
  events, wake order and blocked-client flag, and no blocking inside MULTI.
  The timeout follows each version's grammar and range rows (`timeout is
  out of range` on redis 7.2+ and valkey, `timeout is negative` on 6.2 /
  7.0). From a script it is refused as `noscript` on redis 6.2 and 7.0, and
  runs without blocking from 7.2 and on valkey. `COMMAND INFO` reports each
  version's flags and key specs.
- BLMOVE answers a null array (`*-1`) when its timeout expires, as every
  Redis and Valkey version does; it used to answer a null bulk string
  (`$-1`). Queued in MULTI or called from a script it still answers `$-1`.
- The node-redis facade's `multi().exec()` with a command node-redis' encoder
  refuses (a number or other non-string, non-Buffer argument) now rejects with
  the encoder's `TypeError` after running the other queued commands and EXEC,
  as node-redis does ([#490]). It used to throw before EXEC and leave the
  connection inside MULTI, so every later command answered `QUEUED`. The
  `TypeError` wins over a queue-time or runtime error in the same
  transaction, and the transaction still consumes a `WATCH`.
- The node-redis facade's `mSet()` rejects a number key or value in every form
  (tuples, a flat list, an object) with node-redis' `"arguments[N]" must be of
  type "string | Buffer", got number instead.` ([#490]); it used to stringify
  it. Its `NodeRedisMSetArguments` type no longer accepts numbers, as in
  node-redis' typings. `set()` and `hSet()` still stringify numbers, as
  node-redis does.
- The node-redis facade's `subscribe()`, `pSubscribe()`, `unsubscribe()` and
  `pUnsubscribe()` on a closed client wait for the next `connect()` and run
  after the re-subscribe, as node-redis queues them ([#490]). `subscribe()`
  used to reject with `ClientClosedError` and `unsubscribe()` to resolve at
  once without unsubscribing. A listener added to a channel that already has
  one still resolves at once, without a command. One difference: node-redis
  6 never settles a bare `unsubscribe()` (`pUnsubscribe()`) while patterns
  (channels) are still subscribed, open or closed, because it waits for a
  reply count of 0; the facade resolves it.
- `GETRANGE` / `SUBSTR` with both indexes negative and start past end (`-1
  -100`) answer an empty string before the indexes are resolved, as every
  Redis and Valkey version does ([#650]); they used to clamp the range and
  return the first byte. A missing key and WRONGTYPE still answer first.
- `GEOPOS` answers a member it cannot find, and every member of a missing key,
  with a null array (`*-1`) at RESP2, as real Redis and Valkey do on every
  profile ([#635]); it used to send a null bulk string (`$-1`). RESP3 still
  sends `_`, a script still sees `false`, and `GEODIST` / `GEOHASH` keep their
  null bulk strings.
- On Valkey 8.0+ profiles `SCAN ... TYPE <name>` with a name no type has
  answers `ERR unknown type name '<name>'`, checked at that TYPE token, as
  Valkey does ([#642]). Redis profiles keep the empty scan (the check is
  commented out through redis 8.0), the last TYPE winning.
- On the redis 6.2 profile `ZUNION`, `ZINTER`, `ZDIFF` and their `STORE`
  forms with a numkeys of 0 or less answer `at least 1 input key is needed
  for zunionstore`, without the quotes and the `command` suffix 7.0 added
  ([#522]).
- On the redis 6.2 and 7.0 profiles, `HELLO` before `AUTH` on a
  password-protected server says `HELLO AUTH <user> <pass>`, without the
  `<proto>` argument 7.2 added ([#522]). A `HELLO ... SETNAME <name>` refused
  that way has already set the name there, as those versions set it while
  parsing the options; 7.2+ still leaves it unset.
- The valkey-8.0 and valkey-9.0 profiles answer as valkey-server 8.0.0 and
  9.0.0 do, not as the later patches the command table was captured from
  ([#522]): a RESP3 `COMMAND INFO` entry without subcommands ends in an
  empty set (`~0`; the array arrived in 8.0.10 / 9.0.5), and
  `COMMAND GETKEYS` / `GETKEYSANDFLAGS` read both GEORADIUS(BYMEMBER) `STORE`
  and `STOREDIST` key specs (the `variable_flags` arrived in 8.0.11 / 9.0.6).
  On valkey-9.0 (Valkey 8.1+), a client that ever ran `MULTI` or `WATCH`
  shows `multi=0` in `CLIENT INFO` / `LIST` once its transaction is over, and
  an inline request drops every raw `0xFF` byte, as `sdsparsearg` does.

### Added

- `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]` on redis 7.0+
  and valkey ([#206]), and its redis 6.2 predecessor `STRALGO LCS [IDX] [LEN]
  [MINMATCHLEN len] [WITHMATCHLEN] STRINGS a b | KEYS k1 k2`, which exists
  only on 6.2 (each is an unknown command where the real version lacks it).
  Both run Redis' own table and traceback, so `IDX` lists the same ranges in
  the same order (ties included); `IDX` is a map on RESP3. Replies and errors
  match byte for byte: missing keys are empty strings, a key of another type
  answers `The specified keys must contain string values` before any option
  error, `LEN` with `IDX` is refused, and on 7.0+ a table over
  `proto-max-bulk-len` answers the transient-memory error. `COMMAND INFO` /
  `DOCS` / `GETKEYS` report each version's entry. `CommandDefinition` takes an
  optional `until` gate for a command a later version removed.
- `DELIFEQ key value` on valkey 9.0 ([#645]), an unknown command on every
  other profile: deletes a string key whose value equals `value` byte for byte
  (an integer value compares by its string form) and answers `1`, else `0`;
  WRONGTYPE for another type. A delete dirties `WATCH`, reaches replicas and
  publishes `del`; a miss does neither. `COMMAND INFO` / `DOCS` / `GETKEYS`
  report valkey 9.0's entry.
- `BITCOUNT key start` (no end, which defaults to the last byte) on valkey
  8.0+ ([#643]); redis keeps the syntax error. Valkey 8.0+ also reads the
  `BYTE|BIT` unit before the end, so `BITCOUNT s 0 BIT x` is a syntax error
  there, and on redis 6.2 (no unit) any four-argument form is a syntax error
  before the indexes are read.
- `ZSCAN key cursor ... NOSCORES` on Valkey 8.0+ profiles returns members
  without their scores ([#642]); the option may repeat and mixes with `MATCH`
  / `COUNT`. `SCAN`, `SSCAN` and `HSCAN` answer `NOSCORES option can only be
  used in ZSCAN` there. Redis profiles keep `syntax error`.
- `DUMP key` and `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME s]
  [FREQ f]` ([#202]) with real RDB payloads: the object type, the value as
  each profile's `rdb.c` writes it (integer-encoded and LZF-compressed
  strings, 6.2 ziplists, 7.0+ listpacks, quicklist nodes, intsets, listpack
  sets on 7.2+, skiplist sorted sets, streams with their consumer groups,
  hash field TTLs on redis 7.4+ / valkey 9.0), the RDB version (9 on 6.2, 10
  on 7.0, 11 on 7.2 and valkey 8.0, 12 on 7.4 / 8.0, 80 on valkey 9.0) and
  the CRC-64. DUMP of a key built by plain writes is byte-identical to the
  real server of the profile, and RESTORE loads every payload that server
  accepts (older ziplist / zipmap / linked-list encodings included), so
  payloads move between real servers and the mock both ways. RESTORE's
  replies follow `restoreCommand()`: options first, then `BUSYKEY`, then the
  ttl, then `DUMP payload version or checksum are wrong` / `Bad data
  format`; a deadline already past creates nothing (and deletes the key with
  REPLACE, announced as `del`); otherwise the key is announced `restore`.
  HyperLogLogs still move as the mock's own string format ([#664]).
- `VersionGate` (the gates of `FEATURE_GATES`, `gateSatisfied`, command
  `since` / `until`, the command tables and subcommand gates) takes
  per-branch minimums for a change backported to patch releases ([#521]):
  `{ redis: ['7.2.16', '7.4.11', '8.2.9'] }` is met from that patch on within
  each listed `major.minor` branch and by every version of a newer branch, not
  by an older unlisted one (7.0.x, 8.0.x). A plain string keeps its meaning.
  Custom `{ flavor, version }` profiles use it to answer as that exact patch;
  the presets keep their pinned versions, which are below both new gates.
  New `FeatureId` members `command.incomplete-stream-geo-key-specs` and
  `protocol.strict-crlf`.
- Redis 7.2.16+, 7.4.11+, 8.2.9+, 8.4.6+, 8.6.6+, 8.8.2+ and 8.10+ profiles
  mark the key specs of `XREAD` / `XREADGROUP` (STREAMS) and `GEORADIUS` /
  `GEORADIUSBYMEMBER` (`STORE`, `STOREDIST`) `incomplete`, with their `notes`,
  in `COMMAND INFO`, and `COMMAND GETKEYS` / `GETKEYSANDFLAGS` fall back to the
  getkeys procedure as those releases do ([#521]): `XREAD STREAMS a b 0`
  answers `Invalid arguments specified for command`, and with repeated
  `STORE` / `STOREDIST` options the last names the destination. Redis 7.0 and
  8.0 never got the change.
- Valkey 7.2.14+, 8.0.8+, 8.1.8+, 9.0.5+ and 9.1+ profiles refuse a header
  line whose CR is not followed by LF, or a bulk not followed by CRLF, with
  `Protocol error: invalid CRLF in request` and close the connection
  ([#521]). Redis and the Valkey x.0.0 releases (the presets) still skip
  those bytes unread.
- `CLIENT TRACKING ON|OFF` with `REDIRECT`, `PREFIX`, `BCAST`, `OPTIN`,
  `OPTOUT` and `NOLOOP`, `CLIENT CACHING`, `CLIENT GETREDIR` and
  `CLIENT TRACKINGINFO` ([#252]): server-assisted client-side caching as real
  Redis and Valkey run it. Keys read by readonly commands (inside MULTI/EXEC
  and scripts too) get one `invalidate` push on their next change, expiry or
  flush; BCAST batches changed keys per prefix; a redirect target gets them
  as pushes, or as `__redis__:invalidate` messages on a subscribed RESP2
  connection. `CLIENT LIST` / `CLIENT INFO` show the `t`, `R` and `B` flags
  and `redir=`. node-redis' `clientSideCache` works against the mock. A
  client's own sync `FLUSHDB` / `FLUSHALL` writes its null before the `+OK`
  on redis 7.4+ (new `FeatureId` `client.tracking-sync-flush-push-first`).
  A readonly command run from a script remembers the keys the script
  declared on redis 6.2 and 7.0, its own keys on 7.2+ and Valkey (new
  `FeatureId` `client.tracking-script-command-keys`).

- Slot migration in cluster mode ([#85], [#616]): `CLUSTER SETSLOT slot
  IMPORTING | MIGRATING | NODE | STABLE`, `CLUSTER KEYSLOT`,
  `COUNTKEYSINSLOT` and `GETKEYSINSLOT`, `ASKING` and `RESTORE-ASKING`, with
  the replies of real redis 6.2 - 8.0 and valkey 8.0 / 9.0 2-node clusters.
  While a slot is open, keyed commands follow `getNodeByQuery`: the
  MIGRATING source answers `-ASK slot host:port` when none of the keys is
  there and `-TRYAGAIN Multiple keys request during rehashing of slot` when
  some are (redis 7.0.3+; any missing key is ASK before), the IMPORTING
  target serves a client that sent `ASKING` (one command, or until EXEC) or
  `RESTORE-ASKING` and answers `-MOVED` to the owner otherwise. Inside MULTI
  the check runs when a command is queued and again over the queue at EXEC;
  valkey 9.0 runs it only at EXEC, so EXEC itself answers ASK / TRYAGAIN.
  `CLUSTER NODES` marks open slots on the node's own line (`[3300->-id]`,
  `[3300-<-id]`), `SETSLOT NODE` moves the slot (`CLUSTER SLOTS` lists runs
  in slot order), and a script's call that would be ASK or TRYAGAIN is the
  scripting layer's own error (redis 7.4+ / valkey 8.0+: `Unable to execute
  command '<name>' in script because undeclared keys were accessed during
  rehashing of the slot` for TRYAGAIN). A standalone server answers `ASKING`
  with `This instance has cluster support disabled`. The ioredis cluster mock
  and the node-redis facade follow `-ASK` as the real clients do (ASKING,
  then the command, on the target). New `RedisAskError` and
  `RedisTryAgainError` exports, `CommandFlag` member `asking`, and
  `FeatureId` members `cluster.ask-at-exec`,
  `cluster.setslot-extra-args-ignored`,
  `cluster.migrating-mixed-keys-tryagain` and
  `script.cluster-tryagain-wording`.
- `MIGRATE host port key|"" destination-db timeout [COPY] [REPLACE] [AUTH
  password | AUTH2 username password] [KEYS key ...]` ([#205]) moves keys to
  another server over TCP, as `migrateCommand` does: one write of `AUTH` /
  `SELECT` / `RESTORE key ttl payload [REPLACE]` (`RESTORE-ASKING` from a
  cluster node), the DUMP payload of the source's profile, one socket cached
  per `host:port` for 10 s that skips `SELECT` for the database it last
  selected, and one retry when the socket fails before the first reply. The
  target can be a real server or another mock. Every key the target
  acknowledges is deleted unless `COPY` (`del` event, WATCH); the first
  target error answers `-ERR Target instance replied with error: ...`, with
  the keys acknowledged before it still moved. `+NOKEY`, the option and
  integer errors in `migrateCommand`'s order, `-IOERR error or timeout
  connecting to the client` / `writing to target instance` / `reading to
  target instance`, and a host that never answers the connect counted as a
  write timeout before redis 7.4 / valkey 8.0. The source keeps its turn
  while it waits, so its other clients wait as on a real server. From a
  script MIGRATE answers `+NOKEY` and argument errors, but `MIGRATE cannot
  run asynchronously from scripts` instead of contacting the target; the
  socketless client mocks have no TCP listener to migrate to (`-IOERR`).
  New `FeatureId` member `migrate.connect-timeout-error`,
  `RedisServerState.onClose()`, and a `profile` argument to
  `CommandDefinition.rawKeys`.

### Changed

- **BREAKING (`/core`)** `RedisMutationEvent` has a new `propagate` variant
  (`{ type: 'propagate', database, key, value, valueType, expiresAt? }`)
  ([#495]): the replication signal on its own, as real Redis'
  `alsoPropagate` without `signalModifiedKey` or a keyspace notification. It
  is emitted for in-place stream consumer-group / pending / last-id changes
  (after the `notify` of the ones that are announced), carries the key's whole
  new value (cloned lazily, like a `write`'s), and `RedisMutationBus` delivers
  it to `subscribe()` listeners only, never to `subscribeKey()` ones. An
  exhaustive `switch (event.type)` stops type-checking; a replicating listener
  applies it like a `write`, any other ignores it.
- **BREAKING** `NodeRedisMockCluster.sendCommand()` takes node-redis' cluster
  signature, `sendCommand(firstKey, isReadonly, args)` ([#490]), and refuses
  the old `sendCommand(args)` with a `TypeError`. A keyed command still runs
  on the owner of its own keys (where node-redis ends up after following
  `MOVED`); a keyless one runs on `firstKey`'s owner. Replace
  `cluster.sendCommand(['GET', 'k'])` with
  `cluster.sendCommand(undefined, false, ['GET', 'k'])`.
- Docs ([#459], [#609], [#461]): the in-process transport's three TCP-fidelity
  gaps (event order when the client ends first, a bounded `Duplex` that can
  stay parked, the experimental `readable.iterator({ destroyOnReturn })`) are
  documented as known limits in `docs/ARCHITECTURE.md` and `docs/API.md`;
  `CLIENT REPLY SKIP` / `OFF` inside `MULTI` is documented in `docs/COMMANDS.md`
  as a divergence (real servers send a malformed `EXEC` reply, valkey 9.0
  refuses it at queue time); the `proto-max-bulk-len` note says reads
  (`GETBIT`, `BITFIELD GET` / `BITFIELD_RO`) are not capped; the cluster init
  script is described as waiting on `INFO cluster`, not `PING`.
- The node-redis facade (`createNodeRedisMock`) has node-redis' own command
  methods ([#490]): every command of the installed node-redis 5 or 6
  (`@redis/client`'s command map: `mGet`, `hDel`, `xAdd`, `xRead`, `blPop`,
  `bzmPop`, `geoSearch`, `configGet`, `info`, ...), on the client, the
  cluster (routed by the command's first key) and inside `multi()`, with
  node-redis' argument parsing and its `transformReply` for the configured
  `RESP`, so replies have real node-redis' shapes. Also `select()`, kept
  across a reconnect, `multi().select()`, `close()`, and `multi()` on the
  cluster facade. Without `redis`, or on node-redis 4, the facade keeps only
  its hand-written methods.
- Test and tooling ([#522], [#511]): CI's new `compatibility-real` matrix
  runs `tests-integration/compatibility/**` and `tests-integration/raw-tcp/**`
  against a real standalone server of every profile's pinned version (redis
  6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0; valkey 8.0.0, 9.0.0) with the matching
  `REDIS_COMPAT` (`npm run test:integration:compatibility:real`). Under
  `REDIS_STANDALONE_ONLY=1` the cluster rows (`needsCluster`) skip. The raw-tcp
  suites that pinned the 7.0+ forms now follow the profile, and the GEO error
  suites run once per profile in `profile-suites-mock`.

## [0.4.0] - 2026-10-30

**In short:** `CLIENT PAUSE` and `CLIENT REPLY`, RESP3 replies in the socketless
clients, scripts on lua-redis-wasm 2.1, and a smaller `/core` API. The breaking
changes are under "Removed" and "Changed".

### Removed

- **BREAKING** The `script.per-subcommand-noscript` member of `FeatureId` was
  removed ([#500]). Whether a script may call a command is now read from the
  real command table of the profile's version, which already knows that 7.0
  moved `noscript` from the container to each subcommand, so no code asks for
  the gate any more. A caller that tested it with `profile.has(...)` should
  compare `profile.flavor` / `profile.versionNum` instead.

- **BREAKING** The `geo.store-keyspec-variable-flags` member of `FeatureId`
  was removed ([#494]). `variable_flags` on Valkey's GEORADIUS STORE key
  specs is now one of the many per-version facts the real command table
  holds, so no code asks for the gate any more. A caller that tested it with
  `profile.has(...)` should compare `profile.flavor` / `profile.versionNum`
  instead.

- **BREAKING (`/core`)** `CommandIntrospection.firstKey`, `.lastKey` and
  `.keyStep` were removed, and `.arity` became optional ([#370]). `COMMAND` /
  `COMMAND INFO` now derive all three key positions from the definition: from
  `introspection.keySpecs` when present (folded the way Redis's
  `populateCommandLegacyRangeSpec` does), otherwise from the key positions
  of `schema`. Arity is derived from `schema` too. A definition that set the
  removed fields now fails to type-check. Delete them and let them be derived:

  ```
  introspection: { arity: -2, firstKey: 1, lastKey: -1, keyStep: 1, ... }
    -> introspection: { ... }        // schema: t.variadic(t.key(), { min: 1 })
  ```

  `arity` stays available as an override (a number, or
  `(profile) => number` when it differs by compatibility profile), for a
  schema that cannot express it. Two related things changed on `t` and
  `CommandSchema`, both additive:

  - `CommandSchema` gained an optional `layout` (token counts and key
    offsets), set by every `t` builder. `t.key()` now marks a key position,
    so use it only for key arguments and `t.bulk()` for members, fields and
    values. A hand-written `t.custom(parse)` counts as any number of tokens
    with no keys; declare its layout with `t.custom(layout, parse)` or
    `t.withLayout(schema, layout)` for accurate `COMMAND INFO` output.
  - A schema built by hand as `{ parse }` (no `layout`) keeps working, and so
    does a definition registered through `extraCommands` with one. It is
    reported with arity -1 and no key range.

- **BREAKING (`/core`)** The set handle `RedisDatabase.updateSet()` passes
  its callback lost two methods ([#504]). A set's members now stay in the
  order Redis stores them, and neither method kept that order:

  ```
  randomMemberEntries()          -> memberEntries(), same [hex, member] pairs,
                                    in storage order
  replaceMembers(ids, buffers)   -> replaceWith(setData), which also copies
                                    the source's encoding
  ```

  `addMember()` takes an optional `SetEncodingRules` second argument and
  `RedisSetData` gains an optional `intset` flag; code that builds a
  `RedisSetData` without it gets a set that is never an intset. Likewise, a
  new set becomes an intset only if the callback calls
  `prepareForAdd(first, sizeHint, rules)` before its first `addMember()`, as
  `SADD` does; adding members to a new key without it gives a set that is
  never an intset.

- **BREAKING (`/core`)** The three hand-rolled in-memory transports were
  replaced by [`stream.duplexPair()`](https://nodejs.org/api/stream.html#streamduplexpairoptions),
  which raises the minimum Node version to **22.6** (`engines.node: ">=22.6"`)
  ([#360]). Four things left `/core`:

  ```
  InMemoryConnectionTransport      -> no replacement; it only ever backed this
                                      repo's own tests. Wrap one end of a
                                      duplexPair in SocketConnectionTransport.
  ConnectionTransport.on(...)      -> no replacement; 'close' | 'drain' | 'error'
                                      had zero subscribers. Use the transport's
                                      `signal`, or listen on your own stream.
  ConnectionTransportEvent         -> removed with it.
  ConnectionTransportListener      -> removed with it.
  ConnectionTransportUnsubscribe   -> removed with it.
  VirtualClientSocket (class)      -> type only; the VALUE export is gone. Get
                                      an instance from createVirtualConnection().
  ```

  That last one is not a type-level break — the runtime binding disappears:

  ```js
  import { VirtualClientSocket } from 'js-redis-server/core' // SyntaxError at
  // load time under ESM, which takes the whole importing module down with it.
  socket instanceof VirtualClientSocket                      // TypeError, not false
  ```

  Under CJS the same `require(...).VirtualClientSocket` is `undefined`, so
  `new` and `instanceof` both throw where they previously worked. Replace an
  `instanceof` check with a duck-type test (or `stream.Duplex`), and construct
  via `createVirtualConnection()`.

  `SocketConnectionTransport` now accepts any `Duplex`, not just a `net.Socket`
  — a widening, so existing callers are unaffected. Behavior is unchanged:
  `createIoredisMock` keeps its backpressure-free semantics (the virtual wire
  is created with an effectively unbounded high-water mark, so an in-process
  server never blocks on a client that has not read yet), and tearing down
  either end (client `destroy()` or server `close()`) still ends the session.

  Virtual-connection teardown now follows TCP, the same on Node 22 and 24:

  - A server-side close (`close()`, `QUIT`, a protocol error) half-closes. The
    session ends immediately, and the client socket receives any unread reply
    bytes, then `'end'`, `'finish'` and `'close'` — as against real Redis —
    whenever it reads them, including a client that was paused at the time and
    resumes later. Previously a client that was not reading at that moment
    lost its buffered reply and never saw `'end'`. A client that never reads
    stays half-open until its owner destroys it, as a real socket would.
  - While half-open, a client write is accepted, as a TCP kernel accepts a
    write to a closed peer, and `end(cb)` calls back; the unread reply and EOF
    are still delivered. That includes a write made synchronously in the
    client's `'end'` handler. Any later write fails its callback with
    `ERR_STREAM_WRITE_AFTER_END`, because the client (`allowHalfOpen: false`)
    has ended its own writable by then; a `net.Socket` reports `EPIPE` there.
    Neither emits `'error'`. Previously the client socket was destroyed
    outright, so writes failed with `ERR_STREAM_DESTROYED`, also without an
    `'error'` event.
  - A client `end()` (as ioredis `disconnect()` sends) makes the server close
    its side too, so the client sees `'finish'`, `'end'`, `'close'`.

  - An error passed to `destroy()` on one end is not carried to the other; the
    far end is torn down cleanly, which is what Node 24's own `duplexPair`
    does.

  For `SocketConnectionTransport` over any `Duplex`, what matters is which side
  ended first. If the client ends first (EOF, or it destroys its end), the
  connection is torn down promptly, like Redis's `freeClient` and like main
  over TCP. That happens even if the server had already begun closing
  (e.g. `CLIENT KILL`). Output that is already queued and can still go out
  gets one turn to flush, so a `SUBSCRIBE a b c` sent together with the EOF
  still gets all three confirmations. Output backed up behind a client that
  has stopped reading is dropped. If the server ends first, the connection
  half-closes as described above. One limit: the client's EOF is only seen
  while the read loop is reading. A bounded stream whose loop is blocked
  writing an ordinary reply to a client that stopped reading stays parked
  until the stream closes. This also happens over TCP, for a client that
  half-closes without reading, and for a bounded Duplex a consumer passes to
  `SocketConnectionTransport` ([#459]).

  ioredis and node-redis always read, so none of this changes what they see.

- **BREAKING (`/core`)** `ResponseStream`, `isResponseStream` and
  `ExecutorResult` are removed ([#366]). A command's `execute` now returns
  `RedisResult | Promise<RedisResult>`, and server-initiated frames have one
  channel, the session push queue. The two shipped producers moved onto it:

  ```
  SUBSCRIBE a b c (any (UN)SUBSCRIBE family) -> one RedisResult pre-encoded
                                                with every confirmation frame;
                                                `value` is the first frame,
                                                `options.trailingFrames` the rest
  MONITOR                                    -> +OK, then feed lines as session
                                                pushes (ClientSession.startMonitor)
  ExecutorResult                             -> RedisResult
  ```

  A custom command that returned a long-lived stream now returns an ordinary
  `RedisResult` and produces through `ctx.session`, which gained what that
  needs:

  ```ts
  execute: (args, ctx) => {
    const flush = ctx.session.deferPushesUntilAfterReply() // frames after +OK
    const unsubscribe = source.subscribe(frame => ctx.session.enqueuePush(frame))
    ctx.session.onReset(unsubscribe) // runs once on RESET or connection close
    return RedisResult.create(RedisValue.simpleString('OK'), { afterReply: flush })
  }
  ```

  On `RedisClientSession`, `registerResponseStreamCleanup` becomes `onReset`
  and `resetResponseStreams` becomes `resetPushProducers`; `enqueuePush`,
  `monitoring` and `startMonitor` are new. A front end that reads
  `RedisResult.value` instead of wire bytes should deliver
  `options.trailingFrames` as pushes after the reply and run
  `options.afterReply`, as `InMemoryRedisClient` now does (so its `pushes()`
  still yields the 2nd..Nth confirmations of `SUBSCRIBE a b c`). Both
  `InMemoryRedisClient` and the node-redis mock now run `afterReply`, which
  they previously skipped — e.g. `CLIENT KILL` of the caller's own connection
  now takes effect there.

- **BREAKING (`/core`)** The `afterExecute` and `onStream` hooks are gone from
  `ExecutionPolicy` ([#359]). None of the four shipped policies (auth, cluster,
  subscribed-mode, transaction) ever implemented them — only tests did — and
  supporting them forced a result/stream rewriting loop into both executor
  paths, plus an `assertSyncPolicyResult` guard to reject an async hook on the
  synchronous (Lua) path.

  `beforeExecute` is unchanged and still the place to short-circuit a command
  (queue / redirect / reject); it may still be async on the network path, and
  is still rejected when it returns a promise under `redis.call`. A custom
  policy that rewrote results or wrapped streams has no drop-in replacement —
  do it inside the command definition, or wrap `CommandExecutor`. Because the
  hooks were optional, a policy object that still declares them compiles and
  runs, silently doing nothing.

- **BREAKING (`/core`)** `CommandExecutor.executeRawWithPlan()` is removed
  ([#359]). It was a public method on the exported `CommandExecutor` class with
  exactly one caller — `executeRaw`, which discarded the `plan` half of its
  return value — so it is folded into `executeRaw`. The `RawExecutionResult`
  type it returned is gone with it (that type was never re-exported, so only the
  method is a break).

  ```
  (await executor.executeRawWithPlan(cmd, args, ctx)).result
    -> await executor.executeRaw(cmd, args, ctx)
  ```

  There is no replacement for the `plan` half. A caller that wants the
  `CommandPlan` builds it with the still-public `executor.plan(cmd, args)` and
  passes it to `executor.executePlan(plan, ctx)`. That is not equivalent to
  `executeRaw`: `plan()` throws on any planning error (unknown command, arity,
  argument parse) where `executeRaw` returns a RESP error reply, and the pair
  skips the MULTI-dirty/EXECABORT handling `executeRaw` applies to those errors.

- **BREAKING** and **BREAKING (`/core`)**: 79 single-message error classes
  are removed from `src/core/redis-error.ts` ([#364]). Each one only fixed a
  message string on a `RedisCommandError`. A client over TCP, or a socketless
  mock, only ever sees its own error type carrying that message, so none of
  these classes was what a consumer actually caught. The message text on the
  wire is unchanged.

  - **`js-redis-server`** (root) loses the 33 of them it exported:

    ```
    CountGreaterThanZeroError  DiscardWithoutMultiError  ExecWithoutMultiError
    ExpectedFloatError         ExpectedIntegerError      HashValueNotFloatError
    HashValueNotIntegerError   IndexOutOfRangeError      InvalidExpireTimeError
    LimitCantBeNegativeError   MinMaxNotFloatError       NoPasswordConfiguredError
    NoScriptError              NoSuchKeyError            NumKeysGreaterThanZeroError
    OffsetOutOfRangeError      PositiveCountError        RedisSyntaxError
    ResultingScoreNaNError     ScriptCallNoCommandError  ScriptDebugModeError
    ScriptFlushOptionError     ScriptUnknownCommandError StreamElementTooLargeError
    StreamIdExhaustedError     StringExceedsMaxSizeError TransactionDiscardedError
    WatchInsideMultiError      WrongNumberOfKeysError    WrongPassError
    ZaddGtLtNxConflictError    ZaddIncrPairError         ZaddNxXxConflictError
    ```

  - **`js-redis-server/core`** used to re-export the whole module
    (`export * from './core/redis-error'`), so it loses all 79. That is the 33
    above plus 46 that only `/core` exported (`BitOffsetError`,
    `GeoUnsupportedUnitError`, `InvalidStreamIdError`, `SameObjectError`,
    `DbIndexOutOfRangeError`, `NoProtoError`, `InvalidHllError`, and so on).
    `/core` now names its error exports explicitly: the classes kept below,
    plus `errorReplyBody` and `errorReplyBytes`. The new `errors` message
    factories are internal and are not exported from either entry point.

  Both entry points still export `RedisCommandError` and these subclasses:

  - `WrongNumberOfArgumentsError`, `UnknownRedisCommandError` and
    `UnknownSubcommandError`: code checks them with `instanceof`. The last
    is new since 0.3.0 and is now exported from the root as well.
  - `WrongTypeRedisError`: raised by the state layer (and by commands that
    check a key's type themselves).
  - `RedisMovedError`, `RedisCrossSlotError` and `RedisClusterDownError`:
    raised by the cluster policy.
  - `NoAuthError`: raised by the auth policy (and by HELLO before auth).
  - `ExecCommandAbortError`: raised by the executor. It is newly exported
    from the root.

  To migrate, catch `RedisCommandError` and check its `code` or `message`, for
  example `err.code === 'NOSCRIPT'` or `err.message === 'syntax error'`. To
  build a replacement error, use `new RedisCommandError(message, code)`.

- **BREAKING** `UnknownScriptSubcommandError` and `UnknownClusterSubcommandError`
  are removed from the root facade and from `/core` ([#430]). Both hard-coded
  the Redis 7.0+ wording (`unknown subcommand '%s'. Try SCRIPT HELP.`) with no
  compatibility profile in reach, so on a `redis-6.2` profile they produced a
  message real 6.2 never sends. There is no drop-in replacement class — the
  reply is now built by a profile-aware helper that needs the profile as an
  argument:

  ```
  new UnknownScriptSubcommandError(sub)   -> unknownSubcommandError('SCRIPT', sub, ctx.server.profile)
  new UnknownClusterSubcommandError(sub)  -> unknownSubcommandError('CLUSTER', sub, ctx.server.profile)
  ```

  `unknownSubcommandError` lives in `src/commands/helpers.ts` and is **not**
  exported from either entry point, because a caller outside the command layer
  has no `RedisExecutionContext` to take the profile from. A `/core` consumer
  that was constructing these classes by hand was, by construction, emitting the
  wrong text on older profiles; the two remaining uses of them were both inside
  this package. Catching them still works through `RedisCommandError`, which
  they extended and which every other error in the package extends too.

- **BREAKING (`/core`)** `RedisMonitorCommandEvent.timestampMs` is renamed to
  `timestampMicros` and its unit changes from milliseconds to **microseconds**
  ([#410]). Real Redis stamps `MONITOR` lines from `gettimeofday()`, so the six
  fractional digits it prints carry microsecond resolution; the old field was
  derived from `Date.now()` and left the last three digits permanently `000`.

  ```
  event.timestampMs        -> event.timestampMicros / 1000
  new Date(event.timestampMs) -> new Date(event.timestampMicros / 1000)
  ```

  A consumer that still reads `event.timestampMs` gets `undefined`, and any
  arithmetic on it `NaN`, so this is a silent break rather than a type error at
  runtime. Subscribers to `RedisMonitorFeed` are the only affected callers.

  Two helpers are added to `/core` alongside it: `monitorTimestampMicros()`, the
  clock the server now stamps with, and `formatMonitorTimestamp(micros)`, which
  renders the `<unix-seconds>.<6 digits>` field. Both live in `src/core/clock.ts`.

- **BREAKING (`/core`)** The six pub/sub methods on the `RedisClientSession`
  interface were collapsed into two. External implementors (test doubles) and
  callers (custom commands) need this mapping ([#376]):

  ```
  subscribePubSubChannels(ch)        -> pubsubSubscribe('channel', ch)
  unsubscribePubSubChannels(ch)      -> pubsubUnsubscribe('channel', ch)
  subscribePubSubShardChannels(ch)   -> pubsubSubscribe('shard', ch)
  unsubscribePubSubShardChannels(ch) -> pubsubUnsubscribe('shard', ch)
  subscribePubSubPatterns(p)         -> pubsubSubscribe('pattern', p)
  unsubscribePubSubPatterns(p)       -> pubsubUnsubscribe('pattern', p)
  ```

  Also removed from `ClientSession` (not on the interface, but public via
  `/core`):

  ```
  pubsubRegularSubscriptionCount  -> no replacement; it was channels + patterns.
                                     Use pubsubChannelCount + pubsubPatternCount.
  ```

  Wire output is unchanged — `pmessage` still carries the pattern ahead of the
  channel (a 4-element push frame, against 3 for `message` / `smessage`),
  channel and pattern confirmations still report the combined regular count
  while shard confirmations report the shard count, and the two counters are
  still not unified.

- **BREAKING (`/core`)** `RedisKeyspace` and `WrongRedisTypeError` are no longer
  re-exported ([#375]). The keyspace was collapsed into `RedisDatabase`, which
  owns its `Map<keyId, KeyspaceEntry>` directly; `src/state/keyspace.ts` is now
  types-only (`KeyspaceEntry`, `SetOptions`, `ExpirationState`,
  `KeyspaceMutationTracker`). The state-layer `WrongRedisTypeError` is gone —
  the core `WrongTypeRedisError` is thrown directly, so there is one fewer error
  class and one fewer rethrow. Behavior is unchanged: WATCH dirty semantics,
  empty-collection deletion and lazy expiry all carry over verbatim.

- **BREAKING (`/core`)** Dead flexibility removed from the core pipeline
  ([#377]):

  | Removed                          | Replacement                                        |
  | -------------------------------- | -------------------------------------------------- |
  | `RedisTurnQueue` (type)          | `SerialTurnQueue`, already exported                |
  | `ClientSessionOptions.turnQueue` | none — no caller ever passed it                    |
  | `createNoopParkHandler`          | `createDefaultParkHandler` — it was an alias of it |
  | `CommandRegistry.override(d)`    | `register(d, { override: true })`                  |
  | `CommandRegistry.has(n)`         | `get(n) !== undefined`                             |
  | `CommandRegistry.getNames()`     | `getAll().map(d => d.name)`                        |
  | `CommandPlan.flags`              | `plan.definition.flags`                            |

  Nothing changed on the root barrel. One residue worth knowing about for
  `/core` consumers who pass their own `signal` to `ClientSession`: aborts now
  surface the caller's `signal.reason` (a `DOMException`, or whatever was passed
  to `abort()`) instead of a fixed `Error`, because `ClientSession` uses
  `signal.throwIfAborted()`, which rethrows the reason verbatim.

  For an ordinary reason there is no wire-visible change — the adapter maps it
  to `-ERR internal server error` either way. But the mapping is not
  unconditional: `Resp2SessionAdapter.writeError` passes a `RedisCommandError`
  (and a `Resp2ParseError`) straight through to the client. So
  `controller.abort(new WrongTypeRedisError(...))` now puts `-WRONGTYPE …` on
  the wire where it previously produced `-ERR internal server error`. Only
  reasons that are neither of those two classes are masked.

- **BREAKING (`/core`)** The `encoder` option was removed from
  `Resp2ServerOptions`, `AttachSessionOptions`, `Resp2SessionAdapterOptions` and
  `CreateVirtualConnectionOptions` ([#374]). It could never have any effect:
  `Resp2SessionAdapter.writeRedisResult` spread the stored encoder and then
  immediately overrode its only field with the session's negotiated protocol
  version. A caller that was passing `encoder:` was getting nothing from it and
  will now see a TypeScript excess-property error; runtime behavior is
  identical. `RespEncodeOptions` itself is **kept** — it is still the options
  parameter of `encodeRedisValue` / `encodeRedisResult`.

- **BREAKING** The deprecated `buildRedisCluster` alias is gone from both the
  root entry point and `/core` ([#365]). It was `createRedisCluster` under its
  pre-rename name; import `createRedisCluster` instead — same function, same
  un-started `RedisCluster`. TypeScript reports it at compile time; under ESM a
  leftover named import now fails at load time; under CJS
  `require(...).buildRedisCluster` is `undefined`.

- **BREAKING (`/core`)** `RedisDatabase.activeNotifyCommand` was removed
  ([#444]). It was a mutable per-database tag holding the name of the command
  running against that database, which keyspace notifications read to name write
  events. A command that parked (BLPOP) or resumed out of order left a stale
  name behind. The name now travels with each event as
  `RedisMutationEvent.command`, stamped by a per-command view of the database:
  `db.withOrigin(name)` returns a handle onto the same database whose events carry
  `name`, and `db.origin` reads it (`undefined` on the database itself). Code
  that set the field to name its own writes should write through a view instead:

  ```
  db.activeNotifyCommand = 'lpush'; db.updateList(key, ...)
    -> db.withOrigin('lpush').updateList(key, ...)
  ```

### Changed

- `INFO`, `CLIENT INFO` and `CLIENT LIST` reply with a `txt` verbatim
  string, as real Redis does on every version ([#501]). RESP3 clients now get
  `=<len>\r\ntxt:...` instead of a bulk string; RESP2 is unchanged, and a
  script's `redis.call('INFO')` after `redis.setresp(3)` gets a
  `{verbatim_string=...}` table. For `/core` users who read the `RedisValue`
  directly, its `kind` is now `'verbatim'` (the text is in `value`, as
  before).

- Scripts run on **lua-redis-wasm 2.1** (was 1.5) ([#449], [#502], [#503]).
  What a script sees changes to match real Redis, byte for byte against
  redis-server 6.2.24 to 8.0.6 and valkey-server 7.2.14 to 9.0.6, except for
  the known gaps at the end of this list:
  - `{double=…}`, `{big_number=…}`, `{map=…}`, `{set=…}` and
    `{verbatim_string=…}` tables convert at either protocol level; they came
    back as `[]` unless the script had called `redis.setresp(3)` ([#449]).
    On `redis-6.2` a `{big_number=…}` or `{verbatim_string=…}` table still
    replies `[]`, at any depth, because Redis 6.2 has neither type (new gate
    `script.big-number-verbatim-returns`).
  - Number arguments to `redis.call` / `redis.pcall` are spelled in the
    shortest form that round-trips, and whole numbers as integers:
    `1/3` → `0.3333333333333333` and `1e15` → `1000000000000000` (were
    `0.33333333333333` and `1e+15`, from Lua's `%.14g`).
  - A returned function or userdata becomes a null reply, at any depth,
    instead of failing the script. A returned number outside the 64-bit
    range replies `-9223372036854775808` instead of saturating. A
    `{ok=…}` / `{err=…}` reply string is cut at its first NUL byte, and CR / LF
    become spaces.
  - A script that runs out of its instruction budget aborts with `Script
    killed by fuel limit` in the profile's decoration (the message used to
    start with `user_script:<line>: `), and `pcall` can no longer catch it.
  - After `redis.setresp(3)` a null reply reaches the script as `nil`, not
    `false`, so `HMGET h f nope f` returns `['v']` as in Redis ([#449]).
  - `return 1, 2` replies `1`, the first value (was `2`), and `math.random`
    uses Redis's generator, so a seeded sequence is the one Redis gives.
  - `error()`, `error(nil)` and `error({err=...})` abort with `-ERR nil
    script: …` or the table's own error (`-WRONGTYPE x script: …`, `-boom
    script: …`) from 7.0, instead of `script execution failed` and a NUL
    byte. `error('ERR x', 0)` keeps its leading `ERR` (`-ERR ERR x …`).
  - `redis.error_reply('-MY x')` replies `-MY x` from 7.0 and `--MY x` on
    6.2; `redis.error_reply('x')` is `-ERR x` from 7.0 and `-x` on 6.2.
  - `redis.sha1hex()` with no argument, or more than one, is `wrong number of
    arguments`.
  - A `redis.pcall` argument that is not a string or number returns the
    error instead of aborting the script ([#492]).
  - From 7.0 (and on Valkey) `redis.call` raises an error table, so an
    `xpcall` handler receives `{err=...}`; `pcall` still returns the string.
  - `redis.log` checks its level (`Invalid log level.`, `Invalid debug
    level.` before 7.4) and arguments with each version's wording.
  - Known gaps, which need engine work ([#540]): on 6.2 and 7.0 Redis spells
    number arguments with `%.17g` (`0.1` → `0.10000000000000001`, `1/3` →
    `0.33333333333333331`) and 7.2.0 to 7.2.4 spell `1e15` as `1e+15`; the
    mock uses the shortest form on every profile. On 6.2, `error()`,
    `error(nil)` and `error({…})` make Redis's own error handler fail
    (`@err_handler_def:9: ... attempt to concatenate local 'err'`); the mock
    reports the value.

  **BREAKING (`/core`)** `setLuaWasmLoadOptions()` takes lua-redis-wasm 2.x
  `LoadOptions`: `limits.maxMemoryBytes` is gone (it was never enforced),
  limits must be non-negative integers, and a custom `.wasm` / glue given
  through `wasmPath` / `wasmBytes` / `modulePath` must be built from
  lua-redis-wasm 2.1. Its `redisProps` are merged over the ones the server
  sets (see Fixed).

- **BREAKING (`/core`)** `RedisServerState.notifyKeyspaceEvents` is now the
  parsed flag set (`ReadonlySet<KeyspaceNotifyFlag>`), not the canonical
  string ([#371]); both types are now exported from `/core`. CONFIG SET parses the value once instead of the notifier
  re-parsing the string on every mutation. Code that assigned the field
  directly must now assign a set with `A` already expanded:

  ```
  state.notifyKeyspaceEvents = 'KEA'
    -> state.notifyKeyspaceEvents = new Set(['K', 'E', 'g', '$', 'l', 's',
                                             'h', 'z', 'x', 'e', 't', 'd'])
  ```

  Or send `CONFIG SET notify-keyspace-events KEA` through a client, which
  validates it. In plain JS an old string assignment is not caught at compile
  time: the next key write throws `TypeError: flags.has is not a function`
  from the mutation-bus subscriber, after the write has already been applied.
  Reads that expected the string should render it with CONFIG GET.

- **BREAKING** The two socketless clients now decode maps, doubles, big
  numbers and booleans according to the protocol the connection negotiated
  ([#414]). They used to decode a map to an object, and those three scalars to
  their RESP3 JS types, whatever the protocol. Affected: `createInMemoryClient()`'s
  `command()`, and on `createNodeRedisMock()` the raw paths — `sendCommand()`,
  `eval()` and `multi().addCommand(…).exec()`. Both clients start on RESP2, so
  on a connection that never sends `HELLO 3` the visible replies change:

  ```
  HGETALL / CONFIG GET                 { f1: 'v1' }   -> ['f1', 'v1']
  XREAD                                { s: […] }     -> [['s', […]]]
  ZSCORE / ZINCRBY                     2.5            -> '2.5'
  ZRANGE … WITHSCORES                  ['a', 1]       -> ['a', '1']
  big number (Lua)                     12345678n      -> '12345678'
  boolean (Lua, under redis.setresp(3)) true / false  -> 1 / 0
  ```

  The `WITHSCORES` row was already flat at RESP2 ([#408] made the pair shape
  protocol-dependent); only its scores change. This is what real node-redis
  returns on the same paths, which the old shapes contradicted at RESP2. Two
  ways forward for a caller that wants the object and number shapes back: send
  `HELLO 3` on the connection (a real RESP3 client is what produces them), or,
  on the node-redis facade, use the curated method — `hGetAll()` still returns
  an object at both protocols, because node-redis' own `transformReply` builds
  it from the flat array. `createIoredisMock()` drives the real RESP2-only
  `ioredis` and is unaffected by this entry.

- **BREAKING** `createNodeRedisMock()` (standalone and cluster) now starts on
  the protocol the installed node-redis negotiates by default, not always on
  RESP2 ([#489]). On node-redis 6 that is RESP3, the protocol a
  `createClient()` with no `RESP` option gets from its connect-time `HELLO 3`
  (node-redis 6 exports `DEFAULT_RESP = 3`). Without `redis` installed the
  facade also uses RESP3, as it models v6 elsewhere. On node-redis 4 and 5,
  which default to RESP2, nothing changes. The raw paths of a default facade
  therefore now return the RESP3 column of the [#414] entry above: `HGETALL`
  through `sendCommand()` is `{ f1: 'v1' }`, `ZSCORE` is `2.5`. To keep the
  RESP2 shapes, pass the new `RESP: 2` option, as you would to node-redis:

  ```
  await createNodeRedisMock()              -> await createNodeRedisMock({ RESP: 2 })
  ```

  The curated methods (`hGetAll()`, `zRange()`, …) return the same values at
  both protocols and are unaffected.

- **BREAKING (`/core`)** `Resp2CommandDecoder` is now pull-based, and its
  constructor requires the live bulk-length limit ([#431]). Two breaks to the
  exported class:

  1. `push(chunk)` only buffers and returns `void`; it no longer returns
     `{ frames, error }`. Frames are taken one at a time from the new `next()`,
     which returns a `Resp2CommandFrame`, or `null` when more bytes are needed,
     and **throws** the `Resp2ParseError` instead of returning it. The decoder
     is terminal after that throw: every later `next()` re-throws the same
     error and `push()` is ignored, because a RESP stream cannot be
     resynchronised mid-frame.
  2. `new Resp2CommandDecoder()` with no argument now throws
     `TypeError: Cannot read properties of undefined (reading 'maxBulkLength')`.
     Pass `{ maxBulkLength: () => bigint }` — the `proto-max-bulk-len` in force,
     read on every bulk header so a `CONFIG SET` applies to the next frame.

  ```ts
  // before
  const decoder = new Resp2CommandDecoder()
  const { frames, error } = decoder.push(chunk)
  for (const frame of frames) handle(frame)
  if (error) fail(error)

  // after
  const decoder = new Resp2CommandDecoder({
    maxBulkLength: () => server.protoMaxBulkLen, // 536870912n is Redis' default
  })
  decoder.push(chunk)
  try {
    for (let frame; (frame = decoder.next()); ) handle(frame)
  } catch (error) {
    if (!(error instanceof Resp2ParseError)) throw error
    fail(error) // terminal: report it and close the connection
  }
  ```

  Pulling one frame at a time is what makes the limit live: the session runs
  each command before framing the next, so a pipelined
  `CONFIG SET proto-max-bulk-len` governs the frames behind it even when they
  arrived in the same read. Only direct users of the decoder are affected;
  `Resp2SessionAdapter`, `attachSession` and the servers built on them are
  migrated and keep their signatures.

  `Resp2ParseError` gains a `messageBytes` field and an optional second
  constructor argument carrying the error text as raw bytes. This is additive:
  existing callers of `new Resp2ParseError(message)` are unaffected.

- **BREAKING (`/core`)** One `SerialTurnQueue` per server instead of per
  database ([#369]). `RedisDatabase.turnQueue` is gone; the queue is now
  `RedisServerState.turnQueue`, and every command on every database, the
  active-expiry sweep (one turn per tick for all databases) and seeding take
  their turn from it. Sessions on different databases of the same server now
  serialize against each other, as they do on single-threaded Redis — the mock
  previously let them run in parallel. Cluster nodes each keep their own queue.
  Code that held `state.getDatabase(n).turnQueue` to fence a database should
  hold `state.turnQueue` instead. Blocking commands still release the turn
  while parked.

- **BREAKING (`/core`)** `RedisMutationEvent` changed shape ([#379], [#486]):

  - It has a new `notify` variant (`{ type: 'notify', database, key,
    valueType }`): a keyspace notification with no modified-key signal, as in
    real Redis where `notifyKeyspaceEvent` and `signalModifiedKey` are
    independent. It is emitted for in-place stream consumer-group / last-id
    changes and for the removal (`hdel`, `lpop`, ...) that empties a collection,
    just before its `delete`. `RedisMutationBus` delivers it to `subscribe()`
    listeners only, never to `subscribeKey()` ones (WATCH, blocked clients).
    An exhaustive `switch (event.type)` stops type-checking. A non-exhaustive
    listener must ignore `notify` rather than treat it as a write: it carries no
    value, and a replica applying it would have nothing to apply.
  - Every variant gained an optional `command`: the name of the command it was
    emitted on behalf of (see `RedisDatabase.withOrigin` above).
  - `write` events now carry a required `valueType`, so code that constructs
    them (tests, custom buses) must set it.
  - A delivered `write` event's `value` is now a lazy getter. Each listener's
    copy is cloned from the key's *live* value on the listener's first read,
    instead of being cloned for every listener up front, which made filling a
    collection one element at a time quadratic. A listener that needs the value
    as of that write must read it synchronously, during dispatch. Read after a
    later mutation, it shows the later state. `{ ...event }` inside the listener
    takes such a snapshot.

- **BREAKING (`/core`)** `CommandPlan` is now a discriminated union: a
  normal plan has `args`, and a command queued inside MULTI whose own argument
  parsing failed has `args: undefined` and a `deferredError`, the error its
  EXEC slot answers, raised after the policy chain. A custom
  `ExecutionPolicy` that reads `plan.args` must check `plan.deferredError`
  first. With a typed `CommandPlan<TArgs>` TypeScript narrows `args` on that
  check, but a policy that casts the untyped plan's args (`(plan.args as
  Foo).x`) still compiles without it and fails at runtime. That plan's `keys`
  are the ones Redis would route by. `CommandCapabilities.clusterMode` gained a third value,
  `'multiDbOnly'` (MOVE: refused in a cluster unless it has databases, as a
  Valkey 9 cluster does), so an exhaustive `switch` over it stops
  type-checking; `'forbidden'` still means refused outright.

- One profile-aware source says which commands a server flags may-replicate
  ([#568]), shared by the MONITOR client's keyspace refusal and the
  read-only script check (`mayReplicate` in
  `src/core/compatibility/may-replicate.ts`). No reply changes. For
  `js-redis-server/core` users, additions only: `CommandExecutor.plan()` takes
  an optional `{ inScript }`, `ParseContext` has optional `rawCommand` /
  `inScript`, and `RedisExecutionContext` has an optional `scriptDatabase`
  (the database a running script selected, [#566]).

### Added

- **`/core`** New `FeatureId` gates for the per-version `CLIENT LIST` /
  `CLIENT INFO` fields and the `INFO keyspace` line ([#496], [#32]):
  `client.list.redis7-fields`, `client.list.watch`, `client.list.io-thread`,
  `client.list.net-stats`, `client.list.capa`, `info.keyspace.subexpiry` and
  `info.keyspace.volatile-items`. `RedisClientSession` gains optional
  `localAddress`, `fd`, `lastCommand`, `lastInteractionMs`,
  `queuedCommandCount` and `watchedKeyCount` (`ClientSession` implements
  them; `ClientSessionOptions` and `AttachSessionOptions` take `localAddress`
  and `fd`), `CommandExecutor` gains `lookupCommandName(rawCommand, rawArgs)`
  and `RedisDatabase` gains `keyspaceStats()`.
- **`/core`** `ExecutionPolicy` takes an optional `rejectsBeforeCall` flag
  ([#456]): set it when every short-circuit of the policy stands for a
  rejection real Redis makes in `processCommand`, and the executor keeps the
  refused command off the MONITOR feed. New `FeatureId`
  `error.replica-keyspace-wording`.

- **`/core`** A `CommandDefinition` can declare `rawKeys(argv)`, its getkeys
  procedure: the keys it finds in the raw arguments, each with its flags
  (`KeyWithFlags`, now exported), for commands whose keys the key specs or
  the legacy key range cannot express. It routes a queued command whose
  parser failed and answers `COMMAND GETKEYS` / `GETKEYSANDFLAGS` when the
  key specs cannot.

- `PubSubKind` (`'channel' | 'shard' | 'pattern'`) is exported from `/core`,
  because it appears in the signature of the published `RedisClientSession`
  interface and declaration emit requires it ([#376]).

- `createNodeRedisMock()` takes node-redis' `RESP: 2 | 3` client option, for
  the standalone and the cluster facade ([#489]). `NodeRedisMockClient`'s
  `duplicate()` copies it, and, like node-redis' `duplicate(overrides)`,
  takes `{ RESP }` to override it (an explicit `RESP: undefined` falls back
  to node-redis' default). The facade also gains
  `zRangeWithScores(key, min, max, options)`, which returns node-redis'
  `{ value, score }` members at both protocols ([#488]). New exported types:
  `NodeRedisMockClientOptions`, `NodeRedisRespVersion`,
  `NodeRedisZRangeOptions`.

- Development only (not in the package): `npm run clean:redis` and the
  `test:integration:real*` scripts take a run lock on the real-backend stack
  before they flush it ([#542]). A second run against a stack another run
  is using now exits non-zero before it flushes anything, and names the fix
  (a private stack), instead of wiping the first run's keys mid-test. The
  lock is a named client connection on every endpoint, so the suites' own
  `FLUSHALL`s do not drop it and a crashed run releases it at once. The
  `test:integration:real*` scripts hold it until the test run exits.
- `CLIENT PAUSE timeout [WRITE|ALL]` and `CLIENT UNPAUSE` (#250), with real
  semantics: the pause is server-wide and postpones, rather than refuses, the
  commands of every client but a MONITOR connection until the timeout or
  UNPAUSE. `WRITE` holds back write and may-replicate commands (`SET`,
  `PUBLISH`, `EVAL`, `PFCOUNT`, on 6.2 `SCRIPT`) and an `EXEC` whose
  transaction queued one; `ALL` (the default) holds back every command,
  `CLIENT UNPAUSE` included, while commands refused earlier (wrong arity,
  unknown command, NOAUTH) are still answered at once. A second pause keeps
  the later end time and the stricter mode. The mode is checked before the
  timeout (`CLIENT PAUSE mode must be WRITE or ALL`); an end time past
  `LLONG_MAX` is `timeout is out of range` from Redis 7.2 / Valkey 7.2 and a
  no-op `+OK` before; Valkey 8.1+ ignores arguments after the mode.
- `CLIENT REPLY ON|OFF|SKIP` (#251): `OFF` drops every reply, refused
  commands included, until `CLIENT REPLY ON`; `SKIP` drops exactly the next
  command's reply (and does nothing while `OFF`); `RESET` turns replies back
  on but does not cancel a skip already armed for it. Pushes are still
  delivered. Known gap: inside `EXEC` real Redis writes nothing for a queued
  `OFF` / `SKIP` (the array comes one element short) and drops what follows
  an `OFF`; here their slot reads `+OK` and an `OFF` drops the whole reply.
- `CLIENT NO-TOUCH ON|OFF` (#251) on Redis 7.2+ / Valkey 7.2+: a per-connection
  flag shown as `T` in `CLIENT INFO` / `CLIENT LIST` and cleared by `RESET`
  (there is no LRU/LFU state for it to protect).

- **`/core`** New `FeatureId` gates `error.subscribed-context-wording`
  (the 7.0 subscribed-mode refusal),
  `notify.keyspace.keymiss-store-sources` (7.0's read lookups of store
  sources) and `notify.keyspace.keymiss-hgetex` (Valkey 9.0's read lookup in
  `HGETEX`), and a `subscribedContext` factory on `errors` ([#514]).
  **BREAKING** for `RedisDatabase.subscribe` listeners that switch over
  every `RedisMutationEvent` type: the union gains the notification-only
  `new` and `keymiss` events (they never reach per-key listeners), and
  `RedisDatabase` gains `announceNew` / `announceKeyMiss` and the
  `announceNew` `SetOptions` flag ([#514]).

### Fixed

- A key whose first hash tag is empty now hashes to the slot real Redis uses
  ([#88]). The hash tag is what lies between the first `{` and the first `}`
  after it; when that is empty, the whole key is hashed. So `{}{foo}` is
  slot 2263 on every supported Redis and Valkey version; the server used to
  put it in slot 13308. That slot came from the `cluster-key-slot` package,
  which keeps scanning after an empty `{}` and hashes `{foo`. The
  server now uses its own port of Redis's `keyHashSlot()`, and
  `cluster-key-slot` is no longer a runtime dependency.
  - ioredis and node-redis still route with `cluster-key-slot`, so they send
    such a key to the master owning the package's slot, which now answers
    `-MOVED` like a real cluster does. ioredis follows the redirect.
    node-redis looks the slot up again after each `-MOVED`, reaches the same
    wrong master every time, and fails with the `-MOVED` error once it runs
    out of redirections. Keys whose two slots fall on the same master are
    unaffected.
  - The socketless node-redis cluster facade (`createNodeRedisMock`) routes
    by the server's slot, so it does not reproduce that node-redis failure.
- A standalone server now has `CLUSTER`, `READONLY` and `READWRITE`, as a
  real `cluster-enabled no` server does ([#537]). They used to be unknown
  commands outside cluster mode. Now `COMMAND`, `COMMAND COUNT`,
  `COMMAND INFO` and `COMMAND GETKEYS` list and describe them from the real
  command table. `CLUSTER <subcommand>` answers `ERR This instance has
  cluster support disabled`. From Redis 7.0 / Valkey 7.2, an unknown
  subcommand gets `unknown subcommand '<name>'. Try CLUSTER HELP.` instead,
  and a wrong argument count gets the `cluster|<sub>` arity error. Redis 6.2
  answers the disabled error for both. `READONLY` is refused the same way
  until Valkey 8.0, which answers `+OK`. `READWRITE` answers `+OK` on 6.2
  and Valkey 8.0+ and is refused on Redis 7.0+ / Valkey 7.2. Two new gates
  carry this: `cluster.standalone-readwrite-refused` and
  `cluster.standalone-readonly-allowed`. Cluster nodes are unchanged. An
  `extraCommands` entry named `cluster`, `readonly` or `readwrite` replaces
  the standalone one in `createRedisCommandRegistry` /
  `createRedisCommandExecutor`.
- Scripts may call the commands real Redis lets them call ([#500]). The
  `noscript` refusal used the mock's own flags, which refused `SPOP`,
  `SRANDMEMBER` and `HRANDFIELD` and every blocking pop on every profile. It
  now reads the real command table of the profile's version, so those three
  run from scripts everywhere, `BLPOP` / `BRPOP` / `BLMOVE` / `BZPOPMIN` /
  `BZPOPMAX` run from 7.2 (6.2 and 7.0 still refuse them) and `BLMPOP` /
  `BZMPOP` from 7.0. A blocking command called from a script never blocks, as
  under real Redis's `CLIENT_DENY_BLOCKING`: with nothing to pop it answers
  its timeout reply at once, even with timeout 0, where it used to fail with
  `... cannot run asynchronously from scripts`. The command-table arity is
  checked before the refusal, as before (`redis.pcall('CLIENT','GETNAME','x')`
  is the arity error on 7.0+). Checked against redis-server 7.0.15 and the
  6.2.14, 7.2.4, 8.0.6 and valkey 9.0.0 sources. The profile tests now also
  pin the `xinfo|help` / `xgroup|help` arity error from scripts ([#492]).
- The RESP2 request decoder frames requests the way Redis'
  `processInputBuffer` does ([#505]):
  - Inline requests are split like `sdssplitargs`, byte for byte. A `\r`
    inside the line separates arguments, and `\v` / `\f` are skipped between
    arguments but kept inside one. A quote opens a quoted section anywhere in
    an argument (`foo"bar baz"` is `foobar baz`), and single quotes take no
    escape but `\'`. Non-ASCII bytes are no longer re-encoded as UTF-8. On
    `valkey-9.0` an argument continues past a closing quote (`"a"b` is `ab`),
    under the new gate `protocol.inline-adjacent-quotes`.
  - The 64KB cap now also bounds a multibulk request's header lines. With no
    CR in sight, a `*<count>` line is refused with `Protocol error: too big
    mbulk count string` and a `$<length>` line with `Protocol error: too big
    bulk count string`. They used to buffer without limit.
  - A header line ends at its first CR, and the byte after it is skipped
    unchecked. The element's `$` is checked only once its line is complete,
    so `*1\r\nX` waits instead of failing at once. A NUL byte before the CR
    hides it, as with Redis' `strchr`, so the request waits (and trips the
    cap). Valkey 8.1+ scans past it (new gate
    `protocol.header-scan-past-nul`).
  - Parsing is incremental. The decoder keeps its place in a partly received
    multibulk instead of re-parsing it from the first byte on every chunk, and
    no longer copies the whole buffer on each read. A 200,000-element request
    in 16KB chunks took about 22 s and now takes about 0.3 s
    (`scripts/bench-resp2-decoder.ts`).
- On the `valkey-8.0` and `valkey-9.0` profiles, a deadline that is already
  past now behaves as it does on Valkey ([#527]). Before, every profile
  followed Redis. With `notify-keyspace-events KEA`, keyevent channel shown:

  ```
  SET k v EXAT 1   (k absent)
    redis 6.2-8.0, valkey 7.2:  set k | expire k   (then expired k on access)
    valkey 8.0, 9.0:            nothing; k is never created
  SET k w EXAT 1   (k exists)
    redis 6.2-8.0, valkey 7.2:  set k | expire k   (then expired k on access)
    valkey 8.0:                 del k
    valkey 9.0:                 expired k
  EXPIREAT k 1 / PEXPIRE k -5 / GETEX k EXAT 1   (k exists)
    redis 6.2-8.0, valkey 7.2-8.0:  del k
    valkey 9.0:                     expired k
  ```

  SET still replies `OK` (or the old value with `GET`), and the EXPIRE family
  still replies `1`. Valkey 9.0's `expired` belongs to the `x` class, not
  `g`. Deleting an existing key dirties a `WATCH` on it; a SET that creates
  nothing leaves a `WATCH` clean. Two members are added to `FeatureId`:
  `set.past-deadline-deletes` (Valkey 8.0+) and
  `notify.past-deadline-expired-event` (Valkey 8.1+, from the Valkey 8.1.0
  source). `RedisDatabase.expireNow(key)` deletes a key as an expiry (an
  `evict` mutation).

- `INFO clients` reports `blocked_clients` as the number of clients parked
  in a blocking command (`BLPOP`, `BLMOVE`, `BZPOPMIN`, `XREAD BLOCK`, ...)
  instead of a fixed 0 ([#496]). The blocking FIFO integration suites poll it
  instead of sleeping 80 ms per waiter.

- A client that hangs up while parked in a blocking command is freed at once,
  as real Redis frees it ([#496]). Its session used to stay in `CLIENT LIST`
  until the key it waited on was written, because the connection stopped
  reading the socket while a command ran, so the client's EOF was never seen.
  The connection now keeps reading while a command is parked (Redis likewise
  keeps reading a blocked client and only stops parsing its input), and an
  EOF then aborts the wait. Commands read before the EOF still run and are
  answered; a blocking one among them is aborted when it parks.

- `CLIENT INFO` / `CLIENT LIST` lines match real Redis field for field
  ([#496]). Each profile prints its version's fields in its order (`db` after
  `flags`; 6.2 has no `ssub`, `multi-mem`, `rbs`, `rbp` or `resp`; `lib-name`
  / `lib-ver` are always printed from 7.2; `watch` from Redis 7.4 / Valkey
  8.0; `io-thread` on Redis 8.0; `tot-net-in` / `tot-net-out` / `tot-cmds` on
  Valkey; `capa` on Valkey 9.0). `laddr` is the server's listening address
  (it was always `:6379`), `fd` the socket's descriptor (it was 0; `-1` on the
  in-process transport, Redis's spelling for no socket), and `cmd` the
  client's last command by its command-table name, recorded at lookup:
  `client|info` from 7.0 (it was always `client`), `NULL` after an unknown
  command or subcommand. `flags` shows `O` (MONITOR), `x` (MULTI, still set
  while EXEC runs the queue), `b` (blocked), `d` (a WATCHed key changed) and
  `r` (READONLY) and no longer prefixes `e` with `N`; `multi` counts the
  queued commands (also while EXEC runs them), `watch` the WATCHed keys, and
  `idle` the seconds since the last command. Verified against redis-server
  7.0.15 and the other versions' `catClientInfoString`.

- `INFO keyspace` reports `expires` (keys with a TTL) and `avg_ttl` (their
  mean remaining TTL in milliseconds) instead of 0 ([#32]). Real Redis's
  `avg_ttl` is an estimate its active-expire cycle samples; the mock reports
  the exact mean it converges to. Redis 7.4+ profiles add `subexpiry=` and
  Valkey 9.0 `keys_with_volatile_items=` (hashes with field TTLs), as those
  versions do.

- MONITOR stamps `EVAL`, `EVALSHA`, `FCALL` and their `_RO` forms when they
  are dispatched, not after the script ran ([#433]). Real Redis feeds these
  from inside the command, before the script runs (the reason the real
  command table flags exactly them `skip_monitor`), so their line read later
  than the `[0 lua]` lines it produced; it now reads no later, on every
  profile. The line also carries the database selected at dispatch. Every
  other command is still stamped after it ran, as `call()` does.

- A MONITOR connection's own commands behave as in real Redis ([#456]). The
  connection is fed its own command's line, right after the reply (it used
  to see only other connections' commands); `QUIT` still closes with just
  `+OK`. And since Redis treats a monitor as a replica, any command flagged
  readonly, write or may_replicate (`GET`, `SET`, `KEYS`, `DBSIZE`,
  `PUBLISH`, `EVAL`, `FCALL`, ...) is refused with `ERR Replica can't
  interact with the keyspace` (6.2: `interract`, its spelling; gate
  `error.replica-keyspace-wording`) and not fed, while `PING`, `ECHO`,
  `SELECT`, `CLIENT`, `INFO`, `MULTI` and the like still run. The flags are
  the resolved `container|subcommand` entry's from 7.0 (`SCRIPT EXISTS` runs,
  `XINFO STREAM` is refused); on 6.2 the container's (`SCRIPT` is refused
  whole). A subcommand this server does not implement is never refused
  (`CLIENT TRACKINGINFO` gets CLIENT's unknown-subcommand reply). The refusal
  comes after the arity check and before the command's own argument errors,
  so `SET k v EX 0`, `EXPIRE k abc` and `SCAN x` are refused too, and a
  non-keyspace command's argument error (`SELECT abc`) is fed like any other
  error. Other connections' lines that arrive before the reply is written
  wait behind it and the connection's own lines. Inside `MULTI` the refusal
  dirties the transaction, so `EXEC` answers `EXECABORT`. Captured from
  redis-server 7.0.15 and 7.2.1 and checked against the 6.2.14 - 8.0.0 and
  Valkey 8.0 / 9.0 sources.

- Commands that a policy refuses the way Redis's `processCommand` does
  (`NOAUTH`, the subscribed-context `Can't execute`, the monitor refusal
  above) are no longer fed to MONITOR: real Redis never reaches `call()` for
  them ([#456]).

- From 7.0 (and on Valkey) `EVAL`, `EVALSHA`, `EVAL_RO` and `EVALSHA_RO` run
  a script that opens with a `#!lua [flags=...]` shebang ([#536]). It used to
  be a compile error near `#`. The engine does not skip the shebang yet
  (fatal10110/lua-redis-wasm#98, tracked in [#540]), so the server hands it
  the body with the shebang line blanked: line numbers still count that line,
  and errors name the SHA of the script as sent. `EVAL` and `SCRIPT LOAD`
  check the shebang with Redis's errors and cache nothing when it is refused:
  `Invalid script shebang`, `Invalid engine in script shebang`, `Unexpected
  engine in script shebang: #!notlua`, `Unknown lua shebang option: name=x`
  and `Unexpected flag in script shebang: bogus`. Valkey 8.1+ reads the
  options first and looks the engine up by name, ignoring case, so `#!LUA`
  runs there and `#!notlua` is `Could not find scripting engine 'notlua'`
  (new gate `script.shebang-engine-lookup`). The flags are checked as in
  Redis's `scriptPrepareForRun`. `no-writes` refuses writes like `EVAL_RO`.
  Both now also refuse the commands Redis flags `may-replicate`, `PUBLISH`,
  `SPUBLISH` and `PFCOUNT` (`Write commands are not allowed from read-only
  scripts.`), as `FCALL_RO` and a `no-writes` function do; `EVAL_RO` used
  to run them. On a cluster node a shebang script, and any function, keeps
  to one slot: its declared keys' slot, else the slot of the first key a
  command touches, pins it, declared in `KEYS` or not, and a command on
  another slot fails with `Script attempted to access keys that do not hash
  to the same slot`. `allow-cross-slot-keys` lifts that; a script without a
  shebang is not checked, as before. `EVAL_RO` / `EVALSHA_RO` refuse a shebang script without `no-writes`
  (`Can not execute a script with write flag using *_ro command.`), and
  `EVAL_RO` still caches it. `no-cluster` refuses to run on a cluster node
  (`Can not run script on cluster, 'no-cluster' flag is set.`), for a
  function's `no-cluster` flag too. A function flagged `no-writes` now runs
  read-only under `FCALL` as well, not only under `FCALL_RO`. Known gaps:
  `allow-oom` and `allow-stale` are accepted but change nothing (no
  `maxmemory`, no stale replicas), and a `no-writes` script is still routed
  as a write command. Checked against redis-server 7.0.15 and 7.2.1 and the
  transcripts in the issue.

- `FUNCTION LOAD` compiles the library before registering it ([#538]). A
  library that is not valid Lua replies `-ERR Error compiling function:
  user_function:<line>: <Lua's message>`, counting the metadata line, and
  registers nothing; under `REPLACE` the old library stays. It used to reply
  `No functions registered`, or register the library. Errors now come in
  Redis's order: the metadata, then `Library '<name>' already exists`
  (before the code is compiled), then the compile error, then `No functions
  registered`. The metadata is only the first line, read as Redis's
  `functionExtractLibMetaData` reads it, with its errors: code that does not
  open with `#!` is `Missing library metadata`, even if a later line holds
  the metadata; a first line with no line feed (or a NUL before it) is
  `Invalid library metadata`, where it used to be `No functions registered`;
  and `Library name was not given`, `Invalid metadata value given: <part>`,
  `Invalid metadata value, name argument was given multiple times`, the
  library-name check and `Engine '<name>' not found` follow. The engine and
  `name=` ignore case. Checked against redis-server 7.0.15 and 7.2.1. Known gap: the library is not run while it
  loads, so a load-time error (`Error registering functions: ...`) is not
  reproduced.

- A Lua engine that faulted is replaced ([#539]). Since lua-redis-wasm 2.0
  an exception that escapes the WASM module (a `WasmFault`, an Emscripten
  abort, a trap) leaves the engine unusable, and every later `EVAL`,
  `EVALSHA`, `EVAL_RO`, `SCRIPT LOAD`, `FUNCTION LOAD` and `FCALL` on that
  server replied `-ERR LuaEngine is unusable: ...` until the process
  restarted. The command that hits the fault still gets an `ERR` reply; the
  next script command gets a fresh runtime, with the script cache and the
  function libraries kept. A runtime that failed to load is retried too.
  `RedisServerState.close()` now disposes the runtime. `/core`:
  `RedisLuaRuntime` gained `usable` and `dispose()`.

- The node-redis facade's `zRange(key, min, max, options)` no longer ignores
  its options ([#488]). It used to drop `BY`, `REV` and `LIMIT` and run a
  plain index range, so `zRange(key, 0, -1, { REV: true })` came back in
  ascending order and `zRange(key, 5, 2, { BY: 'SCORE', REV: true })` came
  back empty. It now builds the ZRANGE the way node-redis does: numeric bounds
  spelled as Redis parses them (`Infinity` becomes `+inf`), then `BYSCORE` /
  `BYLEX`, `REV` and `LIMIT offset count`. The replies match real node-redis
  against real Redis, including the server's errors (`LIMIT` without `BY`).

- The node-redis facade's pub/sub session now runs at the client's protocol
  ([#489]). It used to stay on RESP2 even after `HELLO 3` on the client, so
  `CLIENT LIST` reported the subscriber as `resp=2` where real node-redis
  reports `resp=3`. It also follows a `HELLO` sent while subscribed, straight
  away, as a RESP3 node-redis client's single connection does.

- Stream consumer-group error paths follow real Redis' order ([#507]).
  `XINFO STREAM` reads its `FULL [COUNT n]` options after the key, so a
  missing key is `no such key` (a string key `WRONGTYPE`) before any option
  error. `XGROUP CREATE` / `SETID` read their options, then check the key and
  group, then the argument count, then the id. Every `XGROUP` subcommand
  except `CREATE ... MKSTREAM` answers a missing key with `The XGROUP
  subcommand requires the key to exist...`, where `SETID`, `CREATECONSUMER`
  and `DELCONSUMER` used to answer NOGROUP and `DESTROY` `:0`. A missing
  group is `NOGROUP No such consumer group '<g>' for key name '<k>'`, XGROUP's
  own wording, which `XINFO CONSUMERS` now uses too. `ENTRIESREAD -1` is accepted (the "unknown" counter), a lower
  value is `value for ENTRIESREAD must be positive or -1`, and `SETID`
  takes `-` and `+` as ids. `XINFO STREAM ... FULL COUNT` treats a negative
  count as the default 10 and 0 as no limit, and `FULL` lists `entries`
  before `groups`.

- `XCLAIM` ignores a `LASTID` behind the group's last-delivered id instead of
  moving the group back, and `FORCE` adds a missing entry to the PEL as one
  delivery that the min-idle-time does not apply to (it used to start at 0
  deliveries and be skipped by any min-idle-time) ([#498]). `XAUTOCLAIM`
  examines at most `COUNT * 10` pending entries, counts deleted entries
  towards `COUNT` from 7.0, and returns the pending id after the last one
  examined as its cursor, as Redis does.

- The `redis-6.2` and `redis-7.0` profiles model three more version deltas
  ([#498], [#507]). New gate `stream.consumer-group-lag` (7.0): 6.2 has no
  `ENTRIESREAD` (its `XGROUP CREATE` takes exactly `MKSTREAM`, checked before
  the key), no `entries-read` / `lag` in `XINFO GROUPS` or `XINFO STREAM
  FULL`, and no `max-deleted-entry-id` / `entries-added` /
  `recorded-first-entry-id` in `XINFO STREAM`. The existing
  `stream.xautoclaim-deleted-ids` gate (7.0) now also covers `XCLAIM`: on 6.2
  it claims a deleted entry, replies nil for it and keeps it pending, and
  `XAUTOCLAIM COUNT` goes up to `LONG_MAX`, with `COUNT * 10` wrapping as a
  64-bit signed value, as in 6.2. New gate
  `stream.consumer-active-time` (7.2): before it `XINFO CONSUMERS` has no
  `inactive`, and `XREADGROUP` / `XCLAIM` / `XAUTOCLAIM` create a missing
  consumer only once they deliver or claim something (an `XREADGROUP`
  history read creates it even when nothing is pending).

- Keyspace notifications for writes that set a TTL, and for `MOVE` and
  `COPY … DB`, now match real Redis ([#380], [#445]). The sequences were checked
  on Redis 6.2, 7.0, 7.2, 7.4 and 8.0 and on Valkey 7.2, 8.0 and 9.0, and are
  the same on all of them except the past-deadline row (see below). With
  `notify-keyspace-events KEA`, keyevent channel shown (the keyspace channel
  carries the same event names):

  ```
  SET k v EX 100 / SETEX / PSETEX / SET ... PX|EXAT|PXAT
    real:   set k | expire k        before: set k
  GETEX k EX 100 (also PX / EXAT / PXAT)
    real:   expire k                before: getex k
  GETEX k EXAT 1 (a time already past; Redis 6.2-8.0, Valkey 7.2-8.0)
    real:   del k                   before: getex k, then expired k on access
  SELECT 1; SET k v; MOVE k 0
    real:   @1 move_from k | @0 move_to k        before: @1 del k
  SELECT 1; SET k v; COPY k c DB 0
    real:   @0 copy_to c                         before: (nothing)
  ```

  `SET ... KEEPTTL` publishes no `expire`, and neither does a TTL that
  `RENAME`, `MOVE` or `COPY` carries over. `expire`, `move_from`, `move_to` and
  `copy_to` belong to the generic class (`g`). `COPY … DB` naming the selected
  database publishes `copy_to` as well; before, it published nothing.
  `RedisDatabase.set` takes a new `SetOptions.expireEvent` flag, which follows
  the write with an `expire` mutation. On Valkey 8.0 and 9.0, a deadline that is
  already past behaves differently (Valkey 9.0 publishes `expired k` for the
  `GETEX` row); see the [#527] entry above.

- `SET … EX|PX` and `GETEX … EX|PX` queued in `MULTI` count the TTL from
  `EXEC`, as real Redis does, not from the moment they were queued. Before, a
  transaction run later than the TTL made `SET` publish `expired` and lose the
  key at once, and made `GETEX` publish `del` and delete it. Only `GETEX …
  EXAT|PXAT` with a time already past deletes the key.

- A script that is not valid Lua replies `-ERR Error compiling script (new
  function): user_script:1: unexpected symbol near '+'` on every profile, as
  Redis does, instead of a runtime error with the abort decoration ([#502]).
  `SCRIPT LOAD` compiles the script first and refuses invalid Lua with the
  same error (it returned a SHA), and neither `EVAL` nor `SCRIPT LOAD` caches
  a script that does not compile. From 7.0 (and on Valkey) the check skips a
  leading `#!lua` shebang line, keeping its line feed, so `SCRIPT LOAD
  "#!lua\nreturn 1"` still returns the SHA (new gate `script.shebang`; the
  shebang itself and `EVAL` of a shebang script are covered by the [#536]
  entry above). `/core`: `RedisLuaRuntime.compile(script)` returns
  the compile error or `null`.

- On `redis-6.2` a `redis.pcall` rejected by the scripting layer (an unknown
  or not-allowed command, wrong arity, no command) carries the calling line,
  `-@user_script: 2: Unknown Redis command called from Lua script`, and
  `=[C]: -1: ` when called through the global `pcall`, as in Redis 6.2
  ([#503], [#492]).

- Scripts have the `redis.*` members the engine leaves to the host
  ([#502]): `REPL_NONE` / `REPL_AOF` / `REPL_SLAVE` / `REPL_REPLICA` /
  `REPL_ALL`, `set_repl()` (a no-op), `replicate_commands()` (`true`) and the
  debugger hooks `breakpoint()` / `debug()` on every version, and from 7.0
  `REDIS_VERSION` / `REDIS_VERSION_NUM` (new gate
  `script.redis-version-props`). Valkey reports `7.2.4` there, like its
  INFO, plus `SERVER_NAME`, `VALKEY_VERSION` and `VALKEY_VERSION_NUM`.
  Known gaps ([#540]): `set_repl` does not check its argument, and on 6.2
  `replicate_commands()` returns `true` even after the script has written,
  where Redis 6.2 returns `false`. `acl_check_cmd` (7.0+) is not provided.

- A Valkey 7.2 profile (`{ flavor: 'valkey', version: '7.2.x' }`) gets
  Valkey 7.2's Lua sandbox: Redis 7.2's (no `os`, `Invalid debug level.`,
  `Lua redis lib command arguments ...`) with the `server` alias. It used to
  get Valkey 8.0's.

- `EVALSHA` of an uncached script replies `-NOSCRIPT No matching script.` on
  Valkey 8.0+, which dropped ` Please use EVAL.` (new gate
  `script.noscript-short-wording`).

- `COMMAND` / `COMMAND INFO` report every command's flags, ACL categories,
  tips and key specs as the real server of the profile's version does
  ([#494]). They come from a command table captured from redis-server
  6.2.24, 7.0.15, 7.2.4, 7.4.4, 8.0.6 and valkey 8.0.11 / 9.0.6
  (`src/core/compatibility/command-table.ts`, regenerated by
  `scripts/capture-command-table.ts`); most commands used to answer flags
  and categories guessed from their behaviour flags (`PING`: `readonly fast
  subscribed`, `@read @fast`; real: `fast`, `@fast @connection`), no tips and
  no key specs. The reply types match too: flags, categories and key-spec
  flags are status strings in sets (they were bulk strings in arrays), tips
  a set, key specs maps, and an entry without subcommands ends in an empty
  set on Redis and an empty array on Valkey; RESP2 output changes only from
  bulk to status strings. A command the real table does not know (for
  example one added with `extraCommands` under a new name) still reports what
  its `introspection` declares. The cluster-mode commands (`CLUSTER` and its
  subcommands, `READONLY`, `READWRITE`) read the table too (`READONLY`:
  `loading stale fast`, `@fast @connection`; it was `readonly fast`, `@read
  @fast`). The metadata is the captured patch release's: the `redis-6.2`
  preset (6.2.14) reports 6.2.24's `denyoom` on `SUBSCRIBE` / `PSUBSCRIBE`,
  and the `valkey-8.0` / `valkey-9.0` presets (8.0.0 / 9.0.0) answer as
  8.0.11 / 9.0.6, whose entries end in `*0` where 8.0.0, 9.0.0 and 9.0.1
  still send `~0`.
- `COMMAND GETKEYS` / `GETKEYSANDFLAGS` find keys through those real key
  specs ([#493], [#494]), so a key's flags are its real spec's (`LPUSH k v`:
  `RW insert`, it was `RW access update`) and a command is no longer parsed
  to find its keys. `BITFIELD` and `SORT_RO` gained Redis's getkeys
  procedures, which their specs defer to (`BITFIELD k GET u8 0` is `RO
  access`).
- On the `redis-6.2` profile `COMMAND` behaves like 6.2's ([#494]): no `QUIT`
  entry (`COMMAND INFO quit` is nil, `COMMAND GETKEYS QUIT` an invalid
  command), no `COMMAND LIST`, a bare `COMMAND INFO` answers an empty array,
  and a wrong argument count (`COMMAND GETKEYS`, `COMMAND COUNT x`) answers
  `Unknown subcommand or wrong number of arguments for 'GETKEYS'. Try
  COMMAND HELP.` instead of the 7.0 per-subcommand arity error.
- `COMMAND HELP` returns real Redis's text as status lines, per profile: 6.2's
  shorter list, `Print this help.` from 7.2, and no "Redis" on Valkey 8.0+.
  It used to be bulk strings with a LIST line on every profile. New gates
  `command.list`, `command.help-valkey-wording` and
  `command.info-subcommands-array`.

- Importing the package no longer throws in a browser ([#499]).
  `src/core/clock.ts` called `process.hrtime.bigint()` at module load, and
  browser `process` polyfills have no `hrtime`. The clock now uses
  `process.hrtime.bigint()` when it exists and falls back to
  `performance.now()`, then `Date.now()`. MONITOR timestamps in Node still
  have microsecond resolution. The browser demo's `process-shim.ts`, which
  patched `hrtime` in for the demo only, is gone.

- `HSCAN ... NOVALUES` is accepted on the `valkey-8.0` profile ([#214]). The
  `hscan.novalues` gate said Valkey 9.0, but valkey-server 8.0.0 already
  takes it (7.2.14 refuses it). Before the gate (Redis 6.2 - 7.2), `NOVALUES`
  on SCAN / SSCAN / ZSCAN is now `syntax error`, the same as any unknown
  option. It used to be `NOVALUES option can only be used in HSCAN`, which
  those versions never send.

- HSCAN / SSCAN / ZSCAN parse their options after the key lookup, as Redis
  does ([#214]). A missing key answers the empty scan reply whatever follows
  the cursor (`HSCAN missing 0 COUNT 0`, `SSCAN missing 0 NOVALUES`), and a
  key of the wrong type answers WRONGTYPE before any option error. The cursor
  is still checked first. An option missing its value (`HSCAN h 0 MATCH`,
  `SCAN 0 COUNT`) is `syntax error` instead of `wrong number of arguments`.

- `COMMAND` / `COMMAND INFO` report each command's real arity and
  first/last/step key positions ([#370]); most commands used to answer arity
  -1 and `0 0 0`. The version-dependent ones follow the profile: `EXPIRE`
  family and `XSETID` are arity 3 before 7.0, `ZRANK`/`ZREVRANK` 3 before
  7.2, `COMMAND GETKEYS`/`GETKEYSANDFLAGS` -4 on 7.0. The parsers enforce the
  same arity, so `ZRANK ... WITHSCORE` before 7.2, `XSETID` options on 6.2
  and any extra `EXPIRE` token on 6.2 are `wrong number of arguments`.
  `GEOPOS`/`GEOHASH` accept a key with no members and `QUIT` ignores extra
  arguments, as in Redis.

- The unknown-command error echoes the command name and args the way real
  Redis does ([#384]). Real Redis formats it with C `printf`
  (`'%.128s'` for the name, then `'%.*s' ` per arg against a 128-byte budget),
  so the name and args are now echoed as raw bytes instead of hex-dumping any
  non-printable one, each is cut at its first NUL, the name is cut at 128
  bytes, and the args stop when their 128-byte budget is spent (the last one
  cut to what is left, possibly mid UTF-8 sequence) rather than at 61 chars
  plus `...` per arg. On the `redis-6.2` profile the reply takes 6.2's form
  (new gate `error.unknown-command-wording`): backtick quotes, `, ` between
  args and no cap on the name. The separator counts against the same budget,
  so 6.2 echoes fewer args.

- On the `redis-6.2` profile, errors the scripting layer raises itself (an
  unknown or not-allowed command, wrong arity, no command, a non-string
  argument) use 6.2's wording, for example `Unknown Redis command called from
  Lua script`, with no `ERR` code. A `redis.call` abort also gets 6.2's inner
  `@user_script: <line>: ` position, byte for byte against redis-server
  6.2.24. A `redis.pcall` rejection gets the same position as an error reply
  ([#503]). Only an argument count the command
  table rejects gets the scripting layer's arity error, and it now comes
  before the noscript / read-only checks, as in Redis. A count the table
  accepts but the command refuses (`HSET h f v x`, an odd `MSET`) returns the
  command's own error, `ERR` code included, on every profile ([#492]). On
  `redis-6.2` that error reads `wrong number of arguments for MSET` for
  `MSET` / `MSETNX` and `wrong number of arguments for XADD` for `XADD` with
  an odd or empty field/value tail (`XADD s MAXLEN 10 *`) (new gate
  `error.odd-pairs-arity-wording`).

- A script call whose argument count the command table rejects answers the
  scripting layer's arity error on Redis 7.0+ and Valkey too: `Wrong number of
  args calling Redis command from script`, without `Redis` on Valkey 8.0+
  ([#492]). It used to pass the command's own `wrong number of arguments for
  '<cmd>' command` through. Valkey 8.0+ also words the other script-level
  errors its own way (`Please specify at least one argument for this call`,
  `Command arguments must be strings or integers`), and Valkey 9.0 refuses a
  `noscript` command with `This Valkey command is not allowed from script`
  (new gate `script.not-allowed-valkey-wording`).

- MULTI queues a command whose own argument checks fail (`MSET a b c`,
  `HSET h f v x`, `SET k v BOGUS`, `INCRBY k x`, ...) and reports the error in
  that command's slot of EXEC's reply, as Redis does; the rest of the
  transaction runs. Only an unknown command or subcommand, or an argument
  count the command table rejects, is still refused at queue time and aborts
  EXEC with `-EXECABORT`. Previously every parse error aborted the
  transaction.

  The command-table arity is checked at lookup for every caller (a client,
  MULTI, a script), as Redis's `processCommand` does, against the entry lookup
  resolves to: from 7.0 the subcommand's own entry for every container
  (`CLIENT REPLY` is `wrong number of arguments for 'client|reply' command`,
  `FUNCTION DUMP x` is `... for 'function|dump' command`; also real
  subcommands this server does not implement, such as `client|pause`),
  otherwise the command's own (`XREAD COUNT` is `wrong number of arguments for
  'xread' command` before XREAD's option parser runs). 6.2 has no subcommand
  entries, so there the check is always against the command's own entry; it
  now runs at lookup on 6.2 too, with the same replies as before.

  What clients see changes accordingly:

  ```
  MULTI; SET a 1; MSET b v c; EXEC
    ioredis     multi().exec() used to reject with EXECABORT; it now resolves
                [[null, 'OK'], [SimpleError("ERR wrong number of arguments
                for 'mset' command"), null]]
    node-redis  multi().exec() used to reject with EXECABORT; it now rejects
                with MultiErrorReply, errorIndexes [1], .replies holding the
                OK and the error
  ```

  In a cluster such a command is routed by the keys Redis's
  `getKeysFromCommand` finds in the raw arguments, without running the
  command's parser: the command's getkeys procedure where Redis has one
  (numkeys commands read the count like `atoi`, so `ZUNIONSTORE d 2abc a b` is
  a `CROSSSLOT` and `EVAL s 1x a` a `MOVED`; `XREAD`/`XREADGROUP` find no keys
  for an odd tail or an unknown option, so `XREAD STREAMS a b 0` and
  `XREAD BOGUS STREAMS a 0` are queued on any node and answer their
  `Unbalanced ...` / `syntax error` at EXEC; `GEORADIUS*` add the `STORE`
  destination), otherwise the legacy first/last/step key range of the entry
  lookup resolved (from 7.0 `xinfo|stream`, so `XINFO STREAM a x` is a
  `MOVED`; on 6.2 the container's own 2,2,1). A numkeys past the end of the
  command (`ZUNIONSTORE a 5 b`) leaves it keyless. `SELECT 1` inside a
  cluster MULTI is queued too, and its `SELECT is not allowed in cluster
  mode` fills its EXEC slot; `SELECT x` answers `value is not an integer or
  out of range` there instead of dropping the connection. `MOVE` is queued
  the same way and answers `MOVE is not allowed in cluster mode` at EXEC.

  `XREAD` / `XREADGROUP` parse their options as Redis does: `syntax error`
  for an unknown option, `value is not an integer or out of range` for a bad
  `COUNT`, the `timeout` errors for a bad `BLOCK`, the `NOACK` error from
  `XREAD`, and the `Unbalanced ...` wording of the emulated version (new gates
  `stream.xread-unbalanced-wording`, and `stream.xread-unbalanced-plus-wording`
  for the `'+'` XREAD's error lists from Redis 8.0.0; 7.4 accepts `+` but
  does not list it).

  `COMMAND INFO` now reports Redis's key specs for the movable-key commands
  (numkeys: `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE`, `ZUNION`/`ZINTER`/
  `ZDIFF`/`ZINTERCARD`, `SINTERCARD`, `LMPOP`/`BLMPOP`/`ZMPOP`/`BZMPOP`,
  `EVAL`/`EVALSHA`/`EVAL_RO`/`EVALSHA_RO`/`FCALL`/`FCALL_RO`; keyword:
  `XREAD`/`XREADGROUP` `STREAMS`, `GEORADIUS`/`GEORADIUSBYMEMBER`
  `STORE`/`STOREDIST`, whose destination specs carry `variable_flags` on
  Valkey 8.0+, new gate `geo.store-keyspec-variable-flags`). From 7.0 the
  `XINFO` / `XGROUP` containers are bare entries whose subcommand entries
  (`xinfo|consumers` with its `nondeterministic_output` tip) carry the
  details; on 6.2 they keep their single entry (`XINFO`: `readonly`,
  `random`, keys 2,2,1, `@read @stream @slow`; `XGROUP`: `write`, `denyoom`)
  and no container lists subcommand entries. `COMMAND COUNT` counts
  command-table entries, not subcommands. `COMMAND DOCS` summaries for the
  stream containers follow the version's wording (7.2+ ends them with a
  period, new gate `docs.summary-7.2-wording`). On `redis-6.2` each
  `COMMAND INFO` entry has 6.2's 7 fields, ending with the ACL categories,
  instead of also carrying tips, key specs and subcommands (new gate
  `command.info-extended-fields`).

- `COMMAND GETKEYS` / `GETKEYSANDFLAGS` find keys the way Redis does,
  without running the command: they look it up (from 7.0 an unknown
  subcommand is `Invalid command specified`), then answer `The command has no
  key arguments` for an entry without keys before checking its arity
  (`COMMAND GETKEYS CLIENT REPLY`, `CONFIG GET`, `CLIENT KILL`; from 7.0 per
  subcommand, so `XINFO HELP` too), then `Invalid number of arguments
  specified for command` for a count the entry's table arity rejects. From
  7.0 the key specs find the keys, and the command's getkeys procedure when a
  spec cannot be applied or is `variable_flags` (`XREAD STREAMS a b 0` is
  `a`, `ZUNIONSTORE d 2abc a b` is `a b d`, `EVAL s 2 a` an empty list); 6.2
  asks the getkeys procedure or the legacy key range, and answers `Invalid
  arguments specified for command` when they find nothing.
  `GETKEYSANDFLAGS` reports each key with the flags of the key spec that
  found it (`ZUNIONSTORE d 2 a b`: `d` `OW update`, `a`/`b` `RO access`),
  of a container subcommand's own entry (`XGROUP CREATE`: `RW insert`,
  `XGROUP DESTROY`: `RW delete`), or of the getkeys procedure (`SET k v`:
  `OW update`, `SET k v GET`: `RW access update`; none for a numkeys
  command); each key's flags are a RESP3 set. On Valkey, whose `GEORADIUS`
  `STORE` / `STOREDIST` specs are `variable_flags`, only the last
  destination is reported, as its procedure finds it. `SPUBLISH`,
  `SSUBSCRIBE` and `SUNSUBSCRIBE` declare Redis's `not_key` channel spec, so
  they answer `The command has no key arguments` (`GETKEYS SPUBLISH ch msg`
  used to return `ch`). A command whose keys come only from its `keys(args)`
  (one added with `extraCommands`, with no key specs, getkeys procedure or
  key positions in its schema) is answered from its parsed keys, and has no
  key arguments when there are none or the call does not parse.

- `GEORADIUS` / `GEORADIUSBYMEMBER` with several `STORE` / `STOREDIST`
  options store into the last one, as that kind, and a cluster routes the
  command by that destination, as Redis does; the first one used to win.

- In a Valkey 9 cluster, which has databases, `MOVE` runs (a single-database
  node answers `DB index is out of range`) instead of being refused with
  `MOVE is not allowed in cluster mode`.

- Double replies are spelled the way the emulated version spells them ([#451]).
  Redis 6.2 / 7.0 print `%.17g`; Redis 7.2+ and every Valkey print
  `d2string()`: every digit of an integer within ±2^62, otherwise Redis's
  Grisu2 `fpconv_dtoa`, which is now ported rather than approximated with JS
  `toString()`. Affected: `ZSCORE`, `ZMSCORE`, `ZINCRBY`, every `WITHSCORES`
  reply, RESP3 `,` doubles, `ZSCAN` scores, and a score a script reads with
  `redis.call` (the Lua bridge had its own copy of the old formatter). For
  example:

  ```
  score               redis-6.2 / 7.0             redis-7.2+ / valkey   old (every profile)
  0.1                 0.10000000000000001         0.1                   0.1
  0.0000123           1.2300000000000001e-05      1.23e-5               0.0000123
  2^62                4.6116860184273879e+18      4611686018427387904   4611686018427388000
  1e20                1e+20                       1e+20                 100000000000000000000
  ```

  GEO coordinates (`GEOPOS`, `WITHCOORD` on `GEOSEARCH` / `GEORADIUS*`) are
  now a `,` double on RESP3 — they were a bulk string — and follow their own
  version split: Redis 8.0 prints `d2string()` (`13.361389338970184`), while
  Redis 6.2–7.4 and every Valkey print `%.17Lf` with the trailing zeros
  trimmed (`13.36138933897018433`). The coordinate *values* still come from
  the mock's own geohash decode, which can differ from Redis's in the last
  digits; that is a separate issue.

  Pinned against 1,203 values captured from real redis-server 6.2.14 / 7.0.15 /
  7.2.4 / 7.4.4 / 8.0.0 / 8.0.6 and valkey-server 8.0.0 / 9.0.0
  (`tests/fixtures/redis-double-format.json`). `encodeRedisValue` /
  `encodeRedisResult` (`js-redis-server/core`) take an optional `profile`
  for this; without one they use the default profile's spelling.
  `RedisValue.double()` takes an optional exact `text` for replies whose
  spelling is not `addReplyDouble()`'s.

- `SORT` / `SORT_RO` scan their options when they run, left to right, the way
  `sortCommand()` does, and the cluster `BY` / `GET` pattern guard moved from
  `ClusterPolicy` into that scan ([#417]). The first offending option in
  argument order is now the one reported (it was always `BY` before `GET`); a
  denied pattern is reported before a later token fails to parse (a trailing
  syntax error used to win); and inside `MULTI` every SORT option error — the
  cluster denial, `ERR syntax error`, a bad `LIMIT` integer — replies `+QUEUED`
  and surfaces as an element of the `EXEC` array, where it used to fail at
  queue time and abort the transaction with `EXECABORT`. Holds for both the
  pre-7.4 and the 7.4+ wordings. `ClusterPolicy` no longer knows about SORT.

- `SORT` tie order and option handling now match Redis ([#443]): elements that
  compare equal keep their load order under `DESC` too (`ALPHA DESC` used to
  reverse them); under `ALPHA` a missing `BY` weight orders before an empty
  one; a constant `BY` disables sorting even when a glob `BY` comes after it,
  and otherwise the *last* glob is the one looked up; and a set whose members
  are all canonical 64-bit integers is read in ascending numeric order, as an
  intset is stored, so `SORT s BY nosort` returns it sorted. The source key is
  also read once rather than twice.

- Sets are read in the order Redis stores them ([#504]). A set of integers is
  an intset, kept sorted, until it gains a non-integer or grows past
  `set-max-intset-entries`, and it never becomes an intset again. A small
  intset that gains a non-integer keeps its integers sorted ahead of the
  later members. So `SADD s 3 1` reads `1 3`, `SADD s 3 1 a` reads `1 3 a`
  and `SADD s a 3 1` then `SREM s a` reads `3 1` in `SMEMBERS`, `SSCAN`,
  `SORT ... BY nosort` and `SRANDMEMBER` with a count that covers the set;
  these used to follow insertion order, and SORT re-derived the order from
  the current members. (An intset that grows past the limit, or gains a
  non-integer at 128+ members, is a hashtable in Redis, whose order is
  undefined; the mock keeps the order above there.) The set commands build
  their results the way Redis does: `SINTER` walks the smallest set,
  `SINTERSTORE` stores an all-integer result as an intset, `SUNION`, `SDIFF`
  and their `STORE` forms build the result from an empty intset (and `SDIFF`
  picks between Redis's two algorithms, which can leave different orders),
  `SPOP` with a count that covers the set replies an `SUNION` of the key,
  `SMOVE` creates its destination like `SADD`, `COPY` keeps the encoding and
  seeding a set works like `SADD`. On the `redis-8.0` / Valkey profiles (new
  gate `set.union-diff-hashtable`) a non-`STORE` `SUNION` / `SDIFF` with a
  non-intset source keeps the order it walks the sources in, as Redis builds
  that result as a hashtable: after `SADD u x 3 1` and `SREM u x`,
  `SUNION u` replies `3 1` there (Valkey 9's order) and `1 3` on 7.4 and
  earlier. `SRANDMEMBER` and `SPOP` with a smaller count now reply in storage
  order, which is the order Redis replies a small set's sample in. On the
  `redis-7.2+` / Valkey profiles (new gate `set.listpack-encoding`) `SADD`
  creates an intset only when its member count fits
  `set-max-intset-entries`; on 6.2 / 7.0 a large `SPOP` that keeps only
  integers turns the survivors into an intset.

- A command pipelined behind a multi-channel `SUBSCRIBE` / `PSUBSCRIBE` /
  `SSUBSCRIBE` could have its reply written between the confirmations. They
  now go out as one reply, in Redis's order ([#455]).
- A multi-channel `SUBSCRIBE` queued in `MULTI` replied `Streaming command is
  not allowed in transaction` from `EXEC`. It now runs, and `EXEC` embeds every
  confirmation in its array exactly as Redis does ([#366]).
- `MONITOR` queued in `MULTI` now fails with Redis's `MONITOR isn't allowed for
  DENY BLOCKING client`, and a repeated `MONITOR` gets no reply and does not
  double the feed, as in Redis ([#366]).

- On the `redis-6.2` profile a script that aborts — a failing `redis.call`, or
  a Lua runtime error — now carries Redis 6.2's decoration,
  `-ERR Error running script (call to f_<sha>): @user_script:<line>: <error>`,
  instead of the 7.0 suffix `<error> script: <sha>, on @user_script:<line>.`
  ([#442]). As in 6.2 the reply is always `-ERR`: a failing command's own code
  (`WRONGTYPE ...`) is folded into the body, and a runtime error shows its
  position twice. Gated as `script.abort-error-suffix` (Redis 7.0 / Valkey 7.2).
  The frame is exact for errors a *command* returns and for Lua runtime errors;
  rejections raised by the scripting layer itself (unknown or not-allowed
  command, wrong arity, no arguments, bad argument type) still differ on 6.2,
  which words them differently and adds an inner `@user_script: <line>: `
  position the engine does not expose ([#439]).

- `proto-max-bulk-len` is now enforced where Redis primarily enforces it: in the
  protocol reader, for every command ([#431], [#415]). A bulk argument longer
  than the limit is refused from its header, before the payload is read and
  before any handler runs, with `-ERR Protocol error: invalid bulk length`, and
  **the server then closes the connection**. Previously only `APPEND` and
  `SETRANGE` checked the limit, so `SET`, `MSET`, `LPUSH`, `HSET` and the rest
  accepted arguments of any size. A bulk exactly the size of the limit is still
  accepted. Identical on Redis 6.2, 7.2 and 8.0, so it is not profile-gated.

- `SETBIT`, `GETBIT`, `BITFIELD` and `BITFIELD_RO` derive their bit-offset
  ceiling from the live `proto-max-bulk-len` — `(offset >> 3) >= limit` is
  refused — instead of a hardcoded 2^32 ([#431], [#415]). They agree at the 512MB
  default and diverge once the limit is lowered. For operations that allocate
  (`SETBIT`, and `BITFIELD`'s `SET` / `INCRBY`) the ceiling is additionally
  capped at 512MB, as `APPEND` / `SETRANGE` already are, so raising the setting
  cannot make the test process materialise an unbounded string; reads are not
  capped, because they never allocate.

  Their argument errors are now **runtime** errors, as in Redis: inside `MULTI`
  an out-of-range offset, a bad bit value, or a malformed `BITFIELD` operation
  replies `+QUEUED` and surfaces as an element of the `EXEC` array, where it
  used to fail at queue time and abort the transaction with `EXECABORT`. Only
  arity errors still fire at queue time. `BITFIELD_RO`'s GET-only check now runs
  after the whole operation list parses, and a `BITFIELD` operation missing its
  arguments answers `ERR syntax error` before its type is read, both matching
  Redis.

- After a `SELECT`, `MOVE` and `COPY … DB` into the database that was selected
  *before* it no longer publish their keyspace notifications as `select`
  ([#359]). With `notify-keyspace-events KEA`, keyevent channel shown (the
  keyspace channel carries the same event names):

  ```
  SELECT 1; SET k v; MOVE k 0
    real Redis 7.2: __keyevent@1__:move_from k   __keyevent@0__:move_to k
    before:         __keyevent@1__:del k         __keyevent@0__:select k
    now:            __keyevent@1__:del k

  SELECT 1; SET s v; COPY s c DB 0
    real Redis 7.2: __keyevent@0__:copy_to c
    before:         __keyevent@0__:select c
    now:            (nothing)
  ```

  The executor names write events through a per-database tag, and `SELECT`
  restored that tag onto the database it switched *to*, leaving the one it
  switched *from* tagged `select`. Every later command restores the tag it
  saved, so the stale value was never cleared, and `MOVE` / `COPY … DB` write
  into a database the executor never tags. Because the tag lives on the
  database rather than the connection, one client's `SELECT` mislabelled
  another client's `MOVE`; it also happened through `MULTI`/`EXEC` and `EVAL`.

  This removes the wrong event; it does not add the right ones. `MOVE` and
  `COPY … DB` still publish nothing on the target database, where real Redis
  sends `move_to` / `copy_to`. That gap predates this change and is tracked
  separately.

- Every container command's unknown-subcommand reply now matches real Redis on
  every profile ([#430], closing [#413]). The message had fifteen hand-rolled
  copies across the command modules with three wordings live at once; they are
  replaced by one profile-aware helper, which fixes three things at once:

  - The wording is gated on `error.unknown-subcommand-wording`
    (Redis 7.0 / Valkey 7.2), so `redis-6.2` gets
    `Unknown subcommand or wrong number of arguments for '<name>'. Try <CMD> HELP.`
    where 7.0+ gets `unknown subcommand '<name>'. Try <CMD> HELP.`. Previously
    `CONFIG` sent the 7.0 form on every profile and `XGROUP` sent the 6.2 form
    on every profile.
  - The echoed name is truncated the way real Redis truncates it: at the first
    NUL byte on every profile, and then to 128 **bytes** from 7.0 (`%.128s`).
    A cut that lands inside a multi-byte character emits the partial byte, as
    real Redis does.
  - The echoed name reaches the wire byte for byte. It was decoded as UTF-8, so
    `CONFIG \xff\xfe\xfd` came back as three U+FFFD replacement characters —
    nine bytes where real Redis sends three. Error replies are now assembled as
    bytes end to end, including across the Lua boundary, so a nested
    `redis.call` error keeps its bytes too.

  `addReplySubcommandSyntaxError` — the `unknown subcommand or wrong number of
  arguments for '<name>'. Try <CMD> HELP.` reply a container raises for a known
  subcommand with unusable arguments — took the same 7.0 case flip and is now
  gated alongside it. It reaches `PUBSUB` only so far ([#437]).

- `CONFIG SET` failures under the `redis-6.2` profile now match real 6.2
  ([#416]). Before, the mock sent the 7.0+ wording (or behaviour) on every
  profile in four places:
  - an invalid `notify-keyspace-events` value now gets
    `Invalid argument '<value>' for CONFIG SET '<name>'`, with no ` - <detail>`
    suffix (6.2 hand-parses this parameter);
  - the parameter name is echoed exactly as the client typed it (7.0+ echoes it
    lower-cased);
  - an unknown parameter gets `Unsupported CONFIG parameter: <name>`;
  - the `n` (new-key) class, which Redis only added in 7.0, is rejected
    (gated as `notify.keyspace.new-key-class`, Redis 7.0 / Valkey 7.2).

  7.0+ profiles are unchanged.

- `CONFIG <unknown-subcommand>` now matches real Redis, and is gated on the
  profile ([#410]). Redis 7.0 moved container commands into the command table,
  which replaced `Unknown subcommand or wrong number of arguments for '%s'. Try
  CONFIG HELP.` with `unknown subcommand '%s'. Try CONFIG HELP.` and added
  `%.128s` truncation of the echoed name. The mock previously sent the 6.2 form
  on every profile. Gated as `error.unknown-subcommand-wording`
  (Redis 7.0 / Valkey 7.2); the other 14 hand-rolled copies of this message are
  tracked in [#413].

- The node-redis mock cluster client now routes every command by the keys the
  executor actually extracts (`executor.plan(name, args).keys`) instead of a
  hand-rolled heuristic that took the single argument after the command name
  ([#378]). That heuristic mis-routed `EVAL` (by the script text), `ZDIFF` /
  `LMPOP` / `SINTERCARD` (by the numkeys literal), `BITOP` (by the operation
  name), and routed `MSET`, `RENAME`, `SINTERSTORE`, `COPY`, `ZUNIONSTORE` and
  `GEORADIUS … STORE` by one key while they span several. CROSSSLOT reporting is
  preserved.

- Keyspace notifications ([#379], [#381], [#444], [#446]) now match real
  Redis in these cases:

  - Removing the last element of a hash, list, set or sorted set publishes the
    removal event (`hdel`, `lpop`, `srem`, `zrem`, `spop`, ...) and then `del`;
    before, it published only `del`.
  - XGROUP CREATE / CREATECONSUMER / SETID / DELCONSUMER / DESTROY publish
    `xgroup-create`, `xgroup-createconsumer`, ... (before: nothing, or `xgroup`
    for MKSTREAM), and XSETID publishes `xsetid`. Neither dirties a WATCH on
    the stream. XREADGROUP / XCLAIM / XAUTOCLAIM publish
    `xgroup-createconsumer` when they create a consumer.
  - Blocking, multi-key and move-style commands are named after the operation,
    not the command. `BLPOP`/`BRPOP`/`LMPOP`/`BLMPOP` publish `lpop`/`rpop`.
    `BZPOPMIN`/`BZPOPMAX`/`ZMPOP`/`BZMPOP` publish `zpopmin`/`zpopmax`.
    `LMOVE`/`BLMOVE`/`RPOPLPUSH` publish `lpush`/`rpush` on the destination,
    then `lpop`/`rpop` on the source. `SMOVE` publishes `srem` then `sadd`.
    A same-key `LMOVE` rotates the list without deleting it, and a same-key
    `SMOVE` changes nothing.
  - `HGETDEL` publishes `hdel`; the `HEXPIRE` family and `HGETEX EX/PX/...`
    publish `hexpire` (`hdel` for a time already past); `HGETEX PERSIST`
    publishes `hpersist`; `HSETEX` publishes `hset` then `hexpire` / `hdel`.
  - `SORT ... STORE` and `ZRANGESTORE` over an existing key publish one
    `sortstore` / `zrangestore` instead of `del` followed by the command name.
  - A blocking command parked on a database no longer lends its name to other
    commands' writes into that database, and blocking commands resumed out of
    order no longer leave a stale name that every later MOVE / COPY into it
    reused.

- Hash-field TTLs expire actively ([#486]): a field is dropped at its deadline
  by the server's active-expiry sweep, publishing `hexpired` (then `del` if the
  hash empties), with no command touching the key, and `EXISTS` then reports an
  emptied hash as gone. Before, fields were dropped only on the next access to
  the hash, which then published under that command's name (`hgetall`, `hlen`,
  ...). Between sweeps, any hash command still drops an expired field first.
  That differs from real Redis with active expiry off, where only a field
  lookup expires it.

- `XAUTOCLAIM` and `XCLAIM` validate their arguments like real Redis ([#486]):

  - **XAUTOCLAIM** checks all its arguments before the key, each with its own
    message:
    - `ERR Invalid min-idle-time argument for XAUTOCLAIM`
    - `ERR COUNT must be > 0` for a COUNT outside `1..LONG_MAX/16`, including
      0 (previously accepted, with a consumer created)
    - `ERR invalid start ID for the interval`; `-`, `+` and exclusive `(`
      starts are accepted
  - **XCLAIM** checks WRONGTYPE / NOGROUP first, then parses min-idle-time,
    ids up to the first non-id, then options:
    - `ERR Unrecognized XCLAIM option '<token>'` for any other token (e.g.
      `notanid` was `Invalid stream ID`)
    - `ERR Invalid IDLE|TIME|RETRYCOUNT option argument for XCLAIM`
    - out-of-range times are clamped instead of rejected, as in Redis
  - Neither creates a consumer when it rejects the call.

- `XINFO CONSUMERS` reports `inactive` as `-1` until the consumer is delivered
  new entries or claims one ([#486]). Before, it echoed `idle` for a consumer
  that never got an entry, and every read or claim attempt refreshed it. Now
  only a `>` read that returns entries, or a claim that claims something, does.

- Filling one hash field by field is no longer quadratic ([#486]): 20,000
  single-field `HSET`s into one key took minutes and now take well under a
  second. Every write used to clone the whole value for each mutation
  listener; the clone is now made only when a listener reads it (see the
  `RedisMutationEvent` change above).

- `INCRBYFLOAT` and `HINCRBYFLOAT` parse their increment and the stored value
  the way Redis's `string2ld()` (C `strtold`) does ([#234]), the same on every
  Redis and Valkey version:
  - C99 hex floats are valid: `INCRBYFLOAT k 0x10` on `1` answers `17`, and
    `0x1.8p3`, `-0x.8` and `0x1e5` (485) work too. `0b11` and `0o7` are still
    invalid floats.
  - A token of 5120 bytes or more is refused, and so is a nonzero value that
    underflows an 80-bit `long double` to zero (`1e-4952`, `0x1p-16446`).
    `1e-4950` is still accepted.
  - `INCRBYFLOAT` checks the key's type before it parses the increment, so a
    hash key with a bad increment answers `WRONGTYPE`, not `value is not a
    valid float`.
  - `HINCRBYFLOAT` with an infinite increment answers `ERR value is NaN or
    Infinity`. It used to answer `value is not a valid float`. A stored `inf`
    is now a valid operand, so the sum fails with `ERR increment would
    produce NaN or Infinity`. That is also the error for an infinite sum,
    which used to be `hash value is not a float`.
  - Known limit: values past the `double` range but inside the `long double`
    range (`1e400`, `0x1p1024`) are still refused, because the arithmetic is
    `double` ([#512]).

- A script's `SELECT` no longer changes the caller's database ([#566]). Real
  Redis runs a script's commands on the script's own client, which starts
  each run on the caller's database. `EVAL`, `EVALSHA` and `FCALL` with
  `redis.call('select', n)` now leave the caller's `CLIENT INFO` `db=`, its
  next commands and the next script on the caller's database, also inside
  `MULTI`; the script's later commands use the database it selected. MONITOR
  shows the script's lines with the script's database and the caller's next
  command with the caller's. The same on every Redis and Valkey version.
- `XREAD` / `XREADGROUP` with `BLOCK` from a script no longer wedges the
  server (`BLOCK n`) or crashes the process when the caller disconnects
  (`BLOCK 0`) ([#563]):
  - Redis 6.2 - 7.2 (and Valkey 7.2) refuse the option while parsing, before
    the timeout, the key or the group are looked at: `ERR xread command is not
    allowed with BLOCK option from scripts`, naming the command as the script
    sent it (`XREAD`, `xreadgroup`), even when the stream has data.
  - Redis 7.4+ and Valkey 8.0+ run the command: the entries when there are
    any, else the timeout reply at once (`$-1` / RESP3 `_`), even with
    `BLOCK 0`.
  - A command that tries to park from a script is refused instead of
    releasing the caller's turn, and a promise a script's command returns is
    no longer left to reject unhandled.

- `QUIT` inside `MULTI` is answered `+OK` and closes the connection on every
  profile, dropping the queued commands ([#567]). It used to be queued
  (`+QUEUED`) and the connection stayed open. MONITOR shows `QUIT` on Redis
  7.0+ / Valkey only, in `MULTI` or not: Redis 6.2 answers it before the
  command runs, so it never reaches the feed.

- `EXEC` hands every queued command's after-reply work to its own reply
  ([#509]):
  - A push the transaction makes for its own connection (a `PUBLISH` to a
    channel it subscribes to, RESP3 or RESP2) follows the `EXEC` reply on
    Redis 7.2+ / Valkey 8.0+, and sits inside the `EXEC` array ahead of the
    item that made it on Redis 6.2 / 7.0. Before, it was written ahead of the
    `EXEC` reply, and a `MULTI; SUBSCRIBE a; PUBLISH a x; EXEC` held its
    message, and every later push, forever.
  - The in-memory client delivers the other confirmations of a queued
    multi-target `SUBSCRIBE` (`MULTI; SUBSCRIBE a b; EXEC`) through
    `pushes()`.
  - A RESP3 connection stays subscribed after `MULTI` / `EXEC` or `DISCARD`,
    so its next `PUBLISH` to its own channel keeps the profile's reply order.
  - A queued `PUBLISH` (or any command) after a queued `SUBSCRIBE` on a RESP2
    connection runs inside `EXEC` instead of failing with `only (P|S)SUBSCRIBE
    / ... are allowed in this context`: Redis checks that when it reads a
    command, not for the ones `EXEC` runs.

- An `onReset` hook that throws no longer cuts `RESET` or connection close
  short ([#509]): every other hook runs, the rest of the teardown completes
  and `RESET` still answers `+RESET`. The hook's error is dropped.

- With `requirepass` set, a connection that has not authenticated is refused a
  multibulk count above 10 (`-ERR Protocol error: unauthenticated multibulk
  length`) and a bulk length above 16384 (`-ERR Protocol error:
  unauthenticated bulk length`), then closed, as on every Redis and Valkey
  version ([#565]). The auth state is read per request header, so AUTH lifts
  the caps and RESET restores them. The version's own bound is checked first:
  on 6.2 `*2000000` is still `invalid multibulk length`.
- The RESP2 decoder no longer holds on to large buffers ([#564]): a large
  buffer is compacted once only the start of the next command is left in it,
  at most 32KB is kept once everything is parsed, a bulk of 32KB or more gets
  a buffer of exactly its size and is handed over without a copy, and inline
  arguments no longer share the request line's buffer.
- Double operands are read like the real server's C converters ([#534]):
  - ZADD, ZINCRBY, ZUNION/ZINTER(STORE) WEIGHTS and every GEO* longitude,
    latitude, radius, width and height (`string2d()`) take `infinity` in any
    case, refuse a leading or trailing space, an empty token, `0b11` and an
    underflow to zero (`1e-400`), and accept C hex floats (`0x1p3`, `-0x10`,
    `0x1.8`) except on Valkey 8.1+, which refuses them (also plain `0x10`).
    `GEOADD inf 1 m` now answers `invalid longitude,latitude pair
    inf,1.000000` as real Redis does, and a huge coordinate is printed with
    all its digits.
  - Score ranges (ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZCOUNT, ZREMRANGEBYSCORE,
    ZRANGE BYSCORE) follow `zslParseRange()`: an empty bound or a bare `(` is
    0, `1e400` and any `infinity` spelling are infinity, a NUL byte ends the
    bound and a trailing space is refused. Hex floats and a leading space are
    accepted up to Redis 7.4 / Valkey 8.0 and refused from Redis 8.0 / Valkey
    8.1 (fast_float).
- SORT converts numeric elements and BY weights like real Redis' sort.c
  ([#513]): infinity spellings sort as +/-inf, a trailing space, `0b11` and
  NaN are refused; hex floats and a leading space work up to Redis 7.4 /
  Valkey 8.0 only; an empty element is 0 except on Valkey 8.1+; `1e400` and
  `1e-310` are refused except on Redis 8.0 (Valkey 8.1+ takes `1e-310`).
  `SORT ... LIMIT offset count` takes the full signed 64-bit range
  (`LIMIT 0 9223372036854775807`).
- Stream replies match real Redis and Valkey per version ([#528], [#495],
  [#519]):
  - An empty XREAD / XREADGROUP (nothing new, a BLOCK timeout, inside MULTI)
    is a null array, `*-1` on RESP2 (it was `$-1`).
  - Consumer-group `lag` and the `entries-read` counter XREADGROUP keeps
    follow real Redis' algorithm, including deleted entries, and its 7.4 form
    (Redis 7.4.2+ / 7.4.4+, Valkey 8.0.3+ in part). `ENTRIESREAD` (XGROUP
    CREATE / SETID) and XSETID `ENTRIESADDED` take any int64, not only values up to 2^53 - 1.
  - XINFO CONSUMERS, XINFO GROUPS, XINFO STREAM FULL and the XPENDING summary
    list consumers and groups by name. The XPENDING summary sends each
    consumer's count as a bulk string, and `*-1` for the consumer list of an
    empty PEL.
  - XINFO STREAM FULL lists each consumer's `seen-time`, `active-time` (7.2+),
    `pel-count` and `pending`, and gives every PEL row its last delivery as a
    Unix time in milliseconds.
  - On 6.2, a consumer that XREADGROUP / XCLAIM / XAUTOCLAIM create
    implicitly no longer publishes `xgroup-createconsumer`.
  - Valkey 8.0+ accepts `XREAD ... +`. XREADGROUP answers `$` (and `+` on
    Redis 7.4+ / Valkey 8.0+) with the `ID is meaningless` error, after the
    NOGROUP check, as real servers do.
- INCRBYFLOAT and HINCRBYFLOAT spell their result, and the value they store,
  like Redis' `ld2string(…, LD_STR_HUMAN)` on every Redis and Valkey version
  ([#543]): `%.17Lf` with trailing zeros dropped, never an exponent.
  `INCRBYFLOAT n 1e-17` is `0.00000000000000001` (it was `1e-17`), `1e-18`,
  `-1e-18` and `5e-324` are `0` (HINCRBYFLOAT gave `-0` for `-1e-18`), and
  `1e21` prints every digit (it was `1e+21`). A stored `1e-17` read back
  after `INCRBYFLOAT k 0` is `0.00000000000000001`, as on Redis.
  - Known limit ([#512]): the mock still adds in a double, not a `long
    double`, so results whose digits need the 64-bit mantissa still differ:
    `0.1` + `0.2` is `0.30000000000000004` (Redis `0.3`), `1234.5678` is not
    Redis' `1234.56779999999999997`, and integers above 2^53 lose their tail.
- CLIENT KILL answers like real Redis and Valkey on every profile ([#249]):
  - `CLIENT KILL <ip:port>` (exactly one argument) is the legacy form: `+OK`
    when it closed a client, the caller included, else `No such client`.
  - The `ADDR`, `LADDR`, `USER` and `TYPE` (`normal`, `master`, `replica`,
    `slave`, `pubsub`; Valkey 8.0+ also `primary`) filters, ANDed with `ID`,
    `MAXAGE` and `SKIPME`. An unknown user or type is `No such user '<u>'` /
    `Unknown client type '<t>'`.
  - A bad `ID` is `client-id should be greater than 0` on Redis 7.0+ and
    Valkey. 6.2 takes any integer (`ID 0` means no id filter). Valkey 9.0
    takes a list of ids after one `ID`, so `ID abc` is a syntax error there.
  - `MAXAGE` 0, negative or non-integer values are rejected with Redis'
    `maxage ...` errors, and Valkey 8.0 accepts `MAXAGE` (it was 9.0+ only).
  - A bare `CLIENT KILL` on 6.2 is a syntax error.

- `SMEMBERS`, `SINTER`, `SUNION`, `SDIFF` and `SPOP key count` reply with a
  RESP3 set (`~`) to a RESP3 client, as real Redis does on every version
  (redis 6.2 to 8.0, valkey 8.0 and 9.0); they replied with an array (`*`).
  RESP2 is unchanged, and so are `SRANDMEMBER`, `SSCAN` and `SMISMEMBER`
  (arrays on both). After `redis.setresp(3)` a script's `redis.call` of one of
  them gets a `{set=…}` table, so `r.set.member` is `true`; it got a plain
  list ([#501]).
- `FUNCTION LIST` answers a RESP3 client with a map per library and per
  function and a set of `flags`, and the flags are status strings (`+no-writes`)
  on both protocols, as on Redis 7.0+ and Valkey; it sent nested arrays and
  bulk-string flags. The RESP2 layout is otherwise unchanged ([#501]).
- A known container subcommand given the wrong number of arguments answers
  Redis 6.2's `Unknown subcommand or wrong number of arguments for '<SUB>'. Try
  <CONTAINER> HELP.` on the `redis-6.2` profile (echoing the subcommand as
  typed) in CONFIG, CLIENT, ACL, SLOWLOG, PUBSUB and SCRIPT, through one shared
  helper; 7.0+ profiles keep the `<container>|<sub>` arity error. 6.2's
  `SCRIPT EXISTS` with no sha answers an empty array, and `SLOWLOG GET a b` is
  the subcommand syntax error on every profile. On 6.2, XGROUP and XINFO look
  the key (and XGROUP SETID / CREATECONSUMER / DELCONSUMER the group) up
  before they count the arguments, so a missing key, WRONGTYPE or NOGROUP wins
  over the count error, as on real 6.2 ([#437]).
- `CONFIG`, `CLIENT`, `PUBSUB`, `SLOWLOG`, `ACL`, `SCRIPT` and `FUNCTION HELP`
  answer real Redis / Valkey's text byte for byte per profile: status lines
  (they were bulk strings with made-up text), the `Prints this help.` /
  `Print this help.` (7.2+) footer, and each version's additions (PUBSUB and
  ACL from 7.0, CLIENT through Redis 7.4 and Valkey 8.0 / 9.0, SCRIPT SHOW on
  Valkey, FUNCTION's dropped `Library description` from Redis 7.4 / Valkey
  8.0). `CONFIG HELP` is new: it was an unknown-subcommand error ([#491]).
- `SUNIONSTORE`, `SINTERSTORE`, `SDIFFSTORE`, `ZUNIONSTORE`, `ZINTERSTORE` and
  `ZDIFFSTORE` replace a destination of any type in one write, as real Redis's
  `setKey()` does on every profile: a string, list, hash, stream or other
  collection is overwritten (it was `-WRONGTYPE`), the destination's TTL is
  cleared, a WATCH on it fires and only the command's own event is published.
  `GEOSEARCHSTORE` and `GEORADIUS` / `GEORADIUSBYMEMBER ... STORE|STOREDIST` no
  longer publish a `del` before their event, which the `GEORADIUS` forms now
  name `georadiusstore`, and `GEOADD` publishes `zadd` ([#524]).

- The subscribed-mode refusal on a RESP2 connection matches real Redis per
  profile: from 7.0 it names the table entry the command was looked up as
  (`Can't execute 'config|get'`, `'client|id'`, `'xinfo|stream'`, ...; it
  named the container), and on `redis-6.2` it lists `(P)SUBSCRIBE /
  (P)UNSUBSCRIBE / PING / QUIT / RESET`, without the sharded commands 6.2 does
  not have ([#384], [#514]).
- `INFO cluster` on a cluster node prints only `cluster_enabled:1`, as real
  Redis and Valkey do; `cluster_state` and `cluster_slots_assigned` belong to
  `CLUSTER INFO` ([#514]).
- The `m` (keymiss) and `n` (new) `notify-keyspace-events` classes publish.
  `keymiss` comes from each read lookup of a missing key, on every profile:
  readonly commands (`GET`, `MGET` per key, `EXISTS`, `TYPE`, `TTL`, `HGET`,
  `XREAD` twice per stream, ...), `GETSET` / `GETDEL` / `GETEX` / `SET ...
  GET`, `BITOP` / `PFMERGE` / `GEOSEARCHSTORE` / `GEORADIUS` sources,
  `BITFIELD` with only `GET` / `OVERFLOW`, `XACK` / `XCLAIM` / `XAUTOCLAIM`,
  `SORT`'s `BY` and `GET` pattern keys, Valkey 9.0's `HGETEX`, scripts'
  `redis.call` and commands run by `EXEC`, but not write lookups (`DEL`,
  `EXPIRE`, `LPOP`, `LMOVE`, `HSET`, ...), `WATCH` or scripts' keys. From
  7.0 the store commands' sources, `SORT ... STORE`'s key and pattern keys,
  `COPY`'s source and a single-key `PFCOUNT` are read lookups too (6.2 looks
  them up for writing). `new` (7.0+) is published when a key is added, before the
  command's own event, never for an overwrite: `SET`, `HSET`, `MSET` per key,
  a collection re-created after it emptied, and `RENAME` / `COPY` /
  `MOVE` destinations, which `RENAME` and `COPY ... REPLACE` announce even
  over an existing key ([#514]).
- `SORT` / `SORT_RO` `BY` and `GET` patterns of the form `key*->field` read
  `field` of the hash `key<element>`, as real `lookupKeyByPattern` does; the
  mock looked up a key named `key<element>->field` and found nothing ([#514]).
- `ZADD` checks its arguments in real Redis's order: an odd score/member
  tail (`ZADD z 1 a 2`, also from scripts and in its `EXEC` slot) is
  `ERR syntax error` before any score is parsed, option conflicts are
  checked after every option is read, and the `INCR` pair count comes before
  the scores; the mock answered an arity or float error ([#517]).
- `BLPOP` / `BRPOP` answer a bad timeout with `timeout is not a float or out
  of range` / `timeout is negative`, as the other blocking commands do,
  instead of `syntax error` ([#517]).
- Inside `MULTI`, a command flagged `no_multi` is refused while queuing with
  `Command not allowed inside a transaction` and the transaction aborts at
  `EXEC`: `SHUTDOWN` from Redis 7.0, and on Valkey 8.0+ also `MULTI` and
  `WATCH`. Valkey 9.0 names the command (`Command 'multi' not allowed inside
  a transaction`) ([#517]).
- Redis 6.2 profile: `LPOS ... RANK 0` and `invalid expire time in set`
  (`SET` / `SETEX` / `PSETEX` / `GETEX`) use 6.2's wording; the hint
  `... or use negative to start from the end of the list` starts at Redis
  7.0.1 and the quoted `in 'set' command` at 7.0 ([#517]).
- `CONFIG SET` validates values the way each parameter's type does on the
  real server, with 6.2's `Invalid argument '<value>' for CONFIG SET '<name>'
  - <detail>` or 7.0+'s `CONFIG SET failed (possibly related to argument
  '<name>') - <detail>`: integers (`timeout abc` -> `argument couldn't be
  parsed into an integer`, `timeout -1` -> `argument must be between 0 and
  2147483647 inclusive`), `yes`/`no` booleans, memory values (`maxmemory 5q`),
  enums (`maxmemory-policy`, `loglevel`; case-insensitive, read back in their
  canonical case) and `save` pairs (`Invalid save parameters`). `CONFIG GET`
  reads accepted values back normalized (`maxmemory 1gb` -> `1073741824`).
  `loglevel nothing` is accepted on Redis 7.2+ and Valkey; `maxmemory-samples`
  tops out at 64 on Redis 7.4+ and Valkey 8.0+. Immutable parameters
  (`databases`, `daemonize`) answer `can't set immutable config` on 7.0+ and
  `Unsupported CONFIG parameter` on 6.2 ([#506]).
- The 7.0 config table: `hash-` / `zset-max-listpack-entries|value` and
  `list-max-listpack-size` accept their `ziplist` names as aliases for `CONFIG
  SET` and `CONFIG GET`, which echo the alias rather than the canonical name;
  on 6.2 the `ziplist` names are the only ones. `maxmemory-clients` and
  `bind-source-addr` exist from 7.0, `set-max-listpack-entries|value` from 7.2.
  Defaults follow the real servers (`hash-max-listpack-entries` 512,
  `list-max-listpack-size` -2). `CONFIG GET` of an exact name echoes it as sent
  on 7.0+ (`MAXMEMORY`), and 6.2's `CONFIG GET` takes exactly one pattern,
  answering more with its subcommand syntax error ([#506]).
- Option keywords and parameter names fold ASCII only, as C `strcasecmp`
  does: `WITH<U+017F>CORES` (long s), `<U+017F>tore` and a Kelvin-sign `CONFIG`
  parameter are rejected like on real Redis instead of matching `WITHSCORES`,
  `STORE` and `tcp-keepalive` ([#508]). `GEODIST ... constructor` no longer
  passes as a unit.
- node-redis mock: `multi().exec()` with a command that failed to queue
  rejects with that command's own error (`ERR wrong number of arguments for
  'evalsha' command`), as real node-redis does, instead of `EXECABORT
  Transaction discarded because of previous errors.`; the session still sends
  EXEC, so it leaves MULTI. An error nested in an array or map reply (`EVAL
  "return {1, redis.error_reply('x')}" 0`) comes back as a `SimpleError` in
  place instead of rejecting the whole call, so `NodeRedisReply` now includes
  `Error` ([#510]). The decoder gains an additive `nestedErrors` option
  (default `'throw'`, the in-memory client's behavior).
- node-redis mock: `connect()` re-opens a closed client — after `quit()`,
  `destroy()` or `disconnect()` — instead of rejecting `ClientClosedError`:
  commands work again on the same keyspace, `'connect'` and `'ready'` are
  emitted, and the next close emits `'end'` again. A `watch()` from before the
  reconnect fails the next `exec()` with `WatchError('Client reconnected after
  WATCH')`, as on node-redis. `RedisServerState` gains `reopen()`, which re-arms
  active expiry after `close()` ([#440]). Commands issued in the same tick as
  `quit()` or after it are pinned to reject `ClientClosedError` like the real
  client ([#457]).
- Redis 7.2+ / Valkey 8.0+ profiles: a push for the connection that runs the
  command (a keyspace notification on its own `__keyspace@` / `__keyevent@`
  subscription, keymiss included, or one made by a script's inner calls) goes
  out after the command's reply, as real Redis holds it
  (`server.pending_push_messages`). Before, the first push of a command could
  overtake the reply. Redis 6.2 / 7.0 still write them as they are made; their
  per-command order (some before the reply, some after) is not modeled
  ([#587]). On every profile, pushes that other clients queue for a
  connection (for example while its `BLPOP` was parked) now all go out
  before that connection's next reply. Before, the reply could land between
  two of them, such as the keyspace and keyevent pushes of one `LPUSH`.
- Valkey 8.0 profile (8.0.0): `UNSUBSCRIBE` / `PUNSUBSCRIBE` / `SUNSUBSCRIBE`
  on a connection with no subscription of any kind answer `-NOSUB '<name>'
  command executed not in subscribed mode`, in RESP2 and RESP3, and inside
  `MULTI` they are refused while queuing (`EXECABORT` at `EXEC`), as on valkey
  8.0.0 and 8.0.1. Valkey 8.0.2+ and every Redis still answer the
  confirmation frames ([#594]).
- `LIMIT offset count` of ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZRANGEBYLEX,
  ZREVRANGEBYLEX, ZRANGE ... BYSCORE|BYLEX and ZRANGESTORE takes the full int64
  range (`LIMIT 0 9223372036854775807`, `LIMIT -9223372036854775808 1`) and
  refuses leading zeros (`LIMIT 00 01`), as real Redis does ([#576]).
- Blocking timeouts in seconds (BLPOP, BRPOP, BLMOVE, BLMPOP, BZPOPMIN,
  BZPOPMAX, BZMPOP) are parsed like `string2ld()`: a leading or trailing
  space, an empty token or `0b11` is `timeout is not a float or out of range`,
  hex floats (`0x1.8p1`) are accepted, and a bad timeout beats WRONGTYPE.
  `inf` / `1e400` / `1e19` answer `timeout is out of range` from Redis 7.2 and
  `timeout is negative` on 6.2 / 7.0; `-0.0001` blocks forever; on 6.2 a
  timeout under 1 ms blocks forever (Redis 7.0.8 rounds up). XREAD /
  XREADGROUP BLOCK takes any int64 (`BLOCK 9223372036854775807` is out of
  range from 7.2). A timeout past 24.8 days no longer fires at once ([#577]).
- SET / SETEX / PSETEX / GETEX and EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT
  take int64 times and answer `invalid expire time` where the end time
  overflows (`SET k v EX 9223372036854775807`, `EXPIRE k
  -9223372036854775808`), instead of `value is not an integer or out of
  range`; `PXAT 9223372036854775807` is accepted. GETEX checks its time only
  after finding a string, so `GETEX missing EX 0` is nil and `GETEX list EX 0`
  is WRONGTYPE. LPOS RANK / COUNT / MAXLEN take int64; RANK
  -9223372036854775808 is out of range from Redis 7.2 and acts as RANK -1
  before ([#592]).
- XACK on a missing key, or on a stream without that group, answers `:0` (it
  answered `NOGROUP`), even when an id is invalid: the key and group are looked
  up before the ids are parsed. LINDEX looks the key up before it reads the
  index, so a missing key answers nil and a wrong type `WRONGTYPE` whatever the
  index, and the index is a full int64 (`LINDEX list 9223372036854775807` is
  nil, not the integer error) ([#589]).
- `SELECT -1` answers `DB index is out of range` (it answered the integer
  error) from a client, a script and inside MULTI. SELECT, MOVE and COPY ... DB
  read the index as a C int like real Redis: outside int32 they answer `value
  is out of range, value must between -2147483648 and 2147483647` instead of
  `DB index is out of range` ([#571]).
- GEO units are case-sensitive on Redis 6.2 (`Km` is refused) and its
  unsupported-unit error lists them in lower case (`please use m, km, ft, mi`);
  7.0+ and Valkey fold case and list `M, KM, FT, MI` as before. On 6.2 a STORE
  combined with WITHDIST / WITHHASH / WITHCOORD answers the 6.2 wording
  (`STORE option in GEORADIUS ... WITHCOORDS options`, for GEOSEARCHSTORE too),
  and on Valkey 9.0 a FROMMEMBER / GEORADIUSBYMEMBER member the key lacks
  answers `member <name> does not exist` ([#596]).
- GEO distances are computed like Redis' `geohashGetDistance()` (`deg_rad()`
  as `a * (M_PI / 180)` and the same-longitude shortcut of Redis 7.0.6+ /
  Valkey), so STOREDIST scores have the same digits as the real server
  (`166.27415156960032`, was `166.2741515696005`), and BYBOX measures the
  longitude distance at the point's latitude, not the center's ([#586]).
- GEORADIUSBYMEMBER(_RO), GEOSEARCH FROMMEMBER and GEOSEARCHSTORE FROMMEMBER on
  a missing source key answer `*0`, or `:0` after deleting the STORE
  destination, without looking up the member or parsing the radius and unit
  (they answered `could not decode requested zset member` or a radius / unit
  error). GEORADIUS*, GEOSEARCH and GEOSEARCHSTORE on a wrong-typed key answer
  WRONGTYPE before any argument error, and an existing key's BYMEMBER /
  FROMMEMBER member is looked up before the radius, unit and options are
  checked, as in real Redis ([#519]).
- Cluster mode: a keyed command is routed before it checks its own
  arguments, as Redis's `processCommand` does, so `EVAL s 1x k`, `SET k 1 EX
  x` or `BLPOP k x` with `k` on another node answer `MOVED` (or `CROSSSLOT` /
  `CLUSTERDOWN`) instead of the argument error, outside MULTI and from a
  script's `redis.call` alike. MOVE routes first too: `MOVE k 1` for a key on
  another node is `MOVED`, and `MOVE k x` for a local key answers `MOVE is not
  allowed in cluster mode` (Valkey 9's cluster databases still parse it).
  `createRedisCluster` and `computeSlotRange` split the slots as `redis-cli
  --cluster create` does (3 masters: 0-5460, 5461-10922, 10923-16383, was
  10921 / 10922), and CLUSTER INFO no longer sends a `cluster_enabled` line
  ([#519]).
- Cluster MULTI: commands queued in different slots are each `+QUEUED`, and
  EXEC answers a bare `-CROSSSLOT Keys in request don't hash to the same
  slot` and discards the transaction (and its WATCHes), as real Redis
  Cluster does; the mock refused the second command at queue time and EXEC
  answered EXECABORT. A single command whose keys span slots is still refused
  while queuing. Commands after a queue-time refusal no longer take part in
  EXEC's check, and on Valkey 8.0+, where a refusal empties the queue, a
  refused transaction answers EXECABORT where Redis answers CROSSSLOT
  ([#519]).
- Valkey 9.0: `CLIENT REPLY` inside MULTI is refused with `Command
  'client|reply' not allowed inside a transaction` and EXEC answers
  EXECABORT: the `no_multi` check reads the subcommand's command-table entry
  ([#590]).
- EVAL, EVALSHA, EVAL_RO and EVALSHA_RO answer a negative numkeys with
  `Number of keys can't be negative` (they answered `value is not an integer
  or out of range`), down to -9223372036854775808. FCALL and FCALL_RO look the
  function up first, so `FCALL nosuch -1` or `FCALL nosuch 2 a` is `Function
  not found`, then answer `Bad number of keys provided` for a numkeys that is
  not an integer and `Number of keys can't be negative` for a negative one
  ([#519]).
- MONITOR shows a command that fails its own argument check, such as `EVAL s
  -1 a`, `SET k v EX abc` or `XREAD COUNT x STREAMS s 0`, as Redis does: the
  check runs when the command is called. An unknown command or a wrong number
  of arguments is still not shown ([#519]).
- FUNCTION LIST LIBRARYNAME takes a glob pattern, matched without regard to
  case like Redis and Valkey: `my*`, `[lm]ylib` and `MY*` all list `mylib`.
  It used to list only a library named exactly as the pattern ([#583]).
- A sorted-set score of -0 is kept as Redis keeps it ([#512]). On Redis 6.2
  `ZADD z -0 m` stores -0, so ZSCORE, ZMSCORE, WITHSCORES, ZPOPMIN, ZSCAN and
  ZUNIONSTORE show `-0`. From Redis 7.0 and on Valkey a small sorted set stores
  0, but one past `zset-max-listpack-entries` (128) or with a member longer
  than `zset-max-listpack-value` (64) keeps -0. `ZADD z INCR -0 n` and `ZINCRBY
  z -0 n` for a new member reply `-0` on every version, and ZUNION ... WEIGHTS
  -1 replies `-0` for a score of 0. A score set to the value it already has is
  left as it is, so `ZADD z 0 m` keeps a stored -0.
- `MONITOR` no longer shows administrative commands on Redis 6.2: `call()`
  hides every command whose table entry is flagged `admin`, and 6.2 flags the
  whole `CLIENT` command, so no `CLIENT` subcommand (`CLIENT GETNAME`, ...)
  reached a monitor there. From 7.0 the flag is per subcommand, so `CLIENT
  KILL` is hidden and `CLIENT GETNAME` shown, as before. Checked against live
  redis-server 6.2.14 to 8.0.0 and Valkey 8.0 / 9.0 (#511).
- Test and tooling (#511): the ioredis and node-redis `scripts` and
  `command-integration` suites, `raw-tcp/command-errors-subcommand` and
  `raw-tcp/monitor-protocol` now follow `REDIS_COMPAT` (Lua error wording,
  `COMMAND` and container-subcommand errors, `NOSCRIPT`, the 6.2 forms), pass on
  every profile and run once per profile in the new `profile-suites-mock` CI
  job (`npm run test:integration:profiles:mock`). `npm test` also type-checks
  `scripts/` and `tests/` (`tsconfig.check.json`), and the container
  subcommand table takes the versions of `acl.dryrun`, `client.no-evict`,
  `client.no-touch` and `client.setinfo` from `FEATURE_GATES`.

## [0.3.0] and earlier

Released before this file existed. See the
[release tags](https://github.com/fatal10110/js-redis-server/tags) and the pull
requests they contain.

[#360]: https://github.com/fatal10110/js-redis-server/issues/360

[#88]: https://github.com/fatal10110/js-redis-server/issues/88
[#359]: https://github.com/fatal10110/js-redis-server/issues/359
[#374]: https://github.com/fatal10110/js-redis-server/pull/374
[#375]: https://github.com/fatal10110/js-redis-server/pull/375
[#376]: https://github.com/fatal10110/js-redis-server/pull/376
[#377]: https://github.com/fatal10110/js-redis-server/pull/377
[#378]: https://github.com/fatal10110/js-redis-server/pull/378
[#408]: https://github.com/fatal10110/js-redis-server/pull/408
[#410]: https://github.com/fatal10110/js-redis-server/pull/410
[#413]: https://github.com/fatal10110/js-redis-server/issues/413
[#414]: https://github.com/fatal10110/js-redis-server/issues/414

[#430]: https://github.com/fatal10110/js-redis-server/pull/430
[#437]: https://github.com/fatal10110/js-redis-server/issues/437
[#491]: https://github.com/fatal10110/js-redis-server/issues/491
[#442]: https://github.com/fatal10110/js-redis-server/issues/442
[#439]: https://github.com/fatal10110/js-redis-server/issues/439

[#415]: https://github.com/fatal10110/js-redis-server/issues/415
[#431]: https://github.com/fatal10110/js-redis-server/pull/431
[#451]: https://github.com/fatal10110/js-redis-server/issues/451
[#417]: https://github.com/fatal10110/js-redis-server/issues/417
[#443]: https://github.com/fatal10110/js-redis-server/issues/443
[#365]: https://github.com/fatal10110/js-redis-server/issues/365
[#366]: https://github.com/fatal10110/js-redis-server/issues/366
[#369]: https://github.com/fatal10110/js-redis-server/issues/369
[#455]: https://github.com/fatal10110/js-redis-server/issues/455
[#371]: https://github.com/fatal10110/js-redis-server/issues/371
[#416]: https://github.com/fatal10110/js-redis-server/issues/416
[#370]: https://github.com/fatal10110/js-redis-server/issues/370
[#379]: https://github.com/fatal10110/js-redis-server/issues/379
[#381]: https://github.com/fatal10110/js-redis-server/issues/381
[#444]: https://github.com/fatal10110/js-redis-server/issues/444
[#446]: https://github.com/fatal10110/js-redis-server/issues/446
[#486]: https://github.com/fatal10110/js-redis-server/pull/486
[#364]: https://github.com/fatal10110/js-redis-server/issues/364
[#384]: https://github.com/fatal10110/js-redis-server/issues/384
[#488]: https://github.com/fatal10110/js-redis-server/issues/488
[#489]: https://github.com/fatal10110/js-redis-server/issues/489
[#449]: https://github.com/fatal10110/js-redis-server/issues/449
[#492]: https://github.com/fatal10110/js-redis-server/issues/492
[#502]: https://github.com/fatal10110/js-redis-server/issues/502
[#503]: https://github.com/fatal10110/js-redis-server/issues/503
[#234]: https://github.com/fatal10110/js-redis-server/issues/234
[#512]: https://github.com/fatal10110/js-redis-server/issues/512
[#504]: https://github.com/fatal10110/js-redis-server/issues/504
[#498]: https://github.com/fatal10110/js-redis-server/issues/498
[#507]: https://github.com/fatal10110/js-redis-server/issues/507
[#380]: https://github.com/fatal10110/js-redis-server/issues/380
[#445]: https://github.com/fatal10110/js-redis-server/issues/445
[#527]: https://github.com/fatal10110/js-redis-server/issues/527
[#536]: https://github.com/fatal10110/js-redis-server/issues/536
[#537]: https://github.com/fatal10110/js-redis-server/issues/537
[#538]: https://github.com/fatal10110/js-redis-server/issues/538
[#539]: https://github.com/fatal10110/js-redis-server/issues/539
[#540]: https://github.com/fatal10110/js-redis-server/issues/540
[#493]: https://github.com/fatal10110/js-redis-server/issues/493
[#494]: https://github.com/fatal10110/js-redis-server/issues/494
[#499]: https://github.com/fatal10110/js-redis-server/issues/499
[#500]: https://github.com/fatal10110/js-redis-server/issues/500
[#214]: https://github.com/fatal10110/js-redis-server/issues/214
[#542]: https://github.com/fatal10110/js-redis-server/issues/542
[#543]: https://github.com/fatal10110/js-redis-server/issues/543
[#505]: https://github.com/fatal10110/js-redis-server/issues/505
[#32]: https://github.com/fatal10110/js-redis-server/issues/32
[#496]: https://github.com/fatal10110/js-redis-server/issues/496
[#501]: https://github.com/fatal10110/js-redis-server/issues/501
[#433]: https://github.com/fatal10110/js-redis-server/issues/433
[#456]: https://github.com/fatal10110/js-redis-server/issues/456
[#563]: https://github.com/fatal10110/js-redis-server/issues/563
[#566]: https://github.com/fatal10110/js-redis-server/issues/566
[#568]: https://github.com/fatal10110/js-redis-server/issues/568
[#567]: https://github.com/fatal10110/js-redis-server/issues/567
[#509]: https://github.com/fatal10110/js-redis-server/issues/509
[#564]: https://github.com/fatal10110/js-redis-server/issues/564
[#565]: https://github.com/fatal10110/js-redis-server/issues/565
[#534]: https://github.com/fatal10110/js-redis-server/issues/534
[#513]: https://github.com/fatal10110/js-redis-server/issues/513
[#528]: https://github.com/fatal10110/js-redis-server/issues/528
[#495]: https://github.com/fatal10110/js-redis-server/issues/495
[#519]: https://github.com/fatal10110/js-redis-server/issues/519
[#590]: https://github.com/fatal10110/js-redis-server/issues/590
[#249]: https://github.com/fatal10110/js-redis-server/issues/249
[#524]: https://github.com/fatal10110/js-redis-server/issues/524
[#514]: https://github.com/fatal10110/js-redis-server/issues/514
[#517]: https://github.com/fatal10110/js-redis-server/issues/517
[#506]: https://github.com/fatal10110/js-redis-server/issues/506
[#508]: https://github.com/fatal10110/js-redis-server/issues/508
[#510]: https://github.com/fatal10110/js-redis-server/issues/510
[#440]: https://github.com/fatal10110/js-redis-server/issues/440
[#457]: https://github.com/fatal10110/js-redis-server/issues/457
[#587]: https://github.com/fatal10110/js-redis-server/issues/587
[#594]: https://github.com/fatal10110/js-redis-server/issues/594
[#576]: https://github.com/fatal10110/js-redis-server/issues/576
[#577]: https://github.com/fatal10110/js-redis-server/issues/577
[#592]: https://github.com/fatal10110/js-redis-server/issues/592
[#589]: https://github.com/fatal10110/js-redis-server/issues/589
[#571]: https://github.com/fatal10110/js-redis-server/issues/571
[#596]: https://github.com/fatal10110/js-redis-server/issues/596
[#586]: https://github.com/fatal10110/js-redis-server/issues/586
[#583]: https://github.com/fatal10110/js-redis-server/issues/583
[#604]: https://github.com/fatal10110/js-redis-server/issues/604
[#610]: https://github.com/fatal10110/js-redis-server/issues/610
[#607]: https://github.com/fatal10110/js-redis-server/issues/607
[#613]: https://github.com/fatal10110/js-redis-server/issues/613
[#600]: https://github.com/fatal10110/js-redis-server/issues/600
[#490]: https://github.com/fatal10110/js-redis-server/issues/490
[#619]: https://github.com/fatal10110/js-redis-server/issues/619
[#624]: https://github.com/fatal10110/js-redis-server/issues/624
[#454]: https://github.com/fatal10110/js-redis-server/issues/454
[#541]: https://github.com/fatal10110/js-redis-server/issues/541
[#618]: https://github.com/fatal10110/js-redis-server/issues/618
[#459]: https://github.com/fatal10110/js-redis-server/issues/459
[#461]: https://github.com/fatal10110/js-redis-server/issues/461
[#609]: https://github.com/fatal10110/js-redis-server/issues/609
[#206]: https://github.com/fatal10110/js-redis-server/issues/206
[#650]: https://github.com/fatal10110/js-redis-server/issues/650
[#645]: https://github.com/fatal10110/js-redis-server/issues/645
[#643]: https://github.com/fatal10110/js-redis-server/issues/643
[#635]: https://github.com/fatal10110/js-redis-server/issues/635
[#642]: https://github.com/fatal10110/js-redis-server/issues/642
[#202]: https://github.com/fatal10110/js-redis-server/issues/202
[#205]: https://github.com/fatal10110/js-redis-server/issues/205
[#664]: https://github.com/fatal10110/js-redis-server/issues/664
[#521]: https://github.com/fatal10110/js-redis-server/issues/521
[#511]: https://github.com/fatal10110/js-redis-server/issues/511
[#522]: https://github.com/fatal10110/js-redis-server/issues/522
[#252]: https://github.com/fatal10110/js-redis-server/issues/252
[#85]: https://github.com/fatal10110/js-redis-server/issues/85
[#616]: https://github.com/fatal10110/js-redis-server/issues/616
[#686]: https://github.com/fatal10110/js-redis-server/issues/686
[#688]: https://github.com/fatal10110/js-redis-server/issues/688
[#689]: https://github.com/fatal10110/js-redis-server/issues/689
[#690]: https://github.com/fatal10110/js-redis-server/issues/690
[#700]: https://github.com/fatal10110/js-redis-server/issues/700
[#701]: https://github.com/fatal10110/js-redis-server/issues/701
[#704]: https://github.com/fatal10110/js-redis-server/issues/704
[#705]: https://github.com/fatal10110/js-redis-server/issues/705
[#706]: https://github.com/fatal10110/js-redis-server/issues/706
[#685]: https://github.com/fatal10110/js-redis-server/issues/685
[#657]: https://github.com/fatal10110/js-redis-server/issues/657
[#658]: https://github.com/fatal10110/js-redis-server/issues/658
[#703]: https://github.com/fatal10110/js-redis-server/issues/703
[#702]: https://github.com/fatal10110/js-redis-server/issues/702
[#718]: https://github.com/fatal10110/js-redis-server/issues/718
[#649]: https://github.com/fatal10110/js-redis-server/issues/649
[#668]: https://github.com/fatal10110/js-redis-server/issues/668
[#716]: https://github.com/fatal10110/js-redis-server/issues/716
[#691]: https://github.com/fatal10110/js-redis-server/issues/691
[#708]: https://github.com/fatal10110/js-redis-server/issues/708
[#687]: https://github.com/fatal10110/js-redis-server/issues/687
[#707]: https://github.com/fatal10110/js-redis-server/issues/707
[#692]: https://github.com/fatal10110/js-redis-server/issues/692
[#699]: https://github.com/fatal10110/js-redis-server/issues/699
[#717]: https://github.com/fatal10110/js-redis-server/issues/717
[#695]: https://github.com/fatal10110/js-redis-server/issues/695
[#696]: https://github.com/fatal10110/js-redis-server/issues/696
[#697]: https://github.com/fatal10110/js-redis-server/issues/697
[#693]: https://github.com/fatal10110/js-redis-server/issues/693
[#694]: https://github.com/fatal10110/js-redis-server/issues/694
[#709]: https://github.com/fatal10110/js-redis-server/issues/709
[#710]: https://github.com/fatal10110/js-redis-server/issues/710
[#711]: https://github.com/fatal10110/js-redis-server/issues/711
[#712]: https://github.com/fatal10110/js-redis-server/issues/712
[#714]: https://github.com/fatal10110/js-redis-server/issues/714
[#636]: https://github.com/fatal10110/js-redis-server/issues/636
[#640]: https://github.com/fatal10110/js-redis-server/issues/640
[#713]: https://github.com/fatal10110/js-redis-server/issues/713
[#665]: https://github.com/fatal10110/js-redis-server/issues/665
[#651]: https://github.com/fatal10110/js-redis-server/issues/651
[#715]: https://github.com/fatal10110/js-redis-server/issues/715
[unreleased]: https://github.com/fatal10110/js-redis-server/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/fatal10110/js-redis-server/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/fatal10110/js-redis-server/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/fatal10110/js-redis-server/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/fatal10110/js-redis-server/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/fatal10110/js-redis-server/releases/tag/v0.3.0
[#117]: https://github.com/fatal10110/js-redis-server/issues/117
[#119]: https://github.com/fatal10110/js-redis-server/issues/119
[#120]: https://github.com/fatal10110/js-redis-server/issues/120
[#216]: https://github.com/fatal10110/js-redis-server/issues/216
[#336]: https://github.com/fatal10110/js-redis-server/issues/336
[#337]: https://github.com/fatal10110/js-redis-server/issues/337
[#338]: https://github.com/fatal10110/js-redis-server/issues/338
[#339]: https://github.com/fatal10110/js-redis-server/issues/339
[#340]: https://github.com/fatal10110/js-redis-server/issues/340
[#342]: https://github.com/fatal10110/js-redis-server/issues/342
[#343]: https://github.com/fatal10110/js-redis-server/issues/343
[#344]: https://github.com/fatal10110/js-redis-server/issues/344
[#345]: https://github.com/fatal10110/js-redis-server/issues/345
[#346]: https://github.com/fatal10110/js-redis-server/issues/346
[#367]: https://github.com/fatal10110/js-redis-server/issues/367
[#368]: https://github.com/fatal10110/js-redis-server/issues/368
[#372]: https://github.com/fatal10110/js-redis-server/issues/372
[#390]: https://github.com/fatal10110/js-redis-server/issues/390
[#520]: https://github.com/fatal10110/js-redis-server/issues/520
[#574]: https://github.com/fatal10110/js-redis-server/issues/574
[#644]: https://github.com/fatal10110/js-redis-server/issues/644
[#646]: https://github.com/fatal10110/js-redis-server/issues/646
[#647]: https://github.com/fatal10110/js-redis-server/issues/647
[#648]: https://github.com/fatal10110/js-redis-server/issues/648
[#652]: https://github.com/fatal10110/js-redis-server/issues/652
[#653]: https://github.com/fatal10110/js-redis-server/issues/653
[#655]: https://github.com/fatal10110/js-redis-server/issues/655
[#719]: https://github.com/fatal10110/js-redis-server/issues/719
[#722]: https://github.com/fatal10110/js-redis-server/issues/722
[#723]: https://github.com/fatal10110/js-redis-server/issues/723
[#724]: https://github.com/fatal10110/js-redis-server/issues/724
[#725]: https://github.com/fatal10110/js-redis-server/issues/725
[#728]: https://github.com/fatal10110/js-redis-server/issues/728
[#731]: https://github.com/fatal10110/js-redis-server/issues/731
[#732]: https://github.com/fatal10110/js-redis-server/issues/732
[#734]: https://github.com/fatal10110/js-redis-server/issues/734
[#735]: https://github.com/fatal10110/js-redis-server/issues/735
[#737]: https://github.com/fatal10110/js-redis-server/issues/737
[#741]: https://github.com/fatal10110/js-redis-server/issues/741
[#744]: https://github.com/fatal10110/js-redis-server/issues/744
[#745]: https://github.com/fatal10110/js-redis-server/issues/745
[#746]: https://github.com/fatal10110/js-redis-server/issues/746
[#749]: https://github.com/fatal10110/js-redis-server/issues/749
[#752]: https://github.com/fatal10110/js-redis-server/issues/752
[#754]: https://github.com/fatal10110/js-redis-server/issues/754
[#757]: https://github.com/fatal10110/js-redis-server/issues/757
[#760]: https://github.com/fatal10110/js-redis-server/issues/760
[#762]: https://github.com/fatal10110/js-redis-server/issues/762
[#765]: https://github.com/fatal10110/js-redis-server/issues/765
[#766]: https://github.com/fatal10110/js-redis-server/issues/766
[#767]: https://github.com/fatal10110/js-redis-server/issues/767
[#774]: https://github.com/fatal10110/js-redis-server/issues/774
[#776]: https://github.com/fatal10110/js-redis-server/issues/776
[#778]: https://github.com/fatal10110/js-redis-server/issues/778
[#780]: https://github.com/fatal10110/js-redis-server/issues/780
[#782]: https://github.com/fatal10110/js-redis-server/issues/782
[#784]: https://github.com/fatal10110/js-redis-server/issues/784
[#790]: https://github.com/fatal10110/js-redis-server/issues/790
[#802]: https://github.com/fatal10110/js-redis-server/issues/802
[#806]: https://github.com/fatal10110/js-redis-server/issues/806
[#807]: https://github.com/fatal10110/js-redis-server/issues/807
[#808]: https://github.com/fatal10110/js-redis-server/issues/808
[#810]: https://github.com/fatal10110/js-redis-server/issues/810
[#811]: https://github.com/fatal10110/js-redis-server/issues/811
[#813]: https://github.com/fatal10110/js-redis-server/issues/813
[#814]: https://github.com/fatal10110/js-redis-server/issues/814
[#821]: https://github.com/fatal10110/js-redis-server/issues/821
[#823]: https://github.com/fatal10110/js-redis-server/issues/823
[#829]: https://github.com/fatal10110/js-redis-server/issues/829
[#832]: https://github.com/fatal10110/js-redis-server/issues/832
[#838]: https://github.com/fatal10110/js-redis-server/issues/838
[#842]: https://github.com/fatal10110/js-redis-server/issues/842
[#843]: https://github.com/fatal10110/js-redis-server/issues/843
[#845]: https://github.com/fatal10110/js-redis-server/issues/845
[#846]: https://github.com/fatal10110/js-redis-server/issues/846
[#850]: https://github.com/fatal10110/js-redis-server/issues/850
[#858]: https://github.com/fatal10110/js-redis-server/issues/858
[#860]: https://github.com/fatal10110/js-redis-server/issues/860
[#861]: https://github.com/fatal10110/js-redis-server/issues/861
[#864]: https://github.com/fatal10110/js-redis-server/issues/864
[#866]: https://github.com/fatal10110/js-redis-server/issues/866
[#868]: https://github.com/fatal10110/js-redis-server/issues/868
[#869]: https://github.com/fatal10110/js-redis-server/issues/869
[#870]: https://github.com/fatal10110/js-redis-server/issues/870
[#871]: https://github.com/fatal10110/js-redis-server/issues/871
[#872]: https://github.com/fatal10110/js-redis-server/issues/872
[#877]: https://github.com/fatal10110/js-redis-server/issues/877
[#879]: https://github.com/fatal10110/js-redis-server/issues/879
[#883]: https://github.com/fatal10110/js-redis-server/issues/883
[#884]: https://github.com/fatal10110/js-redis-server/issues/884
[#885]: https://github.com/fatal10110/js-redis-server/issues/885
[#887]: https://github.com/fatal10110/js-redis-server/issues/887
[#889]: https://github.com/fatal10110/js-redis-server/issues/889
[#890]: https://github.com/fatal10110/js-redis-server/issues/890
[#894]: https://github.com/fatal10110/js-redis-server/issues/894
[#896]: https://github.com/fatal10110/js-redis-server/issues/896
[#900]: https://github.com/fatal10110/js-redis-server/issues/900
[#902]: https://github.com/fatal10110/js-redis-server/issues/902
[#916]: https://github.com/fatal10110/js-redis-server/issues/916
[#923]: https://github.com/fatal10110/js-redis-server/issues/923
[#927]: https://github.com/fatal10110/js-redis-server/issues/927
[#930]: https://github.com/fatal10110/js-redis-server/issues/930
[#936]: https://github.com/fatal10110/js-redis-server/issues/936
[#938]: https://github.com/fatal10110/js-redis-server/issues/938
[#943]: https://github.com/fatal10110/js-redis-server/issues/943
[#945]: https://github.com/fatal10110/js-redis-server/issues/945
[#946]: https://github.com/fatal10110/js-redis-server/issues/946
[#948]: https://github.com/fatal10110/js-redis-server/issues/948
[#952]: https://github.com/fatal10110/js-redis-server/issues/952
[#954]: https://github.com/fatal10110/js-redis-server/issues/954
[#957]: https://github.com/fatal10110/js-redis-server/issues/957
[#960]: https://github.com/fatal10110/js-redis-server/issues/960
[#961]: https://github.com/fatal10110/js-redis-server/issues/961
[#962]: https://github.com/fatal10110/js-redis-server/issues/962
[#965]: https://github.com/fatal10110/js-redis-server/issues/965
[#966]: https://github.com/fatal10110/js-redis-server/issues/966
[#969]: https://github.com/fatal10110/js-redis-server/issues/969
[#973]: https://github.com/fatal10110/js-redis-server/issues/973
[#975]: https://github.com/fatal10110/js-redis-server/issues/975
[#978]: https://github.com/fatal10110/js-redis-server/issues/978
