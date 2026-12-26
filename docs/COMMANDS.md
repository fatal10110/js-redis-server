# Redis Commands Implementation Status

This page answers three questions about a command: is it supported, with which options, and where does it differ
from a real server.

**How to read it**

- Every command listed with its syntax is implemented. What is missing is under "Not implemented" in its section and
  in [Not implemented](#not-implemented).
- A version limit stands at the end of an entry, for example _Redis 7.4+, Valkey 9.0_. An entry without one works on
  every profile.
- "7.0+" means Redis 7.0 and later. "Valkey" without a number means every Valkey profile.
- There is no `valkey-8.1` preset. What Valkey 8.1 added is on `valkey-9.0`, so it is marked _Valkey 8.1+_.
- "Differences from real Redis" lists what a test could trip over. Everything else is meant to answer like the real
  server of the profile, error texts included.

Limits depend on the [compatibility profile](API.md#compatibility-profiles) the server runs with; the default is
`redis-8.0`. [What changes between profiles](PROFILE-DIFFERENCES.md) compares them by family, and the
[compatibility matrix](COMPATIBILITY-MATRIX.md) shows every version-gated command and behavior.

**Contents**

1. [Connection](#1-connection-commands): [AUTH](#auth), [CLIENT](#client), [CLIENT TRACKING](#client-tracking)
2. [Server](#2-server-commands): [INFO](#info), [MONITOR](#monitor), [COMMAND](#command), [CONFIG](#config),
   [DEBUG](#debug), [replication](#replication--node-role)
3. [Generic keys](#3-generic-key-commands): [encodings](#object-encoding), [DUMP and MIGRATE](#dump-restore-and-migrate),
   [SORT](#sort)
4. [Strings](#4-string-commands)
5. [Hashes](#5-hash-commands)
6. [Lists](#6-list-commands)
7. [Sets](#7-set-commands): [member order](#order-of-set-members)
8. [Sorted sets](#8-sorted-set-commands)
9. [Streams](#9-stream-commands)
10. [Scan family](#10-scan-family)
11. [Transactions](#11-transaction-commands)
12. [Scripting and functions](#12-scripting-commands)
13. [Cluster](#13-cluster-commands)
14. [Pub/Sub](#14-pubsub-commands): [keyspace notifications](#keyspace-notifications)
15. [Persistence](#15-persistence-commands)
16. [ACL](#16-acl-commands)
17. [Bitmaps](#17-bitmap-commands)
18. [HyperLogLog](#18-hyperloglog-commands)
19. [Geo](#19-geo-commands)
20. [Vector sets](#20-vector-set-commands-redis-80)
21. [Not implemented](#not-implemented)

## 1. Connection Commands

- `PING [message]` - Reply `PONG`, or `message`.
- `ECHO message` - Reply `message`. Refused on a subscribed RESP2 connection, allowed on RESP3.
- `SELECT index` - Change the selected database. For cluster nodes see [databases](#databases-of-a-cluster-node).
- `HELLO [protover [AUTH username password] [SETNAME clientname]]` - Switch between RESP2 and RESP3, and optionally
  log in and name the connection. The reply has the role of a cluster node, and the availability zone when one is set
  (_Valkey 8.1+_).
- `RESET` - Put the connection back to its defaults: login, `MULTI`, `WATCH`, RESP version, database, `READONLY`,
  client name and `CLIENT NO-TOUCH`. `CLIENT NO-EVICT` is reset too on _Redis 7.2+, Valkey_. `CLIENT SETINFO` and
  `CLIENT CAPA` values stay.
- `QUIT` - Reply `OK` and close the connection.
- `POST` and `Host:` - The two commands with which Redis guards against HTTP requests. They close the connection
  without a reply. On newer profiles they are unknown commands, and the connection closes the same way. _Redis 6.2
  only._

### AUTH

- `AUTH password` - Log in as the `default` user.
- `AUTH username password` - Log in as any user, also one made with [`ACL SETUSER`](#16-acl-commands).

The password comes from the `requirepass` option (`--requirepass`) or from `CONFIG SET requirepass`.

Without a password:

- `AUTH password` answers the "no password configured" error.
- `AUTH default <anything>` answers `OK`.

With a password:

- A new connection may run only `AUTH`, `HELLO`, `QUIT` and `RESET` (`RESET` on _Redis 7.0+, Valkey_). Everything else
  answers `NOAUTH Authentication required.`; `EXEC` answers `EXECABORT` with the same text.
- An unknown command or a wrong number of arguments is reported before `NOAUTH`. On Valkey 9.0 it is the other way
  round.
- A connection that was open before the password was set stays logged in.
- A connection that has not logged in is closed, and its unsent replies are lost, when it piles up too much:
  - more than 1 MB of commands that wait behind an `AUTH` which `CLIENT PAUSE` holds back (_Redis 7.4+, Valkey 8.0+_);
  - more than 1 KB of replies to one pipeline (30 `NOAUTH` errors fit), or 16 KB in the first 0.2 seconds of the
    connection (_Redis 7.4+, Valkey 9.0_). `RESET` brings this limit back on Redis, but not on Valkey.
- When the password is removed again, a connection that never logged in may run everything except `HELLO`, which still
  answers `NOAUTH`.

`AUTH` and `HELLO` cannot be called from Lua, as on a real server.

**Difference from real Redis: a failed login in a pipeline always gets its error.** The mock always answers a failed
`AUTH` or `HELLO ... AUTH` with `WRONGPASS`. Redis 7.2 to 8.0 and Valkey 7.2 to 8.1 send nothing while an earlier
reply of the connection is still unwritten. That happens in a pipeline, and always inside `MULTI`, where the `EXEC`
reply then lacks an item. A client would wait forever for the missing reply, so the mock does not copy this.

### CLIENT

- `CLIENT ID` - The id of the connection.
- `CLIENT GETNAME` - The name of the connection.
- `CLIENT SETNAME connection-name` - Set the name; an empty name clears it. Printable ASCII without spaces only.
- `CLIENT SETINFO LIB-NAME|LIB-VER value` - Record the client library. Same character rule. _Redis 7.2+, Valkey._
- `CLIENT INFO` - One line of `key=value` fields about the current connection.
- `CLIENT LIST [TYPE type | ID client-id [client-id ...]]` - The same line for every connection of the node, for those
  of one type, or for the given ids. On _Valkey 8.1+_ it takes the [filters of `CLIENT KILL`](#client-kill-filters)
  instead.
- `CLIENT KILL ip:port` and `CLIENT KILL filter [filter ...]` - Close connections, see
  [the filters](#client-kill-filters).
- `CLIENT PAUSE timeout [WRITE|ALL]` - Hold back the commands of all clients, see [CLIENT PAUSE](#client-pause).
- `CLIENT UNPAUSE` - End the pause.
- `CLIENT UNBLOCK client-id [TIMEOUT|ERROR]` - Wake a client that waits in a blocking command. It gets the command's
  timeout reply, or an `UNBLOCKED` error with `ERROR`. The reply is `1` if the client was blocked, else `0`.
- `CLIENT REPLY ON|OFF|SKIP` - Drop all replies until `ON`, or only the next one, see [CLIENT REPLY](#client-reply).
- `CLIENT NO-EVICT ON|OFF` - Set the no-eviction flag of the connection. _Redis 7.0+, Valkey._
- `CLIENT NO-TOUCH ON|OFF` - Commands of this connection no longer count as an access for `OBJECT IDLETIME` and
  `OBJECT FREQ`. _Redis 7.2+, Valkey._
- `CLIENT TRACKING`, `CLIENT CACHING`, `CLIENT GETREDIR`, `CLIENT TRACKINGINFO` - Client-side caching, see
  [CLIENT TRACKING](#client-tracking).
- `CLIENT CAPA capability [capability ...]` - Declare what the client supports. `redirect` is the only known name;
  others are ignored. _Valkey 8.0+._
- `CLIENT IMPORT-SOURCE ON|OFF` - Mark the connection as the import source, which sees expired keys while the server is
  in [import mode](#import-mode). Outside that mode `ON` is an error. _Valkey 8.1+._
- `CLIENT HELP` - List the subcommands.

#### Fields of CLIENT LIST and CLIENT INFO

A line has the fields of the profile's version, in its order:

| Fields | Profiles |
| --- | --- |
| `ssub`, `resp` | Redis 7.0+, Valkey |
| `lib-name`, `lib-ver` | Redis 7.2+, Valkey |
| `watch` | Redis 7.4+, Valkey |
| `io-thread` | Redis 8.0 |
| `tot-net-in`, `tot-net-out`, `tot-cmds` | Valkey |
| `capa` | Valkey 8.1+ |

- `cmd` is the last command as the command table names it: `client|info` from 7.0, `client` on 6.2.
- `fd` is `-1` on a connection without a socket.
- `flags`, `multi`, `watch`, `idle` and `redir` follow the connection.
- Buffer, memory and network counters are always 0.
- On RESP3 the reply is a verbatim string.

#### CLIENT KILL filters

Several filters can be combined; a connection has to match all of them.

| Filter | Profiles |
| --- | --- |
| `ID client-id`, `ADDR ip:port`, `LADDR ip:port`, `USER username`, `SKIPME YES\|NO` | all |
| `TYPE normal\|master\|slave\|replica\|pubsub` | all |
| `TYPE primary` | Valkey |
| `MAXAGE seconds` | Redis 7.4+, Valkey |
| `ID id [id ...]` with several ids | Valkey 8.1+ |
| `NAME`, `IDLE seconds`, `FLAGS`, `DB`, `IP`, `LIB-NAME`, `LIB-VER`, `CAPA` | Valkey 9.0 |
| `NOT-` before any filter except `MAXAGE`, `IDLE` and `SKIPME` | Valkey 9.0 |

`SKIPME` is on by default for `CLIENT KILL` and off for `CLIENT LIST`.

A client that kills itself inside `MULTI` gets the `EXEC` reply up to the kill, under a header that counts every
command. That is what real servers send.

#### CLIENT PAUSE

- Commands are held back, not refused, until the timeout or `CLIENT UNPAUSE`. A `MONITOR` connection is not paused.
- `ALL`, the default, holds back every command, `CLIENT UNPAUSE` included.
- `WRITE` holds back writes, commands that may replicate, and an `EXEC` whose queue has one.
- A second pause keeps the later end time and the stricter mode.
- `CLIENT UNBLOCK` answers `0` for a client that is only paused. Several real versions crash there.

**Difference from real Redis: a paused blocking command still times out.** When a pause held back a blocking command
with a timeout (`BLPOP key 0.1`), some releases never time it out afterwards. The servers behind `redis-7.4`,
`redis-8.0` and `valkey-8.0` are among them. Later releases fixed it, and the mock times out on every profile.

#### CLIENT REPLY

- Pub/Sub messages and other pushes still arrive while replies are off. `MONITOR` lines do not.
- When the reply of a `QUIT`, of a `CLIENT KILL` of the own connection or of a protocol error is dropped, the
  connection stays open and its input is ignored. Real servers do the same.

**Difference from real Redis: `CLIENT REPLY` inside `MULTI`.** Real servers other than Valkey 9.0 send an `EXEC` reply
with fewer items than its header promises, which breaks the client's connection. The mock does not copy that:

- `SKIP` answers `OK` in its slot of the `EXEC` reply. Real servers leave the slot out. The first command after `EXEC`
  gets no reply on both.
- `OFF` without a later `ON` in the same transaction: the mock sends no `EXEC` reply. Real servers send only its
  header.
- `OFF` with a later `ON`: the mock's reply has an item for every command. Real servers leave out those between `OFF`
  and `ON`.
- Valkey 9.0 refuses `CLIENT REPLY` inside `MULTI`, and so does the mock on `valkey-9.0`.

#### CLIENT subcommands in Lua

Scripts cannot call `CLIENT`; the call fails with `This Redis command is not allowed from script`. On Redis 7.0+ and
Valkey there are two exceptions, as on real servers:

- `CLIENT HELP` runs. So does the `HELP` of `ACL`, `SCRIPT`, `CONFIG` and `FUNCTION`.
- A subcommand the profile does not know fails as an unknown command.

`RESET` cannot be called from a script either. `QUIT` neither: from 7.0 it is not allowed, on 6.2 it is unknown.

#### Differences from real Redis

- `CLIENT CAPA redirect` changes nothing. A real standalone replica redirects such a client, but this server never
  becomes a standalone replica.

### CLIENT TRACKING

- `CLIENT TRACKING ON|OFF [REDIRECT client-id] [PREFIX prefix ...] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]` - Tell the client
  when keys it has cached change.
- `CLIENT CACHING YES|NO` - In `OPTIN` or `OPTOUT` mode, track or skip the keys of the next command, or of the whole
  next `MULTI`/`EXEC`.
- `CLIENT GETREDIR` - The id of the client that gets the messages: `0` without a redirect, `-1` when tracking is off.
- `CLIENT TRACKINGINFO` - The flags, redirect and prefixes in use.

How it works:

- **Default mode** remembers every key the client reads with a read-only command, also in `MULTI` and in scripts. The
  key's next change, expiry or eviction sends one `invalidate` message.
- **`BCAST`** sends all changed keys under each prefix, batched once per turn of the event loop.
- `FLUSHDB` and `FLUSHALL` send a null, which means "drop everything".
- A RESP3 connection gets `invalidate` pushes. A RESP2 client uses `REDIRECT` to a second connection that has
  subscribed to `__redis__:invalidate`.
- When the redirect target goes away, the client gets `tracking-redir-broken`.

**Difference from real Redis:** there is no `tracking-table-max-keys` limit, so no key is dropped because the table is
full.

## 2. Server Commands

### INFO

- `INFO [section ...]` - Information and statistics about the server. Several sections on _Redis 7.0+, Valkey_.

Sections: `server`, `clients`, `memory`, `persistence`, `stats`, `replication`, `cpu`, `cluster`, `keyspace`,
`modules`, `commandstats`, `errorstats`, `latencystats` (_7.0+, Valkey_), `threads` and `keysizes` (_Redis 8.0_). The
groups `default`, `all` and `everything` work too. On RESP3 the reply is a verbatim string.

Most fields are fixed or zero, enough for a client's handshake but no real measurements. These are live:

| Field | Value |
| --- | --- |
| `tcp_port`, `process_id` | The listening port (6379 without one) and the Node process |
| `connected_clients`, `maxclients`, `rejected_connections` | The server's connections |
| `maxmemory`, `maxmemory_human`, `maxmemory_policy` | The configured values |
| `blocked_clients` | Clients waiting in a blocking command |
| `total_connections_received`, `total_commands_processed` | Counted until `CONFIG RESETSTAT` |
| `expired_keys`, `keyspace_hits`, `keyspace_misses`, `total_error_replies` | Counted until `CONFIG RESETSTAT` |
| `acl_access_denied_auth`, `_cmd`, `_key`, `_channel` | ACL refusals since the start (Redis 7.2+, Valkey) |
| `expires`, `avg_ttl` in `keyspace` | Keys with a TTL, and their exact mean TTL in ms |
| `subexpiry` in `keyspace` | Hashes with field TTLs (Redis 7.4+) |
| `keys_with_volatile_items` in `keyspace` | The same count (Valkey 9.0) |

`commandstats`, `errorstats` and `latencystats` have a line per command or error since the last `CONFIG RESETSTAT`,
with this server's own times. From 7.0 a subcommand has its own line (`cmdstat_config|get`).

Differences from real Redis:

- `evicted_keys` stays 0, because nothing is ever evicted. `acl_access_denied_tls_cert` (Valkey 9.0) stays 0 too.
- `avg_ttl` is exact. A real server estimates it from samples, starting at 0.
- `keysizes` counts exactly. On a real 8.0.0 the counts drift after some commands, even below zero.
- `errorstats`: when a script catches an error with `redis.pcall` and returns the same text with `redis.error_reply()`,
  real servers count it twice and this one once.
- The sections of the modules bundled with the Redis 8.0 image are missing.

### MONITOR

- `MONITOR` - Reply `OK`, then stream one line per command that any connection of the node runs, the monitoring one
  included.

A line has the time, the database, the client address and the quoted arguments, as in Redis.

**What is shown**

- Commands that run, also when they answer an error or refuse their own arguments (`SET k v EX abc`).
- Queued commands once, when `EXEC` runs them.
- Calls from a script, with `lua` as their source, after the line of the `EVAL` or `FCALL` itself.
- A blocking command once, when it starts to wait.

**What is not shown**

- Unknown commands, wrong argument counts and, from 7.0, unknown subcommands.
- Commands refused before they run, such as with `NOAUTH`, and cluster redirects. A refused `EXEC` is shown.
- Admin commands such as `CONFIG GET`. From 7.0 this goes by subcommand, so `CONFIG HELP` is shown.
- The passwords in `AUTH`, `HELLO` and `MIGRATE`, which are redacted.
- A command that `CLIENT PAUSE` held back, on the profiles `redis-7.2`, `redis-7.4`, `redis-8.0` and `valkey-8.0`.
  Scripts are shown there too.

**On the monitoring connection**

- Commands that read or write keys, publish or run scripts fail with `ERR Replica can't interact with the keyspace`.
  `PING`, `ECHO`, `SELECT`, `CLIENT`, `INFO`, `MULTI` and the like still run.
- Each own command's line follows its reply. `CLIENT REPLY OFF` and `SKIP` drop the lines made while they last.
- A second `MONITOR` gets no reply. Inside `MULTI` and in scripts `MONITOR` is refused.

**Difference from real Redis: `EXEC` on the monitoring connection.** Real servers write the line of each queued
command into the middle of the `EXEC` reply, so a client reads a wrong result. The mock sends the whole reply first,
then the same lines in the same order. If the queue kills the connection itself, the mock closes it without those
lines.

### COMMAND

- `COMMAND` - Details of every command of the server.
- `COMMAND COUNT` - How many commands the server has.
- `COMMAND INFO [command-name ...]` - Arity, flags, key positions, ACL categories, tips and key specs. Without names it
  lists every command; on 6.2 it answers an empty array.
- `COMMAND LIST [FILTERBY MODULE module|ACLCAT category|PATTERN pattern]` - Command names. _Redis 7.0+, Valkey._
- `COMMAND DOCS [command-name ...]` - The documentation of the profile's version: summary, history, arguments and
  subcommands. _Redis 7.0+, Valkey._
- `COMMAND GETKEYS command [arg ...]` - The keys of a call, without running it.
- `COMMAND GETKEYSANDFLAGS command [arg ...]` - The same with access flags. _Redis 7.0+, Valkey._
- `COMMAND HELP` - List the subcommands.

The metadata comes from real servers of each version. The list has the commands this server implements, so
`COMMAND COUNT` is lower than on a real server. A command added with `extraCommands` is listed with what it declares.

The order of the commands in `COMMAND DOCS`, and of the subcommands below a command, is not defined. Real servers
answer in hash-table order.

### CONFIG

- `CONFIG GET parameter [parameter ...]` - Read parameters by name or glob pattern, in any case. Several on _Redis 7.0+,
  Valkey_.
- `CONFIG SET parameter value [parameter value ...]` - Change parameters, all or none. Several pairs on _Redis 7.0+,
  Valkey_.
- `CONFIG RESETSTAT` - Reset the counters of `INFO`.
- `CONFIG REWRITE` - Always the error of a server without a config file.
- `CONFIG HELP` - List the subcommands.

Values are kept in memory, start with the real servers' defaults and are checked like on a real server: type, range,
memory units such as `1mb`, and the error text of the profile.

#### Parameters with an effect

| Parameter | Effect |
| --- | --- |
| `notify-keyspace-events` | Turns on [keyspace notifications](#keyspace-notifications) |
| `requirepass` | The password of the `default` user, see [AUTH](#auth) |
| `proto-max-bulk-len` | The largest argument and string, see [below](#proto-max-bulk-len) |
| `maxclients` | Limits TCP connections |
| `min-replicas-to-write`, `min-replicas-max-lag` | Refuses writes, see [below](#min-replicas-to-write) |
| `import-mode` | Nothing expires by itself, see [below](#import-mode) (Valkey 8.1+) |
| `port` | Moves the listener; open connections stay, `0` stops listening |
| `acl-pubsub-default`, `acllog-max-len` | See [ACL](#16-acl-commands) |
| `hash-max-*`, `list-max-listpack-size`, `set-max-*`, `zset-max-*` | [Encodings](#object-encoding), scan paging, set order |
| `hll-sparse-max-bytes` | When a HyperLogLog becomes dense |
| `maxmemory-policy` | Whether `OBJECT IDLETIME` or `OBJECT FREQ` answers; nothing is evicted |
| `save` | Whether `FLUSHALL` saves the empty dataset |
| `appendonly` | What `WAITAOF` counts as synced |
| `latency-tracking`, `latency-tracking-info-percentiles` | What `INFO latencystats` records and prints (7.0+, Valkey) |
| `latency-monitor-threshold` | Only the text of `LATENCY DOCTOR` |
| `availability-zone` | What `HELLO` reports (Valkey); startup value from the `availabilityZone` option |
| `cluster-require-full-coverage` | Whether one [slot without an owner](#slots-without-an-owner) takes the cluster down |
| `cluster-slot-stats-enabled` | Whether `CLUSTER SLOT-STATS` counts CPU and network (Valkey) |
| `cluster-slot-migration-log-max-len` | How many finished slot migrations are kept (Valkey 9.0) |

#### Parameters without an effect

- Stored and reported only: `maxmemory`, `maxmemory-clients`, `maxmemory-samples`, `appendfsync`, `loglevel`, `timeout`,
  `tcp-keepalive`, `bind-source-addr`, `protected-mode`, `lua-time-limit` and `busy-reply-threshold` (_7.0+, Valkey_).
- `protected-mode` is `yes`, but the mock refuses no client over it.
- The server never answers `BUSY`. The [`luaInstructionLimit`](API.md#createredisserver) option ends a long script.
- Cannot be changed: `databases`, `cluster-databases` (_Valkey 9.0_), `daemonize`, `cluster-enabled`, `aclfile`,
  `enable-debug-command`, `io-threads-do-reads` (up to Redis 7.4 and on Valkey 8.0) and `io-threads`. Valkey 9.0 takes
  `io-threads`, without an effect.
- `bind` reports the listener's address. Setting another one fails.

#### Names and order

- On 7.0+ and Valkey the old `*-ziplist-*` names are aliases of `*-listpack-*`. On 6.2 only the ziplist names exist.
- On 7.0+ and Valkey a full parameter name comes back as you wrote it (`MaxMemory`). A pattern answers with the table's
  spelling.
- `min-slaves-to-write` and `min-slaves-max-lag` are other names of the two `min-replicas` parameters, on every version.
- The order of the parameters that a pattern matches is not defined, as on real servers.

#### proto-max-bulk-len

The value has to be between 1 MB and 2^63 - 1. It is enforced in three places, as in Redis:

1. **Any argument.** A longer one is a protocol error, and the connection is closed.
2. **`APPEND` and `SETRANGE`.** A result over the limit is refused.
3. **Bit offsets** of `SETBIT`, `GETBIT` and `BITFIELD`. An offset past the limit is refused. At the default of 512 MB
   that is 2^32.

#### min-replicas-to-write

While a master has fewer good replicas than this, it answers every write with
`NOREPLICAS Not enough good replicas to write.` A standalone server has no replicas, so there any value but `0` refuses
all writes. A cluster master counts its replicas. `0`, the default, turns the check off, and so does
`min-replicas-max-lag 0`.

- In `MULTI` a refused write aborts the transaction. An `EXEC` with a write in its queue is refused as a whole.
- In a script only the writes are refused. A script with a `#!` line, or a function, is refused itself unless it has the
  `no-writes` flag.
- `INFO replication` has `min_slaves_good_slaves` while the check is on.

#### import-mode

_Valkey 8.1+._ With `CONFIG SET import-mode yes` a master leaves the removal of expired keys to the client that imports
them. `no` is the default. Turned off again, the server expires what is due at once.

- No key or hash field is removed because its time is over. `DBSIZE` and `INFO` count those still stored.
- A connection that sent `CLIENT IMPORT-SOURCE ON` sees and changes expired keys and fields like any other. Its mark, the
  flag `I` of `CLIENT LIST`, stays until `CLIENT IMPORT-SOURCE OFF`, also after `RESET` and once the mode is off.
- For every other connection they are missing, but `HLEN` counts expired fields. A write to an expired key removes it
  first. `DEL` answers 1 for one.
- A blocked `BLPOP` and the like gets an expired key only if an import source stored it.
- A time already past is stored instead of deleting the key or field, by `SET`, `GETEX`, `RESTORE`, `HSETEX`, `HGETEX`
  and the `EXPIRE` and `HEXPIRE` families.

#### Differences from real Redis

- The mock knows only the parameters on this page. Any other is unknown to it, for example `stream-node-max-entries`.
- Every replica of a cluster master counts as a good one for `min-replicas-to-write`, whatever `min-replicas-max-lag` is
  and however far [`replicaUpdateDelayMs`](API.md#createrediscluster) puts it behind.
- `CONFIG GET databases` answers 16 on a standalone server with another `databaseCount`. Real servers answer the
  configured number ([#999](https://github.com/fatal10110/js-redis-server/issues/999)).
- A `proto-max-bulk-len` over 512 MB does not let `APPEND`, `SETRANGE`, `SETBIT` or a writing `BITFIELD` build a larger
  string. They answer their usual error, so that the test process survives. Reads past 512 MB answer `0`, as in Redis.
- On a client mock without a listener, setting `port` to anything but `0` fails.

### DBSIZE

- `DBSIZE` - The number of keys in the selected database.

### FLUSHDB / FLUSHALL

- `FLUSHDB [ASYNC|SYNC]` - Delete every key of the selected database.
- `FLUSHALL [ASYNC|SYNC]` - Delete every key of every database. It also saves the empty dataset, as `SAVE` does, unless
  `CONFIG SET save ""` was run.

`ASYNC` and `SYNC` are accepted and do the same here. Neither command clears the script cache; only `SCRIPT FLUSH` does.

### TIME

- `TIME` - The server's time as Unix seconds and microseconds.

### MEMORY

- `MEMORY USAGE key [SAMPLES count]` - The estimated size of a key in bytes.
- `MEMORY STATS` - A breakdown of the memory use, with the fields of the profile's version.
- `MEMORY DOCTOR` - The "instance is empty" text below an estimated 5 MiB, "no issue" above.
- `MEMORY MALLOC-STATS` - A placeholder in jemalloc's format.
- `MEMORY PURGE` - Does nothing.
- `MEMORY HELP` - List the subcommands.

The byte counts are estimated from the stored data. They are not what a real server's allocator would report.

### SLOWLOG

- `SLOWLOG GET [count]` - Always empty: the mock records no slow commands.
- `SLOWLOG LEN` - Always 0.
- `SLOWLOG RESET` - Reply `OK`.
- `SLOWLOG HELP` - List the subcommands.

### LATENCY

- `LATENCY HISTOGRAM [command ...]` - How long commands took since the last `CONFIG RESETSTAT`, with this server's own
  times. The order of the commands is not defined, as on real servers. _Redis 7.0+, Valkey._
- `LATENCY LATEST` and `LATENCY HISTORY event` - Always empty: the mock records no latency events.
- `LATENCY GRAPH event` - Always the "no samples" error.
- `LATENCY RESET [event ...]` - Always 0.
- `LATENCY DOCTOR` - Says that monitoring is disabled or, with a `latency-monitor-threshold`, that there was no spike.
- `LATENCY HELP` - List the subcommands.

### DEBUG

On Redis 7.0+ and Valkey `DEBUG` is refused, as on a real server, unless you start the server with the
`enableDebugCommand` option (`--enable-debug-command`): `yes` for everyone, `local` for loopback clients. Redis 6.2
always runs it.

- `DEBUG SLEEP seconds` - Stall every client of the server, or of the cluster node. Fractions are fine.
- `DEBUG RELOAD [NOSAVE] [NOFLUSH] [MERGE]` - Save the dataset, empty the server and load it again. TTLs, functions and
  scripts stay; encodings are rebuilt, idle times reset and watched keys count as modified.
- `DEBUG OBJECT key [FAST]` - Encoding, reference count, serialized length and access fields. `FAST` on _Valkey_.
- `DEBUG HELP` - The text of the profile's version. It also lists subcommands that are not implemented.

Every other subcommand is answered as unknown.

The saved file is kept in memory. `DEBUG RELOAD NOSAVE` loads what the last `SAVE`, `BGSAVE`, `DEBUG RELOAD` or saving
`FLUSHALL` wrote.

Differences from real Redis:

- `DEBUG RELOAD NOFLUSH` without `MERGE` answers an error when a key already exists. A real server crashes.
- The address in `DEBUG OBJECT` is made up.

### LOLWUT

- `LOLWUT [VERSION version] [arg ...]` - The ASCII art of a version, or the server version where there is none.

Art 5 and 6 is an empty canvas of the requested size. The poem of version 8 (Redis 8.0.2+) is always the same.

### Replication / node role

- `ROLE` - The role of the server. A cluster replica reports its master, a cluster master its replicas. A standalone
  server is a master without replicas.
- `REPLICAOF host port`, `REPLICAOF NO ONE` and the older name `SLAVEOF` - Checked and answered with `OK`. Refused in
  cluster mode.
- `WAIT numreplicas timeout` - Wait until that many replicas have the client's writes, or until the timeout. The
  replicas of a cluster node lag by the [`replicaUpdateDelayMs`](API.md#createrediscluster) option.
- `WAITAOF numlocal numreplicas timeout` - The same for the append-only file. A server with `appendonly yes` counts as
  synced at once. _Redis 7.2+, Valkey._
- `FAILOVER [TO host port [FORCE]] [ABORT] [TIMEOUT milliseconds]` - The options are checked, then the command is
  refused: there are no replicas, or the server is in cluster mode.

Not implemented: `SYNC`, `PSYNC` and `REPLCONF`, the internal replication protocol.

Differences from real Redis:

- After `REPLICAOF host port` the server stays a master. A real one becomes a replica.
- The replication offset in `INFO replication`, `ROLE` and `CLUSTER SHARDS` counts changes, not bytes. Without replicas
  it stays 0.

### SWAPDB

- `SWAPDB index1 index2` - Swap two databases with their TTLs. Clients stay in the database they selected; those that
  watch or wait for a key are affected as on a real server. Refused in cluster mode.

## 3. Generic Key Commands

- `DEL key [key ...]` - Delete keys.
- `UNLINK key [key ...]` - Delete keys. Does the same as `DEL` here.
- `EXISTS key [key ...]` - How many of the keys exist.
- `TOUCH key [key ...]` - Count the keys that exist and mark them as accessed.
- `TYPE key` - The type of the value.
- `RANDOMKEY` - A random key, or nil when the database is empty.
- `RENAME key newkey` - Rename a key.
- `RENAMENX key newkey` - Rename a key if the new name is free.
- `COPY source destination [DB destination-db] [REPLACE]` - Copy a value with its TTL, also to another database. Reply
  `0` if the destination exists and `REPLACE` is missing.
- `MOVE key db` - Move a key with its TTL to another database. Reply `0` if the source is missing or the target exists.
  Refused in cluster mode.
- `KEYS pattern` - The keys that match a glob pattern.
- `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` - Walk through the keys, see [Scan Family](#10-scan-family).
- `OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key` - See [OBJECT](#object-encoding).
- `DUMP`, `RESTORE`, `RESTORE-ASKING`, `MIGRATE` - See [DUMP, RESTORE and MIGRATE](#dump-restore-and-migrate).
- `SORT`, `SORT_RO` - See [SORT](#sort).

### Expiration

- `TTL key` / `PTTL key` - The remaining time to live, in seconds or milliseconds.
- `EXPIRETIME key` / `PEXPIRETIME key` - The Unix time of the expiry, in seconds or milliseconds. _Redis 7.0+, Valkey._
- `PERSIST key` - Remove the TTL.
- `EXPIRE key seconds [NX|XX|GT|LT]` - Set a TTL in seconds.
- `PEXPIRE key milliseconds [NX|XX|GT|LT]` - Set a TTL in milliseconds.
- `EXPIREAT key unix-time-seconds [NX|XX|GT|LT]` - Set the expiry as a Unix time in seconds.
- `PEXPIREAT key unix-time-milliseconds [NX|XX|GT|LT]` - Set the expiry as a Unix time in milliseconds.

`NX`, `XX`, `GT` and `LT` need _Redis 7.0+ or Valkey_. `XX` can be combined with `GT` or `LT`; other combinations are
refused.

### OBJECT ENCODING

`OBJECT ENCODING key` answers the encoding that a real server of the profile would use:

| Type | Encodings |
| --- | --- |
| string | `int`, `embstr`, `raw` |
| list | `quicklist`; small lists `listpack` on Redis 7.2+ and Valkey |
| hash | small: `ziplist` on 6.2, `listpack` from 7.0; large: `hashtable` |
| hash with field TTLs | small: `listpackex` on Redis 7.4+; `hashtable` on Valkey 9.0 |
| set | integers only: `intset`; other small sets: `listpack` on Redis 7.2+ and Valkey; else `hashtable` |
| sorted set | small: `ziplist` on 6.2, `listpack` from 7.0; large: `skiplist` |
| stream | `stream` |
| vector set | `raw` |

The `*-max-*` settings decide what is small.

- `OBJECT REFCOUNT key` - `2147483647` for the shared integers 0 to 9999, except on Valkey 9.0. Otherwise `1`, or `2` for
  a string that the same `MULTI` stored before.
- `OBJECT IDLETIME key` - Seconds since the last access. An error under an LFU `maxmemory-policy`.
- `OBJECT FREQ key` - The access counter. An error unless the `maxmemory-policy` is an LFU one.
- `OBJECT HELP` - List the subcommands.

`TTL`, `TYPE`, `EXISTS`, `OBJECT` and clients with `CLIENT NO-TOUCH` do not count as an access.

**Difference from real Redis:** before Valkey 8.1, all keys that hold the same integer from 0 to 9999 share one access
time and one counter. Here every key has its own. The counter always uses the default `lfu-log-factor` and
`lfu-decay-time`.

### DUMP, RESTORE and MIGRATE

- `DUMP key` - The value in the real RDB format of the profile's version. A real server can load it.
- `RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]` - Create a key from the
  output of `DUMP`, also of a real server of the same or an older version. A deadline in the past creates nothing.
- `RESTORE-ASKING key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]` - `RESTORE` for a
  cluster node that imports the key's slot. `MIGRATE` sends it.
- `MIGRATE host port key|"" destination-db timeout [COPY] [REPLACE] [AUTH password | AUTH2 username password] [KEYS key ...]` -
  Move keys over TCP to another server, real or mock.

How `MIGRATE` behaves:

- A moved key is deleted at the source unless `COPY` is given. The reply is `NOKEY` when no key exists.
- An error of the target is passed on. Keys that were accepted before it still move.
- A connection problem or a timeout answers `IOERR`.
- The source serves no other client while it waits, like a real server.

Differences from real Redis:

- `DUMP` is byte-identical for keys built by plain writes. For lists and streams the bytes follow the current content,
  not the key's history. Large sets and hashes are written in insertion order; a real server's order is random.
- `RESTORE` refuses a truncated payload with a valid checksum. Real servers keep the part they could read.
- From a script `MIGRATE` answers only argument errors and `NOKEY`. A call that would need the target fails with
  `MIGRATE cannot run asynchronously from scripts`.
- The [socketless client mocks](SOCKETLESS-MOCKS.md) (`createIoredisMock`, `createNodeRedisMock`) listen on no TCP
  port, so nothing can migrate to them.

### SORT

- `SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA] [STORE destination]` - Sort a list,
  set or sorted set. Numeric unless `ALPHA` is given. `STORE` writes the result to a list and replies its length.
- `SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA]` - The same without `STORE`.
  _Redis 7.0+, Valkey._

A sorted set is sorted by its members, not by its scores. `BY` and `GET` take a key pattern (`weight_*`), a field of a
hash (`object_*->field`), and `GET` also `#` for the element itself. A `BY` without `*`, such as `BY nosort`, keeps the
stored order.

On a cluster node a pattern has to point to the slot of the sorted key:

- On `redis-6.2`, `redis-7.0` and `redis-7.2` every `GET`, and every `BY` with a `*`, is refused.
- `GET #` is allowed on `redis-7.4`, `redis-8.0` and `valkey-9.0`, but not on `valkey-8.0`.
- The error comes when the command runs. Inside `MULTI` it is therefore in the reply of `EXEC`.

**Difference from real Redis:** with `BY`, `ALPHA` and a `LIMIT` that leaves elements out, Redis can reorder elements
with equal weights. The mock keeps them in their stored order.

## 4. String Commands

- `GET key` - The value of a key.
- `SET key value [NX | XX | IFEQ comparison-value] [GET] [expiration]` - Set a key. The expiration is one of
  `EX seconds`, `PX milliseconds`, `EXAT unix-time-seconds`, `PXAT unix-time-milliseconds` and `KEEPTTL`.
  - `NX` together with `GET`: _Redis 7.0+, Valkey_.
  - `IFEQ` sets the key only if it holds the given value: _Valkey 8.1+_.
- `SETNX key value` - Set a key if it does not exist.
- `SETEX key seconds value` - Set a key with a TTL in seconds.
- `PSETEX key milliseconds value` - Set a key with a TTL in milliseconds.
- `MGET key [key ...]` - The values of several keys.
- `MSET key value [key value ...]` - Set several keys.
- `MSETNX key value [key value ...]` - Set several keys if none of them exists.
- `GETSET key value` - Set a key and reply its old value.
- `GETDEL key` - Reply the value and delete the key.
- `GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST]` - Reply the
  value and change its TTL.
- `DELIFEQ key value` - Delete a key if it holds the given value. _Valkey 9.0._
- `APPEND key value` - Append to a string.
- `STRLEN key` - The length of a string.
- `GETRANGE key start end` - Part of a string.
- `SUBSTR key start end` - The deprecated name of `GETRANGE`.
- `SETRANGE key offset value` - Overwrite part of a string.
- `INCR key` / `DECR key` - Add or subtract one.
- `INCRBY key increment` / `DECRBY key decrement` - Add or subtract an integer.
- `INCRBYFLOAT key increment` - Add a floating point number.
- `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]` - The longest common subsequence of two strings.
  _Redis 7.0+, Valkey._
- `STRALGO LCS [IDX] [LEN] [MINMATCHLEN len] [WITHMATCHLEN] STRINGS a b | KEYS k1 k2` - The older form of `LCS`.
  _Redis 6.2 only._

`APPEND`, `SETRANGE` and `LCS` refuse a result over [`proto-max-bulk-len`](#proto-max-bulk-len), like Redis.

## 5. Hash Commands

- `HSET key field value [field value ...]` - Set fields.
- `HSETNX key field value` - Set a field if it does not exist.
- `HMSET key field value [field value ...]` - Set fields. Deprecated, use `HSET`.
- `HGET key field` - The value of a field.
- `HMGET key field [field ...]` - The values of several fields.
- `HGETALL key` - All fields and values: a map on RESP3, a flat array on RESP2.
- `HKEYS key` / `HVALS key` - All fields, or all values.
- `HLEN key` - The number of fields.
- `HEXISTS key field` - Whether a field exists.
- `HSTRLEN key field` - The length of a field's value.
- `HDEL key field [field ...]` - Delete fields.
- `HINCRBY key field increment` - Add an integer to a field.
- `HINCRBYFLOAT key field increment` - Add a floating point number to a field.
- `HRANDFIELD key [count [WITHVALUES]]` - Random fields.
- `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]` - Walk through a hash, see [Scan Family](#10-scan-family).

### Field expiration

_Redis 7.4+, Valkey 9.0:_

- `HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set field TTLs in seconds.
- `HPEXPIRE key milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set field TTLs in milliseconds.
- `HEXPIREAT key unix-time-seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set the expiry as a Unix time in
  seconds.
- `HPEXPIREAT key unix-time-milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - The same in milliseconds.
- `HPERSIST key FIELDS numfields field [field ...]` - Remove field TTLs.
- `HTTL key FIELDS numfields field [field ...]` / `HPTTL ...` - Remaining time in seconds or milliseconds.
- `HEXPIRETIME key FIELDS numfields field [field ...]` / `HPEXPIRETIME ...` - Unix time of the expiry in seconds or
  milliseconds.

_Redis 8.0, Valkey 9.0:_

- `HGETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST] FIELDS numfields field [field ...]` -
  Read fields and change their TTLs.
- `HSETEX key [FNX|FXX] [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | KEEPTTL] FIELDS numfields field value [field value ...]` -
  Set fields with a TTL, optionally only if none (`FNX`) or all (`FXX`) of them exist.

_Redis 8.0:_

- `HGETDEL key FIELDS numfields field [field ...]` - Read fields and delete them. Not on `valkey-9.0`, because Valkey has
  it from 9.1.

### Differences from real Redis: hashes

- **Order of `HRANDFIELD`.** A count that covers the hash replies all of it in insertion order. A smaller count replies
  its sample in that order too. Redis does so from 7.2 for small hashes. On 6.2 and 7.0, and for large hashes, the real
  order is random.
- **Large negative counts** of `HRANDFIELD`, `SRANDMEMBER` and `ZRANDMEMBER` work as in Redis over a connection. In a Lua
  script and in the in-memory client the whole reply has to fit in memory.
- **Empty hashes on Valkey 9.0.** `HSETEX` with a time in the past leaves a missing key as an empty hash, as the real
  server does. `HRANDFIELD` on it crashes a real 9.0.0; here it replies nil or an empty array.
- **Expired fields** are removed by a background sweep, or when any command touches the hash. A real server with active
  expiry turned off removes a field only when that field is read.

## 6. List Commands

- `LPUSH key element [element ...]` / `RPUSH key element [element ...]` - Add elements at the head or tail.
- `LPUSHX key element [element ...]` / `RPUSHX key element [element ...]` - The same, only if the key exists.
- `LPOP key [count]` / `RPOP key [count]` - Remove and return elements from the head or tail.
- `LLEN key` - The length of the list.
- `LRANGE key start stop` - A range of elements.
- `LINDEX key index` - One element.
- `LSET key index element` - Replace one element.
- `LINSERT key BEFORE|AFTER pivot element` - Insert next to the first element equal to `pivot`.
- `LREM key count element` - Remove elements equal to `element`.
- `LTRIM key start stop` - Keep only a range.
- `LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]` - The positions of matching elements.
- `LMOVE source destination LEFT|RIGHT LEFT|RIGHT` - Move an element between two lists.
- `RPOPLPUSH source destination` - The older form of `LMOVE ... RIGHT LEFT`.
- `LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT count]` - Pop from the first list that is not empty. _Redis 7.0+,
  Valkey._

Blocking variants, which wait up to `timeout` seconds (`0` waits forever):

- `BLPOP key [key ...] timeout` / `BRPOP key [key ...] timeout`
- `BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout`
- `BRPOPLPUSH source destination timeout` - Deprecated, use `BLMOVE`.
- `BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]` - _Redis 7.0+, Valkey._

### Blocking commands in Lua

A blocking pop never waits in a script. With nothing to pop it answers its timeout reply at once, even with timeout 0,
as on a real server.

- `BLMPOP` and `BZMPOP` run in scripts wherever they exist.
- `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BZPOPMIN` and `BZPOPMAX` run in scripts on Redis 7.2+ and Valkey. Redis 6.2
  and 7.0 refuse them.

## 7. Set Commands

- `SADD key member [member ...]` - Add members.
- `SREM key member [member ...]` - Remove members.
- `SCARD key` - The number of members.
- `SMEMBERS key` - All members.
- `SISMEMBER key member` - Whether a value is a member.
- `SMISMEMBER key member [member ...]` - The same for several values.
- `SPOP key [count]` - Remove and return random members.
- `SRANDMEMBER key [count]` - Return random members without removing them.
- `SMOVE source destination member` - Move a member between sets.
- `SDIFF key [key ...]` / `SDIFFSTORE destination key [key ...]` - Difference.
- `SINTER key [key ...]` / `SINTERSTORE destination key [key ...]` - Intersection.
- `SINTERCARD numkeys key [key ...] [LIMIT limit]` - The size of the intersection. _Redis 7.0+, Valkey._
- `SUNION key [key ...]` / `SUNIONSTORE destination key [key ...]` - Union.
- `SSCAN key cursor [MATCH pattern] [COUNT count]` - Walk through a set, see [Scan Family](#10-scan-family).

On RESP3, `SMEMBERS`, `SPOP` with a count, `SDIFF`, `SINTER` and `SUNION` reply a set.

### Order of set members

`SMEMBERS`, `SSCAN`, `SORT` and `SRANDMEMBER` with a covering count reply the order in which Redis stores the set:

- **Only integers, up to `set-max-intset-entries` (512):** ascending.
- **A set that began with integers and got another member:** the integers first, ascending, then the new members in
  insertion order. It does not become sorted again.
- **Any other set:** insertion order.

The commands that combine sets follow the same rules:

- `SINTER` replies in the order of the smallest set. `SINTERSTORE` stores an all-integer result sorted.
- `SUNION`, `SDIFF` and their `STORE` forms add the members one by one to an empty set, so an all-integer result is
  sorted.
- On Redis 8.0 and Valkey, `SUNION` and `SDIFF` without `STORE` keep the order of the sources instead, when one of them
  is not an integer-only set.
- `SPOP` with a count that covers the set replies like `SUNION` of that key.
- On `redis-6.2` and `redis-7.0` a large `SPOP` that leaves only integers sorts what is left.

**Difference from real Redis: large sets.** Redis keeps some sets in a hash table, whose order is undefined:

- sets of more than 128 members, or with a member over 64 bytes, unless they hold only integers;
- integer sets that outgrow `set-max-intset-entries`;
- before 7.2, every set that is not integer-only.

The mock replies those in the order described above. Do not rely on it in a test that also runs against a real server.

`SRANDMEMBER` and `SPOP` with a count smaller than the set reply their random sample in storage order. That is one of
the orders a real server can give.

## 8. Sorted Set Commands

- `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]` - Add members or change scores.
- `ZINCRBY key increment member` - Add to a score.
- `ZREM key member [member ...]` - Remove members.
- `ZCARD key` - The number of members.
- `ZSCORE key member` / `ZMSCORE key member [member ...]` - The score of one or several members.
- `ZRANK key member [WITHSCORE]` / `ZREVRANK key member [WITHSCORE]` - The position, counted from the lowest or highest
  score. `WITHSCORE` on _Redis 7.2+, Valkey_.
- `ZRANDMEMBER key [count [WITHSCORES]]` - Random members.
- `ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]` - Walk through a sorted set, see
  [Scan Family](#10-scan-family).

Scores and increments can be `inf`, `+inf` and `-inf`. An increment that gives NaN is refused.

**Ranges**

- `ZRANGE key min max [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]` - A range by position, score or name.
- `ZRANGESTORE destination source min max [BYSCORE|BYLEX] [REV] [LIMIT offset count]` - Store such a range.
- `ZREVRANGE key start stop [WITHSCORES]` - By position, highest score first. It takes no other option, as in Redis.
- `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` - By score.
- `ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]` - By score, highest first.
- `ZRANGEBYLEX key min max [LIMIT offset count]` - By name.
- `ZREVRANGEBYLEX key max min [LIMIT offset count]` - By name, last first.
- `ZCOUNT key min max` / `ZLEXCOUNT key min max` - Count a range by score or name.
- `ZREMRANGEBYRANK key start stop`, `ZREMRANGEBYSCORE key min max`, `ZREMRANGEBYLEX key min max` - Remove a range.

Score bounds can be `-inf`, `+inf` and exclusive (`(5`). Name bounds are `-`, `+`, `[member` and `(member`.

**Pops**

- `ZPOPMIN key [count]` / `ZPOPMAX key [count]` - Remove and return the lowest or highest members.
- `ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]` - Pop from the first sorted set that is not empty. _Redis 7.0+,
  Valkey._
- `BZPOPMIN key [key ...] timeout` / `BZPOPMAX key [key ...] timeout` - Blocking pops.
- `BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]` - Blocking `ZMPOP`. _Redis 7.0+, Valkey._

**Set operations**

- `ZUNION numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]` - Union.
- `ZINTER numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]` - Intersection.
- `ZDIFF numkeys key [key ...] [WITHSCORES]` - Difference.
- `ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]` - Store a union.
- `ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]` - Store an intersection.
- `ZDIFFSTORE destination numkeys key [key ...]` - Store a difference.
- `ZINTERCARD numkeys key [key ...] [LIMIT limit]` - The size of an intersection. `LIMIT 0` means no limit. _Redis 7.0+,
  Valkey._

A plain set counts as a sorted set with all scores 1. A `STORE` command with an empty result deletes the destination.

### Differences from real Redis: sorted sets

- **Order of `ZRANDMEMBER`.** A count that covers the sorted set replies all of it from the highest rank down, as in
  Redis. A smaller count replies its sample from the lowest rank up. Redis does so from 7.2 for small sorted sets; on 6.2
  and 7.0, and for large ones, the real order is random.
- **Spelling of scores in `ZSCAN`.** For a large sorted set `ZSCAN` spells scores with 17 digits
  (`0.10000000000000001`) on every version, as real servers do. For a small one it spells them like `ZSCORE`.
- **`-0`.** From 7.0 a small sorted set stores the score `-0` as `0`, and a large one keeps it, as in Redis.

## 9. Stream Commands

- `XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold [LIMIT count]] <*|id> field value [field value ...]` - Append an
  entry. An id like `1700000000000-*`, with an automatic sequence number, needs _Redis 7.0+ or Valkey_.
- `XLEN key` - The number of entries.
- `XRANGE key start end [COUNT count]` / `XREVRANGE key end start [COUNT count]` - Entries in ascending or descending
  order.
- `XDEL key id [id ...]` - Delete entries.
- `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT count]` - Trim by length or by smallest id.
- `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` - Read new entries. `$` as id means only
  entries added from now on. `+` means the last entry (_Redis 7.4+, Valkey_).
- `XSETID key last-id [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]` - Set the last id. The options need
  _Redis 7.0+ or Valkey_.
- `XINFO STREAM key [FULL [COUNT count]]` - Details of a stream.
- `XINFO GROUPS key` / `XINFO CONSUMERS key group` / `XINFO HELP` - Its groups, the consumers of a group, and help.

**Consumer groups**

- `XGROUP CREATE key group id|$ [MKSTREAM] [ENTRIESREAD entries-read]` - Create a group. `ENTRIESREAD` on _Redis 7.0+,
  Valkey_.
- `XGROUP SETID key group id|$ [ENTRIESREAD entries-read]` - Move a group to another id. Same limit.
- `XGROUP DESTROY key group` - Delete a group.
- `XGROUP CREATECONSUMER key group consumer` / `XGROUP DELCONSUMER key group consumer` - Create or delete a consumer.
- `XGROUP HELP` - List the subcommands.
- `XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] [NOACK] STREAMS key [key ...] id [id ...]` - Read
  as a consumer of a group.
- `XACK key group id [id ...]` - Acknowledge entries.
- `XPENDING key group [[IDLE min-idle-time] start end count [consumer]]` - Entries that wait for an `XACK`.
- `XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME unix-time-ms] [RETRYCOUNT count] [FORCE] [JUSTID] [LASTID id]` -
  Take over pending entries.
- `XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]` - Take over entries that were idle too long.

A blocked `XREADGROUP` ends with `NOGROUP` when its stream is deleted or its group destroyed, and with `WRONGTYPE` when
the stream is overwritten with another type.

### Differences from real Redis: streams

- `MAXLEN ~` and `MINID ~` remove whole nodes only, as in Redis. Nodes always have the default size of 100 entries or
  4096 bytes, because `stream-node-max-entries` and `stream-node-max-bytes` cannot be set.
- `DUMP` does not write the entries that were deleted from a node.
- `radix-tree-keys` and `radix-tree-nodes` in `XINFO STREAM` are approximations.

## 10. Scan Family

- `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` - The keys of the database.
- `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]` - The fields and values of a hash. `NOVALUES` leaves the
  values out (_Redis 7.4+, Valkey_).
- `SSCAN key cursor [MATCH pattern] [COUNT count]` - The members of a set.
- `ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]` - The members and scores of a sorted set. `NOSCORES` leaves
  the scores out (_Valkey_).
- `KEYS pattern` - All matching keys at once.

**Guarantee.** An element that exists during the whole scan is returned, whatever is added, deleted or expires between
two calls.

**Order.** A scan over several pages has no useful order, as in Redis.

**Small collections come back whole.** `HSCAN`, `SSCAN` and `ZSCAN` return a small hash, set or sorted set in one reply
with cursor `0`, whatever the `COUNT`. Only a collection that a real server would keep in a hash table or skip list is
paged. The [`*-max-*` settings](#object-encoding) decide which one it is. A test for paging needs enough elements: more
than 512 fields, or more than 128 members.

**Options and errors**, all as on a real server:

- `TYPE` works only with `SCAN`. For an unknown type name Valkey answers an error, Redis an empty scan.
- `NOVALUES` on another command than `HSCAN`, and on Valkey `NOSCORES` on another than `ZSCAN`, is an error that names
  the right command. On a profile without the option it is a syntax error.
- `HSCAN`, `SSCAN` and `ZSCAN` look up the key before they read their options. A missing key gives an empty scan even
  with a wrong option.

## 11. Transaction Commands

- `MULTI` - Start a transaction.
- `EXEC` - Run the queued commands.
- `DISCARD` - Drop the queue.
- `WATCH key [key ...]` - Make `EXEC` fail when one of the keys changes before it.
- `UNWATCH` - Forget the watched keys.

What to expect, as on a real server:

- An unknown command or subcommand, or a wrong number of arguments, is refused when it is queued, and `EXEC` answers
  `EXECABORT`.
- Any other argument error (`SET k v BOGUS`) is queued. Its error is in the reply of `EXEC`, and the other commands run.
- In cluster mode `CROSSSLOT` and `MOVED` come when a command is queued.
- A watched key that expires makes `EXEC` fail. From 7.0 a key that had already expired at `WATCH` does not.
- Scripts cannot call any of the five commands.

## 12. Scripting Commands

- `EVAL script numkeys [key ...] [arg ...]` - Run a Lua script.
- `EVALSHA sha1 numkeys [key ...] [arg ...]` - Run a cached script.
- `EVAL_RO script numkeys [key ...] [arg ...]` / `EVALSHA_RO sha1 numkeys [key ...] [arg ...]` - Run a script that may not
  write. _Redis 7.0+, Valkey._
- `SCRIPT LOAD script` - Put a script into the cache and reply its SHA1.
- `SCRIPT EXISTS sha1 [sha1 ...]` - Whether scripts are in the cache.
- `SCRIPT SHOW sha1` - The text of a cached script. _Valkey._
- `SCRIPT FLUSH [ASYNC|SYNC]` - Empty the cache.
- `SCRIPT KILL` - Always `NOTBUSY`: no script is ever running when the command arrives.
- `SCRIPT DEBUG YES|SYNC|NO` - Checked and answered with `OK`. There is no debug mode.
- `SCRIPT HELP` - List the subcommands.

Commands called from a script run through the same code as commands from a client. Which commands a script may not call
depends on the profile's version. `SPOP`, `SRANDMEMBER` and `HRANDFIELD` are allowed everywhere; for the blocking pops
see [Blocking commands in Lua](#blocking-commands-in-lua).

`redis.acl_check_cmd(command [, arg ...])` tells a script whether its user may make a call. _Redis 7.0+, Valkey._

### Script flags

A script may start with `#!lua [flags=...]` on _Redis 7.0+ and Valkey_:

| Flag | Effect |
| --- | --- |
| `no-writes` | The script may not write. It may not call `PUBLISH`, `SPUBLISH` and `PFCOUNT` either. |
| `no-cluster` | The script does not run on a cluster node. |
| `allow-cross-slot-keys` | The script may touch keys of several slots on a cluster node. |
| `allow-oom`, `allow-stale` | Accepted, without an effect. |

- The `_RO` commands refuse a script that starts with `#!lua` but has no `no-writes` flag.
- On a cluster node, a script with `#!lua` keeps to one slot: that of its declared keys, or of the first key it touches.
  The same holds for every function. A script without `#!lua` is not checked.
- A replica in `READONLY` mode serves scripts and functions with `no-writes`, as a real one does. It sends other
  functions and `#!lua` scripts to the master.

### Functions

_Redis 7.0+, Valkey:_

- `FCALL function numkeys [key ...] [arg ...]` - Call a function.
- `FCALL_RO function numkeys [key ...] [arg ...]` - Call a function that has the `no-writes` flag.
- `FUNCTION LOAD [REPLACE] function-code` - Load a library. The code starts with `#!lua name=<library>`.
- `FUNCTION DELETE library-name` - Delete a library.
- `FUNCTION LIST [LIBRARYNAME pattern] [WITHCODE]` - List the libraries. The pattern ignores case.
- `FUNCTION STATS` - How many libraries and functions are loaded.
- `FUNCTION DUMP` - Save all libraries to one value.
- `FUNCTION RESTORE serialized-value [FLUSH|APPEND|REPLACE]` - Load that value again.
- `FUNCTION FLUSH [ASYNC|SYNC]` - Delete all libraries.
- `FUNCTION KILL` - Always `NOTBUSY`, like `SCRIPT KILL`.
- `FUNCTION HELP` - List the subcommands.

A library that is refused changes nothing, even with `REPLACE`. A function name can exist only once across all
libraries, and `FCALL` finds it in any case.

### Differences from real Redis: scripts and functions

- **Long scripts are ended, not reported as busy.** A script stops with an error after 50 million Lua instructions. The
  [`luaInstructionLimit`](API.md#createredisserver) option changes the limit. The same limit ends a `FUNCTION LOAD`,
  with Redis's timeout error, where Redis waits 500 ms.
- **Large integers.** `string.format('%d', n)` and `tonumber(text, 16)` stop at 32 bits, so
  `string.format('%d', 1700000000000)` gives `2147483647`. Use `%.0f` or `tostring`
  ([#698](https://github.com/fatal10110/js-redis-server/issues/698)). Numbers that a script returns or passes to
  commands are correct.
- **Function libraries keep no state.** A library runs again on every `FCALL`, so a counter or cache in its local
  variables starts over ([#694](https://github.com/fatal10110/js-redis-server/issues/694)).
- **Isolation of functions.** A library that assigns to `redis` is not refused for that. A function can still reach
  `KEYS` and `ARGV` through `_G`.
- **`FUNCTION DUMP`** returns a format that only this server can load.
- **Text replies on RESP3, Redis 6.2 only.** After `redis.setresp(3)` a real 6.2 cannot convert replies like that of
  `INFO`, and the script gets a function value. In the mock it gets a table. A script that returns the reply answers null
  on both.

## 13. Cluster Commands

**Reading the cluster**

- `CLUSTER INFO` - The state of the cluster.
- `CLUSTER NODES` - The nodes with their roles and slots, as text.
- `CLUSTER SLOTS` - Slot ranges and their nodes.
- `CLUSTER SHARDS` - Shards with their slot ranges and nodes. _Redis 7.0+, Valkey._
- `CLUSTER MYID` - The id of the node.
- `CLUSTER MYSHARDID` - The id of the node's shard, the same on a master and its replicas. _Redis 7.2+, Valkey._
- `CLUSTER REPLICAS node-id` / `CLUSTER SLAVES node-id` - The replicas of a master.
- `CLUSTER LINKS` - The connections between the nodes. _Redis 7.0+, Valkey._
- `CLUSTER COUNT-FAILURE-REPORTS node-id` - Always 0: no node is reported as failing.
- `CLUSTER KEYSLOT key` - The slot of a key.
- `CLUSTER COUNTKEYSINSLOT slot` - How many keys of a slot the node holds in the selected database.
- `CLUSTER GETKEYSINSLOT slot count` - Those keys.
- `CLUSTER SLOT-STATS SLOTSRANGE start end | ORDERBY metric [LIMIT n] [ASC|DESC]` - The `key-count` of each slot. With
  `cluster-slot-stats-enabled yes` also `cpu-usec`, `network-bytes-in` and `network-bytes-out`. _Valkey._
- `CLUSTER HELP` - The text of the profile's version. It also lists subcommands that are not implemented.

**Per connection**

- `READONLY` - Let a replica serve reads for the slots of its master.
- `READWRITE` - End that mode.
- `ASKING` - Let the next command, or the next `MULTI`, use a slot that the node is importing.

**Changing the cluster**

- `CLUSTER SETSLOT slot IMPORTING node-id | MIGRATING node-id | NODE node-id | STABLE` - Move a slot by hand, see
  [Moving slots](#moving-slots).
- `CLUSTER ADDSLOTS slot [slot ...]` - Give the node slots that have no owner, see
  [Slots without an owner](#slots-without-an-owner).
- `CLUSTER ADDSLOTSRANGE start end [start end ...]` - The same for whole ranges. _Redis 7.0+, Valkey._
- `CLUSTER DELSLOTS slot [slot ...]` - Take slots from their owner, whichever node it is.
- `CLUSTER DELSLOTSRANGE start end [start end ...]` - The same for whole ranges. _Redis 7.0+, Valkey._
- `CLUSTER FLUSHSLOTS` - Take all its slots from the node, which must have no keys.
- `CLUSTER BUMPEPOCH` - Give the node the greatest config epoch.
- `CLUSTER SET-CONFIG-EPOCH epoch` - Always refused, as the nodes of the mock have their epochs from the start.
- `CLUSTER SAVECONFIG` - Answers `OK`. The mock has no `nodes.conf`.
- `CLUSTER MIGRATESLOTS SLOTSRANGE start end [start end ...] NODE node-id [SLOTSRANGE ...]` - Move slots with their keys
  to another master. _Valkey 9.0._
- `CLUSTER GETSLOTMIGRATIONS` - The migrations of the node, newest first. _Valkey 9.0._
- `CLUSTER CANCELSLOTMIGRATIONS` - Cancel unfinished migrations. _Valkey 9.0._
- `CLUSTER FLUSHSLOT slot [ASYNC|SYNC]` - Delete the node's keys of a slot in every database. _Valkey 9.0._
- `CLUSTER REPLICATE node-id` - Make the node a replica of that master. A master must be empty and have no slots.
- `CLUSTER REPLICATE NO ONE` - Turn a replica into an empty master without slots. _Valkey 9.0._
- `CLUSTER FAILOVER [FORCE|TAKEOVER]` - Make a replica the master of its shard, see [Failover](#failover).

### Moving slots

`SETSLOT` works with `redis-cli --cluster reshard`. While a slot is open, commands follow the rules of the profile's
version:

- The `MIGRATING` node serves keys it still has and answers `ASK` for the others.
- The `IMPORTING` node answers `MOVED` unless the client sent `ASKING`.
- A command with several keys, of which some are missing, answers `TRYAGAIN`. On Redis 6.2 the migrating node answers
  `ASK` instead.
- Inside `MULTI` this is checked when a command is queued and again at `EXEC`. Valkey 9.0 looks for the keys only at
  `EXEC`.

`SETSLOT ... NODE` moves the slot. The old owner refuses it while it still has keys of the slot. If another node is told
instead, the old owner deletes its keys. Its clients that wait for a key of the slot get `MOVED`, and its shard
subscribers are unsubscribed. The slot stays `MIGRATING` on the old owner until it is told too, but not on Valkey 8.0 and
later.

`CLUSTER NODES` lists the open slots of the node you ask on its own line. From Valkey 8.0 a replica lists those of its
master.

The ioredis and node-redis client mocks follow `ASK` like the real clients.

### Failover

Send `CLUSTER FAILOVER` to a replica. It answers `OK` and then takes the slots of its master. The old master and the
other replicas become its replicas, and the old master answers `MOVED` for its slots. The data stays, and
ioredis and node-redis cluster clients follow.

- Without an option, the replica first applies every write that
  [`replicaUpdateDelayMs`](API.md#createrediscluster) still holds back. With `FORCE` and `TAKEOVER` those writes are
  lost.
- `TAKEOVER` changes the role before the `OK`. The other two forms wait until the command, or the `EXEC` or script it is
  in, is over.
- Blocked clients of the old master and of the other replicas get an `UNBLOCKED` error and are disconnected. On _Valkey
  9.0_ they get `MOVED` if the node no longer serves their keys, and stay blocked if not.

### Slots without an owner

After `DELSLOTS` or `FLUSHSLOTS` a slot has no owner until a master takes it with `ADDSLOTS` or `SETSLOT ... NODE`. As
long as one slot has none, the whole cluster is down:

- A command with a key in that slot answers `CLUSTERDOWN Hash slot not served`.
- A command with a key in any other slot answers `CLUSTERDOWN The cluster is down`. So do blocked clients.
- Commands without keys work, and so does shard pub/sub in slots that have an owner.
- `CLUSTER INFO` shows `cluster_state:fail` and how many slots are assigned.

With `CONFIG SET cluster-require-full-coverage no` on a node, that node goes on serving the other slots.

`DELSLOTS` leaves the keys of the slot where they are. They can be read again when the same node takes the slot back.

### Databases of a cluster node

Only _Valkey 9.0_ has more than one database per cluster node, with the
[`databasesPerNode`](API.md#createrediscluster) option. Everywhere else `SELECT` of another database is refused.

`CONFIG GET cluster-databases` answers that number on _Valkey 9.0_. Other versions do not know the parameter.
`CONFIG GET databases` answers 1 on a cluster node of _Redis 7.2+_ and _Valkey 8.0_, and 16 on the others.

### Cluster commands on a standalone server

`CLUSTER`, `READONLY`, `READWRITE` and `ASKING` answer `ERR This instance has cluster support disabled`, as a real server
does. Exceptions:

- An unknown `CLUSTER` subcommand gets the unknown-subcommand error on Redis 7.0+ and Valkey.
- `READWRITE` answers `OK` on Redis 6.2.
- `READONLY` and `READWRITE` answer `OK` on Valkey.

### Not implemented: cluster

Which nodes a cluster has is fixed when it starts, so these are answered as unknown subcommands
([#960](https://github.com/fatal10110/js-redis-server/issues/960)):

- `CLUSTER MEET`, `FORGET`, `RESET`
- `CLUSTER SYNCSLOTS`, which only nodes send each other (_Valkey 9.0_)

### Differences from real Redis: cluster

- Nodes do not talk to each other over the network. Every node knows a slot's new owner at once, and `CLUSTER LINKS`
  shows links that never change.
- `CLUSTER DELSLOTS` and `FLUSHSLOTS` take a slot from its owner for every node. A real node only forgets the owner
  itself. The others keep it, and tell the node again if the slot was not its own.
- `CLUSTER ADDSLOTS` on a replica answers `OK` and changes nothing. A real replica takes the slot, but no other node
  hears of it.
- A failover always wins and is over at once. A real one takes a moment, in which `ROLE` still shows the old role and
  then a replica that connects. No master ever fails, so no replica takes over by itself.
- After `CLUSTER REPLICATE` the replica has the data of its new master at once.
- On _Redis 7.4_ and _8.0_, a real replica that stays with a master turned replica keeps its old shard id. Here it moves
  to that master's shard, as `CLUSTER MYSHARDID` and `CLUSTER SHARDS` show.
- On _Valkey 9.0_, a new master whose old one had keys but no slots does not take the slots of those keys.
- If a slot is being moved while its source fails over, a real Redis 7.2 importing node can answer
  `CLUSTERDOWN Hash slot not served`. Here it answers `MOVED`.
- The cluster is up again as soon as every slot has an owner. A real master that had no slot at all waits a few seconds.
- `CONFIG SET cluster-require-full-coverage yes` takes the cluster down at once if a slot has no owner. A real node stays
  up until its next cluster change, such as another `DELSLOTS`.
- `CLUSTER SETSLOT ... TIMEOUT milliseconds` (Valkey) is checked and has no effect, because slots move at once.
- A master that gives away its last slot stays a master. A real one becomes a replica of the new owner.
- `CLUSTER MIGRATESLOTS` replies first and then moves the keys in one step. A job is therefore `connecting`, `success`,
  `failed` or `cancelled`, never in between. `CLUSTER CANCELSLOTMIGRATIONS` finds only jobs of the same `MULTI`.
- `CLUSTER SLOT-STATS` does not count the bytes of replication.

## 14. Pub/Sub Commands

- `PUBLISH channel message` - Send a message.
- `SUBSCRIBE channel [channel ...]` / `UNSUBSCRIBE [channel ...]` - Subscribe to channels.
- `PSUBSCRIBE pattern [pattern ...]` / `PUNSUBSCRIBE [pattern ...]` - Subscribe to patterns.
- `PUBSUB CHANNELS [pattern]` / `PUBSUB NUMSUB [channel ...]` / `PUBSUB NUMPAT` - Active channels, subscribers per
  channel, and the number of patterns.
- `PUBSUB HELP` - List the subcommands.

_Redis 7.0+, Valkey:_

- `SPUBLISH shardchannel message` - Send a message within one shard.
- `SSUBSCRIBE shardchannel [shardchannel ...]` / `SUNSUBSCRIBE [shardchannel ...]` - Subscribe to shard channels.
- `PUBSUB SHARDCHANNELS [pattern]` / `PUBSUB SHARDNUMSUB [shardchannel ...]` - The same information for shard channels.

**Subscribed connections.** On RESP2 a connection with a subscription may run only the subscribe and unsubscribe
commands, `PING`, `RESET` and `QUIT`. On RESP3 it may run everything.

**Unsubscribing without a subscription** is an error on `valkey-8.0` (`NOSUB`), as on a real 8.0.0. Every other profile
answers it normally.

**In a cluster**

- `PUBLISH` reaches the subscribers of every node. Its reply counts only those of the node it was sent to.
- `SPUBLISH` does the same within the shard. The master and its replicas all take `SSUBSCRIBE` and `SPUBLISH`.
- The `PUBSUB` counters and keyspace notifications stay on their node.

### Difference from real Redis: pipelines of two connections

A real server runs all commands of one write as a batch and sends messages afterwards. The mock lets other connections
act between two commands of a batch. You can notice it in two cases:

- `PUBLISH ch m` and `CLIENT KILL` of the subscriber in one write: the subscriber still gets the message here, but not
  from a real server. The same goes for pattern, shard and `invalidate` messages.
- A command that wakes a blocked client: the client may run its next pipelined command before the rest of the batch.

Send the commands in separate writes, and both behave the same.

### Keyspace notifications

Turn them on with `CONFIG SET notify-keyspace-events <flags>`. Every change of a key is then published to two channels:

- `__keyspace@<db>__:<key>`, with the event as the message
- `__keyevent@<db>__:<event>`, with the key as the message

The flags are those of Redis (`K`, `E`, `A`, `g`, `$`, `l`, `s`, `h`, `z`, `x`, `e`, `t`, `m`, `n`, `d`). They are
checked and sorted as in Redis: `KEA` reads back as `AKE`. The `n` flag needs _Redis 7.0+ or Valkey_.

Notifications are sent only on the node where the key changed, as in a real cluster.

**Which events are published**

| Change | Events |
| --- | --- |
| A write | The name of the operation: `set`, `lpush`, `hset`, `sadd`, `zadd`, `xadd`, ... |
| `SET` with a TTL, `SETEX`, `PSETEX` | `set`, then `expire` |
| `EXPIRE` family, `GETEX` with a TTL | `expire` |
| `PERSIST`, `GETEX PERSIST` | `persist` |
| `DEL`, `UNLINK` | `del` |
| A key whose TTL has run out | `expired` |
| Removing the last element | The removal (`lpop`, `srem`, ...), then `del` |
| `RENAME`, `RENAMENX` | `rename_from`, `rename_to` |
| `MOVE` | `move_from` in the source database, `move_to` in the target |
| `COPY` | `copy_to` in the destination's database |
| `SORT ... STORE` | `sortstore` |
| Adding a key that did not exist | `new` before the event of the command (flag `n`) |
| Reading a missing key | `keymiss` (flag `m`) |

`FLUSHDB` and `FLUSHALL` publish nothing, as in Redis.

**Commands that publish under another name**

| Commands | Event |
| --- | --- |
| `MSET`, `SETNX`, `SETEX`, `GETSET`, `BITOP` | `set` |
| `INCR`, `DECR`, `DECRBY` | `incrby` |
| `BITFIELD` | `setbit` |
| `PFMERGE` | `pfadd` |
| `LPUSHX`, `RPUSHX` | `lpush`, `rpush` |
| `HMSET`, `HSETNX` | `hset` |
| `ZINCRBY`, `ZADD ... INCR` | `zincr` |
| `BLPOP`, `BRPOP`, `LMPOP`, `BLMPOP` | `lpop` or `rpop` |
| `BZPOPMIN`, `BZPOPMAX`, `ZMPOP`, `BZMPOP` | `zpopmin` or `zpopmax` |
| `LMOVE`, `BLMOVE`, `RPOPLPUSH`, `BRPOPLPUSH` | A push at the destination, then a pop at the source |
| `SMOVE` | `srem`, `sadd` |

**Hash fields and streams**

- `HGETDEL` publishes `hdel`. Setting a field TTL publishes `hexpire`, removing it `hpersist`.
- `HSETEX` publishes `hset`, then `hexpire`.
- A field whose TTL has run out publishes `hexpired`.
- `XGROUP` publishes `xgroup-create`, `xgroup-createconsumer`, `xgroup-delconsumer`, `xgroup-destroy` and `xgroup-setid`.
  `XSETID` publishes `xsetid`.
- `XREADGROUP`, `XCLAIM` and `XAUTOCLAIM` publish `xgroup-createconsumer` when they create a consumer.

**A deadline that is already past** differs per profile:

| Command | Redis | `valkey-8.0` | `valkey-9.0` |
| --- | --- | --- | --- |
| `SET` | `set`, `expire`; the key expires at once | `del` if the key existed | `expired` if the key existed |
| `GETEX`, `EXPIRE` family | `del` | `del` | `expired` |
| Hash field commands | `hdel` | - | `hexpired`; `HSETEX` without `hset` |

**Details of `keymiss`**

- Read-only commands publish it for every missing key they name, `XREAD` twice per stream. `WATCH` publishes none.
- `GETSET`, `GETDEL`, `GETEX`, `SET ... GET` and the sources of `BITOP`, `PFMERGE`, `GEOSEARCHSTORE` and `GEORADIUS` count as
  reads on every profile. The sources of the other `STORE` commands, `COPY` and a single-key `PFCOUNT` count from 7.0.
- Lookups for a write (`DEL`, `EXPIRE`, `LPOP`, `HSET`, ...) publish none.

## 15. Persistence Commands

There are no files. The commands answer like a real server, and a "saved" dataset is kept in memory for
[`DEBUG RELOAD NOSAVE`](#debug).

- `SAVE` - Save the dataset and reply `OK`.
- `BGSAVE [SCHEDULE|CANCEL]` - Reply that the save started; it is done at once. `CANCEL` on _Valkey 8.1+_.
- `BGREWRITEAOF` - Reply that the rewrite started. There is no append-only file.
- `LASTSAVE` - The Unix time of the last save, or of the start of the server.
- `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] [SAFE] [FAILOVER]` - Close the connection without a reply.
- `SHUTDOWN ABORT` - Always the "no shutdown in progress" error. _Redis 7.0+, Valkey._

Inside `MULTI`, `BGSAVE` and `BGREWRITEAOF` reply from 7.0 that the job is scheduled.

Options of `SHUTDOWN`: `NOW` and `FORCE` need _Redis 7.0+ or Valkey_, `SAFE` and `FAILOVER` need _Valkey 9.0_. `SAFE` is
refused on a cluster master with slots unless `FORCE` is given. `FAILOVER` is refused outside a cluster.

Differences from real Redis:

- `SHUTDOWN` closes only the connection that sent it. The server and its other connections stay up.
- After `SHUTDOWN FAILOVER` no replica takes over
  ([#829](https://github.com/fatal10110/js-redis-server/issues/829)).

## 16. ACL Commands

- `ACL WHOAMI` - The user of the connection.
- `ACL USERS` - All user names.
- `ACL LIST` - All users with their rules.
- `ACL GETUSER username` - One user's rules.
- `ACL SETUSER username [rule ...]` - Create or change a user. All rules are applied, or none.
- `ACL DELUSER username [username ...]` - Delete users and close their connections.
- `ACL CAT [category]` - The categories, or the commands of one.
- `ACL DRYRUN username command [arg ...]` - Whether a user may run a command, without running it. _Redis 7.0+, Valkey._
- `ACL LOG [count | RESET]` - The refused commands, keys, channels and logins, up to `acllog-max-len` entries.
- `ACL GENPASS [bits]` - A random password.
- `ACL SAVE` / `ACL LOAD` - Always the error of a server without an ACL file. None can be configured.
- `ACL HELP` - List the subcommands.

### What rules cover

- Commands, categories, subcommands and first arguments (`+get`, `-@dangerous`, `+config|get`)
- Keys: `~pattern`, and on _Redis 7.0+ and Valkey_ `%R~pattern` and `%W~pattern` for reading and writing
- Channels: `&pattern`
- Passwords
- Selectors in parentheses, on _Redis 7.0+ and Valkey_

### When rules are checked

A call that the user may not make answers `NOPERM`. That is checked:

- when a client sends the command, and when it queues it in `MULTI`;
- again at `EXEC`, and for every call of a script;
- again when a command goes on after `CLIENT PAUSE`;
- on _Redis 7.2+ and Valkey_ again when a key wakes a blocked command.

### Users and defaults

- Users belong to one server. In a cluster every node has its own.
- `requirepass` is the password of the `default` user. `ACL SETUSER default` changes who can log in, but not what
  `CONFIG GET requirepass` answers.
- `CONFIG SET acl-pubsub-default allchannels|resetchannels` decides whether a new user starts with every channel or none.
  The default is `allchannels` on 6.2 and `resetchannels` from 7.0.

Differences from real Redis:

- Before Redis 7.2, `ACL LIST` and `ACL GETUSER` work out the rules from the commands a user may run. Real servers then
  print single commands in no defined order, the mock in a fixed one.
- `ACL CAT` does not list the commands of the modules bundled with the Redis 8.0 image.

## 17. Bitmap Commands

Bitmaps are strings, so the string commands work on them too.

- `SETBIT key offset value` - Set or clear a bit.
- `GETBIT key offset` - Read a bit.
- `BITCOUNT key [start end [BYTE|BIT]]` - Count the bits that are set, optionally in a range. `BITCOUNT key start` counts up
  to the end of the string (_Valkey_).
- `BITPOS key bit [start [end [BYTE|BIT]]]` - Find the first bit that is 0 or 1.
- `BITOP AND|OR|XOR|NOT destkey key [key ...]` - Combine strings and store the result.
- `BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset increment] [OVERFLOW WRAP|SAT|FAIL]` - Work
  with integer fields of any width.
- `BITFIELD_RO key [GET type offset ...]` - `BITFIELD` with `GET` only.

`BYTE` and `BIT` need _Redis 7.0+ or Valkey_. The largest offset follows [`proto-max-bulk-len`](#proto-max-bulk-len).

## 18. HyperLogLog Commands

- `PFADD key [element ...]` - Add elements.
- `PFCOUNT key [key ...]` - The approximate number of distinct elements. With one key, a new result is stored in the
  value, which counts as a change for `WATCH`.
- `PFMERGE destkey [sourcekey ...]` - Merge several into one.
- `PFDEBUG GETREG|DECODE|ENCODING|TODENSE key` - Look into a value, or make it dense.
- `PFDEBUG SIMD ON|OFF` - Changes only its own reply. _Redis 8.0, Valkey 8.1+._
- `PFSELFTEST` - Reply `OK` without testing anything.

A HyperLogLog is a string with the bytes and estimates of a real server. You can copy one from a real server with
`SET` or `RESTORE` and go on using it. `hll-sparse-max-bytes` decides when a value becomes dense.

## 19. Geo Commands

Positions are stored in a sorted set, with the geohash as the score.

- `GEOADD key [NX|XX] [CH] longitude latitude member [longitude latitude member ...]` - Add positions.
- `GEOPOS key [member [member ...]]` - The longitude and latitude of members.
- `GEODIST key member1 member2 [m|km|ft|mi]` - The distance between two members.
- `GEOHASH key [member [member ...]]` - The Geohash strings of members.
- `GEOSEARCH key <from> <by> [ASC|DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]` - Find members in an area.
- `GEOSEARCHSTORE destination source <from> <by> [ASC|DESC] [COUNT count [ANY]] [STOREDIST]` - Store such a search.

`<from>` and `<by>` can stand in any order. When one is repeated, the last one wins.

- `<from>`: `FROMMEMBER member` or `FROMLONLAT longitude latitude`
- `<by>`: `BYRADIUS radius m|km|ft|mi` or `BYBOX width height m|km|ft|mi`
- `BYPOLYGON num-vertices longitude latitude [longitude latitude ...]` replaces both. Distances are then in meters from
  the center of the vertices. _Valkey 9.0._

Deprecated radius queries:

- `GEORADIUS key longitude latitude radius m|km|ft|mi [options]` / `GEORADIUS_RO ...`
- `GEORADIUSBYMEMBER key member radius m|km|ft|mi [options]` / `GEORADIUSBYMEMBER_RO ...`
- Options: `WITHCOORD`, `WITHDIST`, `WITHHASH`, `COUNT count [ANY]`, `ASC|DESC`, `STORE key` and `STOREDIST key`. The `_RO`
  forms do not take the last two.

Units can be written in any case, except on Redis 6.2, which takes lower case only.

### Differences from real Redis: geo

About 0.3% of the distances that `STOREDIST` stores (`GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER`) differ from a real
server in the last digit. Redis uses the `sin`, `cos` and `asin` of the C library, which round a few values the other way.
Compare stored distances with a tolerance. The rounded replies of `GEODIST` and `WITHDIST` showed no difference.

## 20. Vector Set Commands (Redis 8.0+)

Vector sets hold elements with a vector each and find the most similar ones. They exist only on _Redis 8.0_; Valkey has no
such type.

- `VADD key [REDUCE dim] <FP32 | VALUES num> vector element [CAS] [NOQUANT|Q8|BIN] [EF build-exploration-factor] [SETATTR attributes] [M numlinks]` -
  Add an element.
- `VSIM key <ELE element | FP32 vector | VALUES num vector> [options]` - Find similar elements. Options:
  - `WITHSCORES`, `COUNT num`, `EPSILON distance`
  - `FILTER expression`, `FILTER-EF max-filtering-effort`
  - `EF search-exploration-factor`, `TRUTH`, `NOTHREAD`
- `VREM key element` - Remove an element.
- `VCARD key` - The number of elements.
- `VDIM key` - The dimension of the vectors.
- `VEMB key element [RAW]` - The vector of an element.
- `VGETATTR key element` / `VSETATTR key element json` - Read or set an element's JSON attributes.
- `VISMEMBER key element` - Whether an element exists.
- `VLINKS key element [WITHSCORES]` - The neighbors of an element.
- `VRANDMEMBER key [count]` - Random elements.
- `VINFO key` - Details of the vector set.

The profile follows Redis 8.0.0: vectors, scores and the results of `VEMB` are those of the real server. `COPY` refuses a
vector set, and the commands publish no keyspace events except `new` and `keymiss`, as on a real server.

### Differences from real Redis: vector sets

A real server searches a graph of links between elements (HNSW), which gives approximate results. The mock has no graph:

- `VSIM` compares the query with every element, which is what `TRUTH` does on a real server. Without `TRUTH` a real
  server may miss an element of a large set, or order equal scores differently.
- `FILTER` checks every element. Without `TRUTH` a real server gives up after `FILTER-EF` candidates (by default 100 times
  `COUNT`) and may reply fewer.
- `CAS`, `M` and the `EF` of `VADD` are checked, but build nothing. In `VSIM`, `EF` matters only among equal scores, and
  `FILTER-EF` and `NOTHREAD` change nothing.
- `VLINKS` replies one level with the `2 * M` nearest elements. A real server replies a random number of levels, whose
  links are not always the nearest.
- `VINFO` always reports a `max-level` of 0.
- `DUMP` writes the elements without links. A real server can load that.

Behavior of 8.0.0 that later releases changed:

- `WITHATTRIBS` of `VSIM` is a syntax error. Redis has it from 8.0.3.
- `EPSILON` is the largest distance, from 0 to 2. From 8.0.4 Redis compares it with half the distance.
- `FILTER` matches attribute names in any case, and skips elements whose attributes hold `null`, a nested array or broken
  JSON. From 8.0.1 Redis is case-sensitive and reads those values.

Where 8.0.0 crashes, the mock does not: a huge `COUNT` or `EF` means no limit, and
`VRANDMEMBER key -9223372036854775808` is an error. The result of `**` in a `FILTER` differs in the last bit for about 0.2%
of the values.

## Not implemented

These commands are answered as unknown on every profile:

| Commands | Note |
| --- | --- |
| `COMMANDLOG` | On a real Valkey 9.0 ([#300](https://github.com/fatal10110/js-redis-server/issues/300)) |
| `MODULE` | No modules can be loaded |
| `SYNC`, `PSYNC`, `REPLCONF` | Internal replication protocol |
| `FT.*`, `JSON.*`, `TS.*`, `BF.*`, `CF.*`, `CMS.*`, `TOPK.*`, `TDIGEST.*` | Redis 8.0 modules, [not planned](https://github.com/fatal10110/js-redis-server/issues/654) |
| `SENTINEL` | The mock is no Sentinel, [not planned](https://github.com/fatal10110/js-redis-server/issues/654) |

Subcommands that are missing are listed with their command: [DEBUG](#debug) and
[CLUSTER](#not-implemented-cluster).

Commands of releases newer than the presets, such as `MSETEX` and `CLUSTERSCAN`, are missing too. See
[Compatibility Profiles](API.md#compatibility-profiles).
