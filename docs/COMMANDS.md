# Redis Commands Implementation Status

This document provides a detailed overview of Redis commands and their implementation status in JS Redis Server.

`[x]` = implemented, `[ ]` = not implemented. Where the implementation accepts
only a subset of the real Redis syntax, the supported syntax is shown and a
**Note** lists the gaps.

Command rows describe the newest implemented profile. Older compatibility
profiles can hide newer implemented commands, subcommands, options, or reply
shapes; see the gate matrix in [Compatibility Profiles](API.md#compatibility-profiles).

## 1. Connection Commands

- [x] `PING [message]` - Return PONG, or echo `message`
- [x] `ECHO message` - Return `message` verbatim (binary-safe). Like real Redis, rejected in RESP2 subscribed mode and allowed in RESP3 subscribed mode
- [x] `QUIT` - Close the connection once `+OK` is written. With that reply dropped (`CLIENT REPLY OFF` / `SKIP`) and no earlier one still to be written, real servers never close, and neither does the mock: see `CLIENT REPLY`
- [x] `POST` / `Host:` - Redis 6.2 only, where the cross-protocol guard is two commands that drop the connection without a reply; on every other profile they are no commands, and the failed lookup drops the connection the same way
- [x] `SELECT index` - Change the selected database
- [x] `RESET` - Reset connection state (auth, MULTI/WATCH, RESP version, db, cluster read-only flag, client name, `CLIENT NO-TOUCH`, and from Redis 7.2 / Valkey 7.2 `CLIENT NO-EVICT`) to defaults; the `CLIENT SETINFO` attributes and `CLIENT CAPA` stay
- [x] `HELLO [protover [AUTH username password] [SETNAME clientname]]` - Switch protocol (RESP2/3), optionally authenticate and set the connection name in one round trip; reports the current cluster node role, and from Valkey 8.1 the `availability-zone` parameter when it is set

#### AUTH

- [x] `AUTH password` - Authenticate to the server
- [x] `AUTH username password` - Authenticate to the server with username and password

> With no `requirepass` configured the default user is `nopass`: single-arg
> `AUTH` returns the "no password configured" error, while `AUTH default <pass>`
> is a no-op `OK`. `AUTH <user> <pass>` also logs in as a user made with
> [`ACL SETUSER`](#16-acl-commands). When `requirepass` is set,
> connections start unauthenticated and every command except `AUTH`/`HELLO`/
> `RESET`/`QUIT` is rejected with `NOAUTH Authentication required.` until a
> correct `AUTH` (or `HELLO ... AUTH`) succeeds (`EXEC` with `EXECABORT
> Transaction discarded because of: NOAUTH Authentication required.`). An
> unknown command or a wrong number of arguments is answered as such before
> that, except on Valkey 9.0. `AUTH` and `HELLO` are flagged `noscript`
> (rejected from Lua), matching real Redis.
>
> The password is the `requirepass` option (`--requirepass`), and `CONFIG SET
> requirepass` changes it. A connection opened or `RESET` while there is none
> counts as authenticated and stays so once one is set; any other must `AUTH`.
> With the password removed, a connection that never did may run everything but
> `HELLO`, which still answers `NOAUTH`.

> **A failed `AUTH` behind an unwritten reply (documented divergence).** The
> mock always answers a failed `AUTH` or `HELLO ... AUTH` with `-WRONGPASS`.
> Redis 7.2 - 8.0 and Valkey 7.2 - 8.1 send no reply to it at all while the
> connection still has an earlier reply to be written; Redis 6.2 and 7.0 and
> Valkey 9.0 send the error, like the mock. That happens in a pipeline (`PING`,
> `AUTH nobody x`, `PING` in one write answers two `+PONG` and nothing else) and
> always inside `MULTI`, where the header of the `EXEC` reply is the earlier
> reply: `MULTI`, `PING`, `AUTH nobody x`, `EXEC` answers `*2` with `+PONG` as
> its only item. A client then takes the next reply for the missing one, or
> waits for it forever, so the mock does not copy this.

#### CLIENT

- [x] `CLIENT GETNAME` - Get the connection name
- [x] `CLIENT SETNAME connection-name` - Set the connection name; empty clears it, and non-empty names must contain only printable non-space ASCII bytes
- [x] `CLIENT SETINFO LIB-NAME|LIB-VER value` - Record client library metadata; empty clears it, and a value must contain only printable non-space ASCII bytes. Redis 7.2+ / Valkey 7.2+
- [x] `CLIENT CAPA capability [capability ...]` - Valkey 8.0+: declare what the client supports. `redirect` shows as `capa=r` from Valkey 8.1; any other name is ignored. Divergence: a real standalone replica answers such a client's reads (without `READONLY`) and writes with `-REDIRECT host:port`; this server never becomes a replica (see `REPLICAOF`), so nothing is redirected
- [x] `CLIENT IMPORT-SOURCE ON|OFF` - Valkey 8.1+. There is no `import-mode` config, so the server is never in import mode: `OFF` answers `OK`, anything else `ERR Server is not in import mode`
- [x] `CLIENT ID` - Return the connection's ID
- [x] `CLIENT INFO` - Return a single `key=value` line for the current connection
- [x] `CLIENT LIST [TYPE type | ID client-id [client-id ...]]` - Return one `key=value` line per active client connected to the current server node, or per client of that type or with those ids. From Valkey 8.1 (`valkey-9.0` profile) it takes the `CLIENT KILL` filters below instead, combined, with `SKIPME` off by default

  Both lines carry the profile version's fields in its order (for example
  `ssub`, `resp` from 7.0, `lib-name` / `lib-ver` from 7.2, `watch` from 7.4,
  `io-thread` on Redis 8.0, `tot-net-in` / `tot-net-out` / `tot-cmds` on
  Valkey, `capa` on Valkey 9.0). `laddr` is the listening address, `fd` the
  socket's descriptor (`-1` on the in-process transport), `cmd` the last
  command by its command-table name (`client|info` from 7.0, `NULL` after an
  unknown command), and `flags`, `multi`, `watch`, `idle` follow the
  connection (`P`, `x`, `b`, `t`, `R`, `B`, `d`, `c`, `r`, `e`, `T`), `redir` CLIENT TRACKING's redirect. Buffer, memory and network
  counters read 0. On RESP3 both replies are `txt` verbatim strings.
- [x] `CLIENT KILL ip:port | [ID client-id] [ADDR ip:port] [LADDR ip:port] [USER username] [TYPE type] [MAXAGE seconds] [SKIPME YES|NO]` - Close matching client connections. A blocked victim is not served any more; a client that kills itself inside `MULTI` gets the `EXEC` reply up to the kill, under a header that counts every command. `MAXAGE` is accepted for Redis 7.4+ / Valkey 8.0+ profiles, `TYPE primary` and the id list of Valkey 8.1+ (`ID id [id ...]`) on Valkey only. Valkey 9.0 adds `NAME`, `IDLE seconds`, `FLAGS`, `DB`, `IP`, `LIB-NAME`, `LIB-VER` and `CAPA`, and a `NOT-` form of every filter but `MAXAGE`, `IDLE` and `SKIPME`
- [x] `CLIENT NO-EVICT ON|OFF` - Toggle the current connection's no-eviction flag
- [x] `CLIENT NO-TOUCH ON|OFF` - Toggle the current connection's no-touch flag (`T` in `CLIENT INFO`); Redis 7.2+ / Valkey 7.2+. There is no LRU/LFU state, so it has no other effect
- [x] `CLIENT PAUSE timeout [WRITE|ALL]` / `CLIENT UNPAUSE` - Server-wide pause: commands of every client but a MONITOR connection are postponed (not refused) until the timeout or UNPAUSE; `WRITE` holds back write and may-replicate commands (and an `EXEC` that queued one), `ALL` (the default) every command, `CLIENT UNPAUSE` included. A write sent after the transaction was aborted does not count as queued (after a refused command; from Redis 7.0 also after a `WATCH`ed key was touched), and on Valkey 8.0+ neither does one sent before. A new pause keeps the later end time and the stricter mode. Divergence for a postponed blocking command with a timeout, see the note below the `CLIENT` list
- [x] `CLIENT UNBLOCK client-id [TIMEOUT|ERROR]` - End the wait of a client blocked in `BLPOP`, `BZPOPMIN`, `XREAD BLOCK` or any other blocking command: it gets that command's timeout reply, or an `UNBLOCKED` error with `ERROR`. `1` if the client was blocked, else `0`, also for one `CLIENT PAUSE` holds back (Redis 6.2 - 8.0 and Valkey 8.0 crash there)
- [x] `CLIENT REPLY ON|OFF|SKIP` - `OFF` drops every reply until `ON`, `SKIP` drops the next command's reply; pushes (pub/sub messages, those of the client's own `EXEC` included) are still delivered, MONITOR lines are not. `QUIT`, a `CLIENT KILL` of itself or a protocol error whose reply is dropped leaves the connection open (`flags=c`) with its input ignored; a later push is lost, and on Redis closes it. Divergence inside `MULTI`, see the note below the `CLIENT` list
- [x] `CLIENT HELP` - Return subcommand help
- [x] `CLIENT TRACKING ON|OFF [REDIRECT client-id] [PREFIX prefix ...] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]` - Server-assisted client-side caching. Default mode remembers the keys the client reads with readonly commands (in MULTI/EXEC and scripts too) and sends one `invalidate` push per key on its next change, expiry or eviction; `BCAST` sends the changed keys under each prefix once per event-loop turn; `FLUSHDB` / `FLUSHALL` send a null. A RESP3 connection gets `>2 invalidate` pushes; `REDIRECT` sends them to another client, as `__redis__:invalidate` messages on a subscribed RESP2 one, and a vanished target gives `tracking-redir-broken`. The `tracking-table-max-keys` bound is not modelled
- [x] `CLIENT CACHING YES|NO` - In `OPTIN` / `OPTOUT` mode, track (or skip) the keys of the next command, or of a whole MULTI/EXEC
- [x] `CLIENT GETREDIR` - Return the client-tracking redirect target client ID (`0` without one, `-1` when tracking is off)
- [x] `CLIENT TRACKINGINFO` - Return client-tracking status details

> **`CLIENT REPLY SKIP` / `OFF` inside `MULTI` (documented divergence).** Every
> profile but valkey 9.0 queues the command (`+QUEUED`); the difference is at
> `EXEC`.
>
> - **`SKIP`.** `CLIENT REPLY SKIP` never writes a reply of its own. It only
>   sets a "skip the next command" flag, which the server turns into an active
>   skip once the current command (here `EXEC`) has finished. Real redis 6.2,
>   7.0, 7.2, 7.4, 8.0 and valkey 8.0 still count the `SKIP` slot in the `EXEC`
>   array header but write nothing for it, so the reply is malformed: `MULTI`,
>   `CLIENT REPLY SKIP`, `PING a`, `EXEC` answers `*2\r\n$1\r\na\r\n`, a
>   header promising two items followed by one, so a client takes the next
>   reply as the missing item. The mock sends `+OK` for the `SKIP` slot
>   (`*2\r\n+OK\r\n$1\r\na\r\n`), because copying a reply that
>   desynchronizes the connection would break the client under test. Valkey 9.0
>   refuses it at queue time (`CLIENT REPLY` is `NO_MULTI` there): `-ERR Command
>   'client|reply' not allowed inside a transaction`, then `-EXECABORT` at
>   `EXEC`. The mock matches valkey 9.0 there.
> - **After the `EXEC`.** Real servers and the mock agree that the skip then
>   drops the reply of the first command after `EXEC`: in `MULTI`,
>   `CLIENT REPLY SKIP`, `PING a`, `EXEC`, `PING b`, `PING c`, `PING b` gets no
>   reply and `PING c` answers `c`.
> - **`OFF`.** Replies stay off for the rest of the connection or until a later
>   `CLIENT REPLY ON`, so the replies of the commands between `OFF` and that
>   `ON` are omitted while the `EXEC` array header still counts them. Without a
>   later `ON` in the same transaction real redis 7.4 and valkey 8.0 write the
>   header and nothing else, and the mock sends no `EXEC` reply at all. With
>   one (`MULTI`, `CLIENT REPLY OFF`, `PING a`, `CLIENT REPLY ON`, `PING b`,
>   `EXEC`) real answers `*4\r\n+OK\r\n$1\r\nb\r\n` (the replies of `OFF` and
>   `PING a` omitted), while the mock includes the reply of every command
>   between them: `*4\r\n+OK\r\n$1\r\na\r\n+OK\r\n$1\r\nb\r\n`.

> **A blocking command `CLIENT PAUSE` postponed (documented divergence).** When
> a blocking command with a timeout (`BLPOP key 0.1`, `XREAD BLOCK 100 ...`)
> was postponed by a pause and then blocks, some versions never time it out: it
> waits until a key serves it. These are Redis 7.2.5 and every later 7.2 patch,
> 7.4.0 - 7.4.5 and 8.0.0 - 8.0.3, and Valkey 7.2.6 - 7.2.9, 8.0.0 - 8.0.4 and
> 8.1.0 - 8.1.1, so the servers the `redis-7.4`, `redis-8.0` and `valkey-8.0`
> presets stand for. The mock answers the timeout reply (`*-1\r\n` on RESP2) on
> every profile, as the other versions do: upstream fixed it as a bug (Redis
> 7.4.6 and 8.0.4), and a command that never times out would hang a test run.

`CLIENT` is flagged `noscript`. From Lua, every subcommand is rejected with
`This Redis command is not allowed from script`, with two exceptions on Redis
7.0+ / Valkey profiles, where scripts resolve `container|subcommand` through
the command table:

- `CLIENT HELP` runs. Real Redis leaves every container's HELP runnable from
  scripts; the same applies to `ACL`, `SCRIPT`, `CONFIG` and `FUNCTION`.
- An unknown subcommand, or one the profile does not have yet (for example
  `CLIENT SETINFO` on `redis-7.0`), fails lookup with
  `Unknown Redis command called from script`.

`RESET` is `noscript` on every profile. `QUIT` is `noscript` on 7.0+; on
`redis-6.2` it has no command-table entry, so a script gets the
unknown-command error.

## 2. Server Commands

#### INFO

- [x] `INFO [section ...]` - Get information and statistics about the server; Redis 7.0+ profiles accept multiple sections
  - [x] `server`, `clients`, `memory`, `persistence`, `stats`, `replication`, `cpu`, `cluster`, `keyspace` - populated with static/zeroed placeholder values (sufficient for client-library handshakes, not real telemetry), except:
    - `tcp_port` is the listening port (6379 without a listener) and `process_id` the Node process
    - `connected_clients`, `maxclients`, `rejected_connections`, `maxmemory`, `maxmemory_human` and `maxmemory_policy` follow the server and its configuration
    - `blocked_clients` counts the clients parked in a blocking command (`BLPOP`, `XREAD BLOCK`, ...)
    - `total_connections_received`, `total_commands_processed`, `expired_keys`, `keyspace_hits`, `keyspace_misses` and `total_error_replies` count as the profile's real server does, until `CONFIG RESETSTAT`; nothing is ever evicted, so `evicted_keys` stays 0
    - `acl_access_denied_auth`, `_cmd`, `_key` and `_channel` (Redis 7.2+, Valkey) count the logins, commands, keys and channels ACL rules refused since the start; `CONFIG RESETSTAT` and `ACL LOG RESET` keep them. `acl_access_denied_tls_cert` (Valkey 9.0) stays 0
    - each keyspace line counts the keys with a TTL (`expires`) and gives their exact mean remaining TTL in milliseconds (`avg_ttl`; real Redis reports a sampled estimate that starts at 0), plus the hashes with field TTLs as `subexpiry` on Redis 7.4+ / `keys_with_volatile_items` on Valkey 9.0
  - [x] On RESP3 the reply is a `txt` verbatim string (`=<len>\r\ntxt:...`), as on every real version
  - [x] `commandstats`, `errorstats`, `latencystats` (7.0+) - one line per command or error code since the last `CONFIG RESETSTAT`; a subcommand has its own line from 7.0 (`cmdstat_config|get`). The times are this server's; `latencystats` follows `latency-tracking` and `latency-tracking-info-percentiles`. Known difference: when a script answers `redis.error_reply()` with the exact text of an error `redis.pcall` gave it, real Redis counts a second error and this server does not
  - [x] `keysizes` (Redis 8.0) - how many keys of each type have which size. Known difference: the counts of real 8.0.0 drift, below zero too (printed as 2^64 - n), after `APPEND` or `SETRANGE` on a new key, `SPOP` with a count, and a push that serves a `BRPOPLPUSH` blocked on its own key; this server's stay exact
  - [x] `modules` - an empty section; `threads` (Redis 8.0) one line with zeroed counters
  - [x] `default`, `all`, `everything` - the profile's sections in the real order; the last two add `commandstats` and `latencystats`. The sections of the modules bundled with the Redis 8.0 image are not modelled

#### MONITOR

- [x] `MONITOR` - Return `OK` and stream Redis-style command event lines as simple string replies for every connection's commands, the monitoring connection's own included

`MONITOR` replies `OK` and then delivers lines as session push frames, fed by
a server-level command event feed. A repeated `MONITOR` gets no reply, and
`MONITOR` inside `MULTI` fails with `MONITOR isn't allowed for DENY BLOCKING
client`, as in Redis. Monitor lines include an epoch timestamp, the
selected DB, the client address/identity when available, and quoted command
arguments. A command that fails its own argument check is emitted (for example
`EVAL s -1 a` or `SET k v EX abc`), as are commands that return execution
errors. Only an unknown command, a wrong argument count or, from 7.0 (where the
subcommand is looked up before the command runs), an unknown subcommand is not
emitted, matching Redis.
Cluster redirects and pre-execution cluster errors are not emitted because the
command is not executed on that node. Commands with monitor skip metadata are
skipped, as are commands whose command-table entry is flagged `admin` (the
subcommand's entry from 7.0, so CLUSTER INFO and CONFIG HELP are shown while
CLUSTER MEET and CONFIG GET are not; the whole container's on 6.2),
authentication credentials (of `AUTH`, `HELLO` and `MIGRATE`) are redacted,
commands replayed by `EXEC` are emitted once when the transaction runs, and Lua `redis.call` / `redis.pcall`
commands are emitted with the `lua` source. `EVAL`, `EVALSHA`, `FCALL` and
their `_RO` forms are stamped when dispatched, before their script runs (Redis
feeds them from inside the command), so their line reads no later than its
`lua` lines; every other command is stamped after it ran. A command that blocks
(`BLPOP`, `XREAD BLOCK`, ...) is emitted once, when it blocks, so its line comes
before that of the command that wakes it. A command `CLIENT PAUSE` postponed
is not emitted once it runs on Redis 7.2.0 - 7.4.5 and 8.0.0 - 8.0.3 (every
7.2 patch) and Valkey 7.2.0 - 7.2.9, 8.0.0 - 8.0.4 and 8.1.0 - 8.1.1, except
`EVAL`, `EVALSHA`, `FCALL` and their `_RO` forms; the other versions emit it.
Commands refused before they run
(`NOAUTH`, the subscribed-context refusal) are not emitted, except `EXEC`.
`MONITOR` is flagged `noscript` and is rejected from Lua.

The monitoring connection is fed its own commands too, each line right after
the command's reply (`QUIT` closes with `+OK` alone; Redis 6.2 never feeds
`QUIT`, which it answers before the command runs). Redis treats a monitor
as a replica, so on it every command flagged readonly, write or may_replicate
(`GET`, `SET`, `KEYS`, `PUBLISH`, `EVAL`, ...) fails with `ERR Replica can't
interact with the keyspace` (`interract` on 6.2) and is not emitted, while
`PING`, `ECHO`, `SELECT`, `CLIENT`, `INFO`, `MULTI` and the like still run.
The refusal comes after the arity check and before the command's own argument
errors (`SET k v EX 0` is refused). Lines from other connections that run
before the reply is written wait behind the reply and the connection's own
lines, so the feed never goes back in time. `CLIENT REPLY OFF` and `SKIP` on
the monitoring connection drop the lines made while they last.

> **`EXEC` on the monitoring connection (documented divergence).** Every real
> version writes the line of each queued command inside the `EXEC` array, right
> after that command's reply. `MONITOR`, `MULTI`, `PING q`, `PING r`, `EXEC`
> answers `*2`, `q`, the line of `PING q`, `r`, the line of `PING r`, then the
> line of `EXEC`: the header promises two items and the first line takes the
> place of the second, so a client reads a wrong `EXEC` result and then an
> unexpected reply. The mock sends the whole array first, then the same lines
> in the same order. When the queue holds a `CLIENT KILL` of the connection
> itself, real servers have written the lines of the commands before it by
> then; the mock closes after the array, without them.

#### COMMAND

- [x] `COMMAND` - Return details for commands in the active registry
- [x] `COMMAND COUNT` - Return the command count for the active registry
- [x] `COMMAND LIST [FILTERBY PATTERN pattern|MODULE module|ACLCAT category]` - Return command names
- [x] `COMMAND INFO [command-name ...]` - Return command metadata: arity derived from each definition, the key range folded from the real key specs on 7.0+ (from the definition's schema on 6.2), flags, ACL categories, tips and key specs from the real command table of the profile's version (RESP3 sets and maps, as real Redis sends them)
- [x] `COMMAND DOCS [command-name ...]` - Return command documentation as the real server of the profile's version words it: summary, since, group, complexity, `doc_flags`, `deprecated_since`, `replaced_by`, history, the argument tree and, under a container, its subcommands (RESP3 maps and sets / RESP2 flat arrays). Without names it lists the root commands. The order of the commands in that list, and of the subcommands under a container, is not pinned: real servers return dict order
- [x] `COMMAND GETKEYS command [arg ...]` - Extract keys as Redis does, without running the command: from its key specs (7.0+), else its getkeys procedure (`rawKeys`), else its key range; a command that declares none of these (for example one added with `extraCommands`) answers the keys its `keys(args)` returns, and has no key arguments when there are none
- [x] `COMMAND GETKEYSANDFLAGS command [arg ...]` - Extract keys with access flags (from the key spec or getkeys procedure that found each key; RESP3 sets)
- [x] `COMMAND HELP` - Return command help

`COMMAND` is generated from registered command definitions and their
introspection metadata. It should not carry a separate hardcoded list of Redis
commands, so alternate Redis-version command registries can expose their own
surface. What a definition cannot derive (flags, ACL categories, tips, key
specs) comes from the per-version command table in
[`src/core/compatibility/command-table-data.ts`](../src/core/compatibility/command-table-data.ts),
captured from real servers by `scripts/capture-command-table.ts`, and the text
of `COMMAND DOCS` from
[`src/core/compatibility/command-docs-data.ts`](../src/core/compatibility/command-docs-data.ts),
generated from the servers' sources by `scripts/generate-command-docs.ts`; a
command the table does not know (for example one added with `extraCommands` under a name
real Redis does not have) reports what its `introspection` declares.

#### CONFIG

- [x] `CONFIG GET parameter [parameter ...]` - Get configuration parameters (RESP3 map / RESP2 flat array). Patterns are glob-matched case-insensitively against the profile's parameter table, seeded with the real servers' defaults; the `redis-6.2` profile takes exactly one pattern, like real 6.2. On 7.0+ an exact parameter name (or alias) is echoed back as sent (`CONFIG GET MaxMemory` replies `MaxMemory`), while glob matches reply with the table spelling. The reply order of a glob is not pinned: real servers return dict order, which differs per version
- [x] `CONFIG SET parameter value [parameter value ...]` - Set configuration parameters (rejects unknown and repeated parameter names with the real Redis errors, resolving every name before validating any value, matching CONFIG SET's "all-or-nothing" validation; the `redis-6.2` profile accepts exactly one pair, like real 6.2). Each value is validated by the parameter's type (yes/no booleans, integers with their real bounds, memory values such as `1mb`, enums, `save` pairs, ...) and a bad value fails with the profile's wording: 6.2 `ERR Invalid argument '<value>' for CONFIG SET '<name>'`, 7.0+ `ERR CONFIG SET failed (possibly related to argument '<name>') - <reason>`. On 7.0+ the 6.2 `*-ziplist-*` names are accepted as aliases of the `*-listpack-*` parameters; on `redis-6.2` the ziplist names are the only ones. Immutable parameters (`databases`, `daemonize`, `cluster-enabled`) fail with `can't set immutable config` on 7.0+ and as unsupported parameters on 6.2. `maxclients` is enforced on TCP connections. `port` and `bind` report the listener. Another `port` moves it as on real servers: open connections stay, `0` stops listening, and a port that is taken fails with `Unable to listen on this port. Check server logs.`, as does any other port on a client mock without a listener. `bind` cannot be moved: another value fails as on a real server that cannot listen there. `protected-mode` is `yes`, the server's own default (the docker images turn it off), and only reported: the mock refuses no client over it. `io-threads` can be set on `valkey-9.0` only and `io-threads-do-reads` exists up to `redis-7.4` and on `valkey-8.0`; neither has an effect. `availability-zone` (`valkey-*`) is what `HELLO` reports; its startup value is the `availabilityZone` option or `--availability-zone`. `requirepass` decides who must `AUTH` (see [AUTH](#auth)). `latency-tracking` and `latency-tracking-info-percentiles` (7.0+) decide what `INFO latencystats` records and prints; `LATENCY HISTOGRAM` replies what was recorded. `latency-monitor-threshold` only changes what `LATENCY DOCTOR` says: the mock records no latency events. `lua-time-limit`, from 7.0 also `busy-reply-threshold`, is only reported: the mock answers no `BUSY`, and what ends a script is the `luaInstructionLimit` option
- [x] `CONFIG HELP`
- [x] `CONFIG RESETSTAT` - Reset the stats returned by INFO: the live counters of `stats`, `commandstats`, `errorstats` and `latencystats`
- [x] `CONFIG REWRITE` - Rewrite the configuration file (returns Redis' no-config-file error)

> There is no real configuration subsystem behind this - values are an
> in-memory per-server store seeded with the real servers' defaults
> (`maxmemory`, `appendonly`, `save`, listpack thresholds, etc.), enough to
> satisfy client library initialization. Most parameters are inert: `CONFIG SET`
> validates the value like the real server and stores it, but does not change
> server behavior. There are two exceptions, both
> real, behavior-driving settings:
>
> - `notify-keyspace-events` — see
>   [Keyspace notifications](#14-pubsub-commands). Its value is validated and
>   normalized exactly like Redis (e.g. `CONFIG SET ... KEA` reads back as
>   `AKE`; an unknown class character is rejected with the profile's CONFIG
>   SET failure wording).
> - `proto-max-bulk-len` — enforced in the three places Redis enforces it.
>   Accepts Redis memory values (`1048576`, `1mb`, `512MB`, ...) and enforces
>   Redis' own `[1048576, 9223372036854775807]` bounds. The CONFIG SET failure
>   wording follows the profile (Redis 7.0 changed it — see
>   [compatibility profiles](API.md#compatibility-profiles)).
>
>   1. **The protocol reader**, which is Redis' primary check and the one that
>      covers every command: a bulk argument longer than the limit is refused
>      while the frame is still being parsed, before the payload is read and
>      before any handler runs. The reply is
>      `-ERR Protocol error: invalid bulk length` and the server then closes the
>      connection, so `SET`, `GETSET`, `MSET`, `LPUSH`, `HSET`, an `APPEND` to a
>      missing key — anything — is bounded by it. A bulk exactly the size of the
>      limit is still accepted.
>   2. **`APPEND` and `SETRANGE`**, which reject rather than allocate a *result*
>      past the limit (`APPEND` to a missing key is not size-checked at this
>      layer, matching Redis — the protocol reader already bounded its value).
>   3. **The `SETBIT` / `GETBIT` / `BITFIELD` bit-offset ceiling**, derived from
>      the live limit exactly as Redis derives it: an offset whose byte is at or
>      past `proto-max-bulk-len` (`(offset >> 3) >= proto-max-bulk-len`) is
>      rejected with `ERR bit offset is not an integer or out of range`. At the
>      512MB default that is the familiar "offset below 2^32"; lowering the
>      limit lowers the ceiling with it.
>
>   Raising it past **512MB**, Redis' own default, does not raise what the mock
>   will allocate — for the bit-offset ceiling (3) just as for `APPEND` and
>   `SETRANGE` (2). Beyond the default the mock answers an error rather than
>   producing a buffer the test process may not survive. That applies to the
>   operations that allocate: the size error for an `APPEND` / `SETRANGE` that
>   would grow a string too large, and the ordinary bit-offset error for a
>   `SETBIT` or `BITFIELD SET` / `INCRBY` at an offset the raised setting would
>   otherwise admit. Reads never allocate and are not capped: `GETBIT`,
>   `BITFIELD GET` and `BITFIELD_RO` past the 512MB ceiling answer `0`, as
>   Redis does. At or below the default the behavior is Redis'.
>
> Since there is no backing config file,
> `CONFIG REWRITE` reports the same no-config-file error as Redis.

#### DBSIZE

- [x] `DBSIZE` - Return the number of keys in the selected database

#### FLUSHDB / FLUSHALL

- [x] `FLUSHDB [ASYNC|SYNC]` - Remove all keys from the current database
- [x] `FLUSHALL [ASYNC|SYNC]` - Remove all keys from all databases. Unless CONFIG `save` is empty, it also saves the emptied dataset, as `SAVE` does
- The optional `ASYNC` / `SYNC` modifier is accepted (case-insensitive) and ignored — the in-memory keyspace is always flushed synchronously. Any other token, or more than one modifier, returns `ERR syntax error`.

> `FLUSHALL`/`FLUSHDB` clear keyspace data but **not** the Lua script cache -
> only `SCRIPT FLUSH` does.

#### TIME

- [x] `TIME` - Return the current server time as a two-element array `[unix-time-seconds, microseconds]`

#### MEMORY

- [x] `MEMORY USAGE key [SAMPLES count]` - Estimate memory consumption of a key in bytes
- [x] `MEMORY DOCTOR` - Return a memory health report (the "instance is empty" text below an estimated 5 MiB, "no issue" above)
- [x] `MEMORY MALLOC-STATS` - Return allocator internal stats (a placeholder: jemalloc's first and last lines and its summary)
- [x] `MEMORY PURGE` - Attempt to free unused memory (does nothing)
- [x] `MEMORY STATS` - Return a breakdown of memory allocation (each version's fields)
- [x] `MEMORY HELP`

> The byte counts are estimates from the stored data, not what a real server's
> allocator would report.

#### SLOWLOG

- [x] `SLOWLOG GET [count]` - Return slow-log entries (empty; this mock does not record command timings)
- [x] `SLOWLOG LEN` - Return the number of entries in the slow log
- [x] `SLOWLOG RESET` - Clear the slow log
- [x] `SLOWLOG HELP`

#### LATENCY

- [x] `LATENCY LATEST` - Return the latest samples for all event types (empty; this mock takes no samples)
- [x] `LATENCY HISTORY event` - Return latency history for a given event (empty)
- [x] `LATENCY RESET [event ...]` - Reset latency data (always 0 events)
- [x] `LATENCY DOCTOR` - Return a human-readable latency analysis report (monitoring is disabled, or, with a `latency-monitor-threshold` set, no spike was observed)
- [x] `LATENCY GRAPH event` - Return an ASCII-art latency graph for an event (an error: no samples)
- [x] `LATENCY HISTOGRAM [command ...]` - Return the latency distribution of commands (Redis 7.0+): the calls since the last `CONFIG RESETSTAT` that `INFO latencystats` is made from, with this server's times. The order of several commands in a reply without arguments, and of the subcommands of one container, is not pinned: real servers reply in hash-table order
- [x] `LATENCY HELP`

#### DEBUG

From Redis 7.0 and on Valkey the server refuses `DEBUG`, as real servers do by
default, unless it is started with the `enableDebugCommand` option (CLI:
`--enable-debug-command`) set to `yes`, or to `local` for loopback clients.
Redis 6.2 always runs it.

- [x] `DEBUG SLEEP seconds` - Stall every client of the server (on a cluster, of the node) for that long; fractions are fine, and what is no positive number does not sleep
- [x] `DEBUG RELOAD [NOSAVE] [NOFLUSH] [MERGE]` - Save the dataset, empty the server and load it back: TTLs, functions and scripts stay, encodings are rebuilt, idle times reset, and existing watched keys count as modified. The "file" is kept in memory: `NOSAVE` goes back to what the last `SAVE`, `BGSAVE` or `DEBUG RELOAD` wrote, or `FLUSHALL` with `save` points. `NOFLUSH` without `MERGE` answers the load error when a key exists already, where a real server crashes
- [x] `DEBUG OBJECT key [FAST]` - Encoding, refcount, serialized length and access fields of a value, plus the node statistics of a quicklist; `FAST` and the `lfu_*` fields on Valkey 8.0+. The address is made up
- [x] `DEBUG HELP` - The help text of the version, which also lists subcommands this server does not have
- [ ] Every other subcommand - Answered as unknown. So is `DEBUG JMAP`, which no supported version has

#### LOLWUT

- [x] `LOLWUT [VERSION version] [arg ...]` - Return a version-specific ASCII art rendering, or the server version where there is none. The art of versions 5 and 6 is a blank canvas of the size asked for; the poem of version 8 (Redis 8.0.2+) is always the same one

#### Replication / node role

- [x] `ROLE` - Return the role of the server: a cluster replica reports its master's address, a cluster master its replicas, a standalone server a master without replicas
- [x] `REPLICAOF host port` / `SLAVEOF host port` (or `NO ONE`) - Checked and answered with `OK`, but the server stays a master, where a real one becomes a replica; refused in cluster mode
- [x] `WAIT numreplicas timeout` - Block until N replicas have the client's writes, or the timeout; a cluster master has replicas, which lag by `replicaUpdateDelayMs`
- [x] `WAITAOF numlocal numreplicas timeout` - Like `WAIT`, for the append-only file (Redis 7.2+ / Valkey 7.2+). Nothing is written to disk: a server with `appendonly yes` counts as synced at once
- [x] `FAILOVER [TO host port [FORCE]] [ABORT] [TIMEOUT milliseconds]` - Options are checked, then refused as on a real server: without replicas, or in cluster mode
- [ ] `SYNC` / `PSYNC` / `REPLCONF` - Internal replication protocol commands: not implemented by design

> `INFO replication`, `ROLE` and `CLUSTER SHARDS` report one replication offset.
> It counts the changes a master sent its replicas, where a real server counts
> bytes, and stays 0 without replicas.

#### SWAPDB

- [x] `SWAPDB index1 index2` - Swap the contents of two databases: keys, TTLs and hash field TTLs. Clients stay in the database they selected; those watching or blocked on a key of either one are affected as on a real server. Refused in cluster mode

## 3. Generic Key Commands

- [x] `DEL key [key ...]` - Delete one or more keys
- [x] `UNLINK key [key ...]` - Delete one or more keys without blocking (same as `DEL` in this mock)
- [x] `EXISTS key [key ...]` - Determine how many of the given keys exist
- [x] `TOUCH key [key ...]` - Count the given keys that exist without changing key values
- [x] `OBJECT ENCODING key` - The internal encoding a real server of the profile would hold the value in: `int` / `embstr` / `raw` strings by value and by the command that wrote them (on valkey 9.0 an `embstr` shares 64 bytes with its key and TTL), `ziplist` on 6.2 and `listpack` from 7.0 for small hashes and sorted sets, `listpackex` for a redis 7.4+ hash with a field TTL, `intset` / `listpack` (7.2+) / `hashtable` sets, `quicklist` lists with `listpack` for small ones from 7.2, `skiplist` for a large or `SORT`ed sorted set, `stream`. The live `*-max-*` encoding limits apply
- [x] `OBJECT REFCOUNT key` - `2147483647` for the shared integers 0-9999, else `1` (never shared on valkey 9.0). Inside `MULTI`, `2` for a string an earlier command of the same transaction stored from its arguments
- [x] `OBJECT IDLETIME key` / `OBJECT FREQ key` - Seconds since the last access, or under an LFU `maxmemory-policy` the logarithmic access counter; each is an error under the other kind of policy. `TTL`, `TYPE`, `EXISTS`, `OBJECT` and a client in `CLIENT NO-TOUCH` do not access a key; `RESTORE ... IDLETIME | FREQ` sets the value. The counter uses the default `lfu-log-factor` and `lfu-decay-time`. Known limit: before valkey 8.1 the shared integers 0-9999 have one access time and counter per value, which `SET` does not reset and a read of any key holding that value updates; here every key has its own, new with the key
- [x] `OBJECT HELP`
- [x] `TYPE key` - Return the type of the value stored at key
- [x] `RANDOMKEY` - Return a random key from the selected database, or nil when empty
- [x] `RENAME key newkey` - Rename a key
- [x] `RENAMENX key newkey` - Rename a key only if the new key does not exist
- [x] `COPY source destination [DB destination-db] [REPLACE]` - Copy a key's value (and TTL) to a destination, optionally into another database; returns `0` if the destination exists without `REPLACE`
- [x] `DUMP key` - Serialize a key's value as a real RDB payload: the object type, the body each profile's `rdb.c` writes (ziplists on 6.2, listpacks from 7.0, listpack sets / lists from 7.2, hash field TTL types on redis 7.4+ / valkey 9.0), the RDB version (9 / 10 / 11 / 12, 80 on valkey 9.0) and a CRC-64. Byte-identical to the real server for keys built by plain writes; a hash, set or sorted set is written in the encoding it holds (one that outgrew its listpack and shrank again stays a hashtable, a small redis 7.4+ hash that had a field TTL stays a listpackex, with the deadline the server has registered for it), while list and stream encodings a real key got from its history (a list trimmed below a node, stream XDEL tombstones) are derived from the current content instead, and hashtable sets / hashes list members in insertion order where a real server's order is per-process random
- [x] `RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]` - Recreate a key from any payload the profile's real server accepts (its own and older RDB versions; valkey 9.0 takes 1-11 and 80), including the ziplist / zipmap / linked-list encodings old servers wrote. `BUSYKEY`, ttl / IDLETIME / FREQ validation, `DUMP payload version or checksum are wrong` and `Bad data format` as `restoreCommand()` orders them; a deadline already past creates nothing (REPLACE deletes the old key, announced `del`). IDLETIME / FREQ are what `OBJECT IDLETIME` / `OBJECT FREQ` then report. A truncated payload with a valid checksum is refused with `Bad data format` where real servers keep whatever parsed
- [x] `RESTORE-ASKING key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]` - `RESTORE` that a cluster node importing the key's slot serves without `ASKING` (what `MIGRATE` sends to the target)
- [x] `MIGRATE host port key|"" destination-db timeout [COPY] [REPLACE] [AUTH password | AUTH2 username password] [KEYS key ...]` - Move keys to another server (real or mock) over TCP: `AUTH` / `SELECT` / `RESTORE` (`RESTORE-ASKING` from a cluster node) in one write, a socket cached per `host:port` for 10 s that skips `SELECT` for the database it last selected, one retry on a socket that fails before the first reply. Acknowledged keys are deleted unless `COPY` (`del`, WATCH); `+NOKEY`, `-ERR Target instance replied with error: ...` (keys acknowledged before the error still move), `-IOERR error or timeout connecting to the client` / `writing to target instance` / `reading to target instance` (a connect timeout is a write timeout before redis 7.4 / valkey 8.0). The source holds its turn while it waits, like a real server blocks. From a script only `+NOKEY` and the argument errors are real: a migration that would contact the target answers `MIGRATE cannot run asynchronously from scripts`. The socketless client mocks (`createIoredisMock`, `createNodeRedisMock`) listen on no TCP port, so nothing can migrate to them (`-IOERR`)
- [x] `MOVE key db` - Move a key to another database, preserving TTL; returns `0` if the source is missing or the destination already exists; rejected in cluster mode
- [x] `KEYS pattern` - Find all keys matching a glob pattern
- [x] `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` - Incrementally iterate the keyspace (see [Scan Family](#10-scan-family))
- [x] `SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA] [STORE destination]` - Sort a list, set, or zset (zset sorted by member value, not score); `BY` / `GET` support string-key pattern expansion and `GET #`; numeric by default, `ALPHA` for lexicographic; `STORE` writes the result to a destination list and returns its length
- [x] `SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA]` - Read-only variant of `SORT`; rejects `STORE`

#### Expiration

- [x] `TTL key` - Get the time to live for a key in seconds
- [x] `PTTL key` - Get the time to live for a key in milliseconds
- [x] `PERSIST key` - Remove the existing timeout on a key
- [x] `EXPIRE key seconds [NX | XX | GT | LT]` - Set a key's time to live in seconds, optionally only when the current expiry state matches the condition
- [x] `PEXPIRE key milliseconds [NX | XX | GT | LT]` - Set a key's time to live in milliseconds, optionally only when the current expiry state matches the condition
- [x] `EXPIREAT key unix-time-seconds [NX | XX | GT | LT]` - Set the expiration as a UNIX timestamp, optionally only when the current expiry state matches the condition
- [x] `PEXPIREAT key unix-time-milliseconds [NX | XX | GT | LT]` - Set the expiration as a UNIX timestamp in milliseconds, optionally only when the current expiry state matches the condition
- [x] `EXPIRETIME key` - Get the absolute Unix expiration time in seconds
- [x] `PEXPIRETIME key` - Get the absolute Unix expiration time in milliseconds

`NX`, `GT`, and `LT` follow Redis' mutual-exclusion rules; `XX` can be combined
with `GT` or `LT`.

#### Notes / gaps vs. real Redis

- `SORT` / `SORT_RO` `BY` / `GET` glob patterns must provably hash to the source
  key's slot in cluster mode, matching Redis' cluster safety rule. A `BY`
  pattern without `*` (such as the documented `BY nosort`) is constant, so it
  skips both the weight lookup and the sort and is always accepted. The exact
  rule is profile-gated: before `redis-7.4` / `valkey-8.0` every `BY` glob and
  every `GET` pattern is refused with the shorter `denied in Cluster mode.`
  wording, and `GET '#'` only becomes exempt from the slot check in Redis
  7.4.2 / Valkey 8.0.2 — so the `redis-7.4` profile (pinned at 7.4.4) exempts
  it while `valkey-8.0` (pinned at 8.0.0) still refuses it. As in Redis, the
  guard runs inside SORT's own left-to-right option scan when the command
  executes: the first offending option is the one reported, a later syntax
  error is never reached, and inside `MULTI` the command queues and the error
  surfaces in `EXEC`. Hash-field dereference patterns such as
  `object_*->field` are not modeled.
- `SORT` loads a set in the order Redis stores it, like every other set
  reader (see the set notes below). With `BY` plus a `LIMIT` that
  does not cover every element, Redis' partial quicksort can reorder elements
  that tie under `ALPHA`; the mock keeps them in load order. `SORT` (and
  `SORT_RO`) converts a small zset to the `skiplist` encoding, as Redis does,
  which `ZSCAN`'s score spelling and a later `-0` score show (#512).

#### Not implemented

- [ ] `WAIT`

## 4. String Commands

- [x] `GET key` - Returns the string value of a key.
- [x] `SET key value [NX | XX | IFEQ comparison-value] [GET] [KEEPTTL | EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds]` - Set the string value of a key
  - Compatibility profiles: `GET` is available in `redis-6.2`; combining `NX` with `GET` is available in `redis-7.0+`; `IFEQ` is available in `valkey-9.0` (new in Valkey 8.1).
- [x] `SETNX key value` - Set the value of a key, only if it does not exist
- [x] `SETEX key seconds value` - Set the value and expiration in seconds
- [x] `PSETEX key milliseconds value` - Set the value and expiration in milliseconds
- [x] `MGET key [key ...]` - Get the values of multiple keys
- [x] `MSET key value [key value ...]` - Set multiple keys to multiple values
- [x] `MSETNX key value [key value ...]` - Set multiple keys, only if none of them exist
- [x] `GETSET key value` - Set a key's value and return its old value
- [x] `GETDEL key` - Get the value of a key and delete it
- [x] `DELIFEQ key value` - Delete a string key if its value equals `value` (valkey 9.0 only; an unknown command elsewhere)
- [x] `GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | PERSIST]` - Get the value and optionally manage its TTL
- [x] `APPEND key value` - Append a value to a key (on an existing key, rejects a result larger than `proto-max-bulk-len`, like Redis)
- [x] `STRLEN key` - Get the length of the value stored at key
- [x] `GETRANGE key start end` - Get a substring of the value
- [x] `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]` - Longest common subsequence of two strings (redis 7.0+ / valkey; `IDX` lists the match ranges in Redis' order, a map on RESP3; a table over `proto-max-bulk-len` is refused like Redis)
- [x] `STRALGO LCS [IDX] [LEN] [MINMATCHLEN len] [WITHMATCHLEN] STRINGS a b | KEYS k1 k2` - Redis 6.2 only (removed in 7.0 in favor of `LCS`); an unknown command on every other profile
- [x] `SUBSTR key start end` - Alias for `GETRANGE` (deprecated)
- [x] `SETRANGE key offset value` - Overwrite part of a string at the given offset (rejects an `offset + length` beyond `proto-max-bulk-len`, like Redis)
- [x] `INCR key` / `DECR key` - Increment/decrement the integer value of a key by one
- [x] `INCRBY key increment` / `DECRBY key decrement` - Increment/decrement by the given integer
- [x] `INCRBYFLOAT key increment` - Increment the float value of a key

## 5. Hash Commands

- [x] `HSET key field value [field value ...]` - Set the value of one or more hash fields
- [x] `HSETNX key field value` - Set the value of a hash field, only if the field does not exist
- [x] `HGET key field` - Get the value of a hash field
- [x] `HMSET key field value [field value ...]` - Set multiple hash fields (deprecated, use HSET)
- [x] `HMGET key field [field ...]` - Get the values of multiple hash fields
- [x] `HGETALL key` - Get all fields and values in a hash (RESP3 map / RESP2 flat array)
- [x] `HDEL key field [field ...]` - Delete one or more hash fields
- [x] `HGETDEL key FIELDS numfields field [field ...]` - Get and delete one or more hash fields
- [x] `HGETEX key [EX seconds|PX ms|EXAT unix-s|PXAT unix-ms|PERSIST] FIELDS numfields field [field ...]` - Get one or more hash fields and optionally update their TTLs
- [x] `HSETEX key [FNX|FXX] [EX seconds|PX ms|EXAT unix-s|PXAT unix-ms|KEEPTTL] FIELDS numfields field value [field value ...]` - Set one or more hash fields and optionally their TTLs
- [x] `HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set hash-field TTLs in seconds
- [x] `HPEXPIRE key milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set hash-field TTLs in milliseconds
- [x] `HEXPIREAT key unix-time-seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set hash-field expiration timestamps in seconds
- [x] `HPEXPIREAT key unix-time-milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]` - Set hash-field expiration timestamps in milliseconds
- [x] `HPERSIST key FIELDS numfields field [field ...]` - Remove hash-field TTLs
- [x] `HTTL key FIELDS numfields field [field ...]` - Get hash-field TTLs in seconds
- [x] `HPTTL key FIELDS numfields field [field ...]` - Get hash-field TTLs in milliseconds
- [x] `HEXPIRETIME key FIELDS numfields field [field ...]` - Get hash-field expiration timestamps in seconds
- [x] `HPEXPIRETIME key FIELDS numfields field [field ...]` - Get hash-field expiration timestamps in milliseconds
- [x] `HEXISTS key field` - Determine if a hash field exists
- [x] `HKEYS key` - Get all fields in a hash
- [x] `HVALS key` - Get all values in a hash
- [x] `HLEN key` - Get the number of fields in a hash
- [x] `HSTRLEN key field` - Get the length of the value of a hash field
- [x] `HINCRBY key field increment` - Increment the integer value of a hash field
- [x] `HINCRBYFLOAT key field increment` - Increment the float value of a hash field
- [x] `HRANDFIELD key [count [WITHVALUES]]` - Return one or more random hash fields, optionally with values
- [x] `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]` - Incrementally iterate hash fields and values (see [Scan Family](#10-scan-family))

#### Notes / gaps vs. real Redis

- `HRANDFIELD` with a count that covers the hash replies all of it in insertion
  order, as Redis iterates a listpack; a smaller count replies its random
  sample in that order too (#706). Redis does so from 7.2; the random order of
  6.2 / 7.0 samples, and of a hash stored as a hashtable, is not modelled.
- On Valkey `HSETEX` with a time already past leaves a missing key as an empty
  hash (#808). `HRANDFIELD key` and `HRANDFIELD key -count` on it crash
  valkey-server 9.0.0; here they are nil and an empty array.
- A negative count of `HRANDFIELD`, `SRANDMEMBER` and `ZRANDMEMBER` has no upper
  limit, as in Redis: the picks are drawn while the reply is written, also from
  `EXEC`. A Lua script and the in-memory client take the reply as one JavaScript
  array, so there it has to fit in memory (and in 2^32 - 1 elements).

## 6. List Commands

- [x] `LPUSH key element [element ...]` - Prepend one or more elements
- [x] `RPUSH key element [element ...]` - Append one or more elements
- [x] `LPUSHX key element [element ...]` - Prepend, only if the key already exists
- [x] `RPUSHX key element [element ...]` - Append, only if the key already exists
- [x] `LPOP key [count]` - Remove and return the first element, or up to `count` elements
- [x] `RPOP key [count]` - Remove and return the last element, or up to `count` elements
- [x] `LLEN key` - Return the length of the list
- [x] `LRANGE key start stop` - Get a range of elements
- [x] `LINDEX key index` - Get an element by index
- [x] `LINSERT key BEFORE | AFTER pivot element` - Insert an element before or after the first matching pivot
- [x] `LSET key index element` - Set the value of an element by index
- [x] `LREM key count element` - Remove elements matching a value
- [x] `LTRIM key start stop` - Trim a list to the specified range
- [x] `RPOPLPUSH source destination` - Pop from one list and push to another
- [x] `LMOVE source destination LEFT | RIGHT LEFT | RIGHT` - Atomically pop from one end of a list and push to either end of another
- [x] `LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]` - Return the index(es) of matching elements
- [x] `BLPOP key [key ...] timeout` - Blocking left pop
- [x] `BRPOP key [key ...] timeout` - Blocking right pop
- [x] `BLMOVE source destination LEFT | RIGHT LEFT | RIGHT timeout` - Blocking variant of `LMOVE`
- [x] `BRPOPLPUSH source destination timeout` - Deprecated blocking variant of `RPOPLPUSH` (`BLMOVE source destination RIGHT LEFT timeout`)
- [x] `LMPOP numkeys key [key ...] LEFT | RIGHT [COUNT count]` - Pop from the first non-empty list
- [x] `BLMPOP timeout numkeys key [key ...] LEFT | RIGHT [COUNT count]` - Blocking variant of `LMPOP`

> From a Lua script the blocking pops never block. Redis 7.2+ (and every
> Valkey profile) runs `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BZPOPMIN`
> and `BZPOPMAX` like their non-blocking forms: with nothing to pop they
> answer the timeout reply at once, even with timeout 0. `BLMPOP` and `BZMPOP` do so from 7.0.
> Redis 6.2 and 7.0 refuse the others as `noscript`.

## 7. Set Commands

- [x] `SADD key member [member ...]` - Add one or more members to a set
- [x] `SREM key member [member ...]` - Remove one or more members from a set
- [x] `SCARD key` - Get the number of members in a set
- [x] `SMEMBERS key` - Get all members in a set (RESP3 set / RESP2 array)
- [x] `SISMEMBER key member` - Determine if a value is a member of a set
- [x] `SMISMEMBER key member [member ...]` - Determine membership for multiple values
- [x] `SPOP key [count]` - Remove and return one or more random members (with a count: RESP3 set / RESP2 array)
- [x] `SRANDMEMBER key [count]` - Get one or more random members without removing them
- [x] `SMOVE source destination member` - Move a member between sets
- [x] `SDIFF key [key ...]` / `SDIFFSTORE destination key [key ...]` - Set difference (SDIFF: RESP3 set / RESP2 array)
- [x] `SINTER key [key ...]` / `SINTERSTORE destination key [key ...]` - Set intersection (SINTER: RESP3 set / RESP2 array)
- [x] `SINTERCARD numkeys key [key ...] [LIMIT limit]` - Count set intersection members without materializing them
- [x] `SUNION key [key ...]` / `SUNIONSTORE destination key [key ...]` - Set union (SUNION: RESP3 set / RESP2 array)
- [x] `SSCAN key cursor [MATCH pattern] [COUNT count]` - Incrementally iterate set members (see [Scan Family](#10-scan-family))

#### Notes / gaps vs. real Redis

- Set members come back in the order Redis stores them (#504). A set that
  `SADD` (or `SMOVE`, or seeding) creates from an integer is an intset, kept
  in ascending order, until it gains a non-integer or holds more than
  `set-max-intset-entries` members, and it never turns back into an intset.
  A small intset that gains a non-integer becomes a listpack: its integers
  stay sorted ahead of the new member, in insertion order from there on. A
  set created from a non-integer keeps insertion order. `SMEMBERS`, `SSCAN`,
  `SORT` and `SRANDMEMBER` with a count that covers the set read this order.
  The set-algebra commands build their results the way Redis does: `SINTER`
  walks the smallest set and `SINTERSTORE` stores an all-integer result as
  an intset; `SUNION`, `SDIFF` and their `STORE` forms add the members to an
  empty intset one by one, except that from 8.0 (Redis and Valkey) a
  non-`STORE` `SUNION` / `SDIFF` with a non-intset source builds a hashtable
  and so keeps the order it walks the sources in (gate
  `set.union-diff-hashtable`). `SPOP` with a count that covers the set
  replies an `SUNION` of the key, as Redis does. On `redis-6.2` /
  `redis-7.0` a large `SPOP` that leaves only integers makes the survivors an
  intset too.
- Redis stores some sets as a hashtable, whose order is undefined: an intset
  that grows past `set-max-intset-entries`, or that gains a non-integer while
  holding 128 or more members; a large non-integer set (more than 128
  members or a member longer than 64 bytes); and before 7.2 any non-intset
  set. The mock does not model that encoding and keeps the listpack order
  there (for an intset, its sorted integers followed by later members in
  insertion order). The same goes for the hashtable a non-`STORE` `SUNION` /
  `SDIFF` builds from 8.0: the mock's walk order is exactly Valkey 9's for a
  small result, and one of many Redis 8.0 and Valkey 8.0 can give.
- `SRANDMEMBER` / `SPOP` with a count smaller than the set reply their random
  sample in storage order: that is the order Redis replies a small
  non-integer set's sample in, and one of the random orders it gives for an
  intset or a hashtable.
- `CONFIG SET set-max-intset-entries` takes effect for later commands, as in
  Redis. The value is not validated yet; one that is not a non-negative
  integer is treated as the default, 512.

## 8. Sorted Set Commands

- [x] `ZADD key [NX | XX] [GT | LT] [CH] [INCR] score member [score member ...]` - Add or update members with scores (`inf`, `+inf`, and `-inf` score tokens supported)
- [x] `ZREM key member [member ...]` - Remove one or more members
- [x] `ZCARD key` - Get the number of members
- [x] `ZSCORE key member` - Get the score of a member
- [x] `ZINCRBY key increment member` - Increment the score of a member (`inf`, `+inf`, and `-inf` increments supported; NaN results rejected)
- [x] `ZRANK key member [WITHSCORE]` - Get the index of a member, lowest score first; optionally return `[rank, score]`
- [x] `ZREVRANK key member [WITHSCORE]` - Get the index of a member, highest score first; optionally return `[rank, score]`
- [x] `ZRANGE key min max [BYSCORE | BYLEX] [REV] [LIMIT offset count] [WITHSCORES]` - Return a range of members by index, score, or lexicographic range, optionally reversed
- [x] `ZRANGESTORE destination source min max [BYSCORE | BYLEX] [REV] [LIMIT offset count]` - Store a `ZRANGE`-style result in destination; empty result deletes destination
- [x] `ZREVRANGE key start stop [WITHSCORES]` - Return a range of members by index, high to low
- [x] `ZMSCORE key member [member ...]` - Get the scores of multiple members (nil per missing member)
- [x] `ZRANDMEMBER key [count [WITHSCORES]]` - Get one or more random members, optionally with their scores
- [x] `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` - Return members with scores between min and max (`-inf`, `+inf`, and exclusive `(score` bounds supported)
- [x] `ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]` - Return members with scores between max and min, high to low (`-inf`, `+inf`, and exclusive `(score` bounds supported)
- [x] `ZREMRANGEBYRANK key start stop` - Remove members by rank range (negative ranks count from highest)
- [x] `ZREMRANGEBYSCORE key min max` - Remove members with scores between min and max (`-inf`, `+inf`, and exclusive `(score` bounds supported)
- [x] `ZCOUNT key min max` - Count members with scores between min and max (`-inf`, `+inf`, and exclusive `(score` bounds supported)
- [x] `ZRANGEBYLEX key min max [LIMIT offset count]` - Return members within a lexicographic range (`-`, `+`, and inclusive `[member`/exclusive `(member` bounds supported)
- [x] `ZREVRANGEBYLEX key max min [LIMIT offset count]` - Return members within a lexicographic range, high to low
- [x] `ZLEXCOUNT key min max` - Count members within a lexicographic range
- [x] `ZREMRANGEBYLEX key min max` - Remove members within a lexicographic range
- [x] `ZPOPMIN key [count]` - Remove and return members with the lowest scores
- [x] `ZPOPMAX key [count]` - Remove and return members with the highest scores
- [x] `ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]` - Pop one or more members from the first non-empty sorted set
- [x] `BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]` - Blocking multi-key sorted-set pop; returns null on timeout
- [x] `BZPOPMIN key [key ...] timeout` - Blocking pop of the lowest-score member from the first non-empty sorted set; returns `[key, member, score]` or null on timeout
- [x] `BZPOPMAX key [key ...] timeout` - Blocking pop of the highest-score member from the first non-empty sorted set; returns `[key, member, score]` or null on timeout
- [x] `ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]` - Incrementally iterate members and scores (`NOSCORES`: Valkey 8.0+; see [Scan Family](#10-scan-family))
- [x] `ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX]` - Union of sorted sets (or plain sets, scored 1) into destination; empty result deletes destination
- [x] `ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX]` - Intersection of sorted sets into destination; empty result deletes destination
- [x] `ZDIFFSTORE destination numkeys key [key ...]` - Difference of sorted sets into destination; empty result deletes destination
- [x] `ZUNION numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]` - Union of sorted sets without storing the result
- [x] `ZINTER numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]` - Intersection of sorted sets without storing the result
- [x] `ZDIFF numkeys key [key ...] [WITHSCORES]` - Difference of sorted sets without storing the result
- [x] `ZINTERCARD numkeys key [key ...] [LIMIT limit]` - Count members in the intersection of sorted sets (LIMIT 0 means no cap)

#### Notes / gaps vs. real Redis

- `ZRANDMEMBER` with a count that covers the sorted set replies all of it from the
  highest rank down, as Redis iterates it (#706). A smaller count replies its
  random sample from the lowest rank up, as Redis does from 7.2 for a listpack;
  the random order of 6.2 / 7.0 and skiplist samples is not modelled.
- Score replies from `ZSCORE`, `ZINCRBY`, `ZRANK WITHSCORE`, `ZREVRANK WITHSCORE`, `ZRANGE WITHSCORES`, `ZREVRANGE WITHSCORES`, `ZRANGEBYSCORE WITHSCORES`, `ZREVRANGEBYSCORE WITHSCORES`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `BZMPOP`, `BZPOPMIN`, `BZPOPMAX`, and `ZSCAN` serialize infinite scores as `inf` / `-inf`.
- A sorted set is a listpack or a skiplist as on Redis (#512): `ZSCAN` walks a listpack in (score, member) order and spells scores like `ZSCORE`, and pages a skiplist in hash order (undefined on Redis) spelling every score `%.17Lg` (`0.10000000000000001`) on every version. From 7.0 a listpack stores `-0` as `0`; a skiplist keeps it.
- `ZREVRANGE` is intentionally limited to `key start stop [WITHSCORES]`, matching real Redis: the command was deprecated in 6.2 in favor of `ZRANGE ... REV` and never gained `BYSCORE`/`BYLEX`/`REV`/`LIMIT` itself (verified against live Redis 7.2.5, which also rejects those tokens with `ERR syntax error`). Use `ZRANGE ... REV` for the unified syntax.

## 9. Stream Commands

- [x] `XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold [LIMIT count]] <ID|*> field value [field value ...]` - Append an entry to a stream; an ID with an automatic sequence (`<ms>-*`) needs a Redis 7.0+ or Valkey profile
- [x] `XLEN key` - Return the number of entries
- [x] `XRANGE key start end [COUNT count]` - Return entries in ascending ID order
- [x] `XREVRANGE key end start [COUNT count]` - Return entries in descending ID order
- [x] `XDEL key ID [ID ...]` - Remove entries by ID
- [x] `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT count]` - Trim a stream to a size or minimum ID
- [x] `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id|+ [id|+ ...]` - Read entries, optionally blocking for new ones (RESP3 map / RESP2 array of stream-entry pairs); Redis 7.4+ and Valkey 8.0+ profiles accept `+` to return the latest entry from each stream
- [x] `XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER|HELP ...` - Manage stream consumer groups and consumers
- [x] `XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] [NOACK] STREAMS key [key ...] id [id ...]` - Read entries through a consumer group and track pending delivery; a blocked call is unblocked with `NOGROUP` when its stream is deleted (DEL, expiry, RENAME, FLUSHDB) or its group destroyed, and with `WRONGTYPE` when the stream is overwritten with another type
- [x] `XACK key group ID [ID ...]` - Acknowledge pending stream entries
- [x] `XPENDING key group [[IDLE min-idle-time] start end count [consumer]]` - Inspect pending stream entries
- [x] `XCLAIM key group consumer min-idle-time ID [ID ...] [IDLE ms] [TIME ms] [RETRYCOUNT count] [FORCE] [JUSTID] [LASTID id]` - Claim pending entries for another consumer
- [x] `XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]` - Claim idle pending entries automatically
- [x] `XINFO STREAM key [FULL [COUNT count]]` - Inspect stream metadata, entries, groups, and PEL details
- [x] `XINFO GROUPS key` - List stream consumer groups
- [x] `XINFO CONSUMERS key group` - List consumers in a group
- [x] `XINFO HELP` - Show XINFO subcommand help
- [x] `XSETID key last-id [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]` - Set the last-generated stream ID and optionally stream metadata counters

#### Notes / gaps vs. real Redis

- Approximate (`~`) `XADD`/`XTRIM` trimming removes whole stream nodes only and honours `LIMIT`, as real Redis does. Nodes always split at the default `stream-node-max-entries` (100) and `stream-node-max-bytes` (4096), which cannot be configured, and `DUMP` writes them without the entries deleted from them.
- [ ] Stream radix-tree statistics in `XINFO STREAM` are approximated for mock compatibility rather than mirroring Redis internals
- [ ] A consumer group's `lag` (`XINFO GROUPS`, `XINFO STREAM FULL`) counts the entries after its last-delivered ID instead of Redis' `entries-read`-based estimate, so it can differ after `XGROUP SETID ... ENTRIESREAD`, an `XCLAIM LASTID` past the delivered entries, or deletions (#528)

## 10. Scan Family

- [x] `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` - Iterate the keyspace
- [x] `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]` - Iterate hash fields/values
- [x] `SSCAN key cursor [MATCH pattern] [COUNT count]` - Iterate set members
- [x] `ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]` - Iterate sorted set members/scores
- [x] `KEYS pattern` - Return all keys matching a glob pattern

An element that is there for the whole iteration is always returned, whatever is
added, deleted or expires between two calls (#685): the cursor is a place in
hash order, not an index, so a paged scan has no useful order (Redis' is
undefined too). `HSCAN`/`SSCAN`/`ZSCAN` page only a value a real server would
hold as a hashtable or a skiplist. A listpack, ziplist or intset comes back
whole with cursor `0`, whatever the cursor and `COUNT` (#657). The
`hash-max-listpack-*`, `set-max-*` and `zset-max-listpack-*` settings decide
which one it is, as of the last write.

`TYPE` is only accepted by `SCAN` (matching real Redis); `HSCAN`/`SSCAN`/`ZSCAN`
reject it.

`NOVALUES` is only accepted by `HSCAN` for Redis 7.4+ / Valkey 8.0+ profiles;
there `SCAN`/`SSCAN`/`ZSCAN` answer `NOVALUES option can only be used in HSCAN`,
and on older profiles every scan treats it as an unknown option (`syntax
error`). `HSCAN`/`SSCAN`/`ZSCAN` parse their options only after the key lookup,
as Redis does: a missing key returns the empty scan reply whatever the options,
and a key of the wrong type returns `WRONGTYPE` first.

`NOSCORES` is only accepted by `ZSCAN` for Valkey 8.0+ profiles, which then
returns members without scores; there `SCAN`/`SSCAN`/`HSCAN` answer `NOSCORES
option can only be used in ZSCAN`. Redis profiles treat it as an unknown option
(`syntax error`).

On Valkey 8.0+ profiles `SCAN ... TYPE <name>` answers `unknown type name
'<name>'` for a name that is not `string`, `list`, `set`, `zset`, `hash` or
`stream` (any case), checked where the TYPE appears. Redis profiles scan for it
anyway and return an empty scan, the last `TYPE` winning.

## 11. Transaction Commands

- [x] `MULTI` - Mark the start of a transaction block
- [x] `EXEC` - Execute all commands issued after MULTI
- [x] `DISCARD` - Discard all commands issued after MULTI
- [x] `WATCH key [key ...]` - Watch keys for conditional execution of a MULTI/EXEC block. A watched key that expires aborts `EXEC`; from 7.0 the removal of one already expired at `WATCH` does not
- [x] `UNWATCH` - Forget all watched keys

Parsing and key extraction (and therefore early `CROSSSLOT`/`MOVED` errors in
cluster mode) happen at queue time, not at `EXEC` time. `EXECABORT` is
returned if the queue is dirty: an unknown command or subcommand, or an
argument count the command table rejects, was sent. Any other argument error
(`MSET a b c`, `SET k v BOGUS`) is the command's own check, so the command is
queued and its error fills its slot in `EXEC`'s reply, as in Redis.

All five transaction-control commands are flagged `noscript` (rejected from
Lua with the standard script error), matching real Redis — a script cannot
flip its session into transaction mode or register a `WATCH`.

## 12. Scripting Commands

- [x] `EVAL script numkeys [key ...] [arg ...]` - Execute a Lua script
- [x] `EVALSHA sha1 numkeys [key ...] [arg ...]` - Execute a cached Lua script by its SHA1
- [x] `EVAL_RO script numkeys [key ...] [arg ...]` - Read-only `EVAL` variant
- [x] `EVALSHA_RO sha1 numkeys [key ...] [arg ...]` - Read-only `EVALSHA` variant
- [x] `SCRIPT LOAD script` - Load a script into the script cache
- [x] `SCRIPT EXISTS sha1 [sha1 ...]` - Check existence of scripts in the cache
- [x] `SCRIPT SHOW sha1` - Return a cached script (Valkey 8.0+ profiles)
- [x] `SCRIPT FLUSH [ASYNC|SYNC]` - Remove all scripts from the cache
- [x] `SCRIPT KILL` - Report no script running (no script can run long enough to need killing)
- [x] `SCRIPT DEBUG YES|SYNC|NO` - Validates the mode and returns `OK` (debug mode itself is a no-op)
- [x] `SCRIPT HELP` - Return subcommand help

`EVAL`/`EVALSHA`/`EVAL_RO`/`EVALSHA_RO` run via `executePlanSync` against the same command registry
and policies as normal commands, so every command's `noscript`/`readonly`
flags are enforced inside `redis.call`/`redis.pcall`. Whether a command is
`noscript` comes from the real command table of the profile's version:
`SPOP`, `SRANDMEMBER` and `HRANDFIELD` run from scripts on every profile, and
the blocking pops run there without blocking from 7.2 (see
[List Commands](#6-list-commands)).

From 7.0 (and on Valkey) `redis.acl_check_cmd(command [, arg ...])` tells a
script whether the user running it may make a call, without making it. It
checks neither the number of arguments nor `noscript`, and a refusal is neither
logged nor counted.

Redis 6.2 cannot convert a verbatim reply (`INFO`, `LOLWUT`, `MEMORY DOCTOR`,
`CLUSTER INFO`, ...) for a script that called `redis.setresp(3)`: the call
returns the function that was called, `redis.call` or `redis.pcall` itself. On
the `redis-6.2` profile a script that returns that result, alone or inside an
array, gets the null real 6.2 sends, but the script itself sees a table
(`type()` is `table`, not `function`), because the Lua engine cannot hand a
script a function. From 7.0 (and on Valkey) it is a `{verbatim_string=...}`
table.

From 7.0 (and on Valkey) a script may open with a `#!lua [flags=...]`
shebang. `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` and `SCRIPT LOAD` check
it with Redis's errors, and line numbers and the SHA in errors are those of
the script as sent. `no-writes` refuses writes and the commands Redis flags
`may-replicate` (`PUBLISH`, `SPUBLISH`, `PFCOUNT`), as `EVAL_RO` does, a
shebang script without it is refused by the `_RO` variants, and `no-cluster`
(also a function flag) refuses to run on a cluster node. On a cluster node a
shebang script, and any function, keeps to one slot: the slot of its
declared keys, else of the first key a command touches, pins it, and a
command on another slot fails with `Script attempted to access keys that do
not hash to the same slot`, unless the script declares
`allow-cross-slot-keys`. A script without a shebang is not checked.
`allow-oom` and `allow-stale` are accepted but change nothing: the server
has no `maxmemory` and no stale replicas for them to relax. A `no-writes`
script is still routed as a write command (a cluster replica with
`READONLY` does not serve it).

- [x] `FCALL function numkeys [key ...] [arg ...]` - Call a Redis Function (Redis 7.0+)
- [x] `FCALL_RO function numkeys [key ...] [arg ...]` - Read-only variant of `FCALL`
- [x] `FUNCTION LOAD [REPLACE] function-code` - Load a Lua function library
- [x] `FUNCTION DELETE library-name` - Delete a function library
- [x] `FUNCTION LIST [LIBRARYNAME pattern] [WITHCODE]` - List function libraries; `pattern` is a case-insensitive glob matched against the library name (RESP3 maps with a status-string `flags` set / RESP2 flat arrays)
- [x] `FUNCTION STATS` - Return loaded-library/function counts
- [x] `FUNCTION DUMP` - Dump loaded libraries to a mock-local serialized payload
- [x] `FUNCTION RESTORE serialized-value [FLUSH|APPEND|REPLACE]` - Restore libraries from a `FUNCTION DUMP` payload
- [x] `FUNCTION FLUSH [ASYNC|SYNC]` - Delete all function libraries
- [x] `FUNCTION HELP`

`FUNCTION LOAD` checks the metadata line (`#!lua name=<library>`) with Redis's
errors (`Invalid library metadata`, `Library name was not given`, `Engine
'<name>' not found`, ...), compiles the library (`Error compiling function:
user_function:<line>: ...`) and runs it in the Lua engine with only `redis` (on
Valkey also `server`) in scope, so whatever way it calls
`redis.register_function` works and an error it raises is answered (`Error
registering functions: ERR ...`). A refused library changes nothing, `REPLACE`
included. Function names are unique across libraries and matched in any case.
Function flags `no-writes`, `no-cluster` and `allow-cross-slot-keys` are
enforced.

Known differences from Redis:

- A library runs again on every `FCALL`, because the Lua engine cannot keep a
  function between two calls: what it stores in its own locals (a counter, a
  cache) starts over each time ([#694](https://github.com/fatal10110/js-redis-server/issues/694)).
- A library that never finishes loading is refused with Redis's `FUNCTION LOAD
  timeout`, but after 10 million Lua instructions (about 0.1 s) instead of
  500 ms.
- Assigning to `redis` itself while the library loads is not refused, and the
  `KEYS` / `ARGV` a function must not see are still reachable through `_G`.
- `FUNCTION DUMP` returns a payload only this server can restore.

## 13. Cluster Commands

- [x] `CLUSTER INFO` - Provides info about Redis Cluster node state
- [x] `CLUSTER NODES` - Get the cluster config for the node
- [x] `CLUSTER SLOTS` - Get array of slot ranges with assigned nodes
- [x] `CLUSTER SHARDS` - Get array of shards with their slot ranges and nodes (RESP3 maps / RESP2 flat arrays)
- [x] `CLUSTER MYID` - Return the node's own ID
- [x] `CLUSTER MYSHARDID` - Redis 7.2+, Valkey. The ID of the node's shard, the same on a master and its replicas; `REPLICATE NO ONE` gives the replica a new one
- [x] `READONLY` - Allow read-only commands against a direct replica connection for slots served by its master
- [x] `READWRITE` - Disable replica read mode on the current connection
- [x] `CLUSTER REPLICAS node-id` / `SLAVES node-id` - The `CLUSTER NODES` lines of a master's replicas
- [x] `CLUSTER COUNT-FAILURE-REPORTS node-id` - Always 0: no node of the mock is reported as failing
- [x] `CLUSTER LINKS` - Redis 7.0+, Valkey. A `to` and a `from` link per other node. The mock has no cluster bus, so they never change: created when the node started, idle, with empty buffers
- [x] `CLUSTER HELP` - The real text of the version, subcommands that are not implemented here included
- [x] `CLUSTER KEYSLOT key` / `COUNTKEYSINSLOT slot` / `GETKEYSINSLOT slot count` - The slot of a key; the node's own keys in a slot (any node answers, owner or not), in the selected database
- [x] `CLUSTER SETSLOT slot IMPORTING node-id | MIGRATING node-id | NODE node-id | STABLE` - Reshard a slot by hand, as `redis-cli --cluster reshard` does. IMPORTING / MIGRATING are the node's own state, shown on its own `CLUSTER NODES` line (`[slot-<-id]`, `[slot->-id]`); NODE moves the slot for every node at once (the mock has no gossip), refused on the old owner while it still holds keys of the slot. Told to another node, it makes the old owner delete those keys, as a real one does once gossip tells it (on its replicas too, from 7.2). The old owner then answers `MOVED` to its clients blocked on a key of the slot, and unsubscribes the slot's shard subscribers with a `sunsubscribe` push. Valkey 8.0+ also takes `TIMEOUT milliseconds` after the action, which is validated and has no effect (a slot moves at once), and ignores other arguments there. A master that gives away its last slot stays a master, where a real one becomes a replica of the new owner
- [x] `CLUSTER SLOT-STATS SLOTSRANGE start end | ORDERBY metric [LIMIT n] [ASC|DESC]` - Valkey 8.0+. The key count of each slot of the node's shard, and with `CONFIG SET cluster-slot-stats-enabled yes` its `cpu-usec`, `network-bytes-in` and `network-bytes-out`, counted per command as Valkey does (EXEC, scripts, blocked commands, inline requests, shard messages and the other pushes a client gets included; `valkey-8.0` leaves out the header of a reply whose length the server fills in last, as of `SMEMBERS`, `ZRANGEBYSCORE`, `XRANGE`, `XREAD` or a script's table). Not counted: the replication stream (a master's bytes out, a replica's bytes in), because the mock replicates changes and not the commands a real master sends (`INCRBYFLOAT` goes out as `SET ... KEEPTTL`, `EXPIRE` as `PEXPIREAT`). On `valkey-8.0` a command without a key that is queued next to a keyed one (`COMMAND`, `ACL GETUSER`, `LATENCY`, `PUBSUB CHANNELS`, `CLUSTER SHARDS`, ...; not `KEYS`) counts that header too
- [x] `CLUSTER FLUSHSLOT slot [ASYNC|SYNC]` - Valkey 9.0+. Delete the node's keys of a slot, in every database
- [x] `CLUSTER MIGRATESLOTS SLOTSRANGE start end [start end ...] NODE node-id [SLOTSRANGE ...]` - Valkey 9.0+. Move slots and their keys, of every database, to another master. The reply comes first, as on a real server; the move then happens at once, right after the command (or its `EXEC`), where a real one streams the keys while it goes on serving them. The slot's clients are treated as by `SETSLOT NODE`. A target that refuses (a replica, or slots opened there by `SETSLOT`) shows as a `failed` job
- [x] `CLUSTER GETSLOTMIGRATIONS` - Valkey 9.0+. The node's migrations, newest first, exported and imported; a replica lists its master's imports. The state is `connecting`, then `success`, `failed` or `cancelled`; the states in between do not occur. `CONFIG SET cluster-slot-migration-log-max-len` limits the finished ones kept
- [x] `CLUSTER CANCELSLOTMIGRATIONS` - Valkey 9.0+. Cancel the exports still in progress: here only those of the same `MULTI`, or `No migrations ongoing`
- [x] `CLUSTER REPLICATE NO ONE` - Valkey 9.0+. Turn a replica into an empty master, a shard of its own without slots (`+OK` and no effect on a master). `CLUSTER REPLICATE node-id` is not implemented
- [x] `ASKING` - The next command may use a slot this node is importing (one command; inside MULTI until EXEC)

While a slot is open, keyed commands follow `getNodeByQuery`: the
MIGRATING source serves the keys it still holds and answers `-ASK slot
host:port` when none of them is here (`-TRYAGAIN` when some are, from redis
7.0.3); the IMPORTING target answers `-MOVED` to the owner unless the client
sent `ASKING` (or the command is `RESTORE-ASKING`), and then `-TRYAGAIN` for
several distinct keys with some missing. Inside MULTI the check runs when a
command is queued, and again over the whole queue at EXEC; Valkey 9.0 looks
the keys up only at EXEC. The ioredis cluster mock and the node-redis
facade follow `-ASK` like the real clients.

A standalone server registers `CLUSTER`, `READONLY`, `READWRITE` and `ASKING`
too, as a real `cluster-enabled no` server does. `COMMAND` lists them. They
answer `ERR This instance has cluster support disabled`, with these
exceptions:

- From Redis 7.0 / Valkey 7.2, an unknown `CLUSTER` subcommand gets the
  unknown-subcommand error.
- `READWRITE` answers `+OK` on Redis 6.2.
- `READONLY` and `READWRITE` answer `+OK` from Valkey 8.0.

> The nodes of a cluster are fixed at startup (config-driven); slots move
> only through `CLUSTER SETSLOT` and `MIGRATESLOTS`, and a replica leaves its master only through
> `CLUSTER REPLICATE NO ONE`. The other reconfiguration commands are out
> of scope by design:

- [ ] `CLUSTER MEET` / `FORGET` / `REPLICATE node-id` / `SAVECONFIG`
- [ ] `CLUSTER ADDSLOTS` / `DELSLOTS` / `FLUSHSLOTS`
- [ ] `CLUSTER BUMPEPOCH` / `SET-CONFIG-EPOCH` / `RESET` / `FAILOVER`
- [ ] `CLUSTER SYNCSLOTS` (Valkey 9.0+, internal: what the nodes of a slot migration send each other)

## 14. Pub/Sub Commands

- [x] `PUBLISH channel message`
- [x] `SUBSCRIBE` / `UNSUBSCRIBE`
- [x] `PSUBSCRIBE` / `PUNSUBSCRIBE`
- [x] `PUBSUB CHANNELS|NUMSUB|NUMPAT`
- [x] `SSUBSCRIBE` / `SUNSUBSCRIBE` / `SPUBLISH`
- [x] `PUBSUB SHARDCHANNELS|SHARDNUMSUB`

Subscribed connections enforce Redis' restricted command mode: only subscribe,
unsubscribe, `PING`, `RESET`, and `QUIT` are accepted until all subscriptions
are removed. Subscriptions belong to the node a client subscribed on. In a
cluster `PUBLISH` reaches the subscribers of every node, and its reply counts
those of the publishing node only. `SPUBLISH` does the same within the shard, a
master and its replicas, any of which takes `SSUBSCRIBE` and `SPUBLISH` for the
shard's slots. Keyspace notifications and the `PUBSUB` counters stay on their
node.

> **Commands of two connections inside one pipeline (documented divergence).**
> Every real version runs the commands of one write as a batch and writes
> afterwards. The mock lets another connection act between two of them: it
> writes a push to an idle connection at once, and a client that a command of
> the batch unblocked can run its next pipelined command before the batch ends.
> So with `PUBLISH ch m` and `CLIENT KILL ID <subscriber>` in one write, the
> subscriber of a real server is closed without the message, while the mock's
> receives it first; the same holds for `pmessage`, `smessage` and
> client-tracking `invalidate` pushes, also from `MULTI` or a script. In
> separate writes, both deliver it. Likewise, let A send `BLPOP k 0`,
> `RPUSH l x` in one write and block, then B send `RPUSH k v`, `PING`,
> `EXISTS l` in one write: real servers answer `EXISTS l` with `:0`, the mock
> with `:1`. So in `RPUSH k v`, `PING`, `PING`, `CLIENT KILL ID <A>`,
> `EXISTS l` a real server closes A before its `RPUSH l x` runs, and the mock
> after.

#### Keyspace notifications

Key mutations are published to the standard `__keyspace@<db>__:<key>` (event in
the message) and `__keyevent@<db>__:<event>` (key in the message) channels when
enabled via `CONFIG SET notify-keyspace-events <flags>`. The flag string uses
Redis' class characters (`K`, `E`, `A`, `g`, `$`, `l`, `s`, `h`, `z`, `x`, `e`,
`t`, `m`, `n`, `d`); it is validated and normalized like real Redis. `n` is
Redis 7.0+, so the `redis-6.2` profile rejects it.

- [x] Lifecycle events derived from the keyspace itself: `del`, `expire`,
      `persist`, and `expired` (fired when a key is lazily evicted on access).
      A write given a TTL publishes `set`, then `expire` (`SET ... EX|PX|EXAT|
      PXAT`, `SETEX`, `PSETEX`; not `KEEPTTL`). `GETEX EX|PX|EXAT|PXAT`
      publishes `expire`, or `del` for an `EXAT|PXAT` time already past;
      `GETEX PERSIST` publishes `persist`. A relative `EX|PX` queued in
      `MULTI` counts from `EXEC`. A deadline already past differs on Valkey
      (#527): from 8.0, `SET` never writes the key, and deletes it if it
      exists (`del`); from 8.1 (the `valkey-9.0` profile), that deletion and
      the one by `GETEX` or the `EXPIRE` family publish `expired` (class `x`)
      instead of `del`.
- [x] Write events named after the originating command, matching real Redis:
      `set` (and `setnx`/`setex`/`getset`/`mset` → `set`), `incrby`
      (`incr`/`decr`/`decrby` → `incrby`), `append`, `setrange`, `lpush`/`rpush`
      (`lpushx`/`rpushx` too), `lpop`, `lset`, `linsert`, `hset`
      (`hmset`/`hsetnx` → `hset`), `hdel`, `sadd`, `srem`, `spop`, `zadd`,
      `zincr` (from `ZINCRBY` and `ZADD ... INCR`), `zrem`, `xadd`, `set` from
      `BITOP`, `setbit` from `BITFIELD`, `pfadd` from `PFMERGE`, etc.
- [x] `RENAME`/`RENAMENX` emit `rename_from` + `rename_to`; `MOVE` emits
      `move_from` on the source database, then `move_to` on the target; `COPY`
      (including `COPY ... DB`) emits `copy_to` on the destination's database.
      A TTL carried over by any of them publishes no `expire`.
- [x] Removing the last element emits the removal event, then `del`
      (`hdel`, `lpop`, `srem`, `zrem`, `spop`, ...).
- [x] Blocking, multi-key and move-style pops are named after the operation:
      `BLPOP`/`BRPOP`/`LMPOP`/`BLMPOP` → `lpop`/`rpop`,
      `BZPOPMIN`/`BZPOPMAX`/`ZMPOP`/`BZMPOP` → `zpopmin`/`zpopmax`,
      `LMOVE`/`BLMOVE`/`RPOPLPUSH`/`BRPOPLPUSH` → `lpush`/`rpush` on the destination then
      `lpop`/`rpop` on the source, `SMOVE` → `srem` + `sadd`.
- [x] Stream consumer groups: `xgroup-create`, `xgroup-createconsumer`,
      `xgroup-setid`, `xgroup-delconsumer`, `xgroup-destroy`, `xsetid` — without
      dirtying a `WATCH` on the stream. `XREADGROUP`/`XCLAIM`/`XAUTOCLAIM` emit
      `xgroup-createconsumer` when they create a consumer.
- [x] Hash-field commands: `HGETDEL` → `hdel`; `HEXPIRE`/`HPEXPIRE`/
      `HEXPIREAT`/`HPEXPIREAT`/`HGETEX EX|PX|...` → `hexpire` (`hdel` for a
      time already past); `HGETEX PERSIST` → `hpersist`; `HSETEX` → `hset` then
      `hexpire`/`hdel`. On Valkey a time already past is one `hexpired`, and
      `HSETEX` then publishes no `hset`. `SORT ... STORE` → `sortstore`.
- [x] `keymiss` (class `m`): a read lookup of a missing key, as real Redis'
      `lookupKeyRead` publishes it. Readonly commands read every key they
      name (`XREAD` twice per stream, or, like `XREADGROUP`, only up to the
      first stream whose ID is refused; not `WATCH`); `GETSET`, `GETDEL`,
      `GETEX`, `SET ... GET` and the sources of `BITOP`, `PFMERGE`,
      `GEOSEARCHSTORE` and `GEORADIUS` are read lookups on every profile, the
      sources of the `*STORE` commands, `SORT ... STORE`, `COPY` and a
      single-key `PFCOUNT` from 7.0. Write lookups (`DEL`, `EXPIRE`, `LPOP`,
      `LMOVE`, `HSET`, ...) publish nothing. Published as the command runs,
      before its own events (a queued command at `EXEC`). A multi-key command
      that fails on one key (`WRONGTYPE`, `NOGROUP`) announces only the misses
      before it; `LCS` looks both keys up first, so it announces every miss.
- [x] `new` (class `n`, 7.0+): a key added to the database, before the
      command's own event; an overwrite is not new. `RENAME` / `COPY` /
      `MOVE` destinations are new, even over an existing key for `RENAME`
      and `COPY ... REPLACE`.

> Known gaps: `SET ... EX`/`SETEX` emit only `set` (real Redis also emits a
> secondary `expire`); `FLUSHDB`/`FLUSHALL` emit no per-key events; `MOVE` and
> cross-DB `COPY` do not name the destination event. Expired hash fields are
> dropped by the active sweep (`hexpired`, then `del`), like real Redis with
> active expiry on; between sweeps any hash command drops them too, where real
> Redis with active expiry *off* only expires a field on a field lookup.
> Notifications are process-local to the `RedisServerState`, so they are not
> delivered across mock cluster nodes.

## 15. Persistence Commands

- [x] `SAVE` - Reply `OK`; the file is kept in memory, for `DEBUG RELOAD NOSAVE` only, since there is no persistence
- [x] `BGSAVE [SCHEDULE | CANCEL]` - Reply that the background save started (or is scheduled, inside `MULTI` from 7.0); the save is done at once, in memory like `SAVE`'s. `CANCEL` needs Valkey 8.1+
- [x] `BGREWRITEAOF` - Reply that the rewrite started (or is scheduled, inside `MULTI` from 7.0); there is no append-only file
- [x] `LASTSAVE` - Return the Unix timestamp of the last successful save (the last `SAVE`, `BGSAVE`, `DEBUG RELOAD` or, with `save` points, `FLUSHALL`, or the server start time before any)
- [x] `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] [SAFE] [FAILOVER]` - Close the current connection without a reply, also inside `MULTI` on 6.2; the server itself and its other connections stay up. `NOW` and `FORCE` need 7.0+, `SAFE` Valkey 9.0+ (refused on a cluster master with slots without `FORCE`), and so does `FAILOVER` (refused outside a cluster; on a cluster master no replica takes over, since the node stays up)
- [x] `SHUTDOWN ABORT` - Return Redis' no-shutdown-in-progress error

## 16. ACL Commands

Users are kept per server (each node of a cluster has its own) and enforced for
every command: a call its user may not make is `-NOPERM`, also when it is
queued, again at `EXEC`, and from a script. A command `CLIENT PAUSE` held back
is checked again when it goes on, and from 7.2 a blocked one when a key wakes
it. Rules cover commands, categories,
subcommands and first arguments, keys (`~`, and from 7.0 `%R~` / `%W~`),
channels (`&`), passwords and, from 7.0, `(...)` selectors.

`CONFIG SET acl-pubsub-default allchannels|resetchannels` decides whether a new
or reset user, and a new selector, starts with every channel or none. The
default is `allchannels` on 6.2 and `resetchannels` from 7.0.

`requirepass` is the password of the `default` user. `ACL SETUSER default`
changes who can log in, but not what `CONFIG GET requirepass` answers. Before
Redis 7.2 the server works out the command rules it reports from the commands a
user may run; real servers then print single commands in an arbitrary order, the
mock in a fixed one.

- [x] `ACL WHOAMI` - Return the username of the current connection
- [x] `ACL DRYRUN username command [arg ...]` - Say whether a user can run a command, without running it (7.0+)
- [x] `ACL LIST` - List all user accounts in the ACL config format
- [x] `ACL USERS` - Return a list of all usernames
- [x] `ACL GETUSER username` - Return the full ACL definition for a user
- [x] `ACL SETUSER username [rule ...]` - Create or modify a user and set rules, all of them or none
- [x] `ACL DELUSER username [username ...]` - Delete one or more users and close their connections
- [x] `ACL CAT [category]` - List ACL categories or the commands in a given category (not those of the modules bundled with the Redis 8.0 image)
- [x] `ACL LOG [count | RESET]` - Return or clear the log of refused commands, keys, channels and logins, up to `acllog-max-len` entries
- [x] `ACL SAVE` - Always the error of a server without an `aclfile`: one cannot be configured
- [x] `ACL LOAD` - The same error
- [x] `ACL GENPASS [bits]` - Generate a pseudo-random hex password
- [x] `ACL HELP`

## 17. Bitmap Commands

Bitmaps are not a distinct type — they operate on the String value stored at a
key.

- [x] `SETBIT key offset value` - Set or clear the bit at `offset`
- [x] `GETBIT key offset` - Return the bit value at `offset`
- [x] `BITCOUNT key [start end [BYTE | BIT]]` - Count set bits, optionally within a byte or bit range (valkey 8.0+ also takes `BITCOUNT key start`, to the last byte)
- [x] `BITPOS key bit [start [end [BYTE | BIT]]]` - Find the first bit set to `bit`
- [x] `BITOP AND | OR | XOR | NOT destkey key [key ...]` - Bitwise operation across keys, storing the result
- [x] `BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset increment] [OVERFLOW WRAP | SAT | FAIL]` - Operate on arbitrary-width integer fields
- [x] `BITFIELD_RO key [GET type offset ...]` - Read-only variant of `BITFIELD`

> `SETBIT`, `GETBIT` and `BITFIELD` cap a bit offset at the live
> `proto-max-bulk-len` rather than at a fixed 2^32 — see
> [Server Commands](#2-server-commands). The two agree at Redis' 512MB
> default; lowering the limit lowers the ceiling.

## 18. HyperLogLog Commands

HyperLogLogs are stored in the String type, as the string a real server stores:
the `HYLL` header with the count `PFCOUNT` last computed, then the registers in
the sparse encoding, or in the dense one past `hll-sparse-max-bytes` (settable
with `CONFIG SET`, 3000 by default). `GET` and `DUMP` answer the real bytes,
counts are the real estimates, and a value copied from a real server with `SET`
or `RESTORE` can be counted, extended and merged.

- [x] `PFADD key [element ...]` - Add elements to the HyperLogLog
- [x] `PFCOUNT key [key ...]` - Return the approximated cardinality. With one key, a count computed anew is stored in the value, which dirties `WATCH`
- [x] `PFMERGE destkey [sourcekey ...]` - Merge multiple HyperLogLogs into one
- [x] `PFDEBUG GETREG|DECODE|ENCODING|TODENSE key` - Internal debug subcommands: the registers, the sparse opcodes, the encoding, a conversion to the dense one. `PFDEBUG SIMD ON|OFF` (Redis 8.0+ / Valkey 8.1+) only changes its own reply
- [x] `PFSELFTEST` - Internal self-test; answers `OK` without testing anything

## 19. Geo Commands

Geo commands are stored in the Sorted Set type (members scored by geohash).

- [x] `GEOADD key [NX | XX] [CH] longitude latitude member [longitude latitude member ...]` - Add geospatial members
- [x] `GEOPOS key [member [member ...]]` - Return longitude/latitude of members
- [x] `GEODIST key member1 member2 [m | km | ft | mi]` - Distance between two members
- [x] `GEOHASH key [member [member ...]]` - Return Geohash strings for members
- [x] `GEOSEARCH key <<FROMMEMBER member | FROMLONLAT longitude latitude> <BYRADIUS radius unit | BYBOX width height unit> | BYPOLYGON num-vertices longitude latitude [longitude latitude ...]> [ASC | DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]` - Search within a radius, a box or a polygon
- [x] `GEOSEARCHSTORE destination source <<FROMMEMBER ... | FROMLONLAT ...> <BYRADIUS ... | BYBOX ...> | BYPOLYGON ...> [STOREDIST]` - Store a `GEOSEARCH` result
- [x] `GEORADIUS` / `GEORADIUSBYMEMBER` (and `_RO` variants) - Deprecated radius queries

GEO units fold case from Redis 7.0 (and in every Valkey); the `redis-6.2`
profile matches `m`, `km`, `ft`, `mi` exactly and lists them in lower case in
the unsupported-unit error (`geo.unit-case-folding`).

`GEOSEARCH` and `GEOSEARCHSTORE` take the FROM, BY and option clauses in any
order, as Redis does; a repeated clause is allowed and the last one wins.
`BYPOLYGON` is Valkey 9.0+ (`geosearch.bypolygon`), a syntax error elsewhere:
it replaces both FROM and BY, and distances are in meters from the centroid of
the vertices.

Known differences from Redis:

- About 0.3% of the distances that `STOREDIST` writes as scores
  (`GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER`) differ from a real server
  in the last digit: Redis takes `sin` / `cos` / `asin` from glibc, which rounds
  a small share of arguments the other way from the correctly rounded values
  computed here. The 4-decimal replies of `GEODIST` and `WITHDIST` showed no
  difference in the measurements
  ([#746](https://github.com/fatal10110/js-redis-server/issues/746)). Compare
  stored distances with a tolerance.

## 20. Vector Set Commands (Redis 8.0+)

Vector sets store elements with an associated embedding vector for
approximate/exact similarity search. Gated behind the `redis-8.0`+ profiles
(Valkey has no vector set type).

- [x] `VADD key [REDUCE dim] <FP32 | VALUES num> vector element [CAS] [NOQUANT | Q8 | BIN] [EF build-exploration-factor] [SETATTR attributes] [M numlinks]` - Add an element with its vector
- [x] `VSIM key <ELE element | FP32 vector | VALUES num vector> [WITHSCORES] [COUNT num] [EPSILON distance] [EF search-exploration-factor] [FILTER expression] [FILTER-EF max-filtering-effort] [TRUTH] [NOTHREAD]` - Search for similar elements
- [x] `VREM key element` - Remove an element
- [x] `VCARD key` - Return the number of elements
- [x] `VDIM key` - Return the vector dimension
- [x] `VEMB key element [RAW]` - Return an element's vector
- [x] `VGETATTR key element` - Return an element's JSON attributes
- [x] `VSETATTR key element json` - Set an element's JSON attributes
- [x] `VISMEMBER key element` - Check whether an element is in the set
- [x] `VLINKS key element [WITHSCORES]` - Return an element's HNSW graph neighbors (approximated: its nearest elements, see the notes)
- [x] `VRANDMEMBER key [count]` - Return one or more random elements
- [x] `VINFO key` - Return vector set metadata

**Notes:**

- Vectors are normalized, quantized (`Q8`, `BIN`) and projected (`REDUCE`) with
  the float32 arithmetic of the vectorset module, so `VEMB` and `VEMB ... RAW`
  answer the bytes redis-server 8.0.0 does.
- There is no HNSW graph. `EF`, `CAS` and `M` are checked but build nothing
  (`M` is still compared with the existing set's), and `VINFO` always reports a
  `max-level` of 0, which a real server draws at random.
- `DUMP` writes each element as a node without links, which a real server loads
  and holds as unconnected elements; `RESTORE` takes a real server's payload and
  drops its links.
- `VSIM` always compares the query with every element, what a real server does
  with `TRUTH`; the scores are its float32 results. Without `TRUTH` a real
  server searches the graph, so the order of equal scores can differ there, and
  a large set may miss an element. `EF` counts only among equal scores, as with
  `TRUTH`; `NOTHREAD` changes nothing.
- `VSIM` follows redis-server 8.0.0, where `EPSILON` is the largest distance (0
  to 2) and `WITHATTRIBS` is a syntax error. From 8.0.3 a real server has
  `WITHATTRIBS`, and from 8.0.4 it compares `EPSILON` with half the distance.
- `FILTER` is checked for every element, as with `TRUTH`, so `FILTER-EF` is
  validated but limits nothing. Without `TRUTH` a real server gives up after
  that many candidates (`COUNT * 100` by default) and may reply fewer elements.
- `FILTER` reads the attributes as redis-server 8.0.0 does: a name matches in any
  case, an attribute that is `null` or a nested array leaves the element out, and
  so does JSON that is malformed anywhere. From 8.0.1 a real server compares the
  case, reads those values, does not decode `\uXXXX`, and may not notice a
  malformed value it does not need. The last bit of a `**` result can differ from
  a real server's for about 0.2% of the operands.
- `VLINKS` is an approximation, as there is no graph to read links from: it
  always replies one level, the `2 * M` elements nearest to the given one (as
  many as level 0 of a real graph holds), nearest first. A real server draws the
  number of levels at random, replies the links of each from the highest to
  level 0 in no defined order, and links an element to a varied choice of near
  ones rather than to the nearest. The scores of `WITHSCORES` are the float32
  results of a real server for the same two elements.
- A `COUNT` or `EF` too large to allocate crashes redis-server 8.0.0; here it is
  no limit.
- As on a real server the commands publish no keyspace events (only `new` for a
  key they create and `keymiss` for a read that finds none), a write command
  dirties a `WATCH` on its key even when it changes nothing, `COPY` answers
  `not supported for this module key`, and replacing the vector of an existing
  element is not propagated to replicas (8.0.0).
- `VRANDMEMBER key -9223372036854775808` crashes redis-server 8.0.0; here it is
  `COUNT value is not an integer`.

## Implementation Notes

- `[x]` indicates implemented commands; `[ ]` indicates planned or
  unimplemented commands (or unimplemented options of an otherwise-implemented
  command)
- This document reflects the current state of `src/commands/`; when adding or
  changing a command, update the relevant section here
