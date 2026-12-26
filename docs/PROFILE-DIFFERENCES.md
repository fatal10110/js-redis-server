# What changes between compatibility profiles

A [compatibility profile](API.md#compatibility-profiles) makes the server answer
like one release of Redis or Valkey. This page lists what is different, grouped
by command family. Use it to answer two questions:

- My production runs an older server. What will my tests notice if I pick its
  profile?
- A test passes on one profile and fails on another. Why?

For a yes / no table of every gated command and behavior, including the small
ones that this page leaves out, see the [compatibility
matrix](COMPATIBILITY-MATRIX.md). For what each command supports, see
[command coverage](COMMANDS.md).

## Contents

- [How to read the tables](#how-to-read-the-tables)
- [Summary by profile](#summary-by-profile)
- [Which profile has which command](#which-profile-has-which-command)
- [Connection and clients](#connection-and-clients)
- [Authentication and ACL](#authentication-and-acl)
- [Protocol](#protocol)
- [General error messages](#general-error-messages)
- [COMMAND](#command)
- [CONFIG, INFO and server commands](#config-info-and-server-commands)
- [Keys, expiry and scanning](#keys-expiry-and-scanning)
- [Strings and bitmaps](#strings-and-bitmaps)
- [Lists and blocking commands](#lists-and-blocking-commands)
- [Hashes](#hashes)
- [Sets](#sets)
- [Sorted sets and floating-point replies](#sorted-sets-and-floating-point-replies)
- [Geo](#geo)
- [Streams](#streams)
- [Pub/Sub and transactions](#pubsub-and-transactions)
- [Scripting and functions](#scripting-and-functions)
- [Cluster](#cluster)
- [Behavior that depends on the patch release](#behavior-that-depends-on-the-patch-release)

## How to read the tables

The **Redis** and **Valkey** columns say which profiles have the behavior:

| Cell | Meaning |
| --- | --- |
| `7.2+` | The profiles of that version and every later one |
| `all` | Every profile of that column |
| `never` | No profile of that column |
| `8.1+` | New in Valkey 8.1, which has no preset: `valkey-9.0` has it, `valkey-8.0` does not |

The last column says what the other profiles do instead.

## Summary by profile

Each entry adds to the ones below it: `redis-6.2` also lacks what `redis-7.0`,
`redis-7.2` and `redis-7.4` lack.

### `redis-6.2`

- Commands that are missing: everything new in 7.0, such as `ZMPOP`, `LMPOP`,
  `SINTERCARD`, `EXPIRETIME`, `FUNCTION`, `EVAL_RO` and sharded Pub/Sub.
- Options that are missing: `EXPIRE ... NX|XX|GT|LT`, `SET ... NX GET`,
  `BITCOUNT ... BIT`, `XADD key 1-*`, and several sections in one `INFO`.
- Many errors have another text: unknown command, unknown subcommand, `CONFIG
  SET`, and every error that comes out of a script.
- Scripts cannot start with `#!lua`.
- `CONFIG` knows `hash-max-ziplist-entries` but not `hash-max-listpack-entries`.
- `DEBUG` always runs. Other profiles need `enableDebugCommand`.
- `STRALGO` exists only here. Later profiles have `LCS`.

### `redis-7.0`

- No `CLIENT SETINFO`, `CLIENT NO-TOUCH`, `WAITAOF`, `CLUSTER MYSHARDID` or
  `ZRANK ... WITHSCORE`.
- Scores are printed with 17 digits: `0.10000000000000001`, not `0.1`.
- `BLPOP` and similar commands are refused in scripts.
- `NOPERM` errors do not name the user.

### `redis-7.2`

- No TTL on hash fields: `HEXPIRE`, `HTTL` and the rest are missing.
- No `HSCAN ... NOVALUES`, `XREAD ... +` or `CLIENT KILL MAXAGE`.
- `SCAN` accepts an empty or negative cursor.
- `SORT` with `BY` or `GET` patterns is always refused in a cluster.

### `redis-7.4`

- No `HGETDEL`, `HGETEX` or `HSETEX`, and no vector sets.
- `GEOPOS` prints coordinates with more digits than `redis-8.0`.

### `redis-8.0`

This is the default and has everything that the other Redis profiles have,
except `STRALGO`. Vector sets, `HGETDEL` and short `GEOPOS` coordinates are only
here. It has none of the Valkey additions below.

### `valkey-8.0`

It is close to `redis-7.2`, with these differences:

- From Redis 7.4 it has `HSCAN ... NOVALUES`, `XREAD ... +`, `CLIENT KILL
  MAXAGE` and the strict `SCAN` cursor. It has no TTL on hash fields.
- Valkey additions: `CLIENT CAPA`, `SCRIPT SHOW`, `CLUSTER SLOT-STATS`,
  `ZSCAN ... NOSCORES` and `BITCOUNT key start`.
- Script errors do not mention Redis, and `NOSCRIPT` has a shorter text.
- `SET` with a deadline in the past deletes the key instead of writing it.
- `UNSUBSCRIBE` without a subscription is an error, `NOSUB`.

### `valkey-9.0`

On top of `valkey-8.0`:

- TTL on hash fields, `HGETEX`, `HSETEX`, `DELIFEQ` and `SET ... IFEQ`. It has
  no `HGETDEL` and no vector sets.
- `SELECT` works in a cluster that has more than one database per node.
- `CLUSTER FLUSHSLOT`, `CLUSTER MIGRATESLOTS` and `GEOSEARCH ... BYPOLYGON`.
- More `CLIENT LIST` and `CLIENT KILL` filters.
- A client that has not authenticated always gets `NOAUTH`, also for an unknown
  command.

## Which profile has which command

A command that is not in this list is on every profile.

| Profiles | Commands |
| --- | --- |
| `redis-7.0` and later, both Valkey | See [the list below](#new-in-redis-70) |
| `redis-7.2` and later, both Valkey | `WAITAOF` |
| `redis-7.4`, `redis-8.0`, `valkey-9.0` | See [hash field TTL](#hash-field-ttl) |
| `redis-8.0`, `valkey-9.0` | `HGETEX`, `HSETEX` |
| `redis-8.0` only | `HGETDEL`, and the [vector set commands](#vector-sets) |
| `valkey-9.0` only | `DELIFEQ` |
| `redis-6.2` only | `STRALGO` |

What arrived in Redis 6.2 is on every profile, as 6.2 is the oldest one. That is
the `GET`, `EXAT` and `PXAT` options of `SET`, and these commands:
`BITFIELD_RO`, `BLMOVE`, `COPY`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GETDEL`,
`GETEX`, `HRANDFIELD`, `LMOVE`, `RESET`, `SMISMEMBER`, `XAUTOCLAIM` and
`ZMSCORE`.

### New in Redis 7.0

- Lists, sets and sorted sets: `BLMPOP`, `BZMPOP`, `LMPOP`, `SINTERCARD`,
  `ZINTERCARD`, `ZMPOP`
- Keys and strings: `EXPIRETIME`, `PEXPIRETIME`, `SORT_RO`, `LCS`
- Scripting: `EVAL_RO`, `EVALSHA_RO`, `FCALL`, `FCALL_RO`, `FUNCTION`
- Sharded Pub/Sub: `SPUBLISH`, `SSUBSCRIBE`, `SUNSUBSCRIBE`

### Hash field TTL

`HEXPIRE`, `HEXPIREAT`, `HEXPIRETIME`, `HPERSIST`, `HPEXPIRE`, `HPEXPIREAT`,
`HPEXPIRETIME`, `HPTTL`, `HTTL`.

### Vector sets

`VADD`, `VREM`, `VCARD`, `VDIM`, `VEMB`, `VGETATTR`, `VSETATTR`, `VRANDMEMBER`,
`VINFO`, `VSIM`, `VLINKS`, `VISMEMBER`. `RESTORE` of a vector set also works on
`redis-8.0` only.

## Connection and clients

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `CLIENT NO-EVICT` | 7.0+ | all | unknown subcommand |
| `CLIENT NO-TOUCH`, `CLIENT SETINFO` | 7.2+ | all | unknown subcommand |
| `CLIENT CAPA` | never | all | unknown subcommand |
| `CLIENT IMPORT-SOURCE` | never | 8.1+ | unknown subcommand |
| `CLIENT KILL MAXAGE` | 7.4+ | all | syntax error |
| `CLIENT KILL ID 0` is an error | 7.0+ | all | `ID 0` means no filter |
| `CLIENT KILL TYPE primary` | never | all | `Unknown client type` |
| `CLIENT KILL ID 1 2 3`, several ids | never | 8.1+ | syntax error |
| `CLIENT KILL` filters `NAME`, `IDLE`, `FLAGS`, `DB`, `IP`, ... (below) | never | 9.0 | syntax error |
| `CLIENT LIST` takes the filters of `CLIENT KILL` | never | 8.1+ | only `TYPE` or `ID` |
| `CLIENT PAUSE` ignores arguments after the mode | never | 8.1+ | syntax error |
| `CLIENT PAUSE` refuses an end time that overflows | 7.2+ | all | `OK`, and nothing is paused |
| `CLIENT UNBLOCK` ignores extra arguments | never | 8.1+ | syntax error |
| `CLIENT SETNAME` checks a name up to its first NUL byte | 7.2+ | all | checks every byte |
| `RESET` turns `CLIENT NO-EVICT` off | 7.2+ | all | it stays on |
| A script's reads are tracked by the keys it reads | 7.2+ | all | by the keys it declares |
| `FLUSHALL` sends the tracking message before `OK` | 7.4+ | never | after `OK` |
| A lost `QUIT` reply plus a push leaves the connection open | never | all | the server closes it |

- Valkey 9.0 has these `CLIENT KILL` filters: `NAME`, `IDLE`, `FLAGS`, `DB`,
  `IP`, `LIB-NAME`, `LIB-VER` and `CAPA`. Every filter but `MAXAGE`, `IDLE` and
  `SKIPME` also has a `NOT-` form.
- `CLIENT PAUSE 10 WRITE x` on Valkey 8.1 and later pauses everything: the mode
  counts only as the last argument.
- "A script's reads are tracked" and "sends the tracking message" are about
  client-side caching with `CLIENT TRACKING`. The second one is about a client
  that flushes without `ASYNC`, outside `MULTI` and scripts.
- The last row is about `QUIT` after `CLIENT REPLY OFF` or `SKIP`. The push
  itself is lost on every profile.

### Fields of CLIENT LIST and CLIENT INFO

| Fields | Redis | Valkey |
| --- | --- | --- |
| `ssub`, `multi-mem`, `rbs`, `rbp`, `resp` | 7.0+ | all |
| `cmd` names the subcommand, as in `client\|info` | 7.0+ | all |
| `lib-name`, `lib-ver` | 7.2+ | all |
| `watch` | 7.4+ | all |
| `io-thread` | 8.0 | never |
| `tot-net-in`, `tot-net-out`, `tot-cmds` | never | all |
| `capa` | never | 8.1+ |

From Valkey 8.1, `multi` stays at `0` after a client's first transaction or
`WATCH`. Elsewhere it goes back to `-1`.

## Authentication and ACL

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `RESET` works before `AUTH` | 7.0+ | all | `NOAUTH` |
| `NOAUTH` comes before unknown command and arity errors | never | 9.0 | the other error comes first |
| `HELLO` before `AUTH`: the error says `HELLO <proto> AUTH` | 7.2+ | all | it says `HELLO AUTH` |
| A refused `HELLO ... SETNAME` leaves the name unset | 7.2+ | all | the name is set |
| `HELLO` reports a zone, `availability_zone`, when one is set | never | 8.1+ | not reported |
| 1 MB of unread input closes a client before `AUTH` | 7.4+ | all | no limit |
| Too much unsent output closes a client before `AUTH` | 7.4+ | 9.0 | no limit |
| `RESET` brings that output limit back | 7.4+ | never | no limit |
| `ACL DRYRUN` | 7.0+ | all | unknown subcommand |
| ACL selectors, `(~key +get)` | 7.0+ | all | syntax error |
| ACL key patterns `%R~` and `%W~` | 7.0+ | all | syntax error |
| A new ACL user has no Pub/Sub channels | 7.0+ | all | it has all channels |
| `ACL GETUSER` gives keys and channels as one string | 7.0+ | all | as an array |
| A new ACL user is flagged `sanitize-payload` | 7.2+ | all | no such flag |
| `ACL LIST` and `GETUSER` keep command rules as you wrote them | 7.2+ | all | rules are worked out again |
| `NOPERM` names the user, `User bob has no permissions ...` | 7.2+ | all | `this user has no permissions ...` |
| `ACL LOG` entries have an id and timestamps | 7.2+ | all | no such fields |

## Protocol

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| A request may have more than 1,048,576 elements | 7.0+ | all | `invalid multibulk length` |
| Inline command `"a"b` is one argument, `ab` | never | 9.0 | `unbalanced quotes in request` |
| Inline commands lose raw `0xFF` bytes | never | 8.1+ | the byte is kept |

A request with a broken line ending is a protocol error only on [some Valkey
patch releases](#behavior-that-depends-on-the-patch-release).

## General error messages

| Error | Redis | Valkey | On `redis-6.2` |
| --- | --- | --- | --- |
| `unknown command 'FOO', with args beginning with: 'a' 'b'` | 7.0+ | all | backticks, and commas between the arguments |
| `unknown subcommand 'FOO'. Try CONFIG HELP.` | 7.0+ | all | `Unknown subcommand or wrong number of arguments for 'FOO'. ...` |
| `wrong number of arguments for 'mset' command` | 7.0+ | all | `wrong number of arguments for MSET` |
| `invalid expire time in 'set' command` | 7.0+ | all | `invalid expire time in set` |
| `Replica can't interact with the keyspace` | 7.0+ | all | `Replica can't interract ...` |

- From 7.0, an unknown command or subcommand name is cut at 128 bytes in the
  error. `redis-6.2` repeats the whole name.
- The `wrong number of arguments` row is about field and value lists of odd
  length in `MSET`, `MSETNX` and `XADD`.
- The last row is what a `MONITOR` connection gets for a data command.

**When an unknown subcommand is refused.** From 7.0, the server looks the
subcommand up before it does anything else. `redis-6.2` refuses it only when the
command runs. You notice this in four places:

- In `MULTI`: from 7.0 the command is not queued, and `EXEC` answers
  `EXECABORT`. On 6.2 it is queued, and its error is in the `EXEC` reply.
- `XGROUP` and `XINFO`: 6.2 checks the key before the subcommand.
- In a script: from 7.0 the error is `Unknown Redis command called from script`.
- `COMMAND GETKEYS` answers `Invalid command specified`, and `ACL DRYRUN`
  answers `Command '<name>' not found`.

**HELP texts** follow each version. The last line is `Prints this help.` on 6.2
and 7.0, and `Print this help.` from 7.2 and on Valkey. `XINFO HELP` and `XGROUP
HELP` take no more arguments from 7.0.

## COMMAND

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `COMMAND DOCS`, `COMMAND LIST`, `COMMAND GETKEYSANDFLAGS` | 7.0+ | all | unknown subcommand |
| `COMMAND INFO` without names lists every command | 7.0+ | all | an empty array |
| `COMMAND INFO` entries have 10 fields | 7.0+ | all | 7 fields |
| `COMMAND INFO quit` finds an entry | 7.0+ | all | nil |
| `display_text` for arguments in `COMMAND DOCS` | 7.2+ | all | no such field |
| `COMMAND GETKEYS GET`, no argument: a `command\|getkeys` arity error | 7.0 only | never | `Invalid number of arguments specified for command` |
| `COMMAND HELP` does not mention Redis | never | all | `Return details about all Redis commands.` |

- The three fields that 7.0 added are tips, key specifications and subcommands.
- `COMMAND DOCS` answers with the texts of the profile's own version. These are
  Redis 7.0.15, 7.2.4, 7.4.4 and 8.0.0, and Valkey 8.0.0 and 9.0.0.
- `COMMAND INFO` flags, categories, tips and key specifications come from real
  servers too, in part from a later patch release than the preset's version. So
  `redis-6.2` reports `denyoom` for `SUBSCRIBE`, which 6.2.14 does not have.

## CONFIG, INFO and server commands

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `CONFIG SET` takes several parameters at once | 7.0+ | all | exactly one pair |
| `CONFIG GET` takes several patterns | 7.0+ | all | exactly one |
| `CONFIG` knows the `*-listpack-*` names | 7.0+ | all | only the `*-ziplist-*` names |
| `CONFIG SET failed (possibly related to argument '<name>')` | 7.0+ | all | `Invalid argument '<value>' for CONFIG SET '<name>'` |
| `Unknown option or number of arguments for CONFIG SET` | 7.0+ | all | `Unsupported CONFIG parameter: <name>` |
| A memory value above the maximum is refused | 7.0+ | all | it is lowered to the maximum |
| `CONFIG SET loglevel nothing` | 7.2+ | all | refused |
| `maxmemory-samples` is at most 64 | 7.4+ | all | no such limit |
| `CONFIG SET io-threads` | never | 9.0 | refused, the parameter is immutable |
| `availability-zone` parameter | never | all | unknown parameter |
| `import-mode` parameter | never | 8.1+ | unknown parameter |
| `cluster-databases` parameter | never | 9.0 | unknown parameter |
| `CONFIG GET databases` on a cluster node is `1` | 7.2+ | 8.0 | `16` |
| `INFO` takes several sections | 7.0+ | all | syntax error |
| `INFO latencystats` | 7.0+ | all | an empty reply |
| `INFO` sections `threads` and `keysizes` | 8.0 | never | an empty reply |
| `INFO stats` counts ACL refusals, `acl_access_denied_*` | 7.2+ | all | no such fields |
| `INFO keyspace` counts hashes with field TTLs as `subexpiry` | 7.4+ | never | no such field |
| ... as `keys_with_volatile_items` | never | 9.0 | no such field |
| `DEBUG` needs `enableDebugCommand` | 7.0+ | all | it always runs |
| `DEBUG OBJECT key FAST` | never | all | wrong number of arguments |
| `LATENCY HISTOGRAM` | 7.0+ | all | unknown subcommand |
| `BGSAVE CANCEL` | never | 8.1+ | syntax error |
| `SHUTDOWN SAFE`, `SHUTDOWN FAILOVER` | never | 9.0 | syntax error |

- From 7.0 the old `*-ziplist-*` names still work, as aliases.
- `CONFIG SET` with a name but no value, or with the same name twice, is a
  `syntax error` or `duplicate parameter` from 7.0. `redis-6.2` answers
  `Unknown subcommand or wrong number of arguments for 'SET'` to anything but one
  pair.
- When `DEBUG` is not allowed, that error comes before `NOAUTH`, except on
  Valkey 9.0.
- `MEMORY STATS`, `MEMORY HELP`, `DEBUG HELP`, `LATENCY DOCTOR` and `LOLWUT`
  have the fields and texts of each version.
- `INFO server` on a Valkey profile reports `redis_version:7.2.4`, as real
  Valkey does, and the profile's version as `valkey_version`.

`MONITOR` and `CLIENT PAUSE`: `redis-7.2`, `redis-7.4`, `redis-8.0` and
`valkey-8.0` do not show a command that a pause postponed. The other profiles
show it when it runs. Scripts are shown everywhere.

## Keys, expiry and scanning

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `EXPIRE` and its relatives take `NX`, `XX`, `GT`, `LT` | 7.0+ | all | wrong number of arguments |
| A key that expires at once publishes `expired`, not `del` | never | 8.1+ | it publishes `del` |
| `n` (new key) in `notify-keyspace-events` | 7.0+ | all | refused |
| `SCAN` family refuses an empty or negative cursor | 7.4+ | all | it scans anyway |
| `SCAN ... TYPE foo`, an unknown type | never | an error on all | an empty result |
| `SORT` in a cluster allows `BY` and `GET` patterns of the same slot | 7.4+ | all | always refused |
| `SORT ... GET #` in a cluster | 7.4+ | 9.0 | refused |

- The `SCAN` family is `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN`. The profiles that
  refuse an empty cursor accept one with spaces before it; the others refuse it.
- "Expires at once" means a command that sets a deadline in the past: `SET`,
  `GETEX` with `EXAT` or `PXAT`, and the `EXPIRE` family.
- `DUMP` writes the format version of each profile, and `RESTORE` refuses a newer
  one. `valkey-9.0` also refuses the payloads of `redis-7.4` and `redis-8.0`.

## Strings and bitmaps

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `SET ... NX GET` | 7.0+ | all | syntax error |
| `SET ... IFEQ` | never | 8.1+ | syntax error |
| `SET` with a deadline in the past deletes the key | never | all | see below |
| `DECRBY key -9223372036854775808` is an error | 7.0+ | all | it is added |
| `BITCOUNT` and `BITPOS` take `BYTE` or `BIT` | 7.0+ | all | syntax error |
| `BITCOUNT key start`, without an end | never | all | syntax error |
| `SETBIT` that changes nothing does not touch a `WATCH` | 7.0+ | all | it counts as a write |

- `SET` with a past deadline on a Redis profile writes the key with that
  deadline, and publishes `set` and `expire`. The key is gone at the next access.
- From Valkey 8.1, `OBJECT ENCODING` changes from `embstr` to `raw` at a shorter
  length, because the key and its TTL share the space.

## Lists and blocking commands

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| A woken client runs its command again from the start | 7.2+ | all | it is served from the key that woke it |
| A timeout under 1 ms, as in `BLPOP key 0.0001`, counts as 1 ms | 7.0+ | all | it blocks forever |
| A timeout that overflows is refused | 7.2+ | all | accepted |
| `LREM` refuses a count of -9223372036854775808 | 7.4+ | all | it removes every match |

The first row matters when a client waits on several keys: from 7.2 it pops from
the first of its keys that has an element.

## Hashes

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| [TTL on hash fields](#hash-field-ttl) | 7.4+ | 9.0 | unknown command |
| `HGETEX`, `HSETEX` | 8.0 | 9.0 | unknown command |
| `HGETDEL` | 8.0 | 9.1, no preset | unknown command |
| `HSCAN ... NOVALUES` | 7.4+ | all | syntax error |

Redis and Valkey 9.0 have their own versions of the hash field TTL commands:

- `HTTL` and `HEXPIRETIME` round up on Redis and to the nearest second on Valkey.
- A field with a TTL in the past publishes `hdel` on Redis and `hexpired` on
  Valkey.
- On a key of the wrong type and with bad arguments, Redis reports the type and
  Valkey the arguments.
- Redis refuses a TTL past 2^46 milliseconds. Valkey accepts any 64-bit value.
- With a field TTL, `OBJECT ENCODING` of a small hash is `listpackex` on Redis
  and `hashtable` on Valkey.

A custom `{ flavor: 'valkey', version: '9.1.0' }` profile has `HGETDEL`.

## Sets

These rows change only the order of members in a reply.

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `SADD` of more members than `set-max-intset-entries` keeps their order | 7.2+ | all | integers are sorted |
| `SPOP` of most of a mixed set keeps the order of the rest | 7.2+ | all | integers are sorted |
| `SUNION` and `SDIFF` of a set that once held text keep the order | 8.0 | all | integers are sorted |

For the last row, `SADD u x 3 1`, `SREM u x`, `SUNION u` answers `3 1` or `1 3`.
Sort the members in a test, and it does not depend on the profile.

## Sorted sets and floating-point replies

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| Scores are printed in short form, `0.1` | 7.2+ | all | `0.10000000000000001` |
| `ZRANK` and `ZREVRANK` take `WITHSCORE` | 7.2+ | all | wrong number of arguments |
| `ZSCAN ... NOSCORES` | never | all | syntax error |
| `ZPOPMIN` and `ZPOPMAX` refuse a negative count | 7.0+ | all | an empty array |
| A score of `-0` in a small sorted set reads as `0` | 7.0+ | all | `-0` |
| `ZRANGEBYSCORE` refuses hexadecimal bounds, `0x10` | 8.0 | 8.1+ | accepted |
| `ZADD` refuses hexadecimal scores | never | 8.1+ | accepted |

- The short form applies wherever a score is returned: `ZSCORE`, `ZINCRBY`,
  `ZMSCORE`, `WITHSCORES`, RESP3 doubles, and scores that a script reads.
- `ZSCAN` of a large sorted set prints 17 digits on every profile.
- A large sorted set keeps `-0`. From 7.2 and on Valkey, one `ZADD` of more pairs
  than `zset-max-listpack-entries` makes a large one, even when members repeat.
  On Valkey, so does one member longer than `zset-max-listpack-value`.

## Geo

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| Coordinates in short form, `13.361389338970184` | 8.0 | never | `13.36138933897018433` |
| Units in any case, `KM` or `Km` | 7.0+ | all | only lower case |
| `GEOSEARCH ... BYPOLYGON` | never | 9.0 | syntax error |
| A missing `FROMMEMBER` member: `member x does not exist` | never | 9.0 | `could not decode requested zset member` |

## Streams

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `XREAD ... STREAMS key +`, the latest entry | 7.4+ | all | invalid stream ID |
| `XADD key 1-*`, a generated sequence number | 7.0+ | all | invalid stream ID |
| `XSETID` takes `ENTRIESADDED` and `MAXDELETEDID` | 7.0+ | all | wrong number of arguments |
| `XGROUP CREATE` and `SETID` take `ENTRIESREAD` | 7.0+ | all | refused |
| `XINFO GROUPS` and `STREAM` report `lag` and `entries-read` | 7.0+ | all | no such fields |
| `XINFO CONSUMERS` reports `inactive` | 7.2+ | all | no such field |
| A consumer is created even when there is nothing to deliver | 7.2+ | all | only once it gets an entry |
| `XCLAIM` and `XAUTOCLAIM` drop deleted entries | 7.0+ | all | they claim them, with a nil body |
| `XAUTOCLAIM` lists the deleted ids as a third element | 7.0+ | all | two elements |
| A deleted key ends a blocked `XREADGROUP` with an error | 7.0+ | all | it stays blocked |

- `XINFO STREAM` also has `max-deleted-entry-id`, `entries-added` and
  `recorded-first-entry-id` from 7.0.
- The rule about creating a consumer covers `XREADGROUP`, `XCLAIM` and
  `XAUTOCLAIM`. On 6.2 and 7.0, reading the history with `XREADGROUP` creates it
  too.
- `XAUTOCLAIM ... COUNT` accepts at most 2^63 / 16 from 7.0.
- When the number of ids does not match the number of streams, the error names
  the command from 7.2, as in `Unbalanced 'xread' list of streams`. Before, it
  says `XREAD` for both commands. On `redis-8.0` the text also lists `'+'`.

## Pub/Sub and transactions

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| Sharded Pub/Sub, with `PUBSUB SHARDCHANNELS` and `SHARDNUMSUB` | 7.0+ | all | unknown command |
| RESP3: the `PUBLISH` reply comes before your own message | 7.2+ | all | the message comes first |
| A refused command names its subcommand (below) | 7.0+ | all | only the command |
| `UNSUBSCRIBE` without a subscription is a `NOSUB` error | never | 8.0 only | the normal reply |
| `MULTI` inside `MULTI`: `MULTI calls can not be nested` | all | never | `Command not allowed inside a transaction` |
| ... and the error names the command | never | 9.0 | |
| A `WATCH`ed key that had already expired does not abort `EXEC` | 7.0+ | all | `EXEC` is aborted |

On a RESP2 connection with a subscription, most commands are refused. From 7.0
the text is `Can't execute 'config|get': only (P|S)SUBSCRIBE / ...`. On
`redis-6.2` it is `Can't execute 'config': only (P)SUBSCRIBE / ...`.

## Scripting and functions

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `FUNCTION`, `FCALL`, `EVAL_RO` | 7.0+ | all | unknown command |
| Scripts may start with `#!lua flags=...` | 7.0+ | all | a compile error |
| The engine name in `#!LUA` may be in any case | never | 8.1+ | `Unexpected engine in script shebang` |
| `SCRIPT SHOW` | never | all | unknown subcommand |
| `BLPOP`, `BLMOVE`, `BZPOPMIN`, ... in a script | 7.2+ | all | refused |
| `XREAD ... BLOCK` in a script | 7.4+ | all | refused |
| `CLIENT HELP`, `CONFIG HELP`, ... in a script | 7.0+ | all | refused |
| `redis.REDIS_VERSION`, `redis.REDIS_VERSION_NUM` | 7.0+ | all | nil |
| The `server` table, with `SERVER_NAME` and `VALKEY_VERSION` | never | all | no such global |
| `redis.acl_check_cmd()` | 7.0+ | all | nil |
| A script can return `{big_number=...}`, `{verbatim_string=...}` | 7.0+ | all | an empty array |
| `NOSCRIPT No matching script.`, without `Please use EVAL.` | never | all | with it |
| `math.random` goes on from one script to the next | 7.0+ | all | every script gets the same numbers |

- A blocking command in a script never waits. With nothing to return, it answers
  as if the timeout had passed. `BLMPOP` and `BZMPOP` work this way from 7.0.
- With a `#!lua` line the flags `no-writes`, `no-cluster` and
  `allow-cross-slot-keys` are enforced. On a cluster node, such a script may use
  one slot only, unless it has the last flag.
- On Valkey `redis.REDIS_VERSION` is `7.2.4`, the version that Valkey started
  from. `VALKEY_VERSION` and `VALKEY_VERSION_NUM` have its own version.
- A function has no `redis.replicate_commands()`, `redis.breakpoint()` and
  `redis.debug()`. Scripts have them on every profile.
- On `redis-6.2`, `redis.replicate_commands()` before a write makes the `math.random`
  numbers after it differ on each run. From 7.0 it does nothing.

**Error text.** An error that ends a script looks like this:

| Profiles | Text |
| --- | --- |
| 7.0+, Valkey | `<error> script: <sha>, on @user_script:<line>.` |
| `redis-6.2` | `ERR Error running script (call to f_<sha>): @user_script:<line>: <error>` |

- From 7.0 the error keeps its own code, such as `WRONGTYPE`. On 6.2 the code is
  always `ERR`.
- The scripting layer's own errors say `Unknown Redis command called from script`
  on Redis, and `Unknown command called from script` on Valkey. The same goes for
  a wrong number of arguments, no arguments and a bad argument type.
- `This Redis command is not allowed from script` says `Valkey` only on
  `valkey-9.0`.
- `redis-6.2` has its own texts for these, as in `Unknown Redis command called
  from Lua script`. They have no error code.
- `QUIT` in a script is an unknown command on 6.2, and a refused one elsewhere.

## Cluster

| Behavior | Redis | Valkey | Other profiles |
| --- | --- | --- | --- |
| `SELECT` of a database other than 0 | never | 9.0 | `SELECT is not allowed in cluster mode` |
| `CLUSTER LINKS` | 7.0+ | all | unknown subcommand |
| `CLUSTER SHARDS` | 7.0+ | all | unknown subcommand |
| `CLUSTER ADDSLOTSRANGE`, `DELSLOTSRANGE` | 7.0+ | all | unknown subcommand |
| `CLUSTER ADDSLOTS`, `DELSLOTS` read all slots before they check them | 7.0+ | all | one slot after the other |
| `CLUSTER MYSHARDID` | 7.2+ | all | unknown subcommand |
| `CLUSTER SLOT-STATS` | never | all | unknown subcommand |
| `CLUSTER FLUSHSLOT` | never | 9.0 | unknown subcommand |
| `CLUSTER MIGRATESLOTS` and its relatives | never | 9.0 | unknown subcommand |
| `CLUSTER REPLICATE NO ONE` | never | 9.0 | refused |
| `CLUSTER REPLICATE` of the current master does nothing | never | all | the replica connects again |
| Replicas of a master that becomes a replica follow the new master | never | all | they stay with it |
| `CLUSTER FAILOVER` replaces a master without slots | never | all | only with `TAKEOVER`, and the shard does not follow |
| `CLUSTER FAILOVER` takes `FORCE` and `TAKEOVER` together | never | 9.0 | wrong number of arguments |
| Blocked clients of a master that becomes a replica get `MOVED` | never | 9.0 | `UNBLOCKED`, and the connection closes |
| A replica that changes its master drops its shard subscribers | 7.4+ | all | they stay |
| `CLUSTER INFO` counts failed nodes | never | 9.0 | no such lines |
| `CLUSTER SLOTS` node entries have a fourth element | 7.0+ | all | three elements |
| A replica's `CLUSTER NODES` line lists its master's open slots | never | all | no open slots |
| A moved slot is no longer `MIGRATING` on the old owner | never | all | it is until the old owner is told |
| Some keys of a migrating slot are missing: `TRYAGAIN` | 7.0+ | all | `ASK` |
| In `MULTI`, `ASK` and `TRYAGAIN` come at `EXEC` | never | 9.0 | when the command is queued |
| `CROSSSLOT` comes before `CLUSTERDOWN` | never | 9.0 | the first key's slot decides |
| Script errors name the cross-slot command | 7.4+ | all | `... access a non local key in a cluster node` |
| `READONLY` on a standalone server is `OK` | never | all | `cluster support disabled` |
| `READWRITE` on a standalone server is refused | 7.0+ | never | `OK` |

- `SELECT 1` on `valkey-9.0` needs more than one database per node. The default is
  one: set `databasesPerNode`.
- The relatives of `CLUSTER MIGRATESLOTS` are `CLUSTER GETSLOTMIGRATIONS` and
  `CLUSTER CANCELSLOTMIGRATIONS`.

## Behavior that depends on the patch release

Each preset answers like one patch release, listed in the
[matrix](COMPATIBILITY-MATRIX.md#profiles). Some behavior came in a later patch.
To get it, name the version yourself, for example
`compatibility: { flavor: 'valkey', version: '9.0.5' }`.

The second column gives the first patch of the release lines closest to the
presets.

| Behavior | From |
| --- | --- |
| `COMMAND GETKEYS` of `XREAD` and `GEORADIUS` reads the arguments as the command does | Redis 7.2.16, 7.4.11, 8.2.9 |
| `COMMAND GETKEYS` of `GEORADIUS` lists one destination key | Valkey 8.0.11, 8.1.10, 9.0.6 |
| `COMMAND INFO`: an empty array, not a set, for no subcommands (RESP3) | Valkey 8.0.10, 8.1.9, 9.0.5 |
| `Protocol error: invalid CRLF in request` for a broken line ending | Valkey 8.0.8, 8.1.8, 9.0.5 |
| `SORT ... GET #` in a cluster | Redis 7.4.2, Valkey 8.0.2 |
| `UNSUBSCRIBE` without a subscription is no error again | Valkey 8.0.2 |
| Too much unsent output closes a client before `AUTH` | Redis 6.2.18, 7.2.8, 7.4.3; Valkey 8.0.3, 8.1.1 |
| `MONITOR` shows a command that `CLIENT PAUSE` postponed | Redis 7.4.6, 8.0.4, never 7.2; Valkey 8.0.5, 8.1.2 |
| A script sends the number `1e15` as `1000000000000000`, not `1e+15` | Redis 7.2.5 |
| `PFCOUNT` and `PFMERGE` refuse a damaged HyperLogLog | Redis 7.2.10, 7.4.5, 8.0.3; Valkey 8.0.4, 8.1.3 |
| `LOLWUT` prints a poem | Redis 8.0.2 |

- With the first row, `COMMAND GETKEYS XREAD STREAMS a b 0` answers `Invalid
  arguments specified for command`. The last of several `STORE` and `STOREDIST`
  options names the destination. `redis-6.2` does both as well.
- Redis 8.0 never got the change of the first row. Later lines have it from
  8.4.6, 8.6.6, 8.8.2 and 8.10.0.
- On a server without the line ending check, the two bytes after an argument are
  skipped, whatever they are.
- `redis-7.2` is the only preset whose scripts send the number `1e15` as `1e+15`.
- A minor release that has no preset works too. Redis 8.2 and Valkey 8.1 get the
  behavior that this server knows for them, which is not everything that those
  releases added.
