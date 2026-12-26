import type { FeatureId, VersionGate } from './profile'

export const FEATURE_GATES: Record<FeatureId, VersionGate> = {
  'expire.conditions': { redis: '7.0.0', valkey: '7.2.0' },
  'set.get': { redis: '6.2.0', valkey: '7.2.0' },
  'set.nx-get': { redis: '7.0.0', valkey: '7.2.0' },
  'set.exat-pxat': { redis: '6.2.0', valkey: '7.2.0' },
  'command.docs': { redis: '7.0.0', valkey: '7.2.0' },
  // COMMAND INFO entries grew tips, key specs and subcommands in 7.0; 6.2's
  // have 7 fields, ending with the ACL categories (redis-server 6.2.24).
  'command.info-extended-fields': { redis: '7.0.0', valkey: '7.2.0' },
  'command.getkeysandflags': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0 rewrote COMMAND as a container with per-subcommand entries:
  // COMMAND LIST arrived, a bare COMMAND INFO lists every command (6.2
  // answers an empty array) and HELP gained the new subcommands. 6.2
  // dispatches on the argument count alone (HELP and COUNT take none, GETKEYS
  // at least one, INFO any) and answers everything else, a wrong count
  // included, with `addReplySubcommandSyntaxError`. Verified against
  // redis-server 6.2.24 and 7.0.15.
  'command.list': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 8.0 dropped "Redis" from COMMAND HELP (`Return details about all
  // commands.`); Valkey 7.2.14 still has it. Verified against 7.2.14, 8.0.11
  // and 9.0.6.
  'command.help-valkey-wording': { valkey: '8.0.0' },
  // A COMMAND INFO entry without subcommands ends in an empty set on Redis
  // (`~0` in RESP3); Valkey patch releases send an empty array (`*0`) since
  // 8c3cad610 (valkey@8.0.10:src/server.c:4819-4825, `addReplyArrayLen` for
  // COMMAND INFO; valkey@8.0.9 still has `addReplySetLen(c, 0)`). RESP2
  // cannot tell them apart. Backported per branch: 7.2.14, 8.0.10, 8.1.9,
  // 9.0.5 and 9.1.1, so the valkey-8.0 / valkey-9.0 presets (8.0.0 / 9.0.0)
  // answer `~0`. Probed on valkey-server 7.2.13 / 7.2.14, 8.0.9 / 8.0.10,
  // 8.1.8 / 8.1.9, 9.0.4 / 9.0.5 and 9.1.0 / 9.1.1 (#522).
  'command.info-subcommands-array': {
    valkey: ['7.2.14', '8.0.10', '8.1.9', '9.0.5', '9.1.1'],
  },
  'acl.dryrun': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0 rewrote CONFIG SET and changed the failure wording from
  // `Invalid argument '<value>' for CONFIG SET '<name>' - <detail>` to
  // `CONFIG SET failed (possibly related to argument '<name>') - <detail>`,
  // and the unknown-parameter wording from `Unsupported CONFIG parameter: <name>`
  // to `Unknown option or number of arguments for CONFIG SET - '<name>'`.
  'config.set.failure-message': { redis: '7.0.0', valkey: '7.2.0' },
  // The same 7.0 rewrite let CONFIG SET take several parameter/value pairs.
  // 6.2 dispatches SET only for exactly one pair and answers every other shape
  // with the legacy subcommand syntax error; 7.0+ splits that into a
  // `config|set` arity error (no pair) and `syntax error` (dangling name), and
  // rejects a repeated parameter with `duplicate parameter`. Verified against
  // redis-server 6.2.24, 7.0.15, 8.0.6 and Valkey 7.2.14 (#419).
  'config.set.multi-pair': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 6.2 saturates a memory value above the parameter's maximum to that
  // maximum; 7.0+ rejects it with the out-of-range error instead.
  'config.memory-value.reject-overflow': { redis: '7.0.0', valkey: '7.2.0' },
  // The `n` (new-key) notify-keyspace-events class is Redis 7.0+; 6.2 rejects
  // it as an invalid flag character (it does accept `m` and `d`).
  'notify.keyspace.new-key-class': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0 looks up the source keys of SINTERSTORE / SUNIONSTORE /
  // SDIFFSTORE / ZUNIONSTORE / ZINTERSTORE / ZDIFFSTORE / ZRANGESTORE /
  // SORT ... STORE, COPY's source and a single-key PFCOUNT with
  // `lookupKeyRead`, so a missing one publishes `keymiss`; 6.2 uses
  // `lookupKeyWrite` there (6.2.14 t_set.c:869, t_zset.c:2608 / 3700,
  // sort.c:273, db.c:1253, hyperloglog.c:1261), which publishes nothing.
  // Verified against redis-server 6.2.14, 7.0.15, 7.2.4, 8.0.0 and Valkey
  // 8.0 / 9.0 (#514).
  'notify.keyspace.keymiss-store-sources': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 9.0's HGETEX looks its hash up with `lookupKeyRead`, so a missing
  // one publishes `keymiss`; Redis 8.0's uses `lookupKeyWrite` (8.0.0
  // t_hash.c:2788) and publishes nothing. Probed on valkey 9.0.0 and redis
  // 8.0.0 (#514).
  'notify.keyspace.keymiss-hgetex': { valkey: '9.0.0' },
  // Redis 7.0 relaxed the RESP multibulk element-count bound in
  // `processMultibulkBuffer` from `ll > 1024*1024` to `ll > INT_MAX`: `*1048577`
  // is `-ERR Protocol error: invalid multibulk length` on 6.2.24 and accepted on
  // 7.0.15 / 8.0. Valkey forked after the change (7.2.14 accepts it).
  'protocol.multibulk-count-int-max': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis finds the end of a `*<count>` / `$<length>` header line with
  // `strchr(querybuf, '\r')`, which stops at a NUL byte: a NUL before the CR
  // reads as "no CR yet", so the request waits (or trips the 64KB `too big
  // ... count string` cap) instead of failing `string2ll`. Verified on
  // redis-server 7.0.15; the same `strchr` is in 6.2.14, 7.2.4, 7.4.4, 8.0.0
  // and Valkey 7.2.4 / 8.0.x. Valkey 8.1.0 switched to `memchr` over the
  // buffered length (networking.c, `parseMultibulk`), which scans past a NUL.
  // Inline requests still use `strchr(querybuf, '\n')` on every version.
  'protocol.header-scan-past-nul': { valkey: '8.1.0' },
  // Valkey 9.0 rewrote `sdssplitargs` on top of `sdsparsearg`: a closing quote
  // no longer ends the inline argument, so `"a"b` is one argument `ab`
  // instead of `Protocol error: unbalanced quotes in request`. Every Redis
  // version and Valkey up to 8.1.0 still require a separator after a closing
  // quote (sds.c, checked in 6.2.14 through 8.0.0 and Valkey 7.2.4 / 8.0.0 /
  // 8.1.0; the error verified on redis-server 7.0.15).
  'protocol.inline-adjacent-quotes': { valkey: '9.0.0' },
  'client.no-evict': { redis: '7.0.0', valkey: '7.2.0' },
  // CLIENT KILL MAXAGE <seconds> (`maxage should be greater than 0`). Valkey
  // 8.0.0 already parses it (networking.c clientKillCommand), Redis since 7.4.
  'client.kill.maxage': { redis: '7.4.0', valkey: '8.0.0' },
  // Redis 7.0 range checks CLIENT KILL ID to 1..LONG_MAX with `client-id
  // should be greater than 0` (getRangeLongFromObjectOrReply), a non-integer
  // included; 6.2 takes any long long, `value is not an integer or out of
  // range` otherwise, and ID 0 means no id filter. Valkey forked with 7.0's.
  'client.kill.id-positive': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 8.1 takes a list of ids after one CLIENT KILL ID and stops at the
  // first non-integer (`parseClientFiltersOrReply`, valkey@8.1.0
  // networking.c:3614): `ID 1 2` kills both, `ID abc` is a syntax error and a
  // trailing `ID` matches nothing.
  'client.kill.id-list': { valkey: '8.1.0' },
  // Valkey 8.0 accepts `primary` as a client type name next to `master`
  // (`getClientTypeByName`); Redis and Valkey 7.2 answer `Unknown client type`.
  'client.kill.type-primary': { valkey: '8.0.0' },
  'client.setinfo': { redis: '7.2.0', valkey: '7.2.0' },
  'client.no-touch': { redis: '7.2.0', valkey: '7.2.0' },
  // Valkey 8.1 gave CLIENT PAUSE its own handler (`clientPauseCommand`, arity
  // -3): arguments past the timeout are accepted, and the mode is read only
  // when it is the last one (`argc == 4`), so `CLIENT PAUSE 10 WRITE x` is an
  // ALL pause. Redis and Valkey 8.0 answer the subcommand syntax error.
  'client.pause.extra-args': { valkey: '8.1.0' },
  // Timeouts (`getTimeoutFromObjectOrReply`: CLIENT PAUSE and XREAD BLOCK in
  // milliseconds, BLPOP and the other blocking commands in seconds) refuse an
  // end time past LLONG_MAX with `timeout is out of range` from Redis 7.2
  // (timeout.c); 6.2 / 7.0 let `tval + now` overflow, and cast a seconds
  // timeout of LLONG_MAX ms or more (`inf`, `1e400`) to a negative one.
  'timeout.ms-overflow-check': { redis: '7.2.0', valkey: '7.2.0' },
  // The CLIENT LIST / CLIENT INFO line (`catClientInfoString`) gains fields
  // per version; the order is fixed and every field is always printed. From
  // the format strings of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // Valkey 7.2.4, 8.0.0, 8.1.0, 9.0.0, and redis-server 7.0.15's own output:
  //  - 7.0 added `ssub`, `multi-mem`, `rbs`, `rbp` and `resp` (Valkey forked
  //    with them). `lib-name` / `lib-ver` arrived with CLIENT SETINFO
  //    (`client.setinfo`) and are printed, empty, before any SETINFO.
  //  - `watch` (after `multi`): Redis 7.4, Valkey 8.0.
  //  - `io-thread` (last): Redis 8.0 only.
  //  - `tot-net-in`, `tot-net-out`, `tot-cmds` (last): Valkey 8.0.
  //  - `capa` (after `flags`): Valkey 8.1.
  'client.list.redis7-fields': { redis: '7.0.0', valkey: '7.2.0' },
  'client.list.watch': { redis: '7.4.0', valkey: '8.0.0' },
  'client.list.io-thread': { redis: '8.0.0' },
  'client.list.net-stats': { valkey: '8.0.0' },
  'client.list.capa': { valkey: '8.1.0' },
  // Redis 7.0 moved container commands into the command table, which replaced
  // `Unknown subcommand or wrong number of arguments for '%s'. Try %s HELP.`
  // with `unknown subcommand '%.128s'. Try %s HELP.` — a new template, a
  // lower-case lead and `%.128s` truncation of the echoed name. The same flip
  // hit `addReplySubcommandSyntaxError`, which keeps the `or wrong number of
  // arguments` clause and gains no truncation, so one gate covers both (see
  // `unknownSubcommandError` / `subcommandSyntaxError` in
  // src/core/subcommand-errors.ts). Verified against redis-server 6.2.24, 7.0.15 and
  // 8.0.6. Valkey forked at 7.2, so every Valkey profile has the newer wording.
  //
  // This gates the *wording* only; *when* the subcommand is resolved is
  // `error.unknown-subcommand-dispatch-timing` below.
  'error.unknown-subcommand-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // The same 7.0 change resolves `container|subcommand` at command-lookup
  // time, so an unknown subcommand fails before anything else looks at the
  // command: MULTI refuses to queue it and EXEC answers -EXECABORT (#435), a
  // trailing key is never looked up (#436), and a script's redis.call gets
  // `Unknown Redis command called from script` instead of the container's
  // reply (#439). 6.2 has no such lookup; every container, XGROUP/XINFO
  // included, rejects the subcommand only when it runs, and XGROUP/XINFO look
  // their key up first. The lookup runs in `CommandExecutor.plan()` against
  // the real subcommand tables in `subcommand-gates.ts`. Verified against
  // redis-server 6.2.24, 7.0.15, 8.0.6 and Valkey 7.2 / 8.0 / 9.0.
  'error.unknown-subcommand-dispatch-timing': {
    redis: '7.0.0',
    valkey: '7.2.0',
  },
  // The last line of a container's HELP reply: `Prints this help.` through
  // 7.0, `Print this help.` from Redis 7.2 / Valkey 7.2, for every container
  // (`helpReply`, src/commands/helpers.ts).
  // Verified against redis-server 6.2.24, 7.0.15, 7.2, 7.4, 8.0.6 and Valkey
  // 7.2 / 8.0 / 8.1 / 9.0.
  'reply.help-print-wording': { redis: '7.2.0', valkey: '7.2.0' },
  // XGROUP HELP documents ENTRIESREAD (and gives DESTROY its own description
  // line) from Redis 7.0; 6.2's text has neither. Verified against 6.2.24 and
  // 7.0.15.
  'xgroup.help-entriesread': { redis: '7.0.0', valkey: '7.2.0' },
  // The unknown-command reply: Redis 6.2 quotes with backticks, separates args
  // with `, ` and echoes the whole name (`%s`); 7.0 switched to single quotes,
  // a space separator and `%.128s`. The args budget is 128 bytes either way, so
  // 6.2 echoes fewer args (30 one-to-two-digit args: a0..a19 on 6.2, a0..a22
  // on 7.0+). Verified against redis-server 6.2.24, 7.0, 7.2, 8.0.6 and
  // Valkey 7.2 / 8.0, which answer the 7.0 form (#384).
  // COMMAND DOCS gives every argument that is not a `oneof` or a `block` a
  // `display_text` (addReplyCommandArgList: redis@7.2.0:src/server.c:4672,
  // absent from 7.0.15). What the entries say is per version as well, in
  // command-docs-data.ts. Verified against redis-server 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0 and Valkey 8.0.0 / 9.0.0.
  'docs.argument-display-text': { redis: '7.2.0', valkey: '7.2.0' },
  // XREAD / XREADGROUP's odd STREAMS tail: 6.2 and 7.0 say `Unbalanced XREAD
  // list of streams ... an ID or '$'` for both; 7.2 names the command and
  // gives XREADGROUP its `'>'`. Verified against redis-server 6.2.24, 7.0.15,
  // 7.2, 8.0.6 and valkey 8.0 / 9.0.
  'stream.xread-unbalanced-wording': { redis: '7.2.0', valkey: '7.2.0' },
  // XREAD's Unbalanced error lists `'+'` from Redis 8.0.0, although `XREAD
  // ... +` itself is 7.4 (`xread.plus-id`): 7.4.0 - 7.4.11 still say `an ID
  // or '$'`. Verified against redis-server 7.4.0, 7.4.11, 8.0.0 and 8.0.6.
  'stream.xread-unbalanced-plus-wording': { redis: '8.0.0' },
  'error.unknown-command-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // An odd field/value tail the command table accepts but the command itself
  // refuses: 6.2 answers `wrong number of arguments for MSET` (MSET and
  // MSETNX alike) and `wrong number of arguments for XADD`; 7.0 moved both to
  // the standard arity wording (`... for 'mset' command`, `... for 'xadd'
  // command`). Verified against redis-server 6.2.24, 7.0.15 and 8.0.6, and
  // Valkey 8.0 / 9.0 (#492).
  'error.odd-pairs-arity-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // A MONITOR connection is a replica to `processCommand`, which refuses it
  // any command flagged readonly, write or may_replicate. 6.2 misspells the
  // refusal (`Replica can't interract with the keyspace`, 6.2.14 / 6.2.24
  // server.c); 7.0 fixed it to `interact` (7.0.15 server.c and a live
  // redis-server 7.0.15, 7.2.4 / 7.4.4 / 8.0.0 and Valkey 8.0 / 9.0 server.c).
  'error.replica-keyspace-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // The refusal of a command on a RESP2 connection in subscribed mode: 6.2
  // names the command (`c->cmd->name`, so `config` for CONFIG GET) and lists
  // `(P)SUBSCRIBE / (P)UNSUBSCRIBE`; 7.0 names the looked-up table entry
  // (`c->cmd->fullname`, `config|get`) and, with sharded Pub/Sub, lists
  // `(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE` (redis 6.2.14 / 7.0.0 server.c
  // processCommand, valkey 8.0.0 the same as 7.0). Verified against
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and Valkey 8.0 / 9.0
  // (#384, #514).
  'error.subscribed-context-wording': { redis: '7.0.0', valkey: '7.2.0' },
  'info.multi-section': { redis: '7.0.0', valkey: '7.2.0' },
  // The INFO keyspace line counts the hashes with field expirations after
  // `avg_ttl`: `subexpiry=` from Redis 7.4 (the release that added HEXPIRE),
  // `keys_with_volatile_items=` on Valkey 9.0. 7.2.4 / Valkey 8.0.0 print
  // neither (their `genRedisInfoString` / `genValkeyInfoString`).
  'info.keyspace.subexpiry': { redis: '7.4.0' },
  'info.keyspace.volatile-items': { valkey: '9.0.0' },
  'shutdown.now-force-abort': { redis: '7.0.0', valkey: '7.2.0' },
  'pubsub.sharded': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.2 holds a push for the calling connection (its own PUBLISH to a
  // channel it subscribes to) until the command's reply is out, and inside
  // EXEC until the EXEC reply is (`server.pending_push_messages`); older
  // versions write it as it happens, so inside the EXEC array.
  'pubsub.resp3-publish-reply-first': { redis: '7.2.0', valkey: '8.0.0' },
  // Redis 7.0 made XCLAIM / XAUTOCLAIM drop a pending entry whose stream
  // entry was deleted (XAUTOCLAIM lists it in a third reply element). 6.2
  // claims it like any other and replies nil for it (the id under JUSTID),
  // so it stays pending. The same change capped XAUTOCLAIM COUNT at
  // LONG_MAX / 16 (it allocates the deleted-ids array up front); 6.2 accepts
  // up to LONG_MAX. Verified against redis-server 6.2.24, 7.0.15 and 8.0.6.
  'stream.xautoclaim-deleted-ids': { redis: '7.0.0', valkey: '7.2.0' },
  // Consumer group lag tracking, Redis 7.0: XGROUP CREATE / SETID take
  // ENTRIESREAD, XINFO GROUPS reports `entries-read` and `lag`, and XINFO
  // STREAM reports `max-deleted-entry-id`, `entries-added` and
  // `recorded-first-entry-id` (FULL: and each group's `entries-read` /
  // `lag`). 6.2 has none of them, and parses XGROUP options its own way:
  // CREATE takes exactly `MKSTREAM` (checked before the key), SETID nothing.
  // Verified against redis-server 6.2.24, 7.0.15 and 8.0.6.
  'stream.consumer-group-lag': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.2 added the consumer's active time: XINFO CONSUMERS reports
  // `inactive`, and XCLAIM / XAUTOCLAIM create (and refresh) the consumer up
  // front, whether or not they claim anything. Through 7.0 the consumer is
  // looked up only when the first entry is claimed, so a call that claims
  // nothing leaves a missing consumer missing. Verified against redis-server
  // 6.2.24, 7.0.15, 7.2.4 and 8.0.6.
  'stream.consumer-active-time': { redis: '7.2.0', valkey: '7.2.0' },
  // BITCOUNT/BITPOS BYTE|BIT range modifier — Redis 7.0 / Valkey 7.2.
  'bit.byte-bit-range': { redis: '7.0.0', valkey: '7.2.0' },
  // HSCAN ... NOVALUES. Before it, `NOVALUES` is an unknown option (`syntax
  // error`) on every SCAN family command; with it, SCAN / SSCAN / ZSCAN answer
  // `NOVALUES option can only be used in HSCAN`. Valkey took it in 8.0.0, not
  // 9.0: checked against redis-server 6.2.24, 7.2, 7.4.0, 7.4.4, 8.0.6 and
  // valkey-server 7.2.14 (refuses), 8.0.0, 8.0.11, 8.1 and 9.0.6 (#214).
  'hscan.novalues': { redis: '7.4.0', valkey: '8.0.0' },
  // `XREAD ... +` reads the last entry (and XREADGROUP answers `The + ID is
  // meaningless ...` for it, after its NOGROUP check); before, `+` is an
  // invalid stream id. Valkey took it in 8.0.0 (valkey 8.0.0 t_stream.c;
  // 7.2.5 has no `+` branch). Verified against redis-server 7.2.4, 7.4.4,
  // 8.0.0 and valkey-server 8.0.0 / 9.0.0.
  'xread.plus-id': { redis: '7.4.0', valkey: '8.0.0' },
  // XREADGROUP / XCLAIM / XAUTOCLAIM announce a consumer they create
  // implicitly as `xgroup-createconsumer` from Redis 7.0
  // (`streamCreateConsumer(..., SCC_DEFAULT)`); 6.2 creates it silently
  // (`streamLookupConsumer(..., SLC_NONE)`) and only XGROUP CREATECONSUMER
  // publishes the event (redis 6.2.14 / 7.0.15 / 7.2.4 t_stream.c).
  'stream.implicit-consumer-event': { redis: '7.0.0', valkey: '7.2.0' },
  // The consumer-group lag port (`streamReplyWithCGLag`). Redis 7.4.2 made
  // the counter estimate refuse an id behind the last tombstone, dropped the
  // tombstone helper's `first_id > max_deleted_entry_id` shortcut, and made
  // XREADGROUP check for tombstones after the group's last id instead of the
  // delivered one (redis 7.4.1 / 7.4.2 t_stream.c). Valkey took it in 8.0.3.
  // Backports one minimum version cannot express: redis 7.2.7+ has it too
  // (7.2.4, the pinned 7.2, does not), and valkey 8.1.0 lacks it (8.1.1 has
  // it).
  'stream.group-lag-tombstone-check': { redis: '7.4.2', valkey: '8.0.3' },
  // Redis 7.4.4 also stopped XREADGROUP counting while the group's last id
  // is behind the first entry (`streamCompareID(&group->last_id,
  // &s->first_id) >= 0`; absent from 7.4.2 / 7.4.3). Valkey took it with the
  // tombstone check in 8.0.3 (and 8.1.1, not 8.1.0).
  'stream.group-lag-read-first-id-check': { redis: '7.4.4', valkey: '8.0.3' },
  // Redis 7.4.2 also answers the lag directly for an emptied stream (0) and
  // when both the group's last id and the last tombstone are behind the
  // first entry (the stream length); 7.4.0 / 7.4.1 do not, and redis 7.2.7+
  // backported it. Valkey 9.0.0 has not taken these.
  'stream.group-lag-shortcuts': { redis: '7.4.2' },
  'cluster.multi-db': { valkey: '9.0.0' },
  // A standalone (`cluster-enabled no`) server refuses READONLY with `This
  // instance has cluster support disabled` on every version up to Valkey 8.0;
  // READWRITE skipped that check until Redis 7.0 added it (6.2 answers +OK).
  // Valkey 8.0 dropped the check from both, so they answer +OK there.
  // Verified against the redis 6.2.24, 7.0.15 (local), 8.0.6 and valkey
  // 7.2.5, 8.0.0, 8.0.6, 9.0.0 sources (`readonlyCommand` /
  // `readwriteCommand` in cluster.c) and the transcripts in #537.
  'cluster.standalone-readwrite-refused': { redis: '7.0.0', valkey: '7.2.0' },
  'cluster.standalone-readonly-allowed': { valkey: '8.0.0' },
  // CLUSTER INFO's line set (#604). `total_cluster_links_buffer_limit_exceeded`
  // is last from redis 7.0.0 (cluster.c:5562; absent from 6.2.14's
  // cluster.c:4722 reply) and valkey 7.2 (cluster.c:5888). Valkey
  // 9.0.0 adds `cluster_nodes_pfail`, `cluster_nodes_fail`,
  // `cluster_voting_nodes_pfail` and `cluster_voting_nodes_fail` after
  // `cluster_slots_fail` (cluster_legacy.c; not in 8.1.0). Probed on redis
  // 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 8.1.0, 9.0.0.
  'cluster.info-links-buffer-line': { redis: '7.0.0', valkey: '7.2.0' },
  'cluster.info-node-fail-counts': { valkey: '9.0.0' },
  // A CLUSTER SLOTS node entry ends with a map of the endpoints other than the
  // preferred one from redis 7.0.0 (cluster.c:4943 addNodeToNodeReply) and
  // valkey 7.2 (cluster.c:5598); 6.2.14 stops at the node id (cluster.c:4361).
  // Probed on redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0,
  // 9.0.0 one-node clusters (#712).
  'cluster.slots-node-metadata': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 9.0 checks that every key hashes to one slot before it looks the
  // slot up (`READ_FLAGS_CROSSSLOT`, cluster.c getNodeByQuery), so an
  // unserved first key followed by a key in another slot answers CROSSSLOT.
  // Redis and valkey 8.x walk the keys in order and answer CLUSTERDOWN as soon
  // as the first key's slot has no owner. Probed on redis 6.2.14, 7.4.4,
  // 8.0.0 and valkey 8.0.0, 8.1.0, 9.0.0 (#604).
  'cluster.crossslot-before-unserved': { valkey: '9.0.0' },
  // Inside MULTI, Valkey 9.0 looks the keys of a slot open for resharding up
  // only when EXEC routes the whole queue ("Multi/Exec validation happens
  // on exec", cluster.c getNodeByQuery), so a missing key answers ASK or
  // TRYAGAIN for EXEC itself. Redis and valkey 8.x refuse the command when
  // it is queued (then EXECABORT). Probed on redis 6.2.14 - 8.0.0 and
  // valkey 8.0.0, 9.0.0 2-node clusters (#85).
  'cluster.ask-at-exec': { valkey: '9.0.0' },
  // A command on a MIGRATING slot that finds some of its keys here and some
  // not answers TRYAGAIN from redis 7.0.3 (getNodeByQuery's
  // `existing_keys`, absent from 7.0.2 and 6.2.14); before that any missing
  // key is ASK. Probed on real 2-node clusters of redis 6.2.14 and 8.0.0 (#85).
  'cluster.migrating-mixed-keys-tryagain': { redis: '7.0.3', valkey: '7.2.0' },
  // CLUSTER SETSLOT takes optional arguments after its action from valkey
  // 8.0 (`clusterParseSetSlotCommand`, TIMEOUT), so `SETSLOT 1 STABLE x` is
  // +OK there; redis wants the exact argument count.
  'cluster.setslot-extra-args-ignored': { valkey: '8.0.0' },
  // SORT BY/GET in cluster mode: compare each pattern's slot against the sort
  // key's slot (`patternHashSlot()`) instead of refusing every pattern, and use
  // the longer "...may be in different slots." wording — Redis 7.4 / Valkey 8.0.
  'sort.cluster-pattern-slot': { redis: '7.4.0', valkey: '8.0.0' },
  // SORT GET '#' (the element itself) is exempt from that slot comparison.
  // Bisected on single-node clusters: redis 7.4.0/7.4.1 refuse and 7.4.2+
  // accept; valkey 8.0.0/8.0.1 refuse and 8.0.2+ accept. Before that it is
  // hashed like any other pattern and therefore denied.
  'sort.cluster-get-hash': { redis: '7.4.2', valkey: '8.0.2' },
  // Double replies (ZSCORE, ZINCRBY, WITHSCORES, RESP3 `,`): Redis 7.2 moved
  // `addReplyDouble()` from `%.17g` (`0.1` → `0.10000000000000001`) to
  // `d2string()`, i.e. exact integer digits within ±2^62 and `fpconv_dtoa`
  // (Grisu2) otherwise (`0.1`). Checked against redis-server 6.2.14, 7.0.15,
  // 7.2.4, 7.4.4, 8.0.6 and valkey-server 8.0.0 / 9.0.0 — see
  // tests/fixtures/redis-double-format.json and src/core/double-format.ts.
  'reply.double-fpconv': { redis: '7.2.0', valkey: '7.2.0' },
  // GEOPOS / WITHCOORD coordinates: Redis 8.0 replies with `addReplyDouble()`
  // (the `d2string()` spelling above, `13.361389338970184`); 6.2-7.4 and every
  // Valkey through 9.0 use `addReplyHumanLongDouble()` (`%.17Lf` trimmed,
  // `13.36138933897018433`). Both are a `,` double on RESP3. Checked against
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0, 8.0.6 and valkey-server
  // 8.0.0 / 9.0.0.
  'geo.coord-d2string': { redis: '8.0.0' },
  // QUIT got a command-table entry in Redis 7.0; 6.2 special-cases it in the
  // connection loop, so a 6.2 script calling QUIT fails command lookup
  // (unknown command) instead of hitting its 7.0+ `noscript` refusal.
  'command.quit-table-entry': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0 moved the script-abort decoration from a prefix,
  // `Error running script (call to f_<sha>): @user_script:<line>: <error>`, to
  // a suffix, `<error> script: <sha>, on @user_script:<line>.`, and started
  // keeping a failing redis.call's own error code (`-WRONGTYPE ...`) instead of
  // folding it into an `-ERR` body. Verified against redis-server 6.2.24,
  // 7.0.15 and 8.0; Valkey 7.2 and 8.0 answer the 7.0 form.
  //
  // The same rewrite replaced 6.2's `luaPushError` rejections, which have no
  // error code, an inner `@user_script: <line>: ` position and their own
  // wording (`Unknown Redis command called from Lua script`, `This Redis
  // command is not allowed from scripts`, `Wrong number of args calling Redis
  // command From Lua script`, `Please specify at least one argument for
  // redis.call()`), so this gate also picks that wording (see
  // `scriptRejection` in src/core/lua-runtime.ts).
  'script.abort-error-suffix': { redis: '7.0.0', valkey: '7.2.0' },
  // A script command whose key's slot has no owner (CLUSTER_REDIR_DOWN_UNBOUND
  // in scriptVerifyClusterState) answers `Script attempted to access a slot
  // not served` from redis 7.4.0 (script.c:496) and valkey 8.0.0
  // (script.c:453); before that it shares the MOVED branch's `... non local
  // key in a cluster node` (6.2 in its legacy `luaPushError` form). Probed on
  // redis 6.2.14, 7.0.15, 7.2.4, 7.2.16, 7.4.0, 7.4.4, 8.0.0 and valkey 8.0.0,
  // 8.1.0, 9.0.0 (#604).
  'script.cluster-slot-not-served': { redis: '7.4.0', valkey: '8.0.0' },
  // A script command whose own keys hash to different slots
  // (CLUSTER_REDIR_CROSS_SLOT in scriptVerifyClusterState) answers `Command
  // '<fullname>' in script attempted to access keys that don't hash to the
  // same slot` from redis 7.4.0 (script.c:483-486) and valkey 8.0.0
  // (script.c:440-443); before that it falls into the `... non local key in a
  // cluster node` branch (6.2 in its legacy `luaPushError` form). Probed on
  // redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0 (#618).
  'script.cluster-crossslot-command-wording': {
    redis: '7.4.0',
    valkey: '8.0.0',
  },
  // A script command that finds some of its keys missing in a slot being
  // resharded (CLUSTER_REDIR_UNSTABLE) answers `Unable to execute command
  // '<fullname>' in script because undeclared keys were accessed during
  // rehashing of the slot` from redis 7.4.0 (script.c:487-493) and valkey
  // 8.0.0 (script.c:444-450); before that it is `... non local key in a
  // cluster node`, as an ASK is everywhere (source at each tag, #85).
  'script.cluster-tryagain-wording': { redis: '7.4.0', valkey: '8.0.0' },
  // Valkey 8.0 dropped the product name from the scripting layer's own
  // errors, where Redis (and Valkey 7.2) keep it:
  //   Unknown command called from script              (Unknown Redis command ...)
  //   Wrong number of args calling command from script (... calling Redis command ...)
  //   Please specify at least one argument for this call (... this redis lib call)
  //   Command arguments must be strings or integers    (Lua redis lib command ...)
  // Verified against Valkey 7.2, 8.0.11, 8.1 and 9.0.6 and Redis 7.0.15 /
  // 8.0.6 (#492).
  'script.unknown-command-valkey-wording': { valkey: '8.0.0' },
  // Valkey 9.0 names itself in the noscript refusal: `This Valkey command is
  // not allowed from script`; Redis and Valkey 7.2 through 8.1 say `This Redis
  // command ...`. Verified against Valkey 8.0.11, 8.1.10 and 9.0.6.
  'script.not-allowed-valkey-wording': { valkey: '9.0.0' },
  // Redis 7.0 gave scripts `redis.REDIS_VERSION` / `redis.REDIS_VERSION_NUM`;
  // Valkey has them from its first release, with the Redis version it forked
  // (7.2.4), plus `SERVER_NAME` and `VALKEY_VERSION` / `VALKEY_VERSION_NUM`.
  // Checked against redis-server 6.2.24 (none), 7.0.15, 7.2.16, 7.4.11, 8.0.6
  // and valkey-server 7.2.14, 8.0.11, 9.0.6 (see `luaRedisProps` in
  // src/core/lua-runtime.ts).
  'script.redis-version-props': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 8.0 shortened EVALSHA's miss to `-NOSCRIPT No matching script.`;
  // Redis and Valkey 7.2 add ` Please use EVAL.` Checked against redis-server
  // 8.0.6 and valkey-server 7.2.14, 8.0.11, 9.0.6.
  'script.noscript-short-wording': { valkey: '8.0.0' },
  // Redis 7.0 taught a script's return value the `{big_number=}` and
  // `{verbatim_string=}` tables; 6.2 converts them like any other table
  // without an array part, to an empty array (`*0`), at top level and nested.
  // `{double=}`, `{map=}` and `{set=}` convert on 6.2 already. Checked against
  // redis-server 6.2.24, 7.0.15, 7.4.11, 8.0.6 and valkey-server 7.2.14,
  // 8.0.11, 9.0.6.
  'script.big-number-verbatim-returns': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0 lets a script open with a `#!lua [flags=...]` shebang line,
  // which it skips before compiling, keeping the line feed so line numbers
  // hold (`#!lua\nreturn +` is a compile error at `user_script:2`); 6.2
  // compiles it as Lua (`unexpected symbol near '#'`). Checked against
  // redis-server 6.2.24, 7.0.15, 8.0.6 and valkey-server 7.2.14, 8.0.11,
  // 9.0.6.
  'script.shebang': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 8.1 made the shebang name a scripting engine: it reads the
  // `flags=` options first, then looks the engine up by name, ignoring case,
  // so `#!LUA` runs and `#!notlua` is `Could not find scripting engine
  // 'notlua'`. Redis and Valkey up to 8.0 check the engine first and accept
  // only `#!lua` (`Unexpected engine in script shebang: #!notlua`). Checked
  // against redis-server 7.0.15, the #536 transcripts (valkey-server 8.0.11
  // and 9.0.6) and the Valkey 8.1.0 / 9.0.0 sources (`evalRegisterNewScript`).
  'script.shebang-engine-lookup': { valkey: '8.1.0' },
  // COMMAND GETKEYS / GETKEYSANDFLAGS took arity -4 in 7.0 (a command and at
  // least one argument: `COMMAND GETKEYS GET` is a `command|getkeys` arity
  // error); 7.2 relaxed it to -3 and answers a short target with `Invalid
  // number of arguments specified for command`, as 6.2 did. Only profiles
  // with `command.getkeysandflags` and without this gate (7.0) are strict.
  // Verified against 6.2.14, 7.0.15 and 7.2.4.
  'command.getkeys-single-arg': { redis: '7.2.0', valkey: '7.2.0' },
  // ZRANK / ZREVRANK WITHSCORE arrived in 7.2; before that both commands have
  // arity 3 and a trailing WITHSCORE is an arity error (6.2.14, 7.0.15).
  'zrank.withscore': { redis: '7.2.0', valkey: '7.2.0' },
  // XSETID ENTRIESADDED / MAXDELETEDID arrived in 7.0; 6.2 has arity 3 and
  // answers any extra token with an arity error (6.2.14).
  'xsetid.entries-added': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.2 added listpack sets (Valkey forked with them). Two ordering
  // rules come with it (#504). SADD creates an intset only when its member
  // count fits set-max-intset-entries (`setTypeCreate()`'s size hint), so with
  // the limit at 2 `SADD s 3 1 3` is the listpack `3 1` on 7.2+ and the
  // intset `1 3` on 6.2 / 7.0. And SPOP's "keep the few survivors" rebuild
  // makes a non-intset set a listpack, where 6.2 / 7.0 start the rebuilt set
  // from its first survivor, so all-integer survivors become a sorted intset.
  // Verified against redis-server 6.2.24, 7.0.15, 7.4, 8.0.6 and Valkey 8.0 /
  // 9.0.
  'set.listpack-encoding': { redis: '7.2.0', valkey: '7.2.0' },
  // Redis 8.0 / Valkey 8.0: a non-STORE SUNION / SDIFF (and so SPOP with a
  // count that covers the set) builds its result as a hashtable when any
  // source is not an intset, instead of starting from an empty intset. The
  // integers of `SADD u x 3 1; SREM u x` then stay `3 1` in `SUNION u` rather
  // than sorting to `1 3` (#504). Valkey 8.1+'s small hashtable walks in
  // insertion order, so Valkey 9 gives exactly that; a Redis 8.0 / Valkey 8.0
  // dict order is undefined. Verified against redis-server 7.2.16, 7.4,
  // 8.0.6 and Valkey 7.2.14 / 8.0 / 8.1 / 9.0.
  'set.union-diff-hashtable': { redis: '8.0.0', valkey: '8.0.0' },
  // Valkey 8.0: a SET whose EX / PX / EXAT / PXAT deadline is already past
  // (`checkAlreadyExpired`) writes nothing. It deletes a key that exists,
  // and creates none, so no `set` / `expire` is published. Redis (6.2-8.0)
  // and Valkey 7.2 write the key with the past TTL and publish `set` and
  // `expire`, and the key expires on its next access (#527). Verified against
  // the Valkey 7.2.14, 8.0.0, 8.0.11, 8.1.0, 9.0.0 and 9.0.6 sources
  // (`setGenericCommand`).
  'set.past-deadline-deletes': { valkey: '8.0.0' },
  // Valkey 8.1: a key deleted because a command gave it a deadline already
  // past (SET, GETEX EXAT / PXAT, the EXPIRE family) is published as
  // `expired` (class `x`), not `del` (class `g`):
  // `deleteExpiredKeyFromOverwriteAndPropagate` switched notifications in
  // 8.1.0. Redis and Valkey 7.2 / 8.0 publish `del` (#527). Verified against
  // the Valkey 8.0.0, 8.0.11, 8.1.0, 9.0.0 and 9.0.6 sources.
  'notify.past-deadline-expired-event': { valkey: '8.1.0' },
  // XREAD / XREADGROUP with BLOCK from a script: up to Redis 7.2 / Valkey 7.2
  // `xreadCommand` refuses it while parsing its options, as soon as it sees
  // BLOCK (before the timeout, the key and the group are looked at), with
  // `<command as sent> command is not allowed with BLOCK option from scripts`
  // (redis@7.2.4 and valkey@7.2.5 src/t_stream.c). Redis 7.4 / Valkey 8.0
  // dropped the check: the script client's `CLIENT_DENY_BLOCKING` turns the
  // block into the timeout reply at once, even with BLOCK 0 (#563). Verified
  // against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 7.2.5, 8.0.0, 9.0.0.
  'script.stream-block-allowed': { redis: '7.4.0', valkey: '8.0.0' },
  // The commands flagged CMD_MAY_REPLICATE (see src/core/compatibility/
  // may-replicate.ts, #568). Redis 7.0 made SCRIPT a container whose
  // subcommands lack the flag, and flagged its new SPUBLISH and FCALL
  // (7.0.15 commands.c, 7.2.4 / 7.4.4 / 8.0.0 and valkey 7.2.5 commands.def).
  'may-replicate.redis7-table': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 8.0 flags CLUSTER SETSLOT (valkey@8.0.0 src/commands.def).
  'may-replicate.cluster-setslot': { valkey: '8.0.0' },
  // Valkey 9.0 adds CLUSTER SYNCSLOTS, flagged too (valkey@9.0.0
  // src/commands.def).
  'may-replicate.cluster-syncslots': { valkey: '9.0.0' },
  // Redis 8.0 and Valkey 8.1 convert score-range bounds (`zslParseRange()`)
  // and numeric SORT elements / BY weights with fast_float instead of C
  // `strtod`: hex floats (`0x10`) and leading whitespace are refused there,
  // and Redis 8.0's SORT stops seeing `ERANGE` (`1e400` sorts as inf).
  // redis@7.4.4 t_zset.c:556-591 / sort.c:479-484 vs redis@8.0.0
  // t_zset.c:541-576 / sort.c:504, valkey@8.0.0 vs valkey@8.1.0. Checked
  // against redis-server 6.2.14 .. 8.0.0 and valkey-server 8.0.0 / 9.0.0 (#534,
  // #513). See src/core/double-token.ts.
  'double.fast-float': { redis: '8.0.0', valkey: '8.1.0' },
  // Valkey 8.1's `valkey_strtod()` is fast_float with no `strtod` fallback, so
  // `string2d()` (ZADD, ZINCRBY, WEIGHTS, GEO*) refuses hex floats too, and
  // SORT, which now resets errno, refuses an empty element (EINVAL) and an
  // overflow or underflow to zero (ERANGE) but takes a subnormal. Redis 8.0
  // keeps the fallback (redis@8.0.0 util.c:660-681). valkey@8.1.0
  // util.c:599-609, sort.c:484-485; checked against valkey-server 9.0.0.
  'double.valkey-strtod': { valkey: '8.1.0' },
  // Container HELP texts (#491), from the real servers' help arrays. Redis
  // 7.0 rewrote CLIENT HELP's KILL TYPE as upper case, fixed `<timout>` and
  // added TRACKING's `[NOLOOP]` (redis@7.0.0 networking.c clientCommand), and
  // reworded SLOWLOG GET for `-1 mean all` (slowlog.c). Valkey 8.0 added CLIENT
  // CAPA and SCRIPT SHOW and re-wrapped SCRIPT FLUSH (valkey@8.0.0 eval.c);
  // Valkey 8.1 the CLIENT LIST filters, the CLIENT KILL ID list and
  // IMPORT-SOURCE; Valkey 9.0 the remaining CLIENT KILL / LIST filters, CLIENT
  // HELP punctuation and ACL SETUSER's `<rule>` (valkey@9.0.0 acl.c). Redis
  // 7.4 / Valkey 8.0 dropped FUNCTION LIST's `* Library description` line
  // (absent in redis@7.4.0 functions.c). Captured from redis-server 6.2.14 ..
  // 8.0.0 and valkey-server 8.0.0, 8.1 and 9.0.0.
  'help.client-redis7-text': { redis: '7.0.0', valkey: '7.2.0' },
  'help.client-capa': { valkey: '8.0.0' },
  'help.client-valkey81-filters': { valkey: '8.1.0' },
  'help.client-valkey90-filters': { valkey: '9.0.0' },
  'help.slowlog-get-all': { redis: '7.0.0', valkey: '7.2.0' },
  'help.acl-setuser-rules': { valkey: '9.0.0' },
  'help.script-valkey-text': { valkey: '8.0.0' },
  'help.function-no-library-description': { redis: '7.4.0', valkey: '8.0.0' },
  // Redis 7.0.1 appended `... or use negative to start from the end of the
  // list` to LPOS's `RANK can't be zero` (redis@7.0.0 vs 7.0.1 t_list.c);
  // 6.2 and 7.0.0 end at `2 from the second, ...`. Checked against
  // redis-server 6.2.14, 6.2.24, 7.0.0, 7.0.1, 7.0.15, 8.0.0 and valkey-server
  // 8.0.0, 9.0.0.
  'error.lpos-rank-zero-hint': { redis: '7.0.1', valkey: '7.2.0' },
  // Redis 7.0 quotes the command in `invalid expire time in 'set' command`;
  // 6.2 writes `invalid expire time in set` (SET / SETEX / PSETEX / GETEX).
  // Checked against redis-server 6.2.14, 6.2.24, 7.0.0, 7.0.15, 8.0.0 and
  // valkey-server 8.0.0, 9.0.0.
  'error.expire-time-quoted-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 9.0 names the refused command in `Command 'multi' not allowed
  // inside a transaction` (a `no_multi` command sent inside MULTI); Redis
  // 7.0+ and Valkey 8.0 / 8.1 leave it out. Checked against redis-server
  // 7.0.15, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0.
  'error.no-multi-named-wording': { valkey: '9.0.0' },
  // Valkey 8.0 empties the MULTI queue when a queued command is refused
  // (`flagTransaction` calls `resetClientMultiState`, valkey@8.0.0
  // multi.c:113-117); Redis only flags the transaction and keeps the queue
  // (redis@8.0.0 multi.c:86-90). In a cluster, EXEC's slot check then sees
  // no commands, so a refused transaction whose earlier commands span slots
  // answers EXECABORT on Valkey and CROSSSLOT on Redis (#519). Checked against
  // redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
  // A touched WATCHed key empties it too (`touchWatchedKey`, multi.c:402-403),
  // so CLIENT PAUSE WRITE never holds back the EXEC of an aborted transaction
  // there (#823).
  'transaction.refusal-empties-queue': { valkey: '8.0.0' },
  // Redis 7.0 stops queueing MULTI commands once a WATCHed key was touched
  // (`queueMultiCommand` returns on CLIENT_DIRTY_CAS as well as
  // CLIENT_DIRTY_EXEC, redis@7.0.0 multi.c:66; 6.2 checks only DIRTY_EXEC,
  // redis@6.2.14 multi.c:66). In a cluster, EXEC's slot check then sees only
  // what was queued before the touch, so a dirty WATCH whose later commands
  // span slots answers `*-1` from 7.0 and CROSSSLOT on 6.2 (#519). Checked
  // against redis-server 6.2.14, 7.0.15, 8.0.0 and valkey-server 8.0.0. Nor
  // does CLIENT PAUSE WRITE hold back EXEC for a write sent after it (#823).
  'transaction.watch-dirty-stops-queue': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.0's config table (#506): the ziplist parameters renamed to
  // listpack, the old names kept as aliases (`hash-max-ziplist-entries` ->
  // `hash-max-listpack-entries`; 6.2 knows only the ziplist names), and new
  // parameters such as `maxmemory-clients` and `bind-source-addr`
  // (redis@7.0.15 config.c:3034-3132, absent from redis@6.2.14 config.c).
  'config.redis7-table': { redis: '7.0.0', valkey: '7.2.0' },
  // CONFIG GET takes several patterns from 7.0 and answers an exact (non-glob)
  // name with the name as sent; 6.2 takes exactly one pattern
  // (redis@6.2.14 config.c:2599-2602) and replies with the table spelling.
  'config.get.multi-pattern': { redis: '7.0.0', valkey: '7.2.0' },
  // `loglevel nothing` (LL_NOTHING): redis@7.2.0 config.c:78-84; absent from
  // 7.0.15; in every Valkey (valkey@7.2.4 config.c:83).
  'config.loglevel-nothing': { redis: '7.2.0', valkey: '7.2.0' },
  // `maxmemory-samples` capped at 64 instead of INT_MAX: redis@7.4.0
  // config.c:3163 (7.2.11 still INT_MAX), valkey@8.0.0 (7.2.4 INT_MAX).
  'config.maxmemory-samples-max-64': { redis: '7.4.0', valkey: '8.0.0' },
  // Valkey 8.0.0 and 8.0.1 refuse (P|S)UNSUBSCRIBE on a connection with no
  // subscription of any kind: `-NOSUB '<name>' command executed not in
  // subscribed mode` (valkey@8.0.0 server.c:4076-4081, absent from valkey
  // 7.2.4 and 8.0.2, and from every Redis). A window: the check holds from
  // the first gate until the second (#594). Checked against valkey-server
  // 8.0.0, 8.0.1, 8.0.2, 9.0.0 and redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0.
  'pubsub.unsubscribe-nosub': { valkey: '8.0.0' },
  'pubsub.unsubscribe-nosub-dropped': { valkey: '8.0.2' },
  // Blocking timeouts in seconds round up to whole milliseconds
  // (`ceill(ftval * 1000.0)`) from redis@7.0.8 timeout.c:174; redis@7.0.7 and
  // 6.2.14 truncate, so a timeout under 1 ms (`0.0001`) blocks forever there.
  'timeout.ceil-ms': { redis: '7.0.8', valkey: '7.2.0' },
  // LPOS RANK is read with `getRangeLongFromObjectOrReply(-LONG_MAX,
  // LONG_MAX)` from redis@7.2.0 t_list.c:974 (valkey@7.2.4 the same):
  // RANK -9223372036854775808 is out of range. redis@7.0.15 takes it, and its
  // negation wraps to itself, so it acts as RANK -1.
  'lpos.rank-range-check': { redis: '7.2.0', valkey: '7.2.0' },
  // GEO units (`m`, `km`, `ft`, `mi`) fold case with `strcasecmp` from
  // redis@7.0.0 geo.c:131-138, and the bad-unit error lists them in upper
  // case (`please use M, KM, FT, MI`). redis@6.2.14 geo.c:122-141 compares
  // with `strcmp` (`Km` is refused) and lists `m, km, ft, mi`. Every Valkey
  // folds (valkey@7.2.4 geo.c:147).
  'geo.unit-case-folding': { redis: '7.0.0', valkey: '7.2.0' },
  // STORE / STOREDIST / GEOSEARCHSTORE with WITHDIST, WITHHASH or WITHCOORD:
  // redis@6.2.14 geo.c:664-668 always says `STORE option in GEORADIUS is not
  // compatible with WITHDIST, WITHHASH and WITHCOORDS options`; redis@7.0.0
  // geo.c:665 names GEOSEARCHSTORE for that command and spells `WITHCOORD`.
  'geo.store-with-options-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // geohashGetDistance() returns the latitude-only distance
  // (`EARTH_RADIUS * fabs(deg_rad(lat2) - deg_rad(lat1))`) when
  // `sin(dlon / 2) == 0.0`: from redis@7.0.6 geohash_helper.c:235 (absent in
  // 7.0.5 and 6.2.14), in every Valkey (valkey@7.2.4).
  'geo.distance-same-lon-shortcut': { redis: '7.0.6', valkey: '7.2.0' },
  // ... and from valkey@9.0.0 geohash_helper.c:298-300 when
  // `fabs(sin(dlon / 2)) <= 1e-15` (valkey@8.1.0 still compares with 0.0).
  'geo.distance-lon-epsilon': { valkey: '9.0.0' },
  // GEORADIUSBYMEMBER / GEOSEARCH FROMMEMBER on a member the key lacks:
  // `member <name> does not exist` from valkey@9.0.0 geo.c:129; Redis through
  // 8.0 and valkey@8.1.0 geo.c:539 say `could not decode requested zset member`.
  'geo.missing-member-wording': { valkey: '9.0.0' },
  // A small sorted set (a listpack) stores an integral score as a listpack
  // integer (`double2ll`, redis@7.0.15 t_zset.c:1028-1053 zzlInsertAt), so a
  // score of -0 reads back as 0. Redis 6.2's ziplist stores d2string()'s text,
  // `-0`, and keeps the sign (redis@6.2.14 t_zset.c:1034-1055). A skiplist
  // keeps -0 on every version (#512).
  'zset.listpack-integer-scores': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.2 / Valkey 7.2: ZADD hands its pair count to zsetTypeCreate() /
  // zsetTypeMaybeConvert() (redis@7.2.4 t_zset.c:1794-1797), so a ZADD of more
  // pairs than zset-max-listpack-entries makes a skiplist up front, duplicate
  // members included; 6.2 / 7.0 decide member by member (redis@7.0.15
  // t_zset.c:1747) (#512).
  'zset.add-size-hint': { redis: '7.2.0', valkey: '7.2.0' },
  // Valkey 8.0 also hands ZADD's longest member to both (valkey@8.0.0
  // t_zset.c:1805-1808), where Redis passes the first member's length on
  // creation only (redis@8.0.0 t_zset.c:1841-1844) and valkey@7.2.5 the same
  // as Redis (#512).
  'zset.add-longest-member-hint': { valkey: '8.0.0' },
  // ZRANGESTORE BYSCORE / BYLEX starts its result with an unknown length
  // (-1). Redis 7.2.0-7.2.4 and Valkey 7.2.0-7.2.5 hand it to
  // `zsetTypeCreate()` as a `size_t` (redis@7.2.4 t_zset.c:3004), so the
  // result is always a skiplist; before (redis@7.0.15 t_zset.c:2955-2958) and
  // after (redis@7.2.5 t_zset.c:3005, valkey@7.2.6 t_zset.c:3005) it is a
  // listpack that converts at the 129th member. A window: from the first gate
  // until the second (#512).
  'zset.rangestore-unknown-length-skiplist': {
    redis: '7.2.0',
    valkey: '7.2.0',
  },
  'zset.rangestore-unknown-length-listpack': {
    redis: '7.2.5',
    valkey: '7.2.6',
  },
  // Redis 7.0.0 reads the ZPOPMIN / ZPOPMAX count with
  // `getPositiveLongFromObjectOrReply` (redis@7.0.0 t_zset.c:3960): a bad or
  // negative count answers `value is out of range, must be positive`, and a
  // count of 0 replies after the type check. 6.2 used
  // `getLongFromObjectOrReply` (the integer error) and answered an empty
  // array for any count <= 0 before the type check (redis@6.2.14
  // t_zset.c:3840-3847). Checked against redis-server 6.2.14, 7.0.15, 7.2.4,
  // 7.4.4, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0 (#610).
  'zset.pop-count-positive': { redis: '7.0.0', valkey: '7.2.0' },
  // `BITCOUNT key start` (no end, which defaults to the last byte), and the
  // BYTE|BIT unit read before the end, so `BITCOUNT s 0 BIT x` is a syntax
  // error rather than a bad end (valkey@8.0.0 bitops.c:798-823). Redis, at
  // every version, takes only `start end` and reads the end first. Checked
  // against redis-server 6.2.14 - 8.0.0 and valkey-server 8.0.0, 9.0.0 (#643).
  'bitcount.start-only': { valkey: '8.0.0' },
  // ZSCAN ... NOSCORES returns members only; SCAN / SSCAN / HSCAN answer
  // `NOSCORES option can only be used in ZSCAN` (valkey@8.0.0:src/db.c:
  // 1040-1046). Redis through 8.0.0 has no such option (`syntax error`).
  // Checked against redis-server 6.2.14 - 8.0.0 and valkey-server 8.0.0, 8.1
  // and 9.0.0 (#642).
  'zscan.noscores': { valkey: '8.0.0' },
  // SCAN ... TYPE <name> answers `unknown type name '<name>'` for a name no
  // type has (valkey@8.0.0:src/db.c:1024-1031). Redis through 8.0.0 and
  // valkey 7.2.4 keep that check commented out (redis@8.0.0:src/db.c:
  // 1247-1251) and scan for a type no key has: an empty scan. Checked against
  // the same servers as above (#642).
  'scan.type-unknown-error': { valkey: '8.0.0' },
  // DUMP / RESTORE payloads end with the server's RDB_VERSION (rdb.h): 9 on
  // redis 6.2, 10 from 7.0 (listpack hashes, sorted sets and list nodes
  // replace ziplists), 11 from 7.2 (listpack sets and lists, stream type
  // 21; Valkey 7.2 / 8.0 keep 11), 12 from Redis 7.4 (hash field TTL types
  // 24 / 25) and 80 on Valkey 9.0 (hash field expiry type 22; it accepts
  // payload versions 1-11 and 80 only, valkey@9.0.0 rdb.c:84-93). Checked
  // with DUMP against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 8.0.0, 9.0.0 (#202).
  'rdb.version-10': { redis: '7.0.0', valkey: '7.2.0' },
  'rdb.version-11': { redis: '7.2.0', valkey: '7.2.0' },
  'rdb.version-12': { redis: '7.4.0' },
  'rdb.version-80': { valkey: '9.0.0' },
  // A list element larger than the node size limit (8 KB at the default
  // list-max-listpack-size -2) goes into a quicklist node of its own, a
  // PLAIN node holding the bare element (`isLargeElement()`, redis@7.4.4
  // quicklist.c:508-514); before, only elements of 1 GB and more did, and a
  // large element got a one-entry listpack node. DUMP shows the node
  // container. Checked against redis-server 7.2.4, 7.4.4 and valkey-server
  // 8.0.0 (#202).
  'list.large-element-plain-node': { redis: '7.4.0', valkey: '8.0.0' },
  // Patch releases mark the key specs of XREAD / XREADGROUP (the STREAMS
  // keyword) and GEORADIUS / GEORADIUSBYMEMBER (STORE, STOREDIST) `incomplete`
  // with a `notes` entry (redis@7.4.11:src/commands/xread.json): COMMAND INFO
  // shows both, and COMMAND GETKEYS falls back to xreadGetKeys /
  // georadiusGetKeys, so `XREAD STREAMS a b 0` answers `Invalid arguments
  // specified for command` and the last of repeated STOREs is the
  // destination (redis@7.4.11:src/db.c:2228-2232). Backported per branch:
  // 7.2.16, 7.4.11, 8.2.9, 8.4.6, 8.6.6, 8.8.2 and 8.10.0; never to 7.0 or
  // 8.0 (8.0.6 is the last 8.0). Probed on redis-server 7.2.15 / 7.2.16,
  // 7.4.10 / 7.4.11, 8.0.5 / 8.0.6, 8.2.8 / 8.2.9 / 8.2.10 and 8.4.5 / 8.4.6;
  // 8.6 to 8.10 from the tagged source. Valkey 7.2.15 has none (#521).
  'command.incomplete-stream-geo-key-specs': {
    redis: ['7.2.16', '7.4.11', '8.2.9', '8.4.6', '8.6.6', '8.8.2', '8.10.0'],
  },
  // Valkey patch releases check that a CR in a header line is followed by an
  // LF, and that a bulk payload is followed by CRLF, refusing with `Protocol
  // error: invalid CRLF in request` and closing (valkey@7.2.14:src/
  // networking.c:2311,2372,2431; valkey@9.0.5:src/networking.c:3699,3783,
  // 3843). Redis and the Valkey x.0.0 releases skip those bytes unread.
  // Backported per branch: 7.2.14, 8.0.8, 8.1.8, 9.0.5 and 9.1.0. Probed on
  // valkey-server 7.2.13 / 7.2.14, 8.0.7 / 8.0.10, 8.1.7 / 8.1.8 and
  // 9.0.4 / 9.0.5; 8.0.8 from the tagged source (#521).
  'protocol.strict-crlf': {
    valkey: ['7.2.14', '8.0.8', '8.1.8', '9.0.5', '9.1.0'],
  },
  // ZUNION / ZINTER / ZDIFF (and their STORE forms) with numkeys <= 0: 7.0
  // quotes the full command name, `at least 1 input key is needed for
  // 'zunionstore' command` (redis@7.0.0 t_zset.c:2550, valkey@8.0.0
  // t_zset.c:2563); 6.2 says `... needed for zunionstore` (redis@6.2.14
  // t_zset.c:2595). Probed on redis-server 6.2.14 (#522).
  'zset.numkeys-quoted-wording': { redis: '7.0.0', valkey: '7.2.0' },
  // HELLO before AUTH on a password-protected server: 7.2 names the protocol
  // argument, `... otherwise the HELLO <proto> AUTH <user> <pass> option ...`
  // (redis@7.2.0 networking.c:3589, valkey@8.0.0 networking.c:4086); 6.2 and
  // 7.0 say `HELLO AUTH <user> <pass>` (redis@6.2.14 networking.c:3081,
  // redis@7.0.15 networking.c:3503). Probed on redis-server 6.2.14 and 7.0.15
  // (#522).
  'hello.noauth-proto-wording': { redis: '7.2.0', valkey: '7.2.0' },
  // GEORADIUS / GEORADIUSBYMEMBER's STORE and STOREDIST key specs are
  // `variable_flags` on Valkey patch releases from 97f11983f (valkey@8.0.11:
  // src/commands/georadius.json), so COMMAND GETKEYS asks georadiusGetKeys,
  // which takes the last STORE / STOREDIST as the one destination
  // (valkey@8.0.11:src/db.c:2549-2584). Earlier releases read both key specs:
  // `... STORE a STOREDIST b` answers `k a b`. Backported per branch: 7.2.15,
  // 8.0.11, 8.1.10, 9.0.6 and 9.1.2. Probed on valkey-server 8.0.0 - 8.0.12
  // and 9.0.0 - 9.0.7 (#522).
  'command.georadius-variable-flags': {
    valkey: ['7.2.15', '8.0.11', '8.1.10', '9.0.6', '9.1.2'],
  },
  // CLIENT INFO / LIST `multi=` on Valkey 8.1+ reads `mstate ? count : -1`
  // (valkey@8.1.0:src/networking.c:3415, valkey@9.0.0:src/networking.c:4259):
  // the multi state is allocated by the first MULTI or WATCH and kept until
  // the client is freed (valkey@9.0.6:src/multi.c:35-60, 132, 490), so such
  // a client shows `multi=0` once its transaction is over. Valkey 8.0 and
  // Redis read the MULTI flag (valkey@8.0.12:src/networking.c:3432): `-1`.
  // Probed on valkey-server 8.0.0 / 8.0.12, 8.1.0 and 9.0.0 - 9.0.7 (#522).
  'client.info-multi-lazy-state': { valkey: '8.1.0' },
  // Valkey 8.1's inline parser (sdsparsearg) uses -1 as its "no byte"
  // sentinel and reads the line through a signed `char`, so every raw 0xFF
  // byte of an inline request is dropped, quoted or not; a `\xff` escape
  // still gives one (valkey@9.0.6:src/sds.c:1055,1076,1088,1099,1102).
  // Probed on valkey-server 8.1.0, 8.1.11, 9.0.0 - 9.0.7 and 9.1.3: `ECHO
  // \xe9\xff` answers `$1\r\n\xe9\r\n`; 8.0 and Redis keep the byte (#522).
  'protocol.inline-drops-0xff': { valkey: '8.1.0' },
  // HELLO ... SETNAME <name> on a client not yet authenticated: 7.2 collects
  // the name and sets it only after the NOAUTH check (redis@7.2.0:src/
  // networking.c:3546-3600), so a refused HELLO leaves the name unset; 6.2 and
  // 7.0 set it while parsing the options, before that check (redis@7.0.15:src/
  // networking.c:3491-3507), so the name sticks. AUTH runs after the last
  // option too, so an invalid name or option comes before WRONGPASS. Probed on
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 9.0.0 with --requirepass (#522, #668).
  'hello.setname-after-auth': { redis: '7.2.0', valkey: '7.2.0' },
  // A sync FLUSHDB / FLUSHALL (no ASYNC, outside MULTI and scripts) runs as a
  // blocking async flush on Redis 7.4+, replying `+OK` only once the
  // background job is done (redis@7.4.0:src/db.c:730-763; absent in 7.2.4 and
  // Valkey), so a tracking client's own flush invalidation is written before
  // the `+OK` instead of after. Probed on redis-server 7.4.4 and 8.0.0 (#252).
  'client.tracking-sync-flush-push-first': { redis: '7.4.0' },
  // A readonly command run from a script makes a tracking client remember the
  // command's own keys on Redis 7.2+ (redis@7.2.0:src/server.c:3664); 6.2 and
  // 7.0 remember the keys the script declared instead (redis@7.0.15:src/
  // server.c:3515-3529, redis@6.2.14:src/server.c:3918-3928). Probed on
  // redis-server 6.2.14, 7.0.15, 7.2.4, 8.0.0 and valkey-server 9.0.0 (#252).
  'client.tracking-script-command-keys': { redis: '7.2.0', valkey: '7.2.0' },
  // MIGRATE to a host that never answers the connect: from Redis 7.4 / Valkey
  // 8.0 the blocking connect fails on its timeout (`return C_ERR`, redis@7.4.0:
  // src/socket.c:343), so the reply is `-IOERR error or timeout connecting to
  // the client`. Before, the timed-out connect counted as connected and the
  // write timed out next: `... writing to target instance` (redis 7.2.x, Valkey
  // 7.2.x socket.c:362). Probed on redis-server 6.2.14, 7.2.4, 7.4.4, 8.0.0 and
  // Valkey 8.0.0 / 9.0.0 (#205).
  'migrate.connect-timeout-error': { redis: '7.4.0', valkey: '8.0.0' },
  // LSET passes its `long` index on as a C `int` from redis@7.2.0 t_list.c
  // (`listTypeReplaceAtIndex(robj *o, int index, ...)`), so it is truncated
  // to 32 bits: `LSET l 4294967296 x` sets element 0. redis@7.0.15 keeps the
  // long (`quicklistReplaceAtIndex(ql, long index)`): index out of range.
  // Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 8.0.0, 9.0.0 (#704).
  'lset.int-index': { redis: '7.2.0', valkey: '7.2.0' },
  // LREM reads its count with `getRangeLongFromObjectOrReply(-LONG_MAX,
  // LONG_MAX)` from redis@7.4.0 t_list.c:1040 and valkey@8.0.0 t_list.c:1029:
  // -9223372036854775808 is out of range. redis@7.2.4 and valkey@7.2.5
  // t_list.c:1063 take it and remove every match (#704).
  'lrem.count-range-check': { redis: '7.4.0', valkey: '8.0.0' },
  // Redis 7.2 / Valkey 7.2: hashTypeTryConversion() counts the pairs HSET was
  // given (redis@7.2.0 t_hash.c:46-54), so an HSET of more pairs than
  // hash-max-listpack-entries makes a hashtable up front, duplicate fields
  // included; 6.2 / 7.0 look at the resulting size only (redis@7.0.15
  // t_hash.c:40-58). Probed with OBJECT ENCODING on redis-server 6.2.14,
  // 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#657).
  'hash.encoding-size-hint': { redis: '7.2.0', valkey: '7.2.0' },
  // Redis 7.0: hashTypeSet() checks the field and value lengths itself
  // (redis@7.0.0 t_hash.c:193-199), so HINCRBY / HINCRBYFLOAT of a field over
  // hash-max-listpack-value converts the hash; on 6.2 it stays a ziplist
  // (redis@6.2.14 t_hash.c:207-240). HSETNX on 6.2 converts before it looks
  // for the field (t_hash.c:646), from 7.0 only when it writes. Same probes
  // (#657).
  'hash.write-length-check': { redis: '7.0.0', valkey: '7.2.0' },
  // Valkey 9.0 has no listpack form for field TTLs: HEXPIRE, HGETEX and HSETEX
  // setting a future one make the hash a hashtable (valkey@9.0.0
  // t_hash.c:338, 451), where Redis 7.4+ keeps a `listpackex`. Probed on
  // redis-server 7.4.4, 8.0.0 and valkey-server 9.0.0 (#657).
  'hash.field-ttl-hashtable': { valkey: '9.0.0' },
  // BITCOUNT / BITPOS read their range before they look the key up
  // (redis@7.4.0 bitops.c:785-800, valkey@8.0.0 bitops.c:798-816, 903-921).
  // Before, a missing or wrong-type key answers first, whatever the range
  // (redis@7.2.4 bitops.c:805-817, 898-903). Checked against redis-server
  // 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#658).
  'bitmap.range-before-lookup': { redis: '7.4.0', valkey: '8.0.0' },
  // A SETBIT or BITFIELD that changes nothing neither dirties a WATCH nor
  // publishes `setbit` (redis@7.0.0; redis@7.0.15 bitops.c:564, 1177, 1209).
  // 6.2 signals every one, a FAILed overflow included (redis@6.2.14
  // bitops.c:556-562, 1115). Same servers (#703).
  'bitmap.noop-write-unsignalled': { redis: '7.0.0', valkey: '7.2.0' },
  // Redis 7.2 / Valkey 7.2 re-execute a blocked command when one of its keys is
  // ready (redis@7.2.0 blocked.c, `unblockClientOnKey`). Before, the client is
  // served straight from the ready key (redis@7.0.15 blocked.c:402-511,
  // redis@6.2.14 blocked.c:386-489), so BLPOP and the other list and sorted set
  // commands pop from that key, not from the first of theirs that holds
  // something (#708), and XREAD / XREADGROUP answer from that one
  // key, with an empty array when its new entries are already gone, and a lost
  // group is `-NOGROUP the consumer group this client was blocked on no longer
  // exists`. Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 8.0.0, 9.0.0 (#701).
  'blocking.reexecute-on-wake': { redis: '7.2.0', valkey: '7.2.0' },
  // Redis 7.0 unblocks XREADGROUP with `-UNBLOCKED the stream key no longer
  // exists` once its key is deleted or overwritten (redis@7.0.0 blocked.c:591);
  // 6.2 keeps it blocked. Read only without `blocking.reexecute-on-wake`: from
  // 7.2 the re-executed command answers NOGROUP or WRONGTYPE. Same probes
  // (#701).
  'xreadgroup.unblocked-error': { redis: '7.0.0', valkey: '7.2.0' },
  // From Redis 7.2 / Valkey 7.2 XSETID refuses an id below the stream's
  // max-deleted-entry-id (redis@7.2.0 t_stream.c:2779; absent in 7.0.15). Same
  // probes (#701).
  'xsetid.max-deleted-check': { redis: '7.2.0', valkey: '7.2.0' },
  // A glob with more than 1000 runs of `*` before its end matches nothing: a
  // patch release limited the recursion of `stringmatchlen()` in each branch
  // (redis@7.4.4 util.c:61; absent in 6.2.15, 7.0.15, 7.2.5, 7.4.0 and valkey
  // 7.2.6, 8.0.0). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
  // and valkey-server 8.0.0, 9.0.0 (#692).
  'glob.nesting-limit': {
    redis: ['6.2.16', '7.2.6', '7.4.1'],
    valkey: ['7.2.7', '8.0.1'],
  },
  // WATCH remembers a key already past its deadline, so its removal does not
  // abort EXEC (`wk->expired`, redis@7.0.0 multi.c:295, 339, 364-373, valkey@7.2.4
  // multi.c:325); 6.2 aborts (absent from redis@6.2.24). Checked against
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 9.0.0 (#699).
  'watch.ignores-expired-key': { redis: '7.0.0', valkey: '7.2.0' },
  // The errors of `redis.register_function` name it `server.register_function`
  // from Valkey 8.0 on (valkey@8.0.0 function_lua.c:277-401); Valkey 7.2 still
  // says `redis.` (valkey@7.2.5). Probed on redis-server 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0 (#693).
  'function.register-server-wording': { valkey: '8.0.0' },
  // Valkey 8.1 checks the names a library registered once it has run, not as
  // it registers them, so a bad or repeated one is not an `Error registering
  // functions: ERR ...`, and a bad one reads `Function names can only contain
  // ...` instead of `Library names ...` (valkey@8.1.0 functions.c:1028-1037).
  // Same probes (#693).
  'function.names-checked-after-load': { valkey: '8.1.0' },
  // EXEC of a queue with a pub/sub command is routed as a shard one itself, so a
  // replica serves it and its channels are not looked up as keys of a slot
  // open for resharding: `pubsubshard_included` counts the queue from redis
  // 7.4.0 (cluster.c:1009-1014) and valkey 8.0.0 (cluster.c:1019). Redis 7.0 /
  // 7.2 and valkey 7.2 (cluster.c:7285) look at EXEC only: MOVED, ASK. Probed
  // on 3-node clusters of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey
  // 8.0.0, 9.0.0 (#696).
  'cluster.exec-shard-pubsub': { redis: '7.4.0', valkey: '8.0.0' },
  // The same redis change counts the commands that publish to or subscribe
  // channels, which leaves SUNSUBSCRIBE out: its channels are routed like keys
  // (a replica answers MOVED without READONLY, a migrating slot ASK). Valkey
  // goes by the command's pubsub flag, which SUNSUBSCRIBE has. Same probes
  // (#696).
  'cluster.sunsubscribe-routed-as-key': { redis: '7.4.0' },
  // CLIENT LIST takes the filters of CLIENT KILL, combined and with ID as a set
  // (valkey@8.1.0 networking.c:3797); before, TYPE with one value or ID with a
  // list, an id that is no integer being `Invalid client ID`. Probed on
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 8.1.0, 9.0.0 (#714).
  'client.list.kill-filters': { valkey: '8.1.0' },
  // INFO's `# Latencystats` (redis@7.0.0 server.c; absent from 6.2.14), and
  // `# Threads` and `# Keysizes`, which are in the default selection of Redis
  // 8.0 (redis@8.0.0 server.c:6036) and in no Valkey. Same probes (#714).
  'info.latencystats': { redis: '7.0.0', valkey: '7.2.0' },
  'info.redis8-sections': { redis: '8.0.0' },
  // Valkey 9.0 has its own hash field TTL commands. A field takes any int64 of
  // milliseconds, and a time below 0 is `invalid expire time in '...' command`
  // (valkey@9.0.0 expire.c:717); Redis stops at 2^46 - 1 ms (redis@8.0.0
  // t_hash.c:29, 2221-2233). Probed on redis-server 7.4.4, 8.0.0 and
  // valkey-server 9.0.0 (#665).
  'hash.field-expire-int64': { valkey: '9.0.0' },
  // HTTL and HEXPIRETIME round to the nearest second, where Redis rounds up,
  // and they and their millisecond forms read numfields before they look the
  // key up, whatever stands for FIELDS (valkey@9.0.0 t_hash.c:1826, redis@8.0.0
  // t_hash.c:3554). Same probes (#651).
  'hash.field-ttl-nearest-second': { valkey: '9.0.0' },
  'hash.field-ttl-count-first': { valkey: '9.0.0' },
  // HSETEX reads its options with the parser of SET (valkey@9.0.0
  // t_hash.c:1194, server.c:7454): a bad or conflicting one is a syntax error,
  // and one given twice is taken. Same probes (#651).
  'hsetex.extended-args': { valkey: '9.0.0' },
  // A client that has not authenticated gets NOAUTH before the lookup errors
  // (unknown command or subcommand, arity) from valkey@9.0.0 server.c:4218;
  // redis@7.0.15 server.c:3709-3760 and valkey 8.0 look the command up first.
  // Probed with --requirepass on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0 and valkey-server 8.0.0, 9.0.0 (#649).
  'auth.before-command-lookup': { valkey: '9.0.0' },
  // PFMERGE and a PFCOUNT of several keys refuse a sparse HyperLogLog with VAL
  // opcodes after its last register (INVALIDOBJ), which `hllMerge` and
  // `hllSparseToDense` used to ignore: a check of the CVE-2025-32023 patch
  // releases (valkey@9.0.0 hyperloglog.c:617-682, 1361-1408; absent in the
  // release before each of these, and never in 7.0). Probed on redis-server
  // 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#664).
  'hyperloglog.overflow-check': {
    redis: ['6.2.19', '7.2.10', '7.4.5', '8.0.3'],
    valkey: ['7.2.10', '8.0.4', '8.1.3'],
  },
  // A push for a connection whose close is pending because CLIENT REPLY dropped
  // the QUIT (or self CLIENT KILL) reply: the message is lost on every version,
  // and Redis then closes, its write handler finding nothing to write
  // (redis@7.2.4 networking.c:2000). Valkey leaves it open. Probed on
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 9.0.0 (#760).
  'client.pending-close-ignores-pushes': { valkey: '8.0.0' },
  // XADD takes `<ms>-*`: `streamGenericParseIDOrReply` got `seq_given` in 7.0
  // (redis@7.0.15 t_stream.c:1864-1929; absent in 6.2.14, where the `*` is an
  // invalid sequence number). Probed on redis-server 6.2.14, 7.0.15, 7.2.4,
  // 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#735).
  'xadd.auto-seq-id': { redis: '7.0.0', valkey: '7.2.0' },
  // EXEC looks up the keys queued ahead of the first command that publishes or
  // subscribes, as redis finds it while it walks the queue (redis@8.0.0
  // cluster.c:1135-1208, 7.4.4: 1009-1027): `GET k; PUBLISH c m` on a migrating
  // slot is ASK, `PUBLISH c m; GET k` served. Valkey reads the flags of the
  // whole queue first (valkey@8.0.0 cluster.c:1019). Probed on 3-node clusters
  // of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0 (#766).
  'cluster.exec-pubsub-in-queue-order': { redis: '7.4.0' },
  // SCRIPT LOAD and SCRIPT FLUSH are not propagated, nor are the scripts part
  // of a resync, since Redis 7.0 (eval.c has no `forceCommandPropagation`;
  // redis@6.2.14 scripting.c:1909-1939, rdb.c:1304). This and the next three
  // were probed on a master and its replica: redis 6.2.14, 7.0.15, 7.2.4,
  // 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0 (#763, #752).
  'script.load-stays-on-node': { redis: '7.0.0', valkey: '7.2.0' },
  // SPOP with a count is propagated as SREMs of up to 1024 members
  // (redis@7.2.0 t_set.c:811); before, as one per member (redis@7.0.15
  // t_set.c:504-581).
  'spop.srem-batches': { redis: '7.2.0', valkey: '7.2.0' },
  // Every XREADGROUP that delivers propagates the group's last id and
  // entries-read, as XGROUP SETID (redis@7.4.0 t_stream.c:1701, valkey@8.0.0
  // t_stream.c:1694); before, only with NOACK (redis@7.2.11 t_stream.c:1730,
  // valkey@7.2.11 :1718).
  'xreadgroup.propagates-group-id': { redis: '7.4.0', valkey: '8.0.0' },
  // Hash fields that expire, or get a time already past, are propagated as one
  // HDEL (valkey@9.0.0 t_hash.c:1258, 1424, 1669), not one per field
  // (redis@7.4.0 t_hash.c:2865).
  'hash.expired-fields-one-hdel': { valkey: '9.0.0' },
  // RESET runs before AUTH: it got the `no-auth` flag in 7.0
  // (redis@7.0.0 commands.c:7142; absent in redis@6.2.14 server.c:1105, where
  // it is NOAUTH). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
  // and valkey-server 8.0.0, 9.0.0 (#778).
  'reset.no-auth': { redis: '7.0.0', valkey: '7.2.0' },
  // HPERSIST, the HEXPIRE family and HGETEX check their arguments before the
  // key's type, with wording and options of their own (valkey@9.0.0
  // t_hash.c:1376, 1633, 1764); Redis checks the type first (redis@8.0.0
  // t_hash.c:2788, 3883). Probed on redis-server 7.4.4, 8.0.0 and valkey-server
  // 9.0.0, like the next one (#780).
  'hash.field-args-first': { valkey: '9.0.0' },
  // MONITOR never shows a command CLIENT PAUSE postponed, once it runs
  // (`CMD_CALL_REPROCESSING`, redis@7.2.0 server.c:3837, 4159, 3580; absent in
  // 7.0.15), until `call()` checks `CLIENT_REEXECUTING_COMMAND` instead, set
  // only for a command unblocked on its keys (redis@7.4.6 server.c:3540,
  // 8.0.4: 3650, never in 7.2; valkey@7.2.10 server.c:3489, 8.0.5: 3501,
  // 8.1.2: 3703). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.2.17, 7.4.4,
  // 7.4.5, 7.4.6, 8.0.0, 8.0.3, 8.0.4, 8.0.6 and valkey-server 7.2.9, 7.2.10,
  // 8.0.0, 8.0.4, 8.0.5, 8.1.1, 8.1.2, 9.0.0 (#776).
  'monitor.skips-postponed': { redis: '7.2.0', valkey: '7.2.0' },
  'monitor.skips-postponed-fixed': {
    redis: ['7.4.6', '8.0.4'],
    valkey: ['7.2.10', '8.0.5', '8.1.2'],
  },
  // A key and its expire time are stored in the value's object, so a string is
  // `embstr` only when it fits 64 bytes with them, and an integer is never a
  // shared object (valkey@8.1.0 object.c, valkey@9.0.0 object.c:234, 296).
  // Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 8.0.0, 8.1.0, 9.0.0 (#117).
  'object.embedded-key': { valkey: '8.1.0' },
  // CLIENT UNBLOCK reads its reason only when it is the last argument and
  // ignores it, and the rest, otherwise (valkey@9.0.0 networking.c:5232);
  // before, more than one is a syntax error. Probed on redis-server 6.2.14,
  // 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0 (#725).
  'client.unblock-extra-args': { valkey: '8.1.0' },
  // DEBUG runs only as `enable-debug-command` allows (redis@7.0.0
  // server.c:3611; 6.2 has no such option). This and the next two were probed
  // on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
  // 7.2.11, 8.0.0, 9.0.0 (#119).
  'command.protected-debug': { redis: '7.0.0', valkey: '7.2.0' },
  // DEBUG RELOAD's load failure ends in `, check server logs.`
  // (redis@7.2.0 debug.c:576, absent in 7.0.15 debug.c:574).
  'debug.reload-error-check-logs': { redis: '7.2.0', valkey: '7.2.0' },
  // DEBUG OBJECT takes a second argument, FAST, and reports the LFU fields
  // (valkey@8.0.0 debug.c:609-664, absent in valkey@7.2.11 debug.c:612).
  'debug.object-fast': { valkey: '8.0.0' },
  // SHUTDOWN SAFE (valkey@9.0.0 db.c:1396); a syntax error before. Probed on
  // valkey-server 8.0.0, 9.0.0 (#655).
  'shutdown.safe': { valkey: '9.0.0' },
  // BGSAVE CANCEL (valkey@8.1.0 rdb.c:3744); a syntax error before. Probed on
  // valkey-server 8.0.0, 8.1.0, 9.0.0 (#216).
  'bgsave.cancel': { valkey: '8.1.0' },
  // BGSAVE and BGREWRITEAOF inside EXEC are scheduled to run after it
  // (`server.in_exec`, redis@7.0.0 rdb.c:3508, aof.c:2432); 6.2 forks there
  // and then. Probed on redis-server 6.2.14, 7.0.15 and valkey-server 9.0.0
  // (#216).
  'persistence.scheduled-in-exec': { redis: '7.0.0', valkey: '7.2.0' },
  // CONFIG SET io-threads (valkey@9.0.0 config.c:3306); immutable before, and
  // on every Redis. Probed, like the two below, on redis-server 6.2.14, 7.0.15,
  // 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#648).
  'config.io-threads-dynamic': { valkey: '9.0.0' },
  // io-threads-do-reads: `yes` by default (valkey@8.0.0 config.c:3061; `no` in
  // valkey@7.2.4:3054), then only a deprecated name that CONFIG does not know
  // (redis@8.0.0 config.c:437, valkey@8.1.0:446).
  'config.io-threads-do-reads-on': { valkey: '8.0.0' },
  'config.io-threads-do-reads-removed': { redis: '8.0.0', valkey: '8.1.0' },
  // availability-zone (valkey@8.0.0 config.c:3145), which HELLO reports from
  // 8.1 (valkey@8.1.0 networking.c:4357). Probed on valkey-server 8.0.0, 8.1.0,
  // 9.0.0 (#653).
  'config.availability-zone': { valkey: '8.0.0' },
  'hello.availability-zone': { valkey: '8.1.0' },
  // REPLICAOF takes a port of 0..65535, else `Invalid master port`
  // (redis@7.0.0 replication.c:3077); any integer before (redis@6.2.14:2786).
  // This and the next three were probed on redis-server 6.2.14, 7.0.15, 7.2.4,
  // 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#120, #340).
  'replicaof.port-range': { redis: '7.0.0', valkey: '7.2.0' },
  // The offset WAIT waits for moves only with a command that replicated
  // something (redis@7.2.0 server.c:3683); with every command before
  // (redis@7.0.15 server.c:4021).
  'replication.client-offset-of-writes': { redis: '7.2.0', valkey: '7.2.0' },
  // INFO replication's replicas_waiting_psync, replicas_repl_buffer_* and
  // `type=replica` (valkey@8.0.0 server.c:5803, 5864, 5875), a 10mb backlog
  // (config.c:3230), and WAIT's refusal on a replica without `since Redis 4.0`
  // (replication.c:4321); none of them in valkey@7.2.4.
  'replication.valkey8': { valkey: '8.0.0' },
  // INFO replication's replica_full_sync_buffer_* (redis@8.0.0 server.c:6176,
  // absent in 7.4.4).
  'info.replica-full-sync-buffer': { redis: '8.0.0' },
  // MEMORY HELP: 6.2 lacks a comma after `MALLOC-STATS`, so its description is
  // on the same line, and does not say what SAMPLES 0 means (redis@6.2.24
  // object.c:1319, redis@7.0.0:1491). Probed, like the MEMORY STATS fields, on
  // redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 8.1.0, 9.0.0 (#336).
  'help.memory-redis7-text': { redis: '7.0.0', valkey: '7.2.0' },
  // MEMORY STATS (`memoryCommand()`, object.c). 7.0 added `cluster.links`,
  // `functions.caches` and, per database, `overhead.hashtable.slot-to-keys`,
  // which 7.4 and Valkey 8.0 dropped as they added `overhead.db.hashtable.*`,
  // `db.dict.rehashing.count` and `allocator.muzzy`. Redis 8.0 added
  // `replica.fullsync.buffer` and `script.VMs`, Valkey 9.0
  // `cluster.slot_import` and `cluster.slot_export`.
  'memory.stats-redis7-fields': { redis: '7.0.0', valkey: '7.2.0' },
  'memory.stats-redis74-fields': { redis: '7.4.0', valkey: '8.0.0' },
  'memory.stats-redis8-fields': { redis: '8.0.0' },
  'memory.stats-slot-migration-fields': { valkey: '9.0.0' },
  // LATENCY HISTOGRAM and its HELP entry (redis@7.0.0 latency.c:743).
  'latency.histogram': { redis: '7.0.0', valkey: '7.2.0' },
  // Where LATENCY DOCTOR, which finds monitoring disabled, sends the reader:
  // Redis 8.0 has a new URL (redis@8.0.0 latency.c:207), Valkey 8.0 names
  // Valkey and gives none (valkey@8.0.0 latency.c:219; valkey@7.2.4:227 is
  // still Redis'). Probed, like LOLWUT below, on redis-server 6.2.14, 7.0.15,
  // 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0 (#337).
  'latency.doctor-redis8-url': { redis: '8.0.0' },
  'latency.doctor-valkey-text': { valkey: '8.0.0' },
  // LOLWUT 9, and every LOLWUT says Valkey instead of Redis (valkey@9.0.0
  // lolwut.c:46-79; valkey@8.1.0 has neither) (#338).
  'lolwut.valkey9': { valkey: '9.0.0' },
  // LOLWUT 8, a poem, came in a patch release (redis@8.0.2 lolwut.c:58; 8.0.1
  // has none, nor has any Valkey). From 8.4 the server version ends it
  // (redis@8.4.0 lolwut8.c:173). Probed on redis-server 8.0.1, 8.0.6 and
  // 8.4.0 (#338).
  'lolwut.redis8': { redis: '8.0.2' },
  'lolwut.redis8-signature': { redis: '8.4.0' },
  // SCRIPT SHOW (valkey@8.0.0 eval.c:741); no Redis has it (#644).
  'script.show': { valkey: '8.0.0' },
  // The CLIENT LIST / CLIENT KILL filters NAME, IDLE, FLAGS, DB, IP, LIB-NAME,
  // LIB-VER and CAPA, and the NOT-* forms (valkey@9.0.0 networking.c:4458;
  // valkey@8.1.0 has none) (#647).
  'client.valkey90-filters': { valkey: '9.0.0' },
  // CLUSTER SLOT-STATS and `cluster-slot-stats-enabled` (valkey@8.0.0
  // cluster_slot_stats.c, config.c). Redis 8.2 has a SLOT-STATS too, not
  // checked. Probed, like the next two, on valkey 8.0.0 and 9.0.0 clusters of
  // one and two nodes (#652).
  'cluster.slot-stats': { valkey: '8.0.0' },
  // CLUSTER FLUSHSLOT (valkey@9.0.0 cluster.c:1613).
  'cluster.flushslot': { valkey: '9.0.0' },
  // CLUSTER REPLICATE NO ONE (valkey@9.0.0 cluster_legacy.c:7691).
  'cluster.replicate-no-one': { valkey: '9.0.0' },
  // GEOSEARCH / GEOSEARCHSTORE BYPOLYGON, and its name in the error for a
  // missing BY clause (valkey@9.0.0 geo.c:645-693; valkey@8.0.0 and every
  // Redis answer `syntax error`) (#646).
  'geosearch.bypolygon': { valkey: '9.0.0' },
  // PFDEBUG SIMD ON | OFF (redis@8.0.0 hyperloglog.c:1761, valkey@8.1.0;
  // redis@7.4.4 and valkey@8.0.0 take SIMD for an unknown subcommand and its
  // argument for the key) (#345).
  'pfdebug.simd': { redis: '8.0.0', valkey: '8.1.0' },
  // PFDEBUG has arity 3 and documented arguments (redis@7.0.1
  // commands/pfdebug.json; redis@7.0.0 has -3 and none) (#345).
  'pfdebug.fixed-arity': { redis: '7.0.1', valkey: '7.2.0' },
  // DUMP / RESTORE of a vector set, a value of the vectorset module Redis 8.0
  // is built with; other servers refuse the payload as `Bad data format`
  // (#347).
  'rdb.vector-sets': { redis: '8.0.0' },
  // A `redis.call` refused before it runs (unknown command, arity, noscript,
  // cluster) is an error and a rejected call in INFO, and a script that passes
  // on an error of `redis.call` does not count it again (redis@7.0.0 script.c,
  // `scriptCall`; redis@6.2.14 scripting.c:474, 592-737 count what EVAL
  // replies, and nothing for the refused call). Probed on redis-server 6.2.14,
  // 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#725).
  'info.script-refusals-counted': { redis: '7.0.0', valkey: '7.2.0' },
  // What becomes of the 129th error code of `# Errorstats`: Redis replaces them
  // all by ERRORSTATS_DISABLED (redis@7.4.0 server.c:4224-4254; not in 7.2.16),
  // Valkey counts it, from a script, as ERRORSTATS_OVERFLOW (valkey@8.0.0
  // networking.c:569; not in 7.2.11). Same probes (#725).
  'info.errorstats-disabled-when-full': { redis: '7.4.0' },
  'info.errorstats-overflow': { valkey: '8.0.0' },
  // A command that blocked and then failed is a failed call (redis@7.0.0
  // blocked.c, `had_errors` of `updateStatsOnUnblock`; not in 6.2.14). One that
  // CLIENT UNBLOCK ends with ERROR is a rejected call (valkey@8.1.0
  // blocked.c:141; failed in 8.0.0 and every Redis). Same probes (#725).
  'info.blocked-failures-counted': { redis: '7.0.0', valkey: '7.2.0' },
  'info.unblocked-rejected': { valkey: '8.1.0' },
  // SCAN with TYPE reads the type off the key it has (valkey@8.0.0 db.c:894);
  // before, and in Redis, it looks each key up, a keyspace hit (valkey@7.2.11
  // db.c:1135, redis@8.0.0 db.c:1499). Same probes (#725).
  'scan.type-without-lookup': { valkey: '8.0.0' },
  // ACL users (#342), probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0 and valkey-server 8.0.0, 9.0.0. Redis 7.0 rewrote acl.c: `(...)`
  // selectors, `%R~` / `%W~` patterns and rules for real subcommands, with
  // ACL GETUSER's patterns as one string (redis@7.0.15 acl.c:2594-2639;
  // redis@6.2.14 acl.c:1969-2036).
  'acl.selectors': { redis: '7.0.0', valkey: '7.2.0' },
  // `acl-pubsub-default`: a new user has no channels; before, all of them.
  'acl.default-resetchannels': { redis: '7.0.0', valkey: '7.2.0' },
  // A new user is flagged `sanitize-payload` (redis@7.2.0 acl.c:394; not in
  // 7.0.15).
  'acl.default-sanitize-payload': { redis: '7.2.0', valkey: '7.2.0' },
  // The command rules are kept and reported as they were given
  // (redis@7.2.0 acl.c:596-604); before, they are worked out from the
  // commands allowed (redis@7.0.15 acl.c:618-760).
  'acl.recorded-command-rules': { redis: '7.2.0', valkey: '7.2.0' },
  // `-NOPERM User <name> has no permissions ...` and the script's `ACL failure
  // in script: ...` (redis@7.2.0 acl.c:2651-2672); before, `this user ...`.
  'acl.denial-names-user': { redis: '7.2.0', valkey: '7.2.0' },
  // COMMANDLOG, which ACL rules can name though this server lacks it
  // (valkey@8.1.0 commands/commandlog.json).
  'acl.commandlog': { valkey: '8.1.0' },
  // ACL CAT, LOG, SAVE and LOAD (#343, #344), probed on the same servers. CAT
  // cuts the unknown name it echoes at 128 bytes (redis@7.0.0 acl.c:2766;
  // redis@6.2.14 acl.c:2097 has a plain `%s`).
  'acl.cat-name-limit': { redis: '7.0.0', valkey: '7.2.0' },
  // The `entry-id` and `timestamp-*` fields of a log entry (redis@7.2.0
  // acl.c:3010; not in 7.0.15).
  'acl.log-entry-ids': { redis: '7.2.0', valkey: '7.2.0' },
  // A script's refusal is `lua` always; 6.2 flags its script client
  // CLIENT_MULTI inside EXEC and once the script has called a write, and says
  // `multi` then (redis@6.2.14 acl.c:1830, scripting.c:832-843).
  'acl.log-script-context': { redis: '7.0.0', valkey: '7.2.0' },
  // `acllog-max-len 0` drops every event ahead of the search for one like it
  // (redis@7.4.0 acl.c:2660, valkey@8.0.0 acl.c:2652; not in redis 7.2.4 or
  // valkey 7.2.5).
  'acl.log-off-at-zero': { redis: '7.4.0', valkey: '8.0.0' },
  // The no-ACL-file error of SAVE and LOAD without `Redis` in it
  // (valkey@8.0.0 acl.c:2966; valkey@7.2.5 acl.c:2890 still has it).
  'acl.valkey-file-wording': { valkey: '8.0.0' },
  // CLIENT CAPA (valkey@8.0.0 networking.c:4014-4020); no Redis has it (#842).
  'client.capa': { valkey: '8.0.0' },
  // RESET turns CLIENT NO-EVICT off (redis@7.2.0 networking.c:1543); 7.0 keeps
  // it (redis@7.0.15 networking.c:1576). Probed on redis-server 7.0.15, 7.2.4,
  // 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 (#810).
  'client.reset-clears-no-evict': { redis: '7.2.0', valkey: '7.2.0' },
  // The SCAN family reads its cursor with string2ull() (redis@7.4.0 db.c:990,
  // valkey@8.0.0 db.c:933), not strtoul() (redis@7.2.4 db.c:885, valkey 7.2.5
  // alike). Probed on the pinned version of every profile (#869).
  'scan.cursor-string2ull': { redis: '7.4.0', valkey: '8.0.0' },
  // DECRBY refuses the lowest int64 before it reads the key (redis@7.0.0
  // t_string.c:647; not in redis@6.2.14 t_string.c:638) (#872).
  'decrby.min-refused': { redis: '7.0.0', valkey: '7.2.0' },
  // MOVE, and COPY to another database, are TRYAGAIN on a slot open for
  // resharding (valkey@9.0.0 cluster.c:1192-1210; not in valkey@8.1.0). Probed
  // on clusters of redis 8.0.0 and valkey 8.0.0, 9.0.0 (#807).
  'cluster.open-slot-refuses-cross-db': { valkey: '9.0.0' },
  // A slot that changes hands unsubscribes its shard subscribers on every node
  // (redis@7.2.2 cluster.c:4939 clusterDelSlot, valkey@7.2.5 cluster.c:4969),
  // those of the importing node too, which subscribed after ASKING; before, in
  // the shard that had the slot only (redis@7.0.15 cluster.c:4383-4387,
  // redis@7.2.1 cluster.c:4925). Probed on clusters of redis 7.0.15, 7.2.4,
  // 8.0.0 and valkey 9.0.0 (#850).
  'cluster.slot-change-unsubscribes-anywhere': {
    redis: '7.2.2',
    valkey: '7.2.0',
  },
  // DEBUG HELP (#832), after the `help[]` of debugCommand() (debug.c), as probed
  // on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
  // 9.0.0. The lines a patch release changed have gates of their own, below.
  'help.debug-redis7-text': { redis: '7.0.0', valkey: '7.2.0' },
  // `HTSTATS <dbid> [full]` (redis@7.2.0 debug.c:416, valkey@7.2.5 alike).
  'help.debug-htstats-full': { redis: '7.2.0', valkey: '7.2.0' },
  // DICT-RESIZING (redis@7.4.0 debug.c:485, valkey@8.0.0 debug.c:504).
  'help.debug-dict-resizing': { redis: '7.4.0', valkey: '8.0.0' },
  // SCRIPT, and hash fields under SET-ACTIVE-EXPIRE (redis@7.4.0 debug.c:456).
  'help.debug-redis74-text': { redis: '7.4.0' },
  // INTERNAL_SECRET, REPL-PAUSE, MARK-INTERNAL-CLIENT (redis@8.0.0 debug.c:401).
  'help.debug-redis8-text': { redis: '8.0.0' },
  // No `Redis` in the text, `OBJECT <key> [fast]` and three more subcommands
  // (valkey@8.0.0 debug.c:409-502; none of it in valkey@7.2.5).
  'help.debug-valkey-text': { valkey: '8.0.0' },
  // DISABLE-CLUSTER-RANDOM-PING (valkey@8.1.0 debug.c:437).
  'help.debug-valkey81-text': { valkey: '8.1.0' },
  // DISABLE-CLUSTER-RECONNECTION, SLOTMIGRATION (valkey@9.0.0 debug.c:443-516).
  'help.debug-valkey9-text': { valkey: '9.0.0' },
  // PAUSE-CRON (redis@6.2.11 debug.c:470).
  'help.debug-pause-cron': { redis: '6.2.11', valkey: '7.2.0' },
  // `Setting to 0 restores to default.` (redis@7.0.5 debug.c:469).
  'help.debug-quicklist-default': { redis: '7.0.5', valkey: '7.2.0' },
  // CLUSTERLINK, and `reply buffer`, before `replay buffer` (redis@7.0.9
  // debug.c:493).
  'help.debug-clusterlink': { redis: '7.0.9', valkey: '7.2.0' },
  // CLOSE-CLUSTER-LINK-ON-PACKET-DROP (valkey@7.2.6 debug.c:434).
  'help.debug-close-cluster-link': { valkey: ['7.2.6', '8.0.0'] },
  // Packet filter -2 (valkey@8.0.5 debug.c:434).
  'help.debug-drop-all-packets': { valkey: ['8.0.5', '8.1.0'] },
  // CLIENT-ENFORCE-REPLY-LIST (valkey@7.2.9 debug.c:501, 8.0.3 :506, 8.1.1
  // :511), whose second line lost its indent in 8.1.1.
  'help.debug-enforce-reply-list': { valkey: ['7.2.9', '8.0.3', '8.1.1'] },
  'help.debug-enforce-reply-list-unindented': { valkey: '8.1.1' },
  // ACL leftovers (#866), probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
  // 8.0.0 and valkey-server 8.0.0, 9.0.0. INFO's `acl_access_denied_auth`,
  // `_cmd`, `_key` and `_channel` (redis@7.2.0 server.c:5358; not in 7.0.15).
  'info.acl-access-denied': { redis: '7.2.0', valkey: '7.2.0' },
  // And `_tls_cert` (valkey@9.0.0 server.c:5696; not in 8.1.0).
  'info.acl-access-denied-tls-cert': { valkey: '9.0.0' },
  // `redis.acl_check_cmd` in scripts (redis@7.0.15 script_lua.c:1127).
  'acl.check-cmd': { redis: '7.0.0', valkey: '7.2.0' },
  // Hash fields given a time already past are expired, not deleted: one
  // `hexpired`, not an `hdel` (valkey@9.0.0 t_hash.c:1287, 1478, 1701), and
  // HSETEX sets nothing first (:1256). Redis announces `hdel`, HSETEX `hset`
  // before it. Probed on redis-server 7.4.4, 8.0.0 and valkey-server 9.0.0
  // (#780, #808).
  'hash.past-time-expires': { valkey: '9.0.0' },
  // SET ... IFEQ (valkey@8.1.0 t_string.c:274; a syntax error in 8.0.0). Probed
  // on valkey-server 8.0.0, 8.1.0 and 9.0.0 (#871).
  'set.ifeq': { valkey: '8.1.0' },
  // SHUTDOWN FAILOVER (valkey@9.0.0 db.c:1398, absent in 8.1.0); a syntax
  // error before. Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
  // and valkey-server 8.0.0, 9.0.0 (#829).
  'shutdown.failover': { valkey: '9.0.0' },
  // CLUSTER SLOT-STATS counts the header of a reply whose length is filled in
  // last (`setDeferredReply`, valkey@8.1.0 networking.c:843; valkey@8.0.0 :801
  // adds nothing). Probed on valkey 8.0.0, 8.1.0 and 9.0.0 clusters (#846).
  'cluster.slot-stats-deferred-length': { valkey: '8.1.0' },
  // CLUSTER MYSHARDID (redis@7.2.0 cluster.c). Probed on redis-server 7.0.15,
  // 7.2.4 and valkey-server 9.0.0 cluster nodes (#864).
  'cluster.myshardid': { redis: '7.2.0', valkey: '7.2.0' },
  // CLUSTER MIGRATESLOTS, GETSLOTMIGRATIONS, CANCELSLOTMIGRATIONS and
  // `cluster-slot-migration-log-max-len` (valkey@9.0.0 cluster_migrateslots.c,
  // config.c:3371). Probed on valkey 9.0.0 clusters of two to four nodes
  // (#845).
  'cluster.migrateslots': { valkey: '9.0.0' },
  // A script's integer-valued number argument is written out, `1e15` as
  // `1000000000000000` (`double2ll`, redis@7.2.5 script_lua.c:826,
  // valkey@7.2.6 :827). 7.2 sends `1e+15` before; 6.2 and 7.0 use `%.17g`,
  // which writes up to 17 digits. Probed on redis-server 7.0.15, 7.2.4, 7.2.5
  // and valkey-server 7.2.5, 7.2.6 (#894).
  'script.number-arg-integers': { redis: '7.2.5', valkey: '7.2.6' },
  // `redis.set_repl() requires one argument.`, `two arguments` before
  // (redis@7.2.0 script_lua.c:1107). Probed on redis-server 6.2.14, 7.0.15,
  // 7.2.4 and valkey-server 7.2.5 (#894).
  'script.set-repl-one-argument': { redis: '7.2.0', valkey: '7.2.0' },
  // `redis.replicate_commands()` does nothing; 6.2 answers false after a write
  // (redis@6.2.14 scripting.c:1002). Probed on redis-server 6.2.14 and 7.0.15
  // and valkey-server 7.2.5 (#894).
  'script.replicate-commands-always-true': { redis: '7.0.0', valkey: '7.2.0' },
  // The keys of a slot a node has lost are deleted as modified keys (WATCH,
  // client-side caching) and on its replicas (`delKeysInSlot`, redis@7.2.0
  // cluster.c:7609, valkey@7.2.5 :7651; a bare `dbDelete` in redis@7.0.15
  // :7061). Probed on clusters of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey 8.0.0, 9.0.0 (#884).
  'cluster.lost-keys-signalled': { redis: '7.2.0', valkey: '7.2.0' },
  // CLIENT SETNAME and HELLO SETNAME check a name up to its first NUL
  // (`validateClientAttr`, redis@7.2.0 networking.c:2870, valkey@7.2.5 alike);
  // 6.2 and 7.0 check every byte. Probed on the pinned version of every
  // profile (#879).
  'client.name-c-string': { redis: '7.2.0', valkey: '7.2.0' },
  // string2ull() gets the length of the SCAN cursor, so a NUL hides the
  // negative number before it (valkey@9.0.0 db.c:1100, util.c:655; a C string
  // in valkey@8.1.0 db.c:1040). Probed on the pinned version of every profile
  // (#883).
  'scan.cursor-int64-whole': { valkey: '9.0.0' },
  // A cluster node has one database whatever `databases` says (redis@7.2.0
  // config.c:622, valkey@7.2.5 alike; `cluster-databases` in Valkey 9.0), so
  // COPY ... DB 1 is out of range; 6.2 and 7.0 refuse it by name (redis@7.0.15
  // db.c:1267). Probed on cluster nodes of redis 6.2.14, 7.0.15, 7.2.4, 8.0.0
  // and valkey 8.0.0 (#891).
  'cluster.ignores-databases': { redis: '7.2.0', valkey: '7.2.0' },
  // CLUSTER LINKS, and in CLUSTER HELP the entries of the subcommands Redis 7.0
  // added (redis@7.0.0 cluster.c). Probed on cluster nodes of every profile
  // (#923), as the gates below.
  'cluster.links': { redis: '7.0.0', valkey: '7.2.0' },
  // ... whose send buffers are the memory of a message queue, 48 bytes when
  // empty (redis@7.2.0 cluster.c:5427), not the buffer's 0 (redis@7.0.15
  // :4871).
  'cluster.links-message-queue': { redis: '7.2.0', valkey: '7.2.0' },
  // A node id is looked up at its whole length (redis@7.0.0 cluster.c:1211);
  // 6.2 takes the first 40 bytes (redis@6.2.14 :1028).
  'cluster.node-id-whole': { redis: '7.0.0', valkey: '7.2.0' },
  // CLUSTER HELP lists the subcommands of any cluster first, then those of the
  // cluster bus (`clusterCommandExtendedHelp`, redis@7.4.0 cluster_legacy.c).
  // Valkey writes `primary` there from 8.0, and SLOT-STATS and MIGRATION are
  // listed from the versions below. Captured from redis-server 7.4.4, 8.0.0,
  // 8.2.0, 8.4.0 and valkey-server 8.0.0, 8.1.0.
  'help.cluster-bus-last': { redis: '7.4.0', valkey: '8.0.0' },
  'help.cluster-valkey-text': { valkey: '8.0.0' },
  'help.cluster-slot-stats': { redis: '8.2.0', valkey: '8.0.0' },
  'help.cluster-migration': { redis: '8.4.0' },
  // CLIENT IMPORT-SOURCE (valkey@8.1.0 networking.c). Probed on valkey-server
  // 8.0.0, 8.1.0 and 9.0.0 (#923).
  'client.import-source': { valkey: '8.1.0' },
  // A node's own line in CLUSTER NODES keeps the pong time 0: the others no
  // longer gossip to a node about itself (redis@7.4.0 cluster_legacy.c:3635,
  // valkey@8.0.0 :3970). Before, it is the time they tell, in whole seconds
  // (redis@6.2.14 cluster.c:1485). Probed on six-node clusters of every
  // profile (#923).
  'cluster.gossip-skips-receiver': { redis: '7.4.0', valkey: '8.0.0' },
  // A replica has the open slots of its master, which replicates CLUSTER
  // SETSLOT, lists them on its own CLUSTER NODES line (valkey@8.0.0
  // cluster_legacy.c:5624, #957), and answers a READONLY client ASK or TRYAGAIN
  // by them (valkey@8.0.0 cluster.c:1065; masters only in valkey@7.2.4 :7323 and
  // every Redis). Probed on clusters of redis 6.2.14, 7.0.15, 7.2.17, 7.4.4, 8.0.0
  // and valkey 7.2.11, 8.0.0, 8.1.0, 9.0.0 (#890).
  'cluster.replica-open-slots': { valkey: '8.0.0' },
  // LREM, XADD and the pops of a sorted set signal the key as modified, which
  // tells the clients that track it, after all their keyspace events
  // (redis@7.4.0 t_list.c:1073, t_stream.c:2059, t_zset.c:4068, valkey@8.0.0
  // t_list.c:1061 and alike). Before, LREM and XADD do so first, a pop ahead of
  // its `del` (redis@7.2.4 t_list.c:1089, t_stream.c:2051, t_zset.c:3997,
  // valkey@7.2.5 alike). Probed on the pinned version of every profile (#927),
  // as the gate below.
  'signal.events-first': { redis: '7.4.0', valkey: '8.0.0' },
  // ... and HSETEX, HGETEX and the HEXPIRE family after their events, ahead of
  // the `del` of a hash without fields left (valkey@9.0.0 t_hash.c:1718), where
  // Redis does so first (redis@7.4.4 t_hash.c:1199).
  'signal.hash-ttl-events-first': { valkey: '9.0.0' },
  // DEBUG HELP of the releases after those of the gates above (#908), from the
  // `help[]` at the tags. `flush` in the RELOAD example, `flsuh` before
  // (redis@6.2.0 debug.c:440).
  'help.debug-reload-flush': { redis: '6.2.2', valkey: '7.2.0' },
  // KEYSIZES-HIST-ASSERT (redis@8.2.0 debug.c:416).
  'help.debug-redis82-text': { redis: '8.2.0' },
  // SET-ALLOW-ACCESS-EXPIRED, ASM-FAILPOINT, ASM-TRIM-METHOD (redis@8.4.0
  // debug.c:471, 509).
  'help.debug-redis84-text': { redis: '8.4.0' },
  // REPLY-COPY-AVOIDANCE (redis@8.6.0 debug.c:505).
  'help.debug-redis86-text': { redis: '8.6.0' },
  // ENABLE-KEYMETA-RUNTIME-REGISTRATION (redis@8.8.0 debug.c:468).
  'help.debug-redis88-text': { redis: '8.8.0' },
  // DEFRAG-FRAG-CACHE-STATS, KEYMETA-AOF-DUMP (redis@8.10.0 debug.c:448, 456).
  'help.debug-redis810-text': { redis: '8.10.0' },
  // AOF-FLUSH-FORCE, BITMAP-RAW, STREAM-STATS-ASSERT, SET-CRASH-WATCHDOG-TIMEOUT,
  // HOTKEYS-SHIFT-START (redis@8.12.0 debug.c:573-705).
  'help.debug-redis812-text': { redis: '8.12.0' },
  // HASHTABLE-CAN-ABORT-SHRINK, and the indent CLIENT-ENFORCE-REPLY-LIST lost in
  // 8.1.1 (valkey@9.1.0 debug.c:519, 522).
  'help.debug-valkey91-text': { valkey: '9.1.0' },
  // CLUSTER-FAILOVER-DELAY and -EPOCH, SET-DISABLE-DENY-SCRIPTS, BIO-DRAIN,
  // `DELAY-RDB-CLIENT-FREE-SECONDS` (valkey@9.2.0 debug.c:460-560) and
  // CLUSTER-REPLICA-PRIORITY (cluster_legacy.c:8465).
  'help.debug-valkey92-text': { valkey: '9.2.0' },
  // CLUSTER-PUBLISH-MESSAGE-LIMIT (valkey@7.2.15 debug.c:476, 8.0.12 :477, 8.1.11
  // :482, 9.0.7 :484). No 9.1 or 9.2 release has it, which the per-branch
  // minimums cannot say: read it with `help.debug-valkey91-text`.
  'help.debug-cluster-publish-limit': {
    valkey: ['7.2.15', '8.0.12', '8.1.11', '9.0.7'],
  },
  // FORCE-TLS-WRITE-ERROR (valkey@7.2.15 debug.c:507, 8.0.11 :511, 8.1.10 :516,
  // 9.0.6 :524, 9.1.2 :534).
  'help.debug-force-tls-write-error': {
    valkey: ['7.2.15', '8.0.11', '8.1.10', '9.0.6', '9.1.2'],
  },
  // SWEEP-TRACKING-TABLE (valkey@7.2.16 debug.c:405, 8.0.13 :474, 8.1.12 :407,
  // 9.0.8 :481, 9.1.4 :489), which 8.0 and 9 have after SET-ACTIVE-EXPIRE with
  // two lines of text, 7.2 and 8.1 after CRASH-AND-RECOVER with one.
  'help.debug-sweep-tracking': {
    valkey: ['7.2.16', '8.0.13', '8.1.12', '9.0.8', '9.1.4'],
  },
  'help.debug-sweep-tracking-two-lines': { valkey: ['8.0.0', '9.0.0'] },
  // PAUSE-BEFORE-PSYNC (valkey@7.2.17 debug.c:504, 8.0.14 :508, 8.1.13 :512, 9.0.9
  // :515, 9.1.5 :520).
  'help.debug-pause-before-psync': {
    valkey: ['7.2.17', '8.0.14', '8.1.13', '9.0.9', '9.1.5'],
  },
  // PROTECT-CLIENT (valkey@8.0.10 debug.c:509, 8.1.8 :514, 9.0.5 :522, 9.1.1
  // :530).
  'help.debug-protect-client': {
    valkey: ['8.0.10', '8.1.8', '9.0.5', '9.1.1'],
  },
  // FORCE-FREE-PRIMARY-ASYNC (valkey@9.0.5 debug.c:520, 9.1.1 :528).
  'help.debug-force-free-primary': { valkey: ['9.0.5', '9.1.1'] },
  // SET-CLOSE-AFTER-REPLY (valkey@8.0.14 debug.c:521, 8.1.13 :525, 9.0.9 :534,
  // 9.1.5 :541, 9.2.1 :562; not in 9.2.0).
  'help.debug-set-close-after-reply': {
    valkey: ['8.0.14', '8.1.13', '9.0.9', '9.1.5', '9.2.1'],
  },
  // The old owner of a slot that moved to another shard no longer has it
  // MIGRATING, though only the new one was told (valkey@8.0.0
  // cluster_legacy.c:2516). Before, it does until CLUSTER SETSLOT tells it
  // (redis@8.0.0 cluster_legacy.c, valkey@7.2.5 cluster.c). Probed on six-node
  // clusters of every profile (#948).
  'cluster.moved-slot-closes': { valkey: '8.0.0' },
  // CLUSTER SHARDS (redis@7.0.0 cluster.c:5272). Probed on cluster nodes of
  // redis 6.2.14, 7.0.15, 7.2.4, 8.0.0 and valkey 9.0.0 (#962).
  'cluster.shards': { redis: '7.0.0', valkey: '7.2.0' },
  // CLUSTER ADDSLOTSRANGE and DELSLOTSRANGE, and ADDSLOTS and DELSLOTS that
  // read all their arguments before they look at the slots (redis@7.0.0
  // cluster.c:5294, 5313; redis@6.2.14 cluster.c:4547). Probed on cluster nodes
  // of all seven profiles (#960).
  'cluster.slot-ranges': { redis: '7.0.0', valkey: '7.2.0' },
  // More than 1MB of unparsed input closes a client that still has to
  // authenticate (redis@7.4.0:src/networking.c:2745, valkey@8.0.0:src/
  // networking.c:3176). Probed on every profile (#574).
  'client.unauthenticated-input-limit': { redis: '7.4.0', valkey: '8.0.0' },
  // So does more output than its reply buffer holds (redis@7.4.4:src/
  // networking.c:3931, valkey@9.0.0:src/networking.c:5950). Probed on the last
  // release without and the first with it of every listed branch (#574).
  'client.unauthenticated-output-limit': {
    redis: ['6.2.18', '7.2.8', '7.4.3'],
    valkey: ['7.2.9', '8.0.3', '8.1.1'],
  },
  // Valkey exempts a client that was ever authenticated, so RESET does not
  // bring the output limit back (`clientEverAuthenticated`, valkey@7.2.9:src/
  // networking.c:3874). Probed on 7.2.9, 8.0.3, 8.1.1 and 9.0.0 (#574).
  'client.unauthenticated-output-limit-first-login': { valkey: '7.2.0' },
  // The reply buffer of a client shrinks from 16KB to 1KB when it is idle
  // (`clientsCronResizeOutputBuffer`, redis@7.0.0:src/server.c); 6.2 has a
  // fixed one. Probed on redis 6.2.18, 7.2.8, 7.4.4, 8.0.0 and valkey 7.2.9,
  // 8.0.3, 8.1.1, 9.0.0 (#574).
  'client.reply-buffer-shrinks': { redis: '7.0.0', valkey: '7.2.0' },
  // CLUSTER REPLICATE of the master a replica has already changes nothing
  // (valkey@8.0.0 cluster_legacy.c:6645); redis@8.0.0 connects again, which
  // disconnects the blocked clients. This and the next five were probed on
  // nine-node clusters of all seven profiles (#960).
  'cluster.replicate-same-master-noop': { valkey: '8.0.0' },
  // A node that follows another master drops the shard subscribers of the slots
  // it no longer serves (`removeAllNotOwnedShardChannelSubscriptions`,
  // redis@7.4.0 cluster_legacy.c:5216, not redis@7.2.8; valkey@8.0.0
  // cluster_legacy.c:5488).
  'cluster.follower-drops-shard-channels': { redis: '7.4.0', valkey: '8.0.0' },
  // CLUSTER FAILOVER also replaces a master without slots, whose shard then
  // follows the new one (valkey@8.0.0 cluster_legacy.c:2637).
  'cluster.slotless-master-failover': { valkey: '8.0.0' },
  // The replicas of a master that becomes a replica follow its new master
  // (valkey@8.0.0 cluster_legacy.c:3379); in Redis they stay with it.
  'cluster.no-sub-replicas': { valkey: '8.0.0' },
  // CLUSTER FAILOVER takes FORCE and TAKEOVER together, any number of times
  // (valkey@9.0.0 cluster_legacy.c:7774; not valkey@8.1.0).
  'cluster.failover-many-options': { valkey: '9.0.0' },
  // The blocked clients of a master that becomes a replica are redirected,
  // where they were disconnected (`disconnectOrRedirectAllBlockedClients`,
  // valkey@9.0.0 blocked.c:326; not valkey@8.1.0).
  'cluster.new-replica-redirects-blocked': { valkey: '9.0.0' },
}
