# Compatibility matrix

What each [compatibility profile](API.md#compatibility-profiles) has, and the
issue that implemented it. `yes` means the profile has the command, subcommand
or behavior gate; `-` means it does not. The reply bytes and wording behind a
behavior gate are described next to it in
`src/core/compatibility/feature-gates.ts`.

The tables are checked against the code by
`tests/compatibility/matrix.test.ts`, and the command tables against real
servers by `tests-integration/compatibility/command-availability.test.ts`.
After a change to a gate, a gated command or the preset list, rewrite them and
fill in the Issue cell of each new row:

```sh
UPDATE_MATRIX=1 node --import tsx --test tests/compatibility/matrix.test.ts
```

## Profiles

| Profile | Server version |
| --- | --- |
| `redis-6.2` | 6.2.14 |
| `redis-7.0` | 7.0.15 |
| `redis-7.2` | 7.2.4 |
| `redis-7.4` | 7.4.4 |
| `redis-8.0` | 8.0.0 |
| `valkey-8.0` | 8.0.0 |
| `valkey-9.0` | 9.0.0 |

## Root commands

Commands that are gated by version. A command not listed is on every profile
that implements it at all (see [command coverage](COMMANDS.md)).

| Command | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bitfield_ro` | yes | yes | yes | yes | yes | yes | yes | [#322](https://github.com/fatal10110/js-redis-server/issues/322) |
| `blmove` | yes | yes | yes | yes | yes | yes | yes | [#111](https://github.com/fatal10110/js-redis-server/issues/111) |
| `blmpop` | - | yes | yes | yes | yes | yes | yes | [#112](https://github.com/fatal10110/js-redis-server/issues/112) |
| `bzmpop` | - | yes | yes | yes | yes | yes | yes | [#108](https://github.com/fatal10110/js-redis-server/issues/108) |
| `copy` | yes | yes | yes | yes | yes | yes | yes | [#46](https://github.com/fatal10110/js-redis-server/issues/46) |
| `delifeq` | - | - | - | - | - | - | yes | [#650](https://github.com/fatal10110/js-redis-server/issues/650), [#645](https://github.com/fatal10110/js-redis-server/issues/645), [#643](https://github.com/fatal10110/js-redis-server/issues/643) |
| `eval_ro` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `evalsha_ro` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `expiretime` | - | yes | yes | yes | yes | yes | yes | [#43](https://github.com/fatal10110/js-redis-server/issues/43) |
| `fcall` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `fcall_ro` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `function` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `geosearch` | yes | yes | yes | yes | yes | yes | yes | [#326](https://github.com/fatal10110/js-redis-server/issues/326) |
| `geosearchstore` | yes | yes | yes | yes | yes | yes | yes | [#326](https://github.com/fatal10110/js-redis-server/issues/326) |
| `getdel` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `getex` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `hexpire` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hexpireat` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hexpiretime` | - | - | - | yes | yes | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hgetdel` | - | - | - | - | yes | - | - | [#257](https://github.com/fatal10110/js-redis-server/issues/257) |
| `hgetex` | - | - | - | - | yes | - | yes | [#256](https://github.com/fatal10110/js-redis-server/issues/256) |
| `host:` | yes | - | - | - | - | - | - | [#718](https://github.com/fatal10110/js-redis-server/issues/718) |
| `hpersist` | - | - | - | yes | yes | - | yes | [#255](https://github.com/fatal10110/js-redis-server/issues/255) |
| `hpexpire` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hpexpireat` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hpexpiretime` | - | - | - | yes | yes | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hpttl` | - | - | - | yes | yes | - | yes | [#255](https://github.com/fatal10110/js-redis-server/issues/255) |
| `hrandfield` | yes | yes | yes | yes | yes | yes | yes | [#113](https://github.com/fatal10110/js-redis-server/issues/113) |
| `hsetex` | - | - | - | - | yes | - | yes | [#299](https://github.com/fatal10110/js-redis-server/issues/299) |
| `httl` | - | - | - | yes | yes | - | yes | [#255](https://github.com/fatal10110/js-redis-server/issues/255) |
| `lcs` | - | yes | yes | yes | yes | yes | yes | [#206](https://github.com/fatal10110/js-redis-server/issues/206) |
| `lmove` | yes | yes | yes | yes | yes | yes | yes | [#110](https://github.com/fatal10110/js-redis-server/issues/110) |
| `lmpop` | - | yes | yes | yes | yes | yes | yes | [#112](https://github.com/fatal10110/js-redis-server/issues/112) |
| `pexpiretime` | - | yes | yes | yes | yes | yes | yes | [#43](https://github.com/fatal10110/js-redis-server/issues/43) |
| `post` | yes | - | - | - | - | - | - | [#718](https://github.com/fatal10110/js-redis-server/issues/718) |
| `reset` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `sintercard` | - | yes | yes | yes | yes | yes | yes | [#115](https://github.com/fatal10110/js-redis-server/issues/115) |
| `smismember` | yes | yes | yes | yes | yes | yes | yes | [#114](https://github.com/fatal10110/js-redis-server/issues/114) |
| `sort_ro` | - | yes | yes | yes | yes | yes | yes | [#204](https://github.com/fatal10110/js-redis-server/issues/204) |
| `spublish` | - | yes | yes | yes | yes | yes | yes | [#215](https://github.com/fatal10110/js-redis-server/issues/215) |
| `ssubscribe` | - | yes | yes | yes | yes | yes | yes | [#215](https://github.com/fatal10110/js-redis-server/issues/215) |
| `stralgo` | yes | - | - | - | - | - | - | [#206](https://github.com/fatal10110/js-redis-server/issues/206) |
| `sunsubscribe` | - | yes | yes | yes | yes | yes | yes | [#215](https://github.com/fatal10110/js-redis-server/issues/215) |
| `vadd` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vcard` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vdim` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vemb` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vgetattr` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vinfo` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vlinks` | - | - | - | - | yes | - | - | [#350](https://github.com/fatal10110/js-redis-server/issues/350) |
| `vrandmember` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vrem` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vsetattr` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vsim` | - | - | - | - | yes | - | - | [#348](https://github.com/fatal10110/js-redis-server/issues/348) |
| `waitaof` | - | - | yes | yes | yes | yes | yes | [#120](https://github.com/fatal10110/js-redis-server/issues/120), [#340](https://github.com/fatal10110/js-redis-server/issues/340), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `xautoclaim` | yes | yes | yes | yes | yes | yes | yes | [#19](https://github.com/fatal10110/js-redis-server/issues/19) |
| `zintercard` | - | yes | yes | yes | yes | yes | yes | [#107](https://github.com/fatal10110/js-redis-server/issues/107) |
| `zmpop` | - | yes | yes | yes | yes | yes | yes | [#108](https://github.com/fatal10110/js-redis-server/issues/108) |
| `zmscore` | yes | yes | yes | yes | yes | yes | yes | [#109](https://github.com/fatal10110/js-redis-server/issues/109) |

## Container subcommands

The `container|subcommand` table entries that not every Redis 7.0+ and Valkey
profile has. Redis 6.2 has no subcommand entries. An entry says the server
knows the name, not that this package implements the subcommand.

| Subcommand | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `acl dryrun` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `client capa` | - | - | - | - | - | yes | yes | [#842](https://github.com/fatal10110/js-redis-server/issues/842) |
| `client import-source` | - | - | - | - | - | - | yes | [#864](https://github.com/fatal10110/js-redis-server/issues/864) |
| `client no-evict` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `client no-touch` | - | - | yes | yes | yes | yes | yes | [#251](https://github.com/fatal10110/js-redis-server/issues/251) |
| `client setinfo` | - | - | yes | yes | yes | yes | yes | [#297](https://github.com/fatal10110/js-redis-server/issues/297) |
| `cluster cancelslotmigrations` | - | - | - | - | - | - | yes | [#845](https://github.com/fatal10110/js-redis-server/issues/845) |
| `cluster flushslot` | - | - | - | - | - | - | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster getslotmigrations` | - | - | - | - | - | - | yes | [#845](https://github.com/fatal10110/js-redis-server/issues/845) |
| `cluster migrateslots` | - | - | - | - | - | - | yes | [#845](https://github.com/fatal10110/js-redis-server/issues/845) |
| `cluster migration` | - | - | - | - | - | - | - | out of scope |
| `cluster myshardid` | - | - | yes | yes | yes | yes | yes | [#864](https://github.com/fatal10110/js-redis-server/issues/864) |
| `cluster slot-stats` | - | - | - | - | - | yes | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster syncslots` | - | - | - | - | - | - | yes | [#845](https://github.com/fatal10110/js-redis-server/issues/845) |
| `script show` | - | - | - | - | - | yes | yes | [#644](https://github.com/fatal10110/js-redis-server/issues/644) |

## Behavior gates

One row per `FeatureId`. A gate that is `-` everywhere is met only by a custom
`{ flavor, version }` profile (a later release or patch).

| Feature id | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `acl.dryrun` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `auth.before-command-lookup` | - | - | - | - | - | - | yes | [#649](https://github.com/fatal10110/js-redis-server/issues/649), [#668](https://github.com/fatal10110/js-redis-server/issues/668) |
| `bgsave.cancel` | - | - | - | - | - | - | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216), [#655](https://github.com/fatal10110/js-redis-server/issues/655) |
| `bit.byte-bit-range` | - | yes | yes | yes | yes | yes | yes | [#322](https://github.com/fatal10110/js-redis-server/issues/322) |
| `bitcount.start-only` | - | - | - | - | - | yes | yes | [#650](https://github.com/fatal10110/js-redis-server/issues/650), [#645](https://github.com/fatal10110/js-redis-server/issues/645), [#643](https://github.com/fatal10110/js-redis-server/issues/643) |
| `bitmap.noop-write-unsignalled` | - | yes | yes | yes | yes | yes | yes | [#703](https://github.com/fatal10110/js-redis-server/issues/703), [#658](https://github.com/fatal10110/js-redis-server/issues/658) |
| `bitmap.range-before-lookup` | - | - | - | yes | yes | yes | yes | [#703](https://github.com/fatal10110/js-redis-server/issues/703), [#658](https://github.com/fatal10110/js-redis-server/issues/658) |
| `blocking.reexecute-on-wake` | - | - | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `client.info-multi-lazy-state` | - | - | - | - | - | - | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `client.kill.id-list` | - | - | - | - | - | - | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.kill.id-positive` | - | yes | yes | yes | yes | yes | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.kill.maxage` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `client.kill.type-primary` | - | - | - | - | - | yes | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.list.capa` | - | - | - | - | - | - | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `client.list.io-thread` | - | - | - | - | yes | - | - | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `client.list.kill-filters` | - | - | - | - | - | - | yes | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `client.list.net-stats` | - | - | - | - | - | yes | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `client.list.redis7-fields` | - | yes | yes | yes | yes | yes | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `client.list.watch` | - | - | - | yes | yes | yes | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `client.no-evict` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `client.no-touch` | - | - | yes | yes | yes | yes | yes | [#250](https://github.com/fatal10110/js-redis-server/issues/250), [#251](https://github.com/fatal10110/js-redis-server/issues/251) |
| `client.pause.extra-args` | - | - | - | - | - | - | yes | [#250](https://github.com/fatal10110/js-redis-server/issues/250), [#251](https://github.com/fatal10110/js-redis-server/issues/251) |
| `client.pending-close-ignores-pushes` | - | - | - | - | - | yes | yes | [#731](https://github.com/fatal10110/js-redis-server/issues/731), [#744](https://github.com/fatal10110/js-redis-server/issues/744), [#760](https://github.com/fatal10110/js-redis-server/issues/760) |
| `client.setinfo` | - | - | yes | yes | yes | yes | yes | [#297](https://github.com/fatal10110/js-redis-server/issues/297) |
| `client.tracking-script-command-keys` | - | - | yes | yes | yes | yes | yes | [#252](https://github.com/fatal10110/js-redis-server/issues/252) |
| `client.tracking-sync-flush-push-first` | - | - | - | yes | yes | - | - | [#252](https://github.com/fatal10110/js-redis-server/issues/252) |
| `client.unblock-extra-args` | - | - | - | - | - | - | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `client.valkey90-filters` | - | - | - | - | - | - | yes | [#647](https://github.com/fatal10110/js-redis-server/issues/647) |
| `cluster.ask-at-exec` | - | - | - | - | - | - | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `cluster.crossslot-before-unserved` | - | - | - | - | - | - | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.exec-pubsub-in-queue-order` | - | - | - | yes | yes | - | - | [#762](https://github.com/fatal10110/js-redis-server/issues/762), [#765](https://github.com/fatal10110/js-redis-server/issues/765), [#766](https://github.com/fatal10110/js-redis-server/issues/766) |
| `cluster.exec-shard-pubsub` | - | - | - | yes | yes | yes | yes | [#696](https://github.com/fatal10110/js-redis-server/issues/696) |
| `cluster.flushslot` | - | - | - | - | - | - | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.info-links-buffer-line` | - | yes | yes | yes | yes | yes | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.info-node-fail-counts` | - | - | - | - | - | - | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.migrating-mixed-keys-tryagain` | - | yes | yes | yes | yes | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `cluster.multi-db` | - | - | - | - | - | - | yes | [#301](https://github.com/fatal10110/js-redis-server/issues/301) |
| `cluster.replicate-no-one` | - | - | - | - | - | - | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.setslot-extra-args-ignored` | - | - | - | - | - | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `cluster.slot-stats` | - | - | - | - | - | yes | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.slots-node-metadata` | - | yes | yes | yes | yes | yes | yes | [#712](https://github.com/fatal10110/js-redis-server/issues/712) |
| `cluster.standalone-readonly-allowed` | - | - | - | - | - | yes | yes | [#537](https://github.com/fatal10110/js-redis-server/issues/537) |
| `cluster.standalone-readwrite-refused` | - | yes | yes | yes | yes | yes | yes | [#537](https://github.com/fatal10110/js-redis-server/issues/537) |
| `cluster.sunsubscribe-routed-as-key` | - | - | - | yes | yes | - | - | [#696](https://github.com/fatal10110/js-redis-server/issues/696) |
| `command.docs` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `command.georadius-variable-flags` | - | - | - | - | - | - | - | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `command.getkeys-single-arg` | - | - | yes | yes | yes | yes | yes | [#370](https://github.com/fatal10110/js-redis-server/issues/370) |
| `command.getkeysandflags` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `command.help-valkey-wording` | - | - | - | - | - | yes | yes | [#493](https://github.com/fatal10110/js-redis-server/issues/493), [#494](https://github.com/fatal10110/js-redis-server/issues/494) |
| `command.incomplete-stream-geo-key-specs` | - | - | - | - | - | - | - | [#521](https://github.com/fatal10110/js-redis-server/issues/521) |
| `command.info-extended-fields` | - | yes | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `command.info-subcommands-array` | - | - | - | - | - | - | - | [#493](https://github.com/fatal10110/js-redis-server/issues/493), [#494](https://github.com/fatal10110/js-redis-server/issues/494) |
| `command.list` | - | yes | yes | yes | yes | yes | yes | [#493](https://github.com/fatal10110/js-redis-server/issues/493), [#494](https://github.com/fatal10110/js-redis-server/issues/494) |
| `command.protected-debug` | - | yes | yes | yes | yes | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `command.quit-table-entry` | - | yes | yes | yes | yes | yes | yes | [#452](https://github.com/fatal10110/js-redis-server/issues/452) |
| `config.availability-zone` | - | - | - | - | - | yes | yes | [#728](https://github.com/fatal10110/js-redis-server/issues/728), [#648](https://github.com/fatal10110/js-redis-server/issues/648), [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `config.get.multi-pattern` | - | yes | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506), [#508](https://github.com/fatal10110/js-redis-server/issues/508) |
| `config.io-threads-do-reads-on` | - | - | - | - | - | yes | yes | [#728](https://github.com/fatal10110/js-redis-server/issues/728), [#648](https://github.com/fatal10110/js-redis-server/issues/648), [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `config.io-threads-do-reads-removed` | - | - | - | - | yes | - | yes | [#728](https://github.com/fatal10110/js-redis-server/issues/728), [#648](https://github.com/fatal10110/js-redis-server/issues/648), [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `config.io-threads-dynamic` | - | - | - | - | - | - | yes | [#728](https://github.com/fatal10110/js-redis-server/issues/728), [#648](https://github.com/fatal10110/js-redis-server/issues/648), [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `config.loglevel-nothing` | - | - | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506), [#508](https://github.com/fatal10110/js-redis-server/issues/508) |
| `config.maxmemory-samples-max-64` | - | - | - | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506), [#508](https://github.com/fatal10110/js-redis-server/issues/508) |
| `config.memory-value.reject-overflow` | - | yes | yes | yes | yes | yes | yes | [#383](https://github.com/fatal10110/js-redis-server/issues/383) |
| `config.redis7-table` | - | yes | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506), [#508](https://github.com/fatal10110/js-redis-server/issues/508) |
| `config.set.failure-message` | - | yes | yes | yes | yes | yes | yes | [#383](https://github.com/fatal10110/js-redis-server/issues/383) |
| `config.set.multi-pair` | - | yes | yes | yes | yes | yes | yes | [#419](https://github.com/fatal10110/js-redis-server/issues/419) |
| `debug.object-fast` | - | - | - | - | - | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `debug.reload-error-check-logs` | - | - | yes | yes | yes | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `docs.argument-display-text` | - | - | yes | yes | yes | yes | yes | [#520](https://github.com/fatal10110/js-redis-server/issues/520) |
| `double.fast-float` | - | - | - | - | yes | - | yes | [#534](https://github.com/fatal10110/js-redis-server/issues/534), [#513](https://github.com/fatal10110/js-redis-server/issues/513) |
| `double.valkey-strtod` | - | - | - | - | - | - | yes | [#534](https://github.com/fatal10110/js-redis-server/issues/534), [#513](https://github.com/fatal10110/js-redis-server/issues/513) |
| `error.expire-time-quoted-wording` | - | yes | yes | yes | yes | yes | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.lpos-rank-zero-hint` | - | yes | yes | yes | yes | yes | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.no-multi-named-wording` | - | - | - | - | - | - | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.odd-pairs-arity-wording` | - | yes | yes | yes | yes | yes | yes | [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `error.replica-keyspace-wording` | - | yes | yes | yes | yes | yes | yes | [#433](https://github.com/fatal10110/js-redis-server/issues/433), [#456](https://github.com/fatal10110/js-redis-server/issues/456) |
| `error.subscribed-context-wording` | - | yes | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `error.unknown-command-wording` | - | yes | yes | yes | yes | yes | yes | [#364](https://github.com/fatal10110/js-redis-server/issues/364), [#384](https://github.com/fatal10110/js-redis-server/issues/384) |
| `error.unknown-subcommand-dispatch-timing` | - | yes | yes | yes | yes | yes | yes | [#435](https://github.com/fatal10110/js-redis-server/issues/435), [#436](https://github.com/fatal10110/js-redis-server/issues/436), [#439](https://github.com/fatal10110/js-redis-server/issues/439) |
| `error.unknown-subcommand-wording` | - | yes | yes | yes | yes | yes | yes | [#388](https://github.com/fatal10110/js-redis-server/issues/388) |
| `expire.conditions` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `function.names-checked-after-load` | - | - | - | - | - | - | yes | [#693](https://github.com/fatal10110/js-redis-server/issues/693), [#694](https://github.com/fatal10110/js-redis-server/issues/694) |
| `function.register-server-wording` | - | - | - | - | - | yes | yes | [#693](https://github.com/fatal10110/js-redis-server/issues/693), [#694](https://github.com/fatal10110/js-redis-server/issues/694) |
| `geo.coord-d2string` | - | - | - | - | yes | - | - | [#451](https://github.com/fatal10110/js-redis-server/issues/451) |
| `geo.distance-lon-epsilon` | - | - | - | - | - | - | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596), [#586](https://github.com/fatal10110/js-redis-server/issues/586), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.distance-same-lon-shortcut` | - | yes | yes | yes | yes | yes | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596), [#586](https://github.com/fatal10110/js-redis-server/issues/586), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.missing-member-wording` | - | - | - | - | - | - | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596), [#586](https://github.com/fatal10110/js-redis-server/issues/586), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.store-with-options-wording` | - | yes | yes | yes | yes | yes | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596), [#586](https://github.com/fatal10110/js-redis-server/issues/586), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.unit-case-folding` | - | yes | yes | yes | yes | yes | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596), [#586](https://github.com/fatal10110/js-redis-server/issues/586), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geosearch.bypolygon` | - | - | - | - | - | - | yes | [#646](https://github.com/fatal10110/js-redis-server/issues/646) |
| `glob.nesting-limit` | - | - | - | yes | yes | - | yes | [#692](https://github.com/fatal10110/js-redis-server/issues/692) |
| `hash.encoding-size-hint` | - | - | yes | yes | yes | yes | yes | [#685](https://github.com/fatal10110/js-redis-server/issues/685), [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hash.expired-fields-one-hdel` | - | - | - | - | - | - | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752), [#763](https://github.com/fatal10110/js-redis-server/issues/763) |
| `hash.field-args-first` | - | - | - | - | - | - | yes | [#780](https://github.com/fatal10110/js-redis-server/issues/780) |
| `hash.field-expire-int64` | - | - | - | - | - | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hash.field-ttl-count-first` | - | - | - | - | - | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hash.field-ttl-hashtable` | - | - | - | - | - | - | yes | [#685](https://github.com/fatal10110/js-redis-server/issues/685), [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hash.field-ttl-nearest-second` | - | - | - | - | - | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hash.write-length-check` | - | yes | yes | yes | yes | yes | yes | [#685](https://github.com/fatal10110/js-redis-server/issues/685), [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hello.availability-zone` | - | - | - | - | - | - | yes | [#728](https://github.com/fatal10110/js-redis-server/issues/728), [#648](https://github.com/fatal10110/js-redis-server/issues/648), [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `hello.noauth-proto-wording` | - | - | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `hello.setname-after-auth` | - | - | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `help.acl-setuser-rules` | - | - | - | - | - | - | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-capa` | - | - | - | - | - | yes | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-redis7-text` | - | yes | yes | yes | yes | yes | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-valkey81-filters` | - | - | - | - | - | - | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-valkey90-filters` | - | - | - | - | - | - | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.function-no-library-description` | - | - | - | yes | yes | yes | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.memory-redis7-text` | - | yes | yes | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `help.script-valkey-text` | - | - | - | - | - | yes | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.slowlog-get-all` | - | yes | yes | yes | yes | yes | yes | [#437](https://github.com/fatal10110/js-redis-server/issues/437), [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `hscan.novalues` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `hsetex.extended-args` | - | - | - | - | - | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665), [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hsetex.reply-counts-deletions` | - | - | - | - | - | - | yes | [#780](https://github.com/fatal10110/js-redis-server/issues/780) |
| `hyperloglog.overflow-check` | - | - | - | - | - | - | yes | [#664](https://github.com/fatal10110/js-redis-server/issues/664) |
| `info.blocked-failures-counted` | - | yes | yes | yes | yes | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.errorstats-disabled-when-full` | - | - | - | yes | yes | - | - | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.errorstats-overflow` | - | - | - | - | - | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.keyspace.subexpiry` | - | - | - | yes | yes | - | - | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `info.keyspace.volatile-items` | - | - | - | - | - | - | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32), [#496](https://github.com/fatal10110/js-redis-server/issues/496), [#501](https://github.com/fatal10110/js-redis-server/issues/501) |
| `info.latencystats` | - | yes | yes | yes | yes | yes | yes | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `info.multi-section` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `info.redis8-sections` | - | - | - | - | yes | - | - | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `info.replica-full-sync-buffer` | - | - | - | - | yes | - | - | [#120](https://github.com/fatal10110/js-redis-server/issues/120), [#340](https://github.com/fatal10110/js-redis-server/issues/340), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `info.script-refusals-counted` | - | yes | yes | yes | yes | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.unblocked-rejected` | - | - | - | - | - | - | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `latency.doctor-redis8-url` | - | - | - | - | yes | - | - | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `latency.doctor-valkey-text` | - | - | - | - | - | yes | yes | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `latency.histogram` | - | yes | yes | yes | yes | yes | yes | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `list.large-element-plain-node` | - | - | - | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `lolwut.redis8` | - | - | - | - | - | - | - | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lolwut.redis8-signature` | - | - | - | - | - | - | - | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lolwut.valkey9` | - | - | - | - | - | - | yes | [#337](https://github.com/fatal10110/js-redis-server/issues/337), [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lpos.rank-range-check` | - | - | yes | yes | yes | yes | yes | [#576](https://github.com/fatal10110/js-redis-server/issues/576), [#577](https://github.com/fatal10110/js-redis-server/issues/577), [#592](https://github.com/fatal10110/js-redis-server/issues/592) |
| `lrem.count-range-check` | - | - | - | yes | yes | yes | yes | [#704](https://github.com/fatal10110/js-redis-server/issues/704) |
| `lset.int-index` | - | - | yes | yes | yes | yes | yes | [#704](https://github.com/fatal10110/js-redis-server/issues/704) |
| `may-replicate.cluster-setslot` | - | - | - | - | - | yes | yes | [#563](https://github.com/fatal10110/js-redis-server/issues/563), [#566](https://github.com/fatal10110/js-redis-server/issues/566), [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `may-replicate.cluster-syncslots` | - | - | - | - | - | - | yes | [#563](https://github.com/fatal10110/js-redis-server/issues/563), [#566](https://github.com/fatal10110/js-redis-server/issues/566), [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `may-replicate.redis7-table` | - | yes | yes | yes | yes | yes | yes | [#563](https://github.com/fatal10110/js-redis-server/issues/563), [#566](https://github.com/fatal10110/js-redis-server/issues/566), [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `memory.stats-redis7-fields` | - | yes | yes | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-redis74-fields` | - | - | - | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-redis8-fields` | - | - | - | - | yes | - | - | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-slot-migration-fields` | - | - | - | - | - | - | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `migrate.connect-timeout-error` | - | - | - | yes | yes | yes | yes | [#205](https://github.com/fatal10110/js-redis-server/issues/205) |
| `monitor.skips-postponed` | - | - | yes | yes | yes | yes | yes | [#776](https://github.com/fatal10110/js-redis-server/issues/776) |
| `monitor.skips-postponed-fixed` | - | - | - | - | - | - | yes | [#776](https://github.com/fatal10110/js-redis-server/issues/776) |
| `notify.keyspace.keymiss-hgetex` | - | - | - | - | - | - | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `notify.keyspace.keymiss-store-sources` | - | yes | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `notify.keyspace.new-key-class` | - | yes | yes | yes | yes | yes | yes | [#371](https://github.com/fatal10110/js-redis-server/issues/371), [#416](https://github.com/fatal10110/js-redis-server/issues/416) |
| `notify.past-deadline-expired-event` | - | - | - | - | - | - | yes | [#527](https://github.com/fatal10110/js-redis-server/issues/527) |
| `object.embedded-key` | - | - | - | - | - | - | yes | [#117](https://github.com/fatal10110/js-redis-server/issues/117), [#595](https://github.com/fatal10110/js-redis-server/issues/595) |
| `persistence.scheduled-in-exec` | - | yes | yes | yes | yes | yes | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216), [#655](https://github.com/fatal10110/js-redis-server/issues/655) |
| `pfdebug.fixed-arity` | - | yes | yes | yes | yes | yes | yes | [#345](https://github.com/fatal10110/js-redis-server/issues/345) |
| `pfdebug.simd` | - | - | - | - | yes | - | yes | [#345](https://github.com/fatal10110/js-redis-server/issues/345) |
| `protocol.header-scan-past-nul` | - | - | - | - | - | - | yes | [#505](https://github.com/fatal10110/js-redis-server/issues/505) |
| `protocol.inline-adjacent-quotes` | - | - | - | - | - | - | yes | [#505](https://github.com/fatal10110/js-redis-server/issues/505) |
| `protocol.inline-drops-0xff` | - | - | - | - | - | - | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `protocol.multibulk-count-int-max` | - | yes | yes | yes | yes | yes | yes | [#441](https://github.com/fatal10110/js-redis-server/issues/441) |
| `protocol.strict-crlf` | - | - | - | - | - | - | - | [#521](https://github.com/fatal10110/js-redis-server/issues/521) |
| `pubsub.resp3-publish-reply-first` | - | - | yes | yes | yes | yes | yes | [#297](https://github.com/fatal10110/js-redis-server/issues/297) |
| `pubsub.sharded` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `pubsub.unsubscribe-nosub` | - | - | - | - | - | yes | yes | [#587](https://github.com/fatal10110/js-redis-server/issues/587), [#594](https://github.com/fatal10110/js-redis-server/issues/594) |
| `pubsub.unsubscribe-nosub-dropped` | - | - | - | - | - | - | yes | [#587](https://github.com/fatal10110/js-redis-server/issues/587), [#594](https://github.com/fatal10110/js-redis-server/issues/594) |
| `rdb.vector-sets` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `rdb.version-10` | - | yes | yes | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-11` | - | - | yes | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-12` | - | - | - | yes | yes | - | - | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-80` | - | - | - | - | - | - | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `replicaof.port-range` | - | yes | yes | yes | yes | yes | yes | [#120](https://github.com/fatal10110/js-redis-server/issues/120), [#340](https://github.com/fatal10110/js-redis-server/issues/340), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `replication.client-offset-of-writes` | - | - | yes | yes | yes | yes | yes | [#120](https://github.com/fatal10110/js-redis-server/issues/120), [#340](https://github.com/fatal10110/js-redis-server/issues/340), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `replication.valkey8` | - | - | - | - | - | yes | yes | [#120](https://github.com/fatal10110/js-redis-server/issues/120), [#340](https://github.com/fatal10110/js-redis-server/issues/340), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `reply.double-fpconv` | - | - | yes | yes | yes | yes | yes | [#451](https://github.com/fatal10110/js-redis-server/issues/451) |
| `reply.help-print-wording` | - | - | yes | yes | yes | yes | yes | [#435](https://github.com/fatal10110/js-redis-server/issues/435), [#436](https://github.com/fatal10110/js-redis-server/issues/436), [#439](https://github.com/fatal10110/js-redis-server/issues/439) |
| `reset.no-auth` | - | yes | yes | yes | yes | yes | yes | [#778](https://github.com/fatal10110/js-redis-server/issues/778) |
| `scan.type-unknown-error` | - | - | - | - | - | yes | yes | [#635](https://github.com/fatal10110/js-redis-server/issues/635), [#642](https://github.com/fatal10110/js-redis-server/issues/642) |
| `scan.type-without-lookup` | - | - | - | - | - | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `script.abort-error-suffix` | - | yes | yes | yes | yes | yes | yes | [#442](https://github.com/fatal10110/js-redis-server/issues/442) |
| `script.big-number-verbatim-returns` | - | yes | yes | yes | yes | yes | yes | [#449](https://github.com/fatal10110/js-redis-server/issues/449), [#503](https://github.com/fatal10110/js-redis-server/issues/503), [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.cluster-crossslot-command-wording` | - | - | - | yes | yes | yes | yes | [#618](https://github.com/fatal10110/js-redis-server/issues/618) |
| `script.cluster-slot-not-served` | - | - | - | yes | yes | yes | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `script.cluster-tryagain-wording` | - | - | - | yes | yes | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85), [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `script.load-stays-on-node` | - | yes | yes | yes | yes | yes | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752), [#763](https://github.com/fatal10110/js-redis-server/issues/763) |
| `script.noscript-short-wording` | - | - | - | - | - | yes | yes | [#449](https://github.com/fatal10110/js-redis-server/issues/449), [#503](https://github.com/fatal10110/js-redis-server/issues/503), [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.not-allowed-valkey-wording` | - | - | - | - | - | - | yes | [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `script.redis-version-props` | - | yes | yes | yes | yes | yes | yes | [#449](https://github.com/fatal10110/js-redis-server/issues/449), [#503](https://github.com/fatal10110/js-redis-server/issues/503), [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.shebang` | - | yes | yes | yes | yes | yes | yes | [#449](https://github.com/fatal10110/js-redis-server/issues/449), [#503](https://github.com/fatal10110/js-redis-server/issues/503), [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.shebang-engine-lookup` | - | - | - | - | - | - | yes | [#536](https://github.com/fatal10110/js-redis-server/issues/536), [#538](https://github.com/fatal10110/js-redis-server/issues/538), [#539](https://github.com/fatal10110/js-redis-server/issues/539) |
| `script.show` | - | - | - | - | - | yes | yes | [#644](https://github.com/fatal10110/js-redis-server/issues/644) |
| `script.stream-block-allowed` | - | - | - | yes | yes | yes | yes | [#563](https://github.com/fatal10110/js-redis-server/issues/563), [#566](https://github.com/fatal10110/js-redis-server/issues/566), [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `script.unknown-command-valkey-wording` | - | - | - | - | - | yes | yes | [#435](https://github.com/fatal10110/js-redis-server/issues/435), [#436](https://github.com/fatal10110/js-redis-server/issues/436), [#439](https://github.com/fatal10110/js-redis-server/issues/439) |
| `set.exat-pxat` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `set.get` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `set.listpack-encoding` | - | - | yes | yes | yes | yes | yes | [#504](https://github.com/fatal10110/js-redis-server/issues/504), [#443](https://github.com/fatal10110/js-redis-server/issues/443) |
| `set.nx-get` | - | yes | yes | yes | yes | yes | yes | [#305](https://github.com/fatal10110/js-redis-server/issues/305) |
| `set.past-deadline-deletes` | - | - | - | - | - | yes | yes | [#527](https://github.com/fatal10110/js-redis-server/issues/527) |
| `set.union-diff-hashtable` | - | - | - | - | yes | yes | yes | [#504](https://github.com/fatal10110/js-redis-server/issues/504), [#443](https://github.com/fatal10110/js-redis-server/issues/443) |
| `shutdown.now-force-abort` | - | yes | yes | yes | yes | yes | yes | [#304](https://github.com/fatal10110/js-redis-server/issues/304) |
| `shutdown.safe` | - | - | - | - | - | - | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216), [#655](https://github.com/fatal10110/js-redis-server/issues/655) |
| `sort.cluster-get-hash` | - | - | - | yes | yes | - | yes | [#387](https://github.com/fatal10110/js-redis-server/issues/387) |
| `sort.cluster-pattern-slot` | - | - | - | yes | yes | yes | yes | [#387](https://github.com/fatal10110/js-redis-server/issues/387) |
| `spop.srem-batches` | - | - | yes | yes | yes | yes | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752), [#763](https://github.com/fatal10110/js-redis-server/issues/763) |
| `stream.consumer-active-time` | - | - | yes | yes | yes | yes | yes | [#507](https://github.com/fatal10110/js-redis-server/issues/507), [#498](https://github.com/fatal10110/js-redis-server/issues/498) |
| `stream.consumer-group-lag` | - | yes | yes | yes | yes | yes | yes | [#507](https://github.com/fatal10110/js-redis-server/issues/507), [#498](https://github.com/fatal10110/js-redis-server/issues/498) |
| `stream.group-lag-read-first-id-check` | - | - | - | yes | yes | - | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528), [#495](https://github.com/fatal10110/js-redis-server/issues/495), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `stream.group-lag-shortcuts` | - | - | - | yes | yes | - | - | [#528](https://github.com/fatal10110/js-redis-server/issues/528), [#495](https://github.com/fatal10110/js-redis-server/issues/495), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `stream.group-lag-tombstone-check` | - | - | - | yes | yes | - | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528), [#495](https://github.com/fatal10110/js-redis-server/issues/495), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `stream.implicit-consumer-event` | - | yes | yes | yes | yes | yes | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528), [#495](https://github.com/fatal10110/js-redis-server/issues/495), [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `stream.xautoclaim-deleted-ids` | - | yes | yes | yes | yes | yes | yes | [#306](https://github.com/fatal10110/js-redis-server/issues/306) |
| `stream.xread-unbalanced-plus-wording` | - | - | - | - | yes | - | - | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `stream.xread-unbalanced-wording` | - | - | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `timeout.ceil-ms` | - | yes | yes | yes | yes | yes | yes | [#576](https://github.com/fatal10110/js-redis-server/issues/576), [#577](https://github.com/fatal10110/js-redis-server/issues/577), [#592](https://github.com/fatal10110/js-redis-server/issues/592) |
| `timeout.ms-overflow-check` | - | - | yes | yes | yes | yes | yes | [#250](https://github.com/fatal10110/js-redis-server/issues/250), [#251](https://github.com/fatal10110/js-redis-server/issues/251) |
| `transaction.refusal-empties-queue` | - | - | - | - | - | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519), [#590](https://github.com/fatal10110/js-redis-server/issues/590) |
| `transaction.watch-dirty-stops-queue` | - | yes | yes | yes | yes | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519), [#590](https://github.com/fatal10110/js-redis-server/issues/590) |
| `watch.ignores-expired-key` | - | yes | yes | yes | yes | yes | yes | [#699](https://github.com/fatal10110/js-redis-server/issues/699) |
| `xadd.auto-seq-id` | - | yes | yes | yes | yes | yes | yes | [#735](https://github.com/fatal10110/js-redis-server/issues/735), [#741](https://github.com/fatal10110/js-redis-server/issues/741), [#782](https://github.com/fatal10110/js-redis-server/issues/782), [#737](https://github.com/fatal10110/js-redis-server/issues/737) |
| `xgroup.help-entriesread` | - | yes | yes | yes | yes | yes | yes | [#435](https://github.com/fatal10110/js-redis-server/issues/435), [#436](https://github.com/fatal10110/js-redis-server/issues/436), [#439](https://github.com/fatal10110/js-redis-server/issues/439) |
| `xread.plus-id` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `xreadgroup.propagates-group-id` | - | - | - | yes | yes | yes | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752), [#763](https://github.com/fatal10110/js-redis-server/issues/763) |
| `xreadgroup.unblocked-error` | - | yes | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `xsetid.entries-added` | - | yes | yes | yes | yes | yes | yes | [#370](https://github.com/fatal10110/js-redis-server/issues/370) |
| `xsetid.max-deleted-check` | - | - | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `zrank.withscore` | - | - | yes | yes | yes | yes | yes | [#370](https://github.com/fatal10110/js-redis-server/issues/370) |
| `zscan.noscores` | - | - | - | - | - | yes | yes | [#635](https://github.com/fatal10110/js-redis-server/issues/635), [#642](https://github.com/fatal10110/js-redis-server/issues/642) |
| `zset.add-longest-member-hint` | - | - | - | - | - | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.add-size-hint` | - | - | yes | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.listpack-integer-scores` | - | yes | yes | yes | yes | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519), [#583](https://github.com/fatal10110/js-redis-server/issues/583), [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.numkeys-quoted-wording` | - | yes | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522), [#511](https://github.com/fatal10110/js-redis-server/issues/511) |
| `zset.pop-count-positive` | - | yes | yes | yes | yes | yes | yes | [#610](https://github.com/fatal10110/js-redis-server/issues/610) |
| `zset.rangestore-unknown-length-listpack` | - | - | - | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.rangestore-unknown-length-skiplist` | - | - | yes | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |

## Not modelled

Version differences of the real servers that no profile reproduces.

| Item | Real servers that have it | Issue |
| --- | --- | --- |
| Redis Stack module commands bundled with Redis 8.0 (`FT.*`, `JSON.*`, `bf.*`, `cf.*`, `cms.*`, `topk.*`, `tdigest.*`, `TS.*`), and their `HELLO` `modules` entries | redis 8.0.0 | out of scope |
| `VISMEMBER` | redis 8.0.0 | [#853](https://github.com/fatal10110/js-redis-server/issues/853) |
| `COMMANDLOG` | valkey 9.0.0 (new in 8.1) | out of scope |
| `SET ... IFEQ` | valkey 9.0.0 (new in 8.1) | out of scope |
