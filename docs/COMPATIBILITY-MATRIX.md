# Compatibility matrix

A lookup table: which [compatibility profile](API.md#compatibility-profiles) has
which command, subcommand and behavior.

- **Choosing a profile, or wondering why a reply differs?** Read
  [what changes between profiles](PROFILE-DIFFERENCES.md) first. It explains the
  differences in words, by command family.
- **Need a yes or no for one command or feature id?** Search this page.
- **Want to know what a command supports?** See
  [command coverage](COMMANDS.md).

`yes` means that the profile has it, `-` that it does not. The last column links
the issue in which it was added.

- [Profiles](#profiles)
- [Root commands](#root-commands)
- [Container subcommands](#container-subcommands)
- [Behavior gates](#behavior-gates)
- [Not modelled](#not-modelled)
- [For maintainers: updating the tables](#for-maintainers-updating-the-tables)

## Profiles

Each preset stands for one release:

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

Commands that depend on the version. On a profile with `-`, the command answers
`unknown command`, as on the real server.

A command that is not listed does not depend on the profile. It either works on
all of them or [is not implemented](COMMANDS.md). A listed command with `yes`
everywhere is there from Redis 6.2 on, so only a [custom
version](API.md#other-versions) before that lacks it.

| Command | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bitfield_ro` | yes | yes | yes | yes | yes | yes | yes | [#322](https://github.com/fatal10110/js-redis-server/issues/322) |
| `blmove` | yes | yes | yes | yes | yes | yes | yes | [#111](https://github.com/fatal10110/js-redis-server/issues/111) |
| `blmpop` | - | yes | yes | yes | yes | yes | yes | [#112](https://github.com/fatal10110/js-redis-server/issues/112) |
| `bzmpop` | - | yes | yes | yes | yes | yes | yes | [#108](https://github.com/fatal10110/js-redis-server/issues/108) |
| `copy` | yes | yes | yes | yes | yes | yes | yes | [#46](https://github.com/fatal10110/js-redis-server/issues/46) |
| `delifeq` | - | - | - | - | - | - | yes | [#645](https://github.com/fatal10110/js-redis-server/issues/645) |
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
| `hexpiretime` | - | - | - | yes | yes | - | yes | [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hgetdel` | - | - | - | - | yes | - | - | [#257](https://github.com/fatal10110/js-redis-server/issues/257) |
| `hgetex` | - | - | - | - | yes | - | yes | [#256](https://github.com/fatal10110/js-redis-server/issues/256) |
| `host:` | yes | - | - | - | - | - | - | [#718](https://github.com/fatal10110/js-redis-server/issues/718) |
| `hpersist` | - | - | - | yes | yes | - | yes | [#255](https://github.com/fatal10110/js-redis-server/issues/255) |
| `hpexpire` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hpexpireat` | - | - | - | yes | yes | - | yes | [#254](https://github.com/fatal10110/js-redis-server/issues/254) |
| `hpexpiretime` | - | - | - | yes | yes | - | yes | [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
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
| `vismember` | - | - | - | - | yes | - | - | [#853](https://github.com/fatal10110/js-redis-server/issues/853) |
| `vlinks` | - | - | - | - | yes | - | - | [#350](https://github.com/fatal10110/js-redis-server/issues/350) |
| `vrandmember` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vrem` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vsetattr` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `vsim` | - | - | - | - | yes | - | - | [#348](https://github.com/fatal10110/js-redis-server/issues/348) |
| `waitaof` | - | - | yes | yes | yes | yes | yes | [#340](https://github.com/fatal10110/js-redis-server/issues/340) |
| `xautoclaim` | yes | yes | yes | yes | yes | yes | yes | [#19](https://github.com/fatal10110/js-redis-server/issues/19) |
| `zintercard` | - | yes | yes | yes | yes | yes | yes | [#107](https://github.com/fatal10110/js-redis-server/issues/107) |
| `zmpop` | - | yes | yes | yes | yes | yes | yes | [#108](https://github.com/fatal10110/js-redis-server/issues/108) |
| `zmscore` | yes | yes | yes | yes | yes | yes | yes | [#109](https://github.com/fatal10110/js-redis-server/issues/109) |

## Container subcommands

Subcommands, such as `CLIENT NO-EVICT`, that not every profile has.

`yes` means that the profile knows the name. It does not always mean that this
package implements the subcommand: see [command coverage](COMMANDS.md). The column
of `redis-6.2` is `-` everywhere, because that version has no list of
subcommands.

| Subcommand | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `acl dryrun` | - | yes | yes | yes | yes | yes | yes | [#305](https://github.com/fatal10110/js-redis-server/issues/305) |
| `client capa` | - | - | - | - | - | yes | yes | [#842](https://github.com/fatal10110/js-redis-server/issues/842) |
| `client import-source` | - | - | - | - | - | - | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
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

Differences inside a command: options, reply shapes and error texts. Each row is a
feature id, which you can also ask for in code:
[`profile.has('hscan.novalues')`](API.md#resolvecompatibilityprofile-and-version-gates).

- [What changes between profiles](PROFILE-DIFFERENCES.md) describes the ones that
  a test is likely to notice. The comments in
  [`feature-gates.ts`](../src/core/compatibility/feature-gates.ts) describe each
  one, with the exact versions.
- A row with `-` everywhere came in a later release or patch than any preset. Only
  a [custom version](API.md#other-versions) has it.

| Feature id | redis-6.2 | redis-7.0 | redis-7.2 | redis-7.4 | redis-8.0 | valkey-8.0 | valkey-9.0 | Issue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `acl.cat-name-limit` | - | yes | yes | yes | yes | yes | yes | [#343](https://github.com/fatal10110/js-redis-server/issues/343) |
| `acl.check-cmd` | - | yes | yes | yes | yes | yes | yes | [#866](https://github.com/fatal10110/js-redis-server/issues/866) |
| `acl.commandlog` | - | - | - | - | - | - | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.default-resetchannels` | - | yes | yes | yes | yes | yes | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.default-sanitize-payload` | - | - | yes | yes | yes | yes | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.denial-names-user` | - | - | yes | yes | yes | yes | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.dryrun` | - | yes | yes | yes | yes | yes | yes | [#305](https://github.com/fatal10110/js-redis-server/issues/305) |
| `acl.log-entry-ids` | - | - | yes | yes | yes | yes | yes | [#343](https://github.com/fatal10110/js-redis-server/issues/343) |
| `acl.log-off-at-zero` | - | - | - | yes | yes | yes | yes | [#343](https://github.com/fatal10110/js-redis-server/issues/343) |
| `acl.log-script-context` | - | yes | yes | yes | yes | yes | yes | [#343](https://github.com/fatal10110/js-redis-server/issues/343) |
| `acl.recorded-command-rules` | - | - | yes | yes | yes | yes | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.selectors` | - | yes | yes | yes | yes | yes | yes | [#342](https://github.com/fatal10110/js-redis-server/issues/342) |
| `acl.valkey-file-wording` | - | - | - | - | - | yes | yes | [#344](https://github.com/fatal10110/js-redis-server/issues/344) |
| `auth.before-command-lookup` | - | - | - | - | - | - | yes | [#649](https://github.com/fatal10110/js-redis-server/issues/649) |
| `bgsave.cancel` | - | - | - | - | - | - | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216) |
| `bit.byte-bit-range` | - | yes | yes | yes | yes | yes | yes | [#322](https://github.com/fatal10110/js-redis-server/issues/322) |
| `bitcount.start-only` | - | - | - | - | - | yes | yes | [#643](https://github.com/fatal10110/js-redis-server/issues/643) |
| `bitmap.noop-write-unsignalled` | - | yes | yes | yes | yes | yes | yes | [#703](https://github.com/fatal10110/js-redis-server/issues/703) |
| `bitmap.range-before-lookup` | - | - | - | yes | yes | yes | yes | [#658](https://github.com/fatal10110/js-redis-server/issues/658) |
| `blocking.reexecute-on-wake` | - | - | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `client.capa` | - | - | - | - | - | yes | yes | [#842](https://github.com/fatal10110/js-redis-server/issues/842) |
| `client.import-source` | - | - | - | - | - | - | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `client.info-multi-lazy-state` | - | - | - | - | - | - | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `client.kill.id-list` | - | - | - | - | - | - | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.kill.id-positive` | - | yes | yes | yes | yes | yes | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.kill.maxage` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `client.kill.type-primary` | - | - | - | - | - | yes | yes | [#249](https://github.com/fatal10110/js-redis-server/issues/249) |
| `client.list.capa` | - | - | - | - | - | - | yes | [#496](https://github.com/fatal10110/js-redis-server/issues/496) |
| `client.list.io-thread` | - | - | - | - | yes | - | - | [#496](https://github.com/fatal10110/js-redis-server/issues/496) |
| `client.list.kill-filters` | - | - | - | - | - | - | yes | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `client.list.net-stats` | - | - | - | - | - | yes | yes | [#496](https://github.com/fatal10110/js-redis-server/issues/496) |
| `client.list.redis7-fields` | - | yes | yes | yes | yes | yes | yes | [#496](https://github.com/fatal10110/js-redis-server/issues/496) |
| `client.list.watch` | - | - | - | yes | yes | yes | yes | [#496](https://github.com/fatal10110/js-redis-server/issues/496) |
| `client.name-c-string` | - | - | yes | yes | yes | yes | yes | [#879](https://github.com/fatal10110/js-redis-server/issues/879) |
| `client.no-evict` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `client.no-touch` | - | - | yes | yes | yes | yes | yes | [#251](https://github.com/fatal10110/js-redis-server/issues/251) |
| `client.pause.extra-args` | - | - | - | - | - | - | yes | [#250](https://github.com/fatal10110/js-redis-server/issues/250) |
| `client.pending-close-ignores-pushes` | - | - | - | - | - | yes | yes | [#731](https://github.com/fatal10110/js-redis-server/issues/731), [#760](https://github.com/fatal10110/js-redis-server/issues/760) |
| `client.reply-buffer-shrinks` | - | yes | yes | yes | yes | yes | yes | [#574](https://github.com/fatal10110/js-redis-server/issues/574) |
| `client.reset-clears-no-evict` | - | - | yes | yes | yes | yes | yes | [#810](https://github.com/fatal10110/js-redis-server/issues/810) |
| `client.setinfo` | - | - | yes | yes | yes | yes | yes | [#297](https://github.com/fatal10110/js-redis-server/issues/297) |
| `client.tracking-script-command-keys` | - | - | yes | yes | yes | yes | yes | [#252](https://github.com/fatal10110/js-redis-server/issues/252) |
| `client.tracking-sync-flush-push-first` | - | - | - | yes | yes | - | - | [#252](https://github.com/fatal10110/js-redis-server/issues/252) |
| `client.unauthenticated-input-limit` | - | - | - | yes | yes | yes | yes | [#574](https://github.com/fatal10110/js-redis-server/issues/574) |
| `client.unauthenticated-output-limit` | - | - | - | yes | yes | - | yes | [#574](https://github.com/fatal10110/js-redis-server/issues/574) |
| `client.unauthenticated-output-limit-first-login` | - | - | - | - | - | yes | yes | [#574](https://github.com/fatal10110/js-redis-server/issues/574) |
| `client.unblock-extra-args` | - | - | - | - | - | - | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `client.valkey90-filters` | - | - | - | - | - | - | yes | [#647](https://github.com/fatal10110/js-redis-server/issues/647) |
| `cluster.ask-at-exec` | - | - | - | - | - | - | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85) |
| `cluster.crossslot-before-unserved` | - | - | - | - | - | - | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.exec-pubsub-in-queue-order` | - | - | - | yes | yes | - | - | [#766](https://github.com/fatal10110/js-redis-server/issues/766) |
| `cluster.exec-shard-pubsub` | - | - | - | yes | yes | yes | yes | [#696](https://github.com/fatal10110/js-redis-server/issues/696) |
| `cluster.failover-many-options` | - | - | - | - | - | - | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.flushslot` | - | - | - | - | - | - | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.follower-drops-shard-channels` | - | - | - | yes | yes | yes | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.gossip-skips-receiver` | - | - | - | yes | yes | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `cluster.ignores-databases` | - | - | yes | yes | yes | yes | yes | [#891](https://github.com/fatal10110/js-redis-server/issues/891) |
| `cluster.info-links-buffer-line` | - | yes | yes | yes | yes | yes | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.info-node-fail-counts` | - | - | - | - | - | - | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `cluster.links` | - | yes | yes | yes | yes | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `cluster.links-message-queue` | - | - | yes | yes | yes | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `cluster.lost-keys-signalled` | - | - | yes | yes | yes | yes | yes | [#884](https://github.com/fatal10110/js-redis-server/issues/884) |
| `cluster.migrateslots` | - | - | - | - | - | - | yes | [#845](https://github.com/fatal10110/js-redis-server/issues/845) |
| `cluster.migrating-mixed-keys-tryagain` | - | yes | yes | yes | yes | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85) |
| `cluster.moved-slot-closes` | - | - | - | - | - | yes | yes | [#948](https://github.com/fatal10110/js-redis-server/issues/948) |
| `cluster.multi-db` | - | - | - | - | - | - | yes | [#301](https://github.com/fatal10110/js-redis-server/issues/301) |
| `cluster.myshardid` | - | - | yes | yes | yes | yes | yes | [#864](https://github.com/fatal10110/js-redis-server/issues/864) |
| `cluster.new-replica-redirects-blocked` | - | - | - | - | - | - | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.no-sub-replicas` | - | - | - | - | - | yes | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.node-id-whole` | - | yes | yes | yes | yes | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `cluster.open-slot-refuses-cross-db` | - | - | - | - | - | - | yes | [#807](https://github.com/fatal10110/js-redis-server/issues/807) |
| `cluster.replica-open-slots` | - | - | - | - | - | yes | yes | [#890](https://github.com/fatal10110/js-redis-server/issues/890) |
| `cluster.replicate-no-one` | - | - | - | - | - | - | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.replicate-same-master-noop` | - | - | - | - | - | yes | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.setslot-extra-args-ignored` | - | - | - | - | - | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85) |
| `cluster.shards` | - | yes | yes | yes | yes | yes | yes | [#962](https://github.com/fatal10110/js-redis-server/issues/962) |
| `cluster.slot-change-unsubscribes-anywhere` | - | - | yes | yes | yes | yes | yes | [#850](https://github.com/fatal10110/js-redis-server/issues/850) |
| `cluster.slot-ranges` | - | yes | yes | yes | yes | yes | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.slot-stats` | - | - | - | - | - | yes | yes | [#652](https://github.com/fatal10110/js-redis-server/issues/652) |
| `cluster.slot-stats-deferred-length` | - | - | - | - | - | - | yes | [#846](https://github.com/fatal10110/js-redis-server/issues/846) |
| `cluster.slotless-master-failover` | - | - | - | - | - | yes | yes | [#960](https://github.com/fatal10110/js-redis-server/issues/960) |
| `cluster.slots-node-metadata` | - | yes | yes | yes | yes | yes | yes | [#712](https://github.com/fatal10110/js-redis-server/issues/712) |
| `cluster.standalone-readonly-allowed` | - | - | - | - | - | yes | yes | [#537](https://github.com/fatal10110/js-redis-server/issues/537) |
| `cluster.standalone-readwrite-refused` | - | yes | yes | yes | yes | yes | yes | [#537](https://github.com/fatal10110/js-redis-server/issues/537) |
| `cluster.sunsubscribe-routed-as-key` | - | - | - | yes | yes | - | - | [#696](https://github.com/fatal10110/js-redis-server/issues/696) |
| `command.docs` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `command.georadius-variable-flags` | - | - | - | - | - | - | - | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `command.getkeys-single-arg` | - | - | yes | yes | yes | yes | yes | [#493](https://github.com/fatal10110/js-redis-server/issues/493) |
| `command.getkeysandflags` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `command.help-valkey-wording` | - | - | - | - | - | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `command.incomplete-stream-geo-key-specs` | - | - | - | - | - | - | - | [#521](https://github.com/fatal10110/js-redis-server/issues/521) |
| `command.info-extended-fields` | - | yes | yes | yes | yes | yes | yes | [#494](https://github.com/fatal10110/js-redis-server/issues/494) |
| `command.info-subcommands-array` | - | - | - | - | - | - | - | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `command.list` | - | yes | yes | yes | yes | yes | yes | [#494](https://github.com/fatal10110/js-redis-server/issues/494) |
| `command.protected-debug` | - | yes | yes | yes | yes | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `command.quit-table-entry` | - | yes | yes | yes | yes | yes | yes | [#452](https://github.com/fatal10110/js-redis-server/issues/452) |
| `config.availability-zone` | - | - | - | - | - | yes | yes | [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `config.get.multi-pattern` | - | yes | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506) |
| `config.io-threads-do-reads-on` | - | - | - | - | - | yes | yes | [#648](https://github.com/fatal10110/js-redis-server/issues/648) |
| `config.io-threads-do-reads-removed` | - | - | - | - | yes | - | yes | [#648](https://github.com/fatal10110/js-redis-server/issues/648) |
| `config.io-threads-dynamic` | - | - | - | - | - | - | yes | [#648](https://github.com/fatal10110/js-redis-server/issues/648) |
| `config.loglevel-nothing` | - | - | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506) |
| `config.maxmemory-samples-max-64` | - | - | - | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506) |
| `config.memory-value.reject-overflow` | - | yes | yes | yes | yes | yes | yes | [#383](https://github.com/fatal10110/js-redis-server/issues/383) |
| `config.redis7-table` | - | yes | yes | yes | yes | yes | yes | [#506](https://github.com/fatal10110/js-redis-server/issues/506) |
| `config.set.failure-message` | - | yes | yes | yes | yes | yes | yes | [#383](https://github.com/fatal10110/js-redis-server/issues/383) |
| `config.set.multi-pair` | - | yes | yes | yes | yes | yes | yes | [#419](https://github.com/fatal10110/js-redis-server/issues/419) |
| `debug.object-fast` | - | - | - | - | - | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `debug.reload-error-check-logs` | - | - | yes | yes | yes | yes | yes | [#119](https://github.com/fatal10110/js-redis-server/issues/119) |
| `decrby.min-refused` | - | yes | yes | yes | yes | yes | yes | [#872](https://github.com/fatal10110/js-redis-server/issues/872) |
| `docs.argument-display-text` | - | - | yes | yes | yes | yes | yes | [#520](https://github.com/fatal10110/js-redis-server/issues/520) |
| `double.fast-float` | - | - | - | - | yes | - | yes | [#534](https://github.com/fatal10110/js-redis-server/issues/534) |
| `double.valkey-strtod` | - | - | - | - | - | - | yes | [#534](https://github.com/fatal10110/js-redis-server/issues/534) |
| `error.expire-time-quoted-wording` | - | yes | yes | yes | yes | yes | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.lpos-rank-zero-hint` | - | yes | yes | yes | yes | yes | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.no-multi-named-wording` | - | - | - | - | - | - | yes | [#517](https://github.com/fatal10110/js-redis-server/issues/517) |
| `error.odd-pairs-arity-wording` | - | yes | yes | yes | yes | yes | yes | [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `error.replica-keyspace-wording` | - | yes | yes | yes | yes | yes | yes | [#456](https://github.com/fatal10110/js-redis-server/issues/456) |
| `error.subscribed-context-wording` | - | yes | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384), [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `error.unknown-command-wording` | - | yes | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384) |
| `error.unknown-subcommand-dispatch-timing` | - | yes | yes | yes | yes | yes | yes | [#435](https://github.com/fatal10110/js-redis-server/issues/435), [#436](https://github.com/fatal10110/js-redis-server/issues/436), [#439](https://github.com/fatal10110/js-redis-server/issues/439) |
| `error.unknown-subcommand-wording` | - | yes | yes | yes | yes | yes | yes | [#388](https://github.com/fatal10110/js-redis-server/issues/388) |
| `expire.conditions` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `function.names-checked-after-load` | - | - | - | - | - | - | yes | [#693](https://github.com/fatal10110/js-redis-server/issues/693) |
| `function.register-server-wording` | - | - | - | - | - | yes | yes | [#693](https://github.com/fatal10110/js-redis-server/issues/693) |
| `geo.coord-d2string` | - | - | - | - | yes | - | - | [#451](https://github.com/fatal10110/js-redis-server/issues/451) |
| `geo.distance-lon-epsilon` | - | - | - | - | - | - | yes | [#586](https://github.com/fatal10110/js-redis-server/issues/586) |
| `geo.distance-same-lon-shortcut` | - | yes | yes | yes | yes | yes | yes | [#586](https://github.com/fatal10110/js-redis-server/issues/586) |
| `geo.missing-member-wording` | - | - | - | - | - | - | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.store-with-options-wording` | - | yes | yes | yes | yes | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519) |
| `geo.unit-case-folding` | - | yes | yes | yes | yes | yes | yes | [#596](https://github.com/fatal10110/js-redis-server/issues/596) |
| `geosearch.bypolygon` | - | - | - | - | - | - | yes | [#646](https://github.com/fatal10110/js-redis-server/issues/646) |
| `glob.nesting-limit` | - | - | - | yes | yes | - | yes | [#692](https://github.com/fatal10110/js-redis-server/issues/692) |
| `hash.encoding-size-hint` | - | - | yes | yes | yes | yes | yes | [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hash.expired-fields-one-hdel` | - | - | - | - | - | - | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752) |
| `hash.field-args-first` | - | - | - | - | - | - | yes | [#780](https://github.com/fatal10110/js-redis-server/issues/780) |
| `hash.field-expire-int64` | - | - | - | - | - | - | yes | [#665](https://github.com/fatal10110/js-redis-server/issues/665) |
| `hash.field-ttl-count-first` | - | - | - | - | - | - | yes | [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hash.field-ttl-hashtable` | - | - | - | - | - | - | yes | [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hash.field-ttl-nearest-second` | - | - | - | - | - | - | yes | [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hash.past-time-expires` | - | - | - | - | - | - | yes | [#808](https://github.com/fatal10110/js-redis-server/issues/808) |
| `hash.write-length-check` | - | yes | yes | yes | yes | yes | yes | [#657](https://github.com/fatal10110/js-redis-server/issues/657) |
| `hello.availability-zone` | - | - | - | - | - | - | yes | [#653](https://github.com/fatal10110/js-redis-server/issues/653) |
| `hello.noauth-proto-wording` | - | - | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `hello.setname-after-auth` | - | - | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `help.acl-setuser-rules` | - | - | - | - | - | - | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-capa` | - | - | - | - | - | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-redis7-text` | - | yes | yes | yes | yes | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-valkey81-filters` | - | - | - | - | - | - | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.client-valkey90-filters` | - | - | - | - | - | - | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.cluster-bus-last` | - | - | - | yes | yes | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `help.cluster-migration` | - | - | - | - | - | - | - | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `help.cluster-slot-stats` | - | - | - | - | - | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `help.cluster-valkey-text` | - | - | - | - | - | yes | yes | [#923](https://github.com/fatal10110/js-redis-server/issues/923) |
| `help.debug-close-cluster-link` | - | - | - | - | - | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-cluster-publish-limit` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-clusterlink` | - | yes | yes | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-dict-resizing` | - | - | - | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-drop-all-packets` | - | - | - | - | - | - | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-enforce-reply-list` | - | - | - | - | - | - | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-enforce-reply-list-unindented` | - | - | - | - | - | - | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-force-free-primary` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-force-tls-write-error` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-htstats-full` | - | - | yes | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-pause-before-psync` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-pause-cron` | yes | yes | yes | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-protect-client` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-quicklist-default` | - | yes | yes | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-redis7-text` | - | yes | yes | yes | yes | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-redis74-text` | - | - | - | yes | yes | - | - | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-redis8-text` | - | - | - | - | yes | - | - | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-redis810-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-redis812-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-redis82-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-redis84-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-redis86-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-redis88-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-reload-flush` | yes | yes | yes | yes | yes | yes | yes | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-set-close-after-reply` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-sweep-tracking` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-sweep-tracking-two-lines` | - | - | - | - | - | yes | yes | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-valkey-text` | - | - | - | - | - | yes | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-valkey81-text` | - | - | - | - | - | - | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-valkey9-text` | - | - | - | - | - | - | yes | [#832](https://github.com/fatal10110/js-redis-server/issues/832) |
| `help.debug-valkey91-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.debug-valkey92-text` | - | - | - | - | - | - | - | [#908](https://github.com/fatal10110/js-redis-server/issues/908) |
| `help.function-no-library-description` | - | - | - | yes | yes | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.memory-redis7-text` | - | yes | yes | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `help.script-valkey-text` | - | - | - | - | - | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `help.slowlog-get-all` | - | yes | yes | yes | yes | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `hscan.novalues` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `hsetex.extended-args` | - | - | - | - | - | - | yes | [#651](https://github.com/fatal10110/js-redis-server/issues/651) |
| `hyperloglog.overflow-check` | - | - | - | - | - | - | yes | [#664](https://github.com/fatal10110/js-redis-server/issues/664) |
| `info.acl-access-denied` | - | - | yes | yes | yes | yes | yes | [#866](https://github.com/fatal10110/js-redis-server/issues/866) |
| `info.acl-access-denied-tls-cert` | - | - | - | - | - | - | yes | [#866](https://github.com/fatal10110/js-redis-server/issues/866) |
| `info.blocked-failures-counted` | - | yes | yes | yes | yes | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.errorstats-disabled-when-full` | - | - | - | yes | yes | - | - | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.errorstats-overflow` | - | - | - | - | - | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.keyspace.subexpiry` | - | - | - | yes | yes | - | - | [#32](https://github.com/fatal10110/js-redis-server/issues/32) |
| `info.keyspace.volatile-items` | - | - | - | - | - | - | yes | [#32](https://github.com/fatal10110/js-redis-server/issues/32) |
| `info.latencystats` | - | yes | yes | yes | yes | yes | yes | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `info.multi-section` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `info.redis8-sections` | - | - | - | - | yes | - | - | [#714](https://github.com/fatal10110/js-redis-server/issues/714) |
| `info.replica-full-sync-buffer` | - | - | - | - | yes | - | - | [#340](https://github.com/fatal10110/js-redis-server/issues/340) |
| `info.script-refusals-counted` | - | yes | yes | yes | yes | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `info.unblocked-rejected` | - | - | - | - | - | - | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `latency.doctor-redis8-url` | - | - | - | - | yes | - | - | [#337](https://github.com/fatal10110/js-redis-server/issues/337) |
| `latency.doctor-valkey-text` | - | - | - | - | - | yes | yes | [#337](https://github.com/fatal10110/js-redis-server/issues/337) |
| `latency.histogram` | - | yes | yes | yes | yes | yes | yes | [#337](https://github.com/fatal10110/js-redis-server/issues/337) |
| `list.large-element-plain-node` | - | - | - | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `lolwut.redis8` | - | - | - | - | - | - | - | [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lolwut.redis8-signature` | - | - | - | - | - | - | - | [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lolwut.valkey9` | - | - | - | - | - | - | yes | [#338](https://github.com/fatal10110/js-redis-server/issues/338) |
| `lpos.rank-range-check` | - | - | yes | yes | yes | yes | yes | [#592](https://github.com/fatal10110/js-redis-server/issues/592) |
| `lrem.count-range-check` | - | - | - | yes | yes | yes | yes | [#704](https://github.com/fatal10110/js-redis-server/issues/704) |
| `lset.int-index` | - | - | yes | yes | yes | yes | yes | [#704](https://github.com/fatal10110/js-redis-server/issues/704) |
| `may-replicate.cluster-setslot` | - | - | - | - | - | yes | yes | [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `may-replicate.cluster-syncslots` | - | - | - | - | - | - | yes | [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `may-replicate.redis7-table` | - | yes | yes | yes | yes | yes | yes | [#568](https://github.com/fatal10110/js-redis-server/issues/568) |
| `memory.stats-redis7-fields` | - | yes | yes | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-redis74-fields` | - | - | - | yes | yes | yes | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-redis8-fields` | - | - | - | - | yes | - | - | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `memory.stats-slot-migration-fields` | - | - | - | - | - | - | yes | [#336](https://github.com/fatal10110/js-redis-server/issues/336) |
| `migrate.connect-timeout-error` | - | - | - | yes | yes | yes | yes | [#205](https://github.com/fatal10110/js-redis-server/issues/205) |
| `monitor.skips-postponed` | - | - | yes | yes | yes | yes | yes | [#776](https://github.com/fatal10110/js-redis-server/issues/776) |
| `monitor.skips-postponed-fixed` | - | - | - | - | - | - | yes | [#776](https://github.com/fatal10110/js-redis-server/issues/776) |
| `notify.keyspace.keymiss-hgetex` | - | - | - | - | - | - | yes | [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `notify.keyspace.keymiss-store-sources` | - | yes | yes | yes | yes | yes | yes | [#514](https://github.com/fatal10110/js-redis-server/issues/514) |
| `notify.keyspace.new-key-class` | - | yes | yes | yes | yes | yes | yes | [#416](https://github.com/fatal10110/js-redis-server/issues/416) |
| `notify.past-deadline-expired-event` | - | - | - | - | - | - | yes | [#527](https://github.com/fatal10110/js-redis-server/issues/527) |
| `object.embedded-key` | - | - | - | - | - | - | yes | [#117](https://github.com/fatal10110/js-redis-server/issues/117) |
| `persistence.scheduled-in-exec` | - | yes | yes | yes | yes | yes | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216) |
| `pfdebug.fixed-arity` | - | yes | yes | yes | yes | yes | yes | [#345](https://github.com/fatal10110/js-redis-server/issues/345) |
| `pfdebug.simd` | - | - | - | - | yes | - | yes | [#345](https://github.com/fatal10110/js-redis-server/issues/345) |
| `protocol.header-scan-past-nul` | - | - | - | - | - | - | yes | [#505](https://github.com/fatal10110/js-redis-server/issues/505) |
| `protocol.inline-adjacent-quotes` | - | - | - | - | - | - | yes | [#505](https://github.com/fatal10110/js-redis-server/issues/505) |
| `protocol.inline-drops-0xff` | - | - | - | - | - | - | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `protocol.multibulk-count-int-max` | - | yes | yes | yes | yes | yes | yes | [#441](https://github.com/fatal10110/js-redis-server/issues/441) |
| `protocol.strict-crlf` | - | - | - | - | - | - | - | [#521](https://github.com/fatal10110/js-redis-server/issues/521) |
| `pubsub.resp3-publish-reply-first` | - | - | yes | yes | yes | yes | yes | [#297](https://github.com/fatal10110/js-redis-server/issues/297) |
| `pubsub.sharded` | - | yes | yes | yes | yes | yes | yes | [#296](https://github.com/fatal10110/js-redis-server/issues/296) |
| `pubsub.unsubscribe-nosub` | - | - | - | - | - | yes | yes | [#594](https://github.com/fatal10110/js-redis-server/issues/594) |
| `pubsub.unsubscribe-nosub-dropped` | - | - | - | - | - | - | yes | [#594](https://github.com/fatal10110/js-redis-server/issues/594) |
| `rdb.vector-sets` | - | - | - | - | yes | - | - | [#347](https://github.com/fatal10110/js-redis-server/issues/347) |
| `rdb.version-10` | - | yes | yes | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-11` | - | - | yes | yes | yes | yes | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-12` | - | - | - | yes | yes | - | - | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `rdb.version-80` | - | - | - | - | - | - | yes | [#202](https://github.com/fatal10110/js-redis-server/issues/202) |
| `replicaof.port-range` | - | yes | yes | yes | yes | yes | yes | [#340](https://github.com/fatal10110/js-redis-server/issues/340) |
| `replication.client-offset-of-writes` | - | - | yes | yes | yes | yes | yes | [#616](https://github.com/fatal10110/js-redis-server/issues/616) |
| `replication.valkey8` | - | - | - | - | - | yes | yes | [#340](https://github.com/fatal10110/js-redis-server/issues/340) |
| `reply.double-fpconv` | - | - | yes | yes | yes | yes | yes | [#451](https://github.com/fatal10110/js-redis-server/issues/451) |
| `reply.help-print-wording` | - | - | yes | yes | yes | yes | yes | [#491](https://github.com/fatal10110/js-redis-server/issues/491) |
| `reset.no-auth` | - | yes | yes | yes | yes | yes | yes | [#778](https://github.com/fatal10110/js-redis-server/issues/778) |
| `scan.cursor-int64-whole` | - | - | - | - | - | - | yes | [#883](https://github.com/fatal10110/js-redis-server/issues/883) |
| `scan.cursor-string2ull` | - | - | - | yes | yes | yes | yes | [#869](https://github.com/fatal10110/js-redis-server/issues/869) |
| `scan.type-unknown-error` | - | - | - | - | - | yes | yes | [#642](https://github.com/fatal10110/js-redis-server/issues/642) |
| `scan.type-without-lookup` | - | - | - | - | - | yes | yes | [#725](https://github.com/fatal10110/js-redis-server/issues/725) |
| `script.abort-error-suffix` | - | yes | yes | yes | yes | yes | yes | [#442](https://github.com/fatal10110/js-redis-server/issues/442) |
| `script.big-number-verbatim-returns` | - | yes | yes | yes | yes | yes | yes | [#449](https://github.com/fatal10110/js-redis-server/issues/449) |
| `script.cluster-crossslot-command-wording` | - | - | - | yes | yes | yes | yes | [#618](https://github.com/fatal10110/js-redis-server/issues/618) |
| `script.cluster-slot-not-served` | - | - | - | yes | yes | yes | yes | [#604](https://github.com/fatal10110/js-redis-server/issues/604) |
| `script.cluster-tryagain-wording` | - | - | - | yes | yes | yes | yes | [#85](https://github.com/fatal10110/js-redis-server/issues/85) |
| `script.load-stays-on-node` | - | yes | yes | yes | yes | yes | yes | [#763](https://github.com/fatal10110/js-redis-server/issues/763) |
| `script.noscript-short-wording` | - | - | - | - | - | yes | yes | [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.not-allowed-valkey-wording` | - | - | - | - | - | - | yes | [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `script.number-arg-integers` | - | - | - | yes | yes | yes | yes | [#894](https://github.com/fatal10110/js-redis-server/issues/894) |
| `script.redis-version-props` | - | yes | yes | yes | yes | yes | yes | [#502](https://github.com/fatal10110/js-redis-server/issues/502) |
| `script.replicate-commands-always-true` | - | yes | yes | yes | yes | yes | yes | [#894](https://github.com/fatal10110/js-redis-server/issues/894) |
| `script.set-repl-one-argument` | - | - | yes | yes | yes | yes | yes | [#894](https://github.com/fatal10110/js-redis-server/issues/894) |
| `script.shebang` | - | yes | yes | yes | yes | yes | yes | [#536](https://github.com/fatal10110/js-redis-server/issues/536) |
| `script.shebang-engine-lookup` | - | - | - | - | - | - | yes | [#536](https://github.com/fatal10110/js-redis-server/issues/536) |
| `script.show` | - | - | - | - | - | yes | yes | [#644](https://github.com/fatal10110/js-redis-server/issues/644) |
| `script.stream-block-allowed` | - | - | - | yes | yes | yes | yes | [#563](https://github.com/fatal10110/js-redis-server/issues/563) |
| `script.unknown-command-valkey-wording` | - | - | - | - | - | yes | yes | [#492](https://github.com/fatal10110/js-redis-server/issues/492) |
| `set.exat-pxat` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `set.get` | yes | yes | yes | yes | yes | yes | yes | [#295](https://github.com/fatal10110/js-redis-server/issues/295) |
| `set.ifeq` | - | - | - | - | - | - | yes | [#871](https://github.com/fatal10110/js-redis-server/issues/871) |
| `set.listpack-encoding` | - | - | yes | yes | yes | yes | yes | [#504](https://github.com/fatal10110/js-redis-server/issues/504), [#443](https://github.com/fatal10110/js-redis-server/issues/443) |
| `set.nx-get` | - | yes | yes | yes | yes | yes | yes | [#305](https://github.com/fatal10110/js-redis-server/issues/305) |
| `set.past-deadline-deletes` | - | - | - | - | - | yes | yes | [#527](https://github.com/fatal10110/js-redis-server/issues/527) |
| `set.union-diff-hashtable` | - | - | - | - | yes | yes | yes | [#504](https://github.com/fatal10110/js-redis-server/issues/504), [#443](https://github.com/fatal10110/js-redis-server/issues/443) |
| `shutdown.failover` | - | - | - | - | - | - | yes | [#829](https://github.com/fatal10110/js-redis-server/issues/829) |
| `shutdown.now-force-abort` | - | yes | yes | yes | yes | yes | yes | [#216](https://github.com/fatal10110/js-redis-server/issues/216) |
| `shutdown.safe` | - | - | - | - | - | - | yes | [#655](https://github.com/fatal10110/js-redis-server/issues/655) |
| `signal.events-first` | - | - | - | yes | yes | yes | yes | [#927](https://github.com/fatal10110/js-redis-server/issues/927) |
| `signal.hash-ttl-events-first` | - | - | - | - | - | - | yes | [#927](https://github.com/fatal10110/js-redis-server/issues/927) |
| `sort.cluster-get-hash` | - | - | - | yes | yes | - | yes | [#387](https://github.com/fatal10110/js-redis-server/issues/387) |
| `sort.cluster-pattern-slot` | - | - | - | yes | yes | yes | yes | [#387](https://github.com/fatal10110/js-redis-server/issues/387) |
| `spop.srem-batches` | - | - | yes | yes | yes | yes | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752) |
| `stream.consumer-active-time` | - | - | yes | yes | yes | yes | yes | [#498](https://github.com/fatal10110/js-redis-server/issues/498) |
| `stream.consumer-group-lag` | - | yes | yes | yes | yes | yes | yes | [#498](https://github.com/fatal10110/js-redis-server/issues/498) |
| `stream.group-lag-read-first-id-check` | - | - | - | yes | yes | - | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528) |
| `stream.group-lag-shortcuts` | - | - | - | yes | yes | - | - | [#528](https://github.com/fatal10110/js-redis-server/issues/528) |
| `stream.group-lag-tombstone-check` | - | - | - | yes | yes | - | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528) |
| `stream.implicit-consumer-event` | - | yes | yes | yes | yes | yes | yes | [#528](https://github.com/fatal10110/js-redis-server/issues/528) |
| `stream.xautoclaim-deleted-ids` | - | yes | yes | yes | yes | yes | yes | [#306](https://github.com/fatal10110/js-redis-server/issues/306) |
| `stream.xread-unbalanced-plus-wording` | - | - | - | - | yes | - | - | [#384](https://github.com/fatal10110/js-redis-server/issues/384) |
| `stream.xread-unbalanced-wording` | - | - | yes | yes | yes | yes | yes | [#384](https://github.com/fatal10110/js-redis-server/issues/384) |
| `timeout.ceil-ms` | - | yes | yes | yes | yes | yes | yes | [#577](https://github.com/fatal10110/js-redis-server/issues/577), [#592](https://github.com/fatal10110/js-redis-server/issues/592) |
| `timeout.ms-overflow-check` | - | - | yes | yes | yes | yes | yes | [#250](https://github.com/fatal10110/js-redis-server/issues/250) |
| `transaction.refusal-empties-queue` | - | - | - | - | - | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519), [#823](https://github.com/fatal10110/js-redis-server/issues/823) |
| `transaction.watch-dirty-stops-queue` | - | yes | yes | yes | yes | yes | yes | [#519](https://github.com/fatal10110/js-redis-server/issues/519), [#823](https://github.com/fatal10110/js-redis-server/issues/823) |
| `watch.ignores-expired-key` | - | yes | yes | yes | yes | yes | yes | [#699](https://github.com/fatal10110/js-redis-server/issues/699) |
| `xadd.auto-seq-id` | - | yes | yes | yes | yes | yes | yes | [#735](https://github.com/fatal10110/js-redis-server/issues/735) |
| `xgroup.help-entriesread` | - | yes | yes | yes | yes | yes | yes | [#507](https://github.com/fatal10110/js-redis-server/issues/507) |
| `xread.plus-id` | - | - | - | yes | yes | yes | yes | [#298](https://github.com/fatal10110/js-redis-server/issues/298) |
| `xreadgroup.propagates-group-id` | - | - | - | yes | yes | yes | yes | [#752](https://github.com/fatal10110/js-redis-server/issues/752) |
| `xreadgroup.unblocked-error` | - | yes | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `xsetid.entries-added` | - | yes | yes | yes | yes | yes | yes | [#213](https://github.com/fatal10110/js-redis-server/issues/213), [#259](https://github.com/fatal10110/js-redis-server/issues/259) |
| `xsetid.max-deleted-check` | - | - | yes | yes | yes | yes | yes | [#701](https://github.com/fatal10110/js-redis-server/issues/701) |
| `zrank.withscore` | - | - | yes | yes | yes | yes | yes | [#210](https://github.com/fatal10110/js-redis-server/issues/210) |
| `zscan.noscores` | - | - | - | - | - | yes | yes | [#642](https://github.com/fatal10110/js-redis-server/issues/642) |
| `zset.add-longest-member-hint` | - | - | - | - | - | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.add-size-hint` | - | - | yes | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.listpack-integer-scores` | - | yes | yes | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.numkeys-quoted-wording` | - | yes | yes | yes | yes | yes | yes | [#522](https://github.com/fatal10110/js-redis-server/issues/522) |
| `zset.pop-count-positive` | - | yes | yes | yes | yes | yes | yes | [#610](https://github.com/fatal10110/js-redis-server/issues/610) |
| `zset.rangestore-unknown-length-listpack` | - | - | - | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |
| `zset.rangestore-unknown-length-skiplist` | - | - | yes | yes | yes | yes | yes | [#512](https://github.com/fatal10110/js-redis-server/issues/512) |

## Not modelled

Differences between real versions that no profile reproduces.

| Item | Real servers that have it | Issue |
| --- | --- | --- |
| Redis Stack module commands bundled with Redis 8.0 (`FT.*`, `JSON.*`, `bf.*`, `cf.*`, `cms.*`, `topk.*`, `tdigest.*`, `TS.*`), and their `HELLO` `modules` entries | redis 8.0.0 | out of scope |
| `COMMANDLOG` | valkey 9.0.0 (new in 8.1) | [#300](https://github.com/fatal10110/js-redis-server/issues/300) |
| The takeover by a replica after `SHUTDOWN FAILOVER` on a cluster master (the option itself is accepted) | valkey 9.0.0 | [#829](https://github.com/fatal10110/js-redis-server/issues/829) |

## For maintainers: updating the tables

The tables are generated from the code, so do not edit them by hand. After you
change a gate, a gated command or the list of presets:

1. Rewrite the tables:

   ```sh
   UPDATE_MATRIX=1 node --import tsx --test tests/compatibility/matrix.test.ts
   ```

2. Fill in the Issue cell of each new row, which says `TODO`.

The tables of [Profiles](#profiles) and [Not modelled](#not-modelled) are the
exception: they are written by hand.

Two tests check this page. `tests/compatibility/matrix.test.ts` compares it with
the code. `tests-integration/compatibility/command-availability.test.ts` asks real
servers about the root commands and about every subcommand.
