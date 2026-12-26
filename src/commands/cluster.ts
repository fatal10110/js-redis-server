import { asciiLowerCase, equalsAscii } from '../core/ascii-case'
import type { CompatibilityProfile } from '../core/compatibility'
import type { RedisExecutionContext } from '../core/redis-context'
import {
  defineCommand,
  type CommandDefinition,
} from '../core/command-definition'
import { t } from '../core/command-schema'
import { formatHostPort } from '../core/network-address'
import { openSlotsHolder } from '../core/open-slots'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import {
  keyHashSlot,
  REDIS_CLUSTER_SLOT_COUNT,
  type RedisClusterNode,
  type RedisClusterTopology,
  type RedisServerState,
} from '../state'
import { parseTimeoutMs } from './blocking'
import { parseClusterSlot } from './cluster-slot'
import {
  bumpEpoch,
  changeSlotRanges,
  changeSlots,
  flushSlots,
  setConfigEpoch,
} from './cluster-slot-assignment'
import { clusterFailover, clusterReplicate } from './cluster-failover'
import {
  dropLostKeysAfterThisCommand,
  dropShardSubscribers,
  keysInSlot,
  redirectAfterThisCommand,
  resetSlotStats,
} from './cluster-slot-owner'
import {
  cancelSlotMigrations,
  getSlotMigrations,
  migrateSlots,
} from './cluster-slot-migration'
import { clusterSlotStats } from './cluster-slot-stats'
import { clusterHelpLines } from './container-help'
import {
  array,
  expectSubcommandArgCount,
  helpReply,
  integer,
  parseInt64Token,
  unknownSubcommandError,
} from './helpers'
import { asCString, subcommandSyntaxError } from '../core/subcommand-errors'
import { commandSubcommandInfo } from './introspection'
import { resetRdbFile } from './persistence'

const clusterSchema = t.object({
  // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
  // name the client sent, and a UTF-8 decode here would lose its bytes.
  subcommand: t.bulk(),
  rest: t.variadic(t.bulk()),
})

const NODE_ID_LENGTH = 40

// What Redis 8.4.0 reports for its slot migration subcommands.
const REDIS_84_MIGRATION = {
  flags: ['admin', 'stale', 'no_async_loading'],
  categories: ['@admin', '@slow', '@dangerous'],
}

// The subcommands COMMAND lists under `cluster`, in cluster and standalone
// mode alike: all the real ones, implemented here or not.
const clusterIntrospection = {
  subcommands: [
    commandSubcommandInfo('cluster|info', 2),
    commandSubcommandInfo('cluster|nodes', 2),
    commandSubcommandInfo('cluster|slots', 2),
    commandSubcommandInfo('cluster|shards', 2),
    commandSubcommandInfo('cluster|myid', 2),
    commandSubcommandInfo('cluster|myshardid', 2),
    commandSubcommandInfo('cluster|keyslot', 3),
    commandSubcommandInfo('cluster|countkeysinslot', 3),
    commandSubcommandInfo('cluster|getkeysinslot', 4),
    commandSubcommandInfo('cluster|setslot', -4),
    // Redis has it from 8.2.0, where it is not implemented.
    commandSubcommandInfo('cluster|slot-stats', -4, {
      flags: ['loading', 'stale'],
      categories: ['@slow'],
      tips: ['nondeterministic_output', 'request_policy:all_shards'],
    }),
    commandSubcommandInfo('cluster|flushslot', -3),
    commandSubcommandInfo('cluster|migrateslots', -4),
    commandSubcommandInfo('cluster|getslotmigrations', 2),
    commandSubcommandInfo('cluster|cancelslotmigrations', 2),
    // Valkey 9.0 made the argument optional (`REPLICATE NO ONE`).
    commandSubcommandInfo('cluster|replicate', profile =>
      profile.has('cluster.replicate-no-one') ? -3 : 3,
    ),
    commandSubcommandInfo('cluster|replicas', 3),
    commandSubcommandInfo('cluster|slaves', 3),
    commandSubcommandInfo('cluster|count-failure-reports', 3),
    commandSubcommandInfo('cluster|links', 2),
    commandSubcommandInfo('cluster|help', 2),
    commandSubcommandInfo('cluster|addslots', -3),
    commandSubcommandInfo('cluster|addslotsrange', -4),
    commandSubcommandInfo('cluster|bumpepoch', 2),
    commandSubcommandInfo('cluster|delslots', -3),
    commandSubcommandInfo('cluster|delslotsrange', -4),
    commandSubcommandInfo('cluster|flushslots', 2),
    commandSubcommandInfo('cluster|saveconfig', 2),
    commandSubcommandInfo('cluster|set-config-epoch', 3),
    commandSubcommandInfo('cluster|failover', -2),
    // Not implemented.
    commandSubcommandInfo('cluster|forget', 3),
    commandSubcommandInfo('cluster|meet', -4),
    commandSubcommandInfo('cluster|migration', -4, REDIS_84_MIGRATION),
    commandSubcommandInfo('cluster|reset', -2),
    commandSubcommandInfo('cluster|syncslots', -3, {
      ...REDIS_84_MIGRATION,
      tips: ['nondeterministic_output'],
    }),
  ],
}

/**
 * CLUSTER, on the node the command runs on (`ctx.server`).
 *
 * A standalone (`cluster-enabled no`) server has it in its command table, so
 * COMMAND lists it, but answers `This instance has cluster support disabled`
 * for every call that reaches it (#537). From 7.0 an unknown subcommand, or a
 * wrong argument count for a known one, never does: command lookup refuses it
 * first (`CommandExecutor.plan()`), as on a real server. 6.2 has no such
 * lookup, so there everything after the container's own arity check is refused
 * as disabled. Captured from redis-server 7.0.15:
 *
 * ```
 * CLUSTER INFO        -> -ERR This instance has cluster support disabled
 * CLUSTER HELP        -> -ERR This instance has cluster support disabled
 * CLUSTER BOGUS       -> -ERR unknown subcommand 'BOGUS'. Try CLUSTER HELP.
 * CLUSTER INFO extra  -> -ERR wrong number of arguments for 'cluster|info' command
 * ```
 */
export const clusterCommand = defineCommand({
  name: 'cluster',
  schema: clusterSchema,
  flags: ['admin'],
  introspection: clusterIntrospection,
  keys: () => [],
  execute: (args, ctx) => {
    const { clusterNode, clusterTopology: topology } = ctx.server
    if (!clusterNode) {
      throw errors.clusterSupportDisabled()
    }
    const localNodeId = clusterNode.id
    const { profile } = ctx.server
    const subcommand = asciiLowerCase(args.subcommand.toString())
    const expectArgs = (count: number) =>
      expectSubcommandArgCount(
        'CLUSTER',
        args.subcommand,
        args.rest,
        count,
        profile,
      )

    switch (subcommand) {
      case 'slots':
        expectArgs(0)
        return clusterSlots(topology, ctx.server.profile)
      case 'shards':
        // Unknown on 6.2, which has no lookup to refuse it before.
        if (profile.has('cluster.shards')) {
          expectArgs(0)
          return clusterShards(ctx.server)
        }
        break
      case 'nodes':
        expectArgs(0)
        return clusterNodes(ctx.server, localNodeId)
      case 'info':
        expectArgs(0)
        return clusterInfo(ctx.server, localNodeId)
      case 'myid':
        expectArgs(0)
        return RedisResult.create(
          RedisValue.bulkString(Buffer.from(localNodeId)),
        )
      case 'myshardid':
        // An unknown subcommand before Redis 7.2: lookup refuses it there,
        // but not on 6.2.
        if (ctx.server.profile.has('cluster.myshardid')) {
          expectArgs(0)
          return RedisResult.create(
            RedisValue.bulkString(Buffer.from(topology.shardId(localNodeId))),
          )
        }
        break
      case 'keyslot':
        expectSubcommandArgs(args.rest, 1, args.subcommand, ctx)
        return RedisResult.create(RedisValue.integer(keyHashSlot(args.rest[0])))
      case 'countkeysinslot': {
        expectSubcommandArgs(args.rest, 1, args.subcommand, ctx)
        const slot = parseInt64Token(args.rest[0])
        if (slot < 0n || slot >= BigInt(REDIS_CLUSTER_SLOT_COUNT)) {
          throw new RedisCommandError('Invalid slot')
        }
        return RedisResult.create(
          RedisValue.integer(keysInSlot(ctx.db, Number(slot)).length),
        )
      }
      case 'getkeysinslot': {
        expectSubcommandArgs(args.rest, 2, args.subcommand, ctx)
        const slot = parseInt64Token(args.rest[0])
        const count = parseInt64Token(args.rest[1])
        if (
          slot < 0n ||
          slot >= BigInt(REDIS_CLUSTER_SLOT_COUNT) ||
          count < 0n
        ) {
          throw new RedisCommandError('Invalid slot or number of keys')
        }
        const keys = keysInSlot(ctx.db, Number(slot))
        return RedisResult.create(
          RedisValue.array(
            keys
              .slice(
                0,
                count > BigInt(keys.length) ? keys.length : Number(count),
              )
              .map(key => RedisValue.bulkString(Buffer.from(key))),
          ),
        )
      }
      case 'setslot':
        if (args.rest.length < 2) {
          throw subcommandSyntaxError(
            'CLUSTER',
            args.subcommand,
            ctx.server.profile,
          )
        }
        return clusterSetSlot(args.rest, topology, localNodeId, ctx.server)
      case 'addslots':
        return changeSlots(args.subcommand, args.rest, 'add', ctx.server)
      case 'delslots':
        return changeSlots(args.subcommand, args.rest, 'delete', ctx.server)
      case 'addslotsrange':
        if (profile.has('cluster.slot-ranges')) {
          return changeSlotRanges(args.subcommand, args.rest, 'add', ctx.server)
        }
        break
      case 'delslotsrange':
        if (profile.has('cluster.slot-ranges')) {
          return changeSlotRanges(
            args.subcommand,
            args.rest,
            'delete',
            ctx.server,
          )
        }
        break
      case 'flushslots':
        expectArgs(0)
        return flushSlots(ctx.server)
      case 'bumpepoch':
        expectArgs(0)
        return bumpEpoch(topology, localNodeId)
      case 'set-config-epoch':
        expectArgs(1)
        return setConfigEpoch(args.rest[0], topology)
      case 'saveconfig':
        // Writes nodes.conf, a file the mock does not have.
        expectArgs(0)
        return RedisResult.ok()
      case 'slot-stats':
        if (ctx.server.profile.has('cluster.slot-stats')) {
          return clusterSlotStats(args.subcommand, args.rest, ctx.server)
        }
        break
      case 'flushslot':
        if (ctx.server.profile.has('cluster.flushslot')) {
          return clusterFlushSlot(args.subcommand, args.rest, ctx)
        }
        break
      case 'migrateslots':
        if (ctx.server.profile.has('cluster.migrateslots')) {
          return migrateSlots(args.rest, localNodeId, ctx.server)
        }
        break
      case 'getslotmigrations':
        if (ctx.server.profile.has('cluster.migrateslots')) {
          return getSlotMigrations(ctx.server)
        }
        break
      case 'cancelslotmigrations':
        if (ctx.server.profile.has('cluster.migrateslots')) {
          return cancelSlotMigrations(ctx.server)
        }
        break
      case 'replicate':
        if (args.rest.length > 1 && profile.has('cluster.replicate-no-one')) {
          return clusterReplicateNoOne(args.subcommand, args.rest, ctx.server)
        }
        expectArgs(1)
        return clusterReplicate(
          lookupNode(args.rest[0], ctx.server),
          ctx.server,
        )
      case 'failover':
        return clusterFailover(args.subcommand, args.rest, ctx.server)
      case 'replicas':
      case 'slaves':
        expectArgs(1)
        return clusterReplicas(args.rest[0], ctx.server, localNodeId)
      case 'count-failure-reports':
        expectArgs(1)
        lookupNode(args.rest[0], ctx.server)
        // No node of the mock ever fails.
        return integer(0)
      case 'links':
        // An unknown subcommand on 6.2.
        if (profile.has('cluster.links')) {
          expectArgs(0)
          return clusterLinks(ctx.server, localNodeId)
        }
        break
      case 'help':
        expectArgs(0)
        return helpReply(clusterHelpLines(profile), profile)
    }
    throw unknownSubcommandError('CLUSTER', args.subcommand, ctx.server.profile)
  },
})

/**
 * ASKING: the client follows an `-ASK` redirect, so its next command may use
 * a slot this node is importing. The flag lasts one command, or until EXEC
 * when the client then opens MULTI (see `ClientSession.execute`). A script's
 * own ASKING changes nothing: Redis copies the caller's flag onto the script
 * client before every call. A standalone server refuses it, on every version.
 */
export const askingCommand = defineCommand({
  name: 'asking',
  schema: t.object({}),
  flags: ['fast'],
  keys: () => [],
  execute: (_args, ctx) => {
    if (!ctx.server.clusterEnabled) {
      throw errors.clusterSupportDisabled()
    }
    if (!ctx.inScript) {
      ctx.session.setClusterAsking(true)
    }
    return RedisResult.ok()
  },
})

/**
 * Refused on a standalone server up to Valkey 8.0, which accepts it (see
 * `cluster.standalone-readonly-allowed`). Accepting it only sets the flag a
 * cluster node's routing reads; standalone mode has no such routing.
 */
export const readonlyCommand = defineCommand({
  name: 'readonly',
  schema: t.object({}),
  flags: ['readonly', 'fast'],
  keys: () => [],
  execute: (_args, { server, session }) => {
    if (
      !server.clusterEnabled &&
      !server.profile.has('cluster.standalone-readonly-allowed')
    ) {
      throw errors.clusterSupportDisabled()
    }
    session.setClusterReadOnly(true)
    return RedisResult.ok()
  },
})

/**
 * Accepted on a standalone 6.2, refused from Redis 7.0 / Valkey 7.2 (see
 * `cluster.standalone-readwrite-refused`), accepted again from Valkey 8.0.
 */
export const readwriteCommand = defineCommand({
  name: 'readwrite',
  schema: t.object({}),
  flags: ['readonly', 'fast'],
  keys: () => [],
  execute: (_args, { server, session }) => {
    if (
      !server.clusterEnabled &&
      server.profile.has('cluster.standalone-readwrite-refused') &&
      !server.profile.has('cluster.standalone-readonly-allowed')
    ) {
      throw errors.clusterSupportDisabled()
    }
    session.setClusterReadOnly(false)
    return RedisResult.ok()
  },
})

export const clusterCommands: readonly CommandDefinition[] = [
  clusterCommand,
  readonlyCommand,
  readwriteCommand,
  askingCommand,
]

/**
 * A known subcommand given the wrong number of arguments. From 7.0 the
 * command table's arity refuses it before CLUSTER runs; 6.2 has no such
 * lookup and answers its syntax error.
 */
function expectSubcommandArgs(
  rest: readonly Buffer[],
  count: number,
  subcommand: Buffer,
  ctx: { server: { profile: CompatibilityProfile } },
): void {
  if (rest.length !== count) {
    throw subcommandSyntaxError('CLUSTER', subcommand, ctx.server.profile)
  }
}

/**
 * CLUSTER SETSLOT `<slot>` MIGRATING|IMPORTING|NODE `<id>` | STABLE
 * (redis 7.2.4 cluster.c, valkey 8.0.0 `clusterParseSetSlotCommand`). The
 * open-slot state is this node's own; NODE moves the slot for every node
 * at once (the mock has no gossip), and an old owner that was not the one asked
 * deletes the keys it still holds there and, from Valkey 8.0, no longer has the
 * slot MIGRATING. A master that gives its last slot away stays a master here,
 * where a real one turns into a replica of the new owner
 * (`cluster-allow-replica-migration`).
 */
function clusterSetSlot(
  rest: readonly Buffer[],
  topology: RedisClusterTopology,
  localNodeId: string,
  server: RedisServerState,
): RedisResult {
  const { profile } = server
  if (topology.getNode(localNodeId)?.role !== 'master') {
    throw new RedisCommandError('Please use SETSLOT only with masters.')
  }
  if (server.slotMigrations.inProgress().length > 0) {
    throw new RedisCommandError('Slot export in progress.')
  }

  const slot = parseClusterSlot(rest[0])
  const action = asciiLowerCase(rest[1].toString())
  const argc = rest.length + 2
  // Valkey 8.0+ takes optional arguments after the action, and reads them once
  // the action itself is checked.
  const optional = profile.has('cluster.setslot-extra-args-ignored')
  const fits = (expected: number) =>
    optional ? argc >= expected : argc === expected
  const checkOptions = (from: number) => {
    if (optional) checkSetSlotTimeout(rest.slice(from), profile)
  }
  const owner = topology.getSlotOwner(slot)
  const lookupMaster = (unknown: string): RedisClusterNode => {
    const id = rest[2].toString()
    const node = topology.getNode(id)
    if (!node) {
      throw new RedisCommandError(`${unknown} ${id}`)
    }
    if (node.role !== 'master') {
      throw new RedisCommandError('Target node is not a master')
    }
    return node
  }

  if (action === 'migrating' && fits(5)) {
    if (owner?.id !== localNodeId) {
      throw new RedisCommandError(`I'm not the owner of hash slot ${slot}`)
    }
    const target = lookupMaster("I don't know about node")
    checkOptions(3)
    topology.setMigrating(localNodeId, slot, target.id)
  } else if (action === 'importing' && fits(5)) {
    if (owner?.id === localNodeId) {
      throw new RedisCommandError(`I'm already the owner of hash slot ${slot}`)
    }
    const source = lookupMaster("I don't know about node")
    checkOptions(3)
    topology.setImporting(localNodeId, slot, source.id)
  } else if (action === 'stable' && fits(4)) {
    checkOptions(2)
    topology.setImporting(localNodeId, slot, null)
    topology.setMigrating(localNodeId, slot, null)
  } else if (action === 'node' && fits(5)) {
    const target = lookupMaster('Unknown node')
    const holdsKeys = server.databases.some(
      database => keysInSlot(database, slot).length > 0,
    )
    if (owner?.id === localNodeId && target.id !== localNodeId && holdsKeys) {
      throw new RedisCommandError(
        `Can't assign hashslot ${slot} to a different node while I still hold keys for this hash slot.`,
      )
    }
    checkOptions(3)
    if (!holdsKeys) {
      topology.setMigrating(localNodeId, slot, null)
    }
    server.keepClusterState()
    topology.assignSlot(slot, target.id)
    resetSlotStats(server, slot, owner?.id !== target.id)
    if (owner && owner.id !== target.id) {
      if (profile.has('cluster.moved-slot-closes')) {
        topology.setMigrating(owner.id, slot, null)
      }
      dropShardSubscribers(server, [slot], owner.id)
      dropLostKeysAfterThisCommand(server, slot, owner.id)
    }
    if (target.id === localNodeId) {
      topology.setImporting(localNodeId, slot, null)
    }
  } else {
    throw new RedisCommandError(
      'Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP',
    )
  }

  redirectAfterThisCommand(server)
  return RedisResult.ok()
}

/**
 * The TIMEOUT `<milliseconds>` of Valkey 8.0+'s SETSLOT, among arguments that
 * are otherwise ignored (valkey@9.0.0 cluster_legacy.c:7345). It bounds the
 * wait for the replicas to take the change, which here is instant, so it is
 * only checked.
 */
function checkSetSlotTimeout(
  options: readonly Buffer[],
  profile: CompatibilityProfile,
): void {
  for (const [index, option] of options.entries()) {
    if (equalsAscii(option, 'timeout')) {
      if (index + 1 >= options.length) {
        throw new RedisCommandError('Missing timeout value')
      }
      parseTimeoutMs(options[index + 1], profile)
    }
  }
}

/**
 * CLUSTER FLUSHSLOT `<slot>` [ASYNC|SYNC] (valkey@9.0.0 cluster.c:1613):
 * deletes this node's keys of the slot, owned or not, in every database. Each,
 * expired or not, is a deletion of its own (WATCH, `del` events, the replicas),
 * signalled for no client. Client-side caching broadcasts it to a BCAST NOLOOP
 * caller too, but the default mode goes by the client being served, so a NOLOOP
 * caller hears nothing there (`trackingInvalidateKey`, valkey@9.0.0
 * tracking.c:403).
 */
function clusterFlushSlot(
  subcommand: Buffer,
  rest: readonly Buffer[],
  { server, session }: RedisExecutionContext,
): RedisResult {
  if (rest.length > 2) {
    throw subcommandSyntaxError('CLUSTER', subcommand, server.profile)
  }
  const slot = parseClusterSlot(rest[0])
  if (
    rest.length === 2 &&
    !equalsAscii(rest[1], 'async') &&
    !equalsAscii(rest[1], 'sync')
  ) {
    throw errors.syntax()
  }
  for (const database of server.databases) {
    const deletions = database.withOrigin('del', session, true)
    for (const key of keysInSlot(database, slot)) {
      deletions.deleteStored(key)
    }
  }
  return RedisResult.ok()
}

/**
 * CLUSTER REPLICATE NO ONE (valkey@9.0.0 cluster_legacy.c:7691): a replica
 * becomes an empty master of its own shard and resets its RDB file as FLUSHALL
 * does (`flushAllDataAndResetRDB`); a master stays as it is.
 */
function clusterReplicateNoOne(
  subcommand: Buffer,
  rest: readonly Buffer[],
  server: RedisServerState,
): RedisResult {
  if (
    rest.length !== 2 ||
    !equalsAscii(rest[0], 'no') ||
    !equalsAscii(rest[1], 'one')
  ) {
    throw subcommandSyntaxError('CLUSTER', subcommand, server.profile)
  }
  if (server.becomeEmptyMaster()) resetRdbFile(server)
  redirectAfterThisCommand(server)
  return RedisResult.ok()
}

function masters(topology: RedisClusterTopology): RedisClusterNode[] {
  return topology.nodes.filter(node => node.role === 'master')
}

function replicasOf(
  topology: RedisClusterTopology,
  masterId: string,
): RedisClusterNode[] {
  return topology.nodes.filter(
    node => node.role === 'replica' && node.masterId === masterId,
  )
}

function nodeEntry(
  node: RedisClusterNode,
  profile: CompatibilityProfile,
): RedisValue {
  return RedisValue.array([
    RedisValue.bulkString(Buffer.from(node.host)),
    RedisValue.integer(node.port),
    RedisValue.bulkString(Buffer.from(node.id)),
    // Empty while nodes announce an IP and no hostname.
    ...(profile.has('cluster.slots-node-metadata') ? [RedisValue.map([])] : []),
  ])
}

// One entry per run of slots with one owner, in slot order
// (`clusterReplyMultiBulkSlots` walks slots 0..16383), so a slot moved by
// SETSLOT NODE splits its old owner's range around it.
function clusterSlots(
  topology: RedisClusterTopology,
  profile: CompatibilityProfile,
): RedisResult {
  const slots: Array<{ min: number; entry: RedisValue }> = []
  for (const master of masters(topology)) {
    const master_ = nodeEntry(master, profile)
    const replicas = replicasOf(topology, master.id).map(node =>
      nodeEntry(node, profile),
    )
    for (const [min, max] of master.slots) {
      slots.push({
        min,
        entry: RedisValue.array([
          RedisValue.integer(min),
          RedisValue.integer(max),
          master_,
          ...replicas,
        ]),
      })
    }
  }
  slots.sort((a, b) => a.min - b.min)
  return RedisResult.create(RedisValue.array(slots.map(slot => slot.entry)))
}

function clusterShards(server: RedisServerState): RedisResult {
  const shards: RedisValue[] = []
  // Redis 7.0 has no shards: it lists each master, then its replicas
  // (redis@7.0.15 cluster.c:5206).
  const masterFirst = !server.profile.has('cluster.myshardid')
  for (const shard of server.clusterTopology.shards) {
    const nodes = masterFirst
      ? [
          ...shard.filter(({ role }) => role === 'master'),
          ...shard.filter(({ role }) => role === 'replica'),
        ]
      : shard
    const slotRanges = nodes
      .filter(({ role }) => role === 'master')
      .flatMap(({ slots }) => slots)
      .flatMap(([min, max]) => [
        RedisValue.integer(min),
        RedisValue.integer(max),
      ])

    const shardNodes = nodes.map(node =>
      RedisValue.map([
        [
          RedisValue.bulkString(Buffer.from('id')),
          RedisValue.bulkString(Buffer.from(node.id)),
        ],
        [
          RedisValue.bulkString(Buffer.from('port')),
          RedisValue.integer(node.port),
        ],
        [
          RedisValue.bulkString(Buffer.from('ip')),
          RedisValue.bulkString(Buffer.from(node.host)),
        ],
        [
          RedisValue.bulkString(Buffer.from('endpoint')),
          RedisValue.bulkString(Buffer.from(node.host)),
        ],
        [
          RedisValue.bulkString(Buffer.from('role')),
          RedisValue.bulkString(Buffer.from(node.role)),
        ],
        [
          RedisValue.bulkString(Buffer.from('replication-offset')),
          RedisValue.integer(
            server.clusterNodeState(node.id)?.replication.offset ?? 0,
          ),
        ],
        [
          RedisValue.bulkString(Buffer.from('health')),
          RedisValue.bulkString(Buffer.from('online')),
        ],
      ]),
    )

    shards.push(
      RedisValue.map([
        [
          RedisValue.bulkString(Buffer.from('slots')),
          RedisValue.array(slotRanges),
        ],
        [
          RedisValue.bulkString(Buffer.from('nodes')),
          RedisValue.array(shardNodes),
        ],
      ]),
    )
  }
  return RedisResult.create(RedisValue.array(shards))
}

function clusterNodes(
  server: RedisServerState,
  localNodeId: string,
): RedisResult {
  const lines = server.clusterTopology.nodes.map(
    node => `${formatNodeLine(node, localNodeId, server)}\n`,
  )

  return RedisResult.create(
    RedisValue.verbatim('txt', Buffer.from(lines.join(''))),
  )
}

/**
 * The node a client names by its id (`clusterLookupNode`). 6.2 compares the
 * first 40 bytes, whatever follows them.
 */
function lookupNode(
  id: Buffer,
  { clusterTopology, profile }: RedisServerState,
): RedisClusterNode {
  const name = profile.has('cluster.node-id-whole')
    ? id
    : id.subarray(0, NODE_ID_LENGTH)
  const node = clusterTopology.getNode(name.toString('latin1'))
  if (!node) {
    throw new RedisCommandError(
      Buffer.concat([Buffer.from('Unknown node '), asCString(id)]),
    )
  }
  return node
}

const text = (value: string) => RedisValue.bulkString(Buffer.from(value))

/** CLUSTER REPLICAS | SLAVES: the CLUSTER NODES line of each replica. */
function clusterReplicas(
  masterId: Buffer,
  server: RedisServerState,
  localNodeId: string,
): RedisResult {
  const topology = server.clusterTopology
  const master = lookupNode(masterId, server)
  if (master.role !== 'master') {
    throw new RedisCommandError('The specified node is not a master')
  }
  return array(
    replicasOf(topology, master.id).map(node =>
      text(formatNodeLine(node, localNodeId, server)),
    ),
  )
}

/**
 * CLUSTER LINKS: a link to and one from every other node. The mock has no
 * cluster bus, so they are as old as the server, idle, with nothing to send:
 * 0 bytes on 7.0, which counts the buffer, and an empty queue's 48 from 7.2.
 */
function clusterLinks(
  { clusterTopology, profile, startTime }: RedisServerState,
  localNodeId: string,
): RedisResult {
  const buffered = profile.has('cluster.links-message-queue') ? 48 : 0
  const link = (direction: 'to' | 'from', nodeId: string) =>
    RedisValue.map([
      [text('direction'), text(direction)],
      [text('node'), text(nodeId)],
      [text('create-time'), RedisValue.integer(startTime)],
      [text('events'), text('r')],
      [text('send-buffer-allocated'), RedisValue.integer(buffered)],
      [text('send-buffer-used'), RedisValue.integer(buffered)],
    ])
  return array(
    clusterTopology.nodes
      .filter(({ id }) => id !== localNodeId)
      .flatMap(({ id }) => [link('to', id), link('from', id)]),
  )
}

/**
 * The pong time on a node's own line. It never pings itself, but before Redis
 * 7.4 / Valkey 8.0 the other nodes tell it, in whole seconds, when they last
 * heard from it. Two nodes gossip about no one.
 */
function ownPongTime({
  clock,
  clusterTopology,
  profile,
}: RedisServerState): number {
  if (
    profile.has('cluster.gossip-skips-receiver') ||
    clusterTopology.nodes.length <= 2
  ) {
    return 0
  }
  return Math.floor(clock.now() / 1000) * 1000
}

/** `clusterGenNodeDescription`, without a newline. */
function formatNodeLine(
  node: RedisClusterNode,
  localNodeId: string,
  server: RedisServerState,
): string {
  const topology = server.clusterTopology
  const connection = `${formatHostPort(node.host, node.port)}@${node.port + 10000}`
  const myself = node.id === localNodeId ? 'myself,' : ''
  const roleField =
    node.role === 'master' ? 'master -' : `slave ${node.masterId}`
  const pong =
    node.id === localNodeId ? ownPongTime(server) : server.clock.now()
  const slots =
    node.role === 'master'
      ? node.slots
          .map(([min, max]) => (min === max ? ` ${min}` : ` ${min}-${max}`))
          .join('')
      : ''
  // Only the node's own line shows the slots it has open for resharding,
  // `[slot->-target]` and `[slot-<-source]` (clusterGenNodeDescription).
  const openSlots =
    node.id === localNodeId
      ? topology
          .openSlots(openSlotsHolder(node, server))
          .map(({ slot, state, nodeId }) =>
            state === 'migrating'
              ? ` [${slot}->-${nodeId}]`
              : ` [${slot}-<-${nodeId}]`,
          )
          .join('')
      : ''
  return `${node.id} ${connection} ${myself}${roleField} 0 ${pong} ${topology.configEpoch(node)} connected${slots}${openSlots}`
}

function clusterInfo(
  { clusterState, clusterTopology: topology, profile }: RedisServerState,
  localNodeId: string,
): RedisResult {
  const knownNodes = topology.nodes.length
  const assigned = topology.assignedSlotCount
  const myEpoch = topology.configEpoch(topology.getNode(localNodeId))

  // Real CLUSTER INFO has no cluster_enabled line (INFO's cluster section
  // does).
  const lines = [
    `cluster_state:${clusterState.ok ? 'ok' : 'fail'}`,
    `cluster_slots_assigned:${assigned}`,
    `cluster_slots_ok:${assigned}`,
    'cluster_slots_pfail:0',
    'cluster_slots_fail:0',
    ...(profile.has('cluster.info-node-fail-counts')
      ? [
          'cluster_nodes_pfail:0',
          'cluster_nodes_fail:0',
          'cluster_voting_nodes_pfail:0',
          'cluster_voting_nodes_fail:0',
        ]
      : []),
    `cluster_known_nodes:${knownNodes}`,
    `cluster_size:${clusterState.size}`,
    `cluster_current_epoch:${topology.currentEpoch}`,
    `cluster_my_epoch:${myEpoch}`,
    'cluster_stats_messages_sent:0',
    'cluster_stats_messages_received:0',
    ...(profile.has('cluster.info-links-buffer-line')
      ? ['total_cluster_links_buffer_limit_exceeded:0']
      : []),
  ]

  return RedisResult.create(
    RedisValue.verbatim('txt', Buffer.from(`${lines.join('\r\n')}\r\n`)),
  )
}
