import { equalsAscii } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import { INT64_MAX, clampInt64 } from '../core/int64'
import type { RedisExecutionContext } from '../core/redis-context'
import { RedisCommandError, errors } from '../core/redis-error'
import type { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisClusterNode, RedisServerState } from '../state'
import { parkUntil, parseTimeoutMs } from './blocking'
import { appendOnlyEnabled } from './config'
import {
  array,
  integer,
  ok,
  parseClampedInt64Token,
  parseInt64InRange,
  parseInt64Token,
} from './helpers'

type Replica = { node: RedisClusterNode; state: RedisServerState }

/** The master a cluster replica follows; undefined on any other server. */
function masterOf(server: RedisServerState): RedisClusterNode | undefined {
  const node = server.clusterNode
  if (node?.role !== 'replica' || node.masterId === undefined) return undefined
  return server.clusterTopology.getNode(node.masterId)
}

/** The replicas of a cluster master; none on any other server. */
function replicasOf(server: RedisServerState): Replica[] {
  const master = server.clusterNode
  if (!master) return []
  return server.clusterTopology.nodes.flatMap(node => {
    if (node.role !== 'replica' || node.masterId !== master.id) return []
    const state = server.clusterNodeState(node.id)
    return state ? [{ node, state }] : []
  })
}

/** INFO's replication section (`genRedisInfoString`, server.c). */
export function infoReplicationLines(server: RedisServerState): string[] {
  const { profile, replication } = server
  const valkey8 = profile.has('replication.valkey8')
  const master = masterOf(server)
  const replicas = replicasOf(server)
  const masterId = master && server.clusterNodeState(master.id)?.replication.id
  const { offset } = replication
  const backlog =
    master !== undefined || replicas.length > 0 || replication.keepsBacklog

  const lines = ['# Replication', `role:${master ? 'slave' : 'master'}`]
  if (master) {
    lines.push(
      `master_host:${master.host}`,
      `master_port:${master.port}`,
      'master_link_status:up',
      'master_last_io_seconds_ago:0',
      'master_sync_in_progress:0',
      `slave_read_repl_offset:${offset}`,
      `slave_repl_offset:${offset}`,
    )
    if (valkey8) {
      lines.push('replicas_repl_buffer_size:0', 'replicas_repl_buffer_peak:0')
    }
    if (profile.has('info.replica-full-sync-buffer')) {
      lines.push(
        'replica_full_sync_buffer_size:0',
        'replica_full_sync_buffer_peak:0',
      )
    }
    lines.push('slave_priority:100', 'slave_read_only:1', 'replica_announced:1')
  }

  lines.push(`connected_slaves:${replicas.length}`)
  for (const [index, { node, state }] of replicas.entries()) {
    const type = valkey8 ? ',type=replica' : ''
    lines.push(
      `slave${index}:ip=${node.host},port=${node.port},state=online,` +
        `offset=${state.replication.offset},lag=0${type}`,
    )
  }
  if (valkey8) {
    lines.push('replicas_waiting_psync:0')
  }
  lines.push(
    'master_failover_state:no-failover',
    `master_replid:${masterId ?? replication.id}`,
    `master_replid2:${replication.previous?.id ?? '0'.repeat(40)}`,
    `master_repl_offset:${offset}`,
    `second_repl_offset:${replication.previous?.endOffset ?? -1}`,
    `repl_backlog_active:${backlog ? 1 : 0}`,
    `repl_backlog_size:${valkey8 ? 10485760 : 1048576}`,
    `repl_backlog_first_byte_offset:${backlog ? 1 : 0}`,
    `repl_backlog_histlen:${offset}`,
  )
  return lines
}

const text = (value: string | number) =>
  RedisValue.bulkString(Buffer.from(String(value)))

export const roleCommand = defineCommand({
  name: 'role',
  schema: t.object({}),
  flags: ['noscript', 'fast'],
  keys: () => [],
  execute: (_args, { server }) => {
    const { offset } = server.replication
    const master = masterOf(server)
    if (master) {
      return array([
        text('slave'),
        text(master.host),
        RedisValue.integer(master.port),
        text('connected'),
        RedisValue.integer(offset),
      ])
    }

    const replicas = replicasOf(server).map(({ node, state }) =>
      RedisValue.array([
        text(node.host),
        text(node.port),
        text(state.replication.offset),
      ]),
    )
    return array([
      text('master'),
      RedisValue.integer(offset),
      RedisValue.array(replicas),
    ])
  },
})

/**
 * WAIT and WAITAOF: the reply at once when `done` or when the client may not
 * block (a script, EXEC), else once a replica catching up makes it so, on the
 * timeout, or on CLIENT UNBLOCK. The reply counts what was acknowledged by
 * then, enough or not.
 */
function replyOnceAcknowledged(
  ctx: RedisExecutionContext,
  replicas: readonly Replica[],
  timeoutMs: number,
  done: () => boolean,
  reply: () => RedisResult,
): RedisResult | Promise<RedisResult> {
  if (done() || ctx.inScript || ctx.transactionReplay) {
    return reply()
  }

  return parkUntil(ctx, timeoutMs, wake => {
    const stops = replicas.map(({ state }) =>
      state.replication.onMove(() => {
        if (done()) wake()
      }),
    )
    return () => stops.forEach(stop => stop())
  }).then(reply)
}

export const waitCommand = defineCommand({
  name: 'wait',
  schema: t.object({ numReplicas: t.bulk(), timeout: t.bulk() }),
  flags: [],
  keys: () => [],
  execute: (args, ctx) => {
    const { server, session } = ctx
    if (masterOf(server)) {
      const since = server.profile.has('replication.valkey8')
        ? ''
        : 'since Redis 4.0 '
      throw new RedisCommandError(
        `WAIT cannot be used with replica instances. Please also note that ${since}if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.`,
      )
    }

    const numReplicas = parseClampedInt64Token(args.numReplicas)
    const timeoutMs = parseTimeoutMs(args.timeout, server.profile)
    const offset = session.attributes.replicationOffset
    const replicas = replicasOf(server)
    const acknowledged = () =>
      replicas.filter(({ state }) => state.replication.offset >= offset).length
    return replyOnceAcknowledged(
      ctx,
      replicas,
      timeoutMs,
      () => acknowledged() >= numReplicas,
      () => integer(acknowledged()),
    )
  },
})

/**
 * The append-only file is only a CONFIG value here: a server with `appendonly
 * yes` has every write on disk at once, and one without reports nothing
 * fsynced, which on a replica still covers a client that wrote nothing.
 */
export const waitaofCommand = defineCommand({
  name: 'waitaof',
  since: { redis: '7.2.0', valkey: '7.2.0' },
  schema: t.object({
    numLocal: t.bulk(),
    numReplicas: t.bulk(),
    timeout: t.bulk(),
  }),
  flags: [],
  keys: () => [],
  execute: (args, ctx) => {
    const { server, session } = ctx
    const numLocal = parseInt64Token(args.numLocal)
    if (numLocal < 0n || numLocal > 1n) {
      throw new RedisCommandError(
        'value is out of range, value must between 0 and 1',
      )
    }
    const numReplicas = clampInt64(
      parseInt64InRange(args.numReplicas, 0n, INT64_MAX, errors.positiveCount),
    )
    const timeoutMs = parseTimeoutMs(args.timeout, server.profile)
    if (masterOf(server)) {
      throw new RedisCommandError(
        'WAITAOF cannot be used with replica instances. Please also note that writes to replicas are just local and are not propagated.',
      )
    }
    if (numLocal === 1n && !appendOnlyEnabled(server)) {
      throw new RedisCommandError(
        'WAITAOF cannot be used when numlocal is set but appendonly is disabled.',
      )
    }

    const offset = session.attributes.replicationOffset
    const replicas = replicasOf(server)
    const acknowledged = () =>
      replicas.filter(({ state }) => {
        const fsynced = appendOnlyEnabled(state) ? state.replication.offset : 0
        return fsynced >= offset
      }).length
    return replyOnceAcknowledged(
      ctx,
      replicas,
      timeoutMs,
      () => acknowledged() >= numReplicas,
      () =>
        array([
          RedisValue.integer(appendOnlyEnabled(server) ? 1 : 0),
          RedisValue.integer(acknowledged()),
        ]),
    )
  },
})

/**
 * REPLICAOF / SLAVEOF: checked as on a real server, but a standalone server
 * stays a master whatever the address (#340).
 */
function defineReplicaofCommand(name: 'replicaof' | 'slaveof') {
  return defineCommand({
    name,
    schema: t.object({ host: t.bulk(), port: t.bulk() }),
    flags: ['admin', 'noscript'],
    keys: () => [],
    execute: ({ host, port }, { server }) => {
      if (server.clusterEnabled) {
        throw new RedisCommandError('REPLICAOF not allowed in cluster mode.')
      }
      if (equalsAscii(host, 'no') && equalsAscii(port, 'one')) {
        return ok()
      }
      if (server.profile.has('replicaof.port-range')) {
        parseInt64InRange(
          port,
          0n,
          65535n,
          () => new RedisCommandError('Invalid master port'),
        )
      } else {
        parseInt64Token(port)
      }
      return ok()
    },
  })
}

export const replicaofCommand = defineReplicaofCommand('replicaof')
export const slaveofCommand = defineReplicaofCommand('slaveof')

/**
 * FAILOVER always ends in an error: a cluster refuses it, and a standalone
 * server has no replica to hand over to.
 */
export const failoverCommand = defineCommand({
  name: 'failover',
  schema: t.object({ args: t.variadic(t.bulk()) }),
  flags: ['admin', 'noscript'],
  keys: () => [],
  execute: ({ args }, { server }) => {
    if (server.clusterEnabled) {
      throw new RedisCommandError(
        'FAILOVER not allowed in cluster mode. Use CLUSTER FAILOVER command instead.',
      )
    }
    if (args.length === 1 && equalsAscii(args[0], 'abort')) {
      throw new RedisCommandError('No failover in progress.')
    }
    checkFailoverOptions(args)
    throw new RedisCommandError('FAILOVER requires connected replicas.')
  },
})

/** TO host port, FORCE and TIMEOUT ms, in any order, each at most once. */
function checkFailoverOptions(args: readonly Buffer[]): void {
  const seen = new Set<string>()
  const takes = (index: number, option: string, values: number): boolean => {
    if (seen.has(option) || index + values >= args.length) return false
    if (!equalsAscii(args[index], option)) return false
    seen.add(option)
    return true
  }

  for (let i = 0; i < args.length; i++) {
    if (takes(i, 'timeout', 1)) {
      if (parseInt64Token(args[++i]) <= 0n) {
        throw new RedisCommandError('FAILOVER timeout must be greater than 0')
      }
      continue
    }
    if (takes(i, 'to', 2)) {
      i += 2
      parseInt64Token(args[i])
      continue
    }
    if (!takes(i, 'force', 0)) {
      throw errors.syntax()
    }
  }
}

export const replicationCommands = [
  roleCommand,
  waitCommand,
  waitaofCommand,
  replicaofCommand,
  slaveofCommand,
  failoverCommand,
]
