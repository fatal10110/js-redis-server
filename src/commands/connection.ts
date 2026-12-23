import { asciiLowerCase, equalsAscii } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { CROSS_PROTOCOL_NAMES } from '../core/command-executor'
import { parseClampedLongToken, t } from '../core/command-schema'
import { INT64_MAX, isIntegerToken, parseInt64 } from '../core/int64'
import type {
  RedisClientSession,
  RedisExecutionContext,
} from '../core/redis-context'
import {
  NoAuthError,
  RedisCommandError,
  UnknownSubcommandError,
  errors,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import {
  array,
  bulk,
  integer,
  ok,
  parseInt64Token,
  simpleString,
  unknownSubcommandError,
  expectSubcommandArgCount,
  helpReply,
  subcommandSyntaxError,
  verbatimText,
} from './helpers'
import { commandSubcommandInfo } from './introspection'
import {
  aclHelpLines,
  clientHelpLines,
  slowlogHelpLines,
} from './container-help'
import { isClientBlocked, unblockClient } from './blocking'
import { resetClientReplyMode, setClientReplyMode } from '../core/client-reply'
import { findClientById } from '../core/client-id'
import type { ClientPauseMode } from '../state/client-pause'
import type { ClientTrackingTable } from '../state/client-tracking'
import type { RedisDataValue, StoredView } from '../state/data-types'
import type { RedisServerState } from '../state/server-state'
import {
  VALKEY_REDIS_COMPAT_VERSION,
  type CompatibilityProfile,
} from '../core/compatibility/profile'
import type { FeatureId } from '../core/compatibility'
import { configuredMaxMemory } from './config'
import { dbIndexSchema } from './db-index'
import { infoReplicationLines } from './replication'

const INVALID_CLIENT_NAME_MESSAGE =
  'Client names cannot contain spaces, newlines or special characters.'

function assertValidClientName(name: Buffer): void {
  for (const byte of name) {
    if (byte >= 0x21 && byte <= 0x7e) {
      continue
    }

    throw new RedisCommandError(INVALID_CLIENT_NAME_MESSAGE)
  }
}

function setClientName(session: RedisClientSession, name: Buffer): void {
  assertValidClientName(name)

  session.attributes.name = name.length === 0 ? null : name
}

function redisMode(ctx: RedisExecutionContext): string {
  return ctx.server.clusterEnabled ? 'cluster' : 'standalone'
}

function value(value: string): RedisValue {
  return RedisValue.bulkString(Buffer.from(value))
}

/** One INFO section, in {@link infoSections}' order. */
type InfoSection = {
  /** The names INFO takes for it. */
  names: readonly string[]
  /** Left out of the default selection: only `all`, `everything` or its name. */
  onRequest?: boolean
  /** The release that added it; an older profile does not know the name. */
  since?: FeatureId
  build: () => string[]
}

/**
 * Every section, in the order `genRedisInfoString` prints them whatever order
 * they are asked in. `# Modules` is a header only: there are none.
 */
function infoSections(ctx: RedisExecutionContext): InfoSection[] {
  const { server } = ctx
  const { profile, stats } = server
  return [
    {
      names: ['server'],
      build: () => [
        '# Server',
        ...serverIdentityLines(ctx),
        'redis_git_sha1:00000000',
        'redis_git_dirty:0',
        `redis_mode:${redisMode(ctx)}`,
        'os:mocked redis',
        'arch_bits:64',
        'multiplexing_api:mock',
        `process_id:${process.pid}`,
        `tcp_port:${server.port}`,
        'uptime_in_seconds:0',
        'uptime_in_days:0',
      ],
    },
    {
      names: ['clients'],
      build: () => {
        const clients = server.getConnectedClients()
        return [
          '# Clients',
          `connected_clients:${clients.length}`,
          `maxclients:${server.maxClients}`,
          'client_recent_max_input_buffer:0',
          'client_recent_max_output_buffer:0',
          `blocked_clients:${clients.filter(isClientBlocked).length}`,
        ]
      },
    },
    {
      names: ['memory'],
      build: () => {
        const { maxMemory, policy } = configuredMaxMemory(server)
        return [
          '# Memory',
          'used_memory:0',
          'used_memory_human:0B',
          'used_memory_rss:0',
          'used_memory_peak:0',
          `maxmemory:${maxMemory}`,
          `maxmemory_human:${bytesToHuman(maxMemory)}`,
          `maxmemory_policy:${policy}`,
        ]
      },
    },
    {
      names: ['persistence'],
      build: () => [
        '# Persistence',
        'loading:0',
        'async_loading:0',
        'rdb_bgsave_in_progress:0',
        'aof_enabled:0',
      ],
    },
    {
      names: ['threads'],
      since: 'info.redis8-sections',
      build: () => [
        '# Threads',
        `io_thread_0:clients=${server.getConnectedClients().length},reads=0,writes=0`,
      ],
    },
    {
      names: ['stats'],
      build: () => [
        '# Stats',
        `total_connections_received:${stats.connectionsReceived}`,
        `total_commands_processed:${stats.commandsProcessed}`,
        'instantaneous_ops_per_sec:0',
        `rejected_connections:${server.rejectedConnections}`,
        `expired_keys:${stats.expiredKeys}`,
        'evicted_keys:0',
        `keyspace_hits:${stats.keyspaceHits}`,
        `keyspace_misses:${stats.keyspaceMisses}`,
        `total_error_replies:${stats.errorReplies}`,
      ],
    },
    {
      names: ['replication'],
      build: () => infoReplicationLines(server),
    },
    {
      names: ['cpu'],
      build: () => [
        '# CPU',
        'used_cpu_sys:0.00',
        'used_cpu_user:0.00',
        'used_cpu_sys_children:0.00',
        'used_cpu_user_children:0.00',
      ],
    },
    {
      // 7.0's section table lists it as `module_list`, next to `modules`.
      names: profile.has('info.multi-section')
        ? ['modules', 'module_list']
        : ['modules'],
      build: () => ['# Modules'],
    },
    {
      names: ['commandstats'],
      onRequest: true,
      build: () => ['# Commandstats', ...stats.commandLines()],
    },
    {
      names: ['errorstats'],
      build: () => ['# Errorstats', ...stats.errorLines()],
    },
    {
      names: ['latencystats'],
      onRequest: true,
      since: 'info.latencystats',
      build: () => ['# Latencystats', ...stats.latencyLines()],
    },
    {
      // Only `cluster_enabled`, on a cluster node too: the cluster state is
      // CLUSTER INFO's.
      names: ['cluster'],
      build: () => [
        '# Cluster',
        `cluster_enabled:${server.clusterEnabled ? 1 : 0}`,
      ],
    },
    { names: ['keyspace'], build: () => infoKeyspaceLines(ctx) },
    {
      names: ['keysizes'],
      since: 'info.redis8-sections',
      build: () => ['# Keysizes', ...infoKeysizesLines(server)],
    },
  ]
}

function infoKeyspaceLines(ctx: RedisExecutionContext): string[] {
  const lines = ['# Keyspace']
  const profile = ctx.server.profile
  for (const [index, database] of ctx.server.databases.entries()) {
    const stats = database.keyspaceStats()
    if (stats.keys === 0) {
      continue
    }

    let line = `db${index}:keys=${stats.keys},expires=${stats.expires},avg_ttl=${stats.avgTtlMs}`
    if (profile.has('info.keyspace.subexpiry')) {
      line += `,subexpiry=${stats.hashesWithFieldTtl}`
    } else if (profile.has('info.keyspace.volatile-items')) {
      line += `,keys_with_volatile_items=${stats.hashesWithFieldTtl}`
    }
    lines.push(line)
  }
  return lines
}

/** The types `# Keysizes` lists, in order, and how it names what it counts. */
const KEYSIZES_TYPES = [
  ['string', 'strings_sizes'],
  ['list', 'lists_items'],
  ['set', 'sets_items'],
  ['zset', 'zsets_items'],
  ['hash', 'hashes_items'],
] as const

/**
 * How many keys of each type have a size (a string's bytes, a collection's
 * elements) from each power of two up to the next, 0 on its own
 * (redis@8.0.0:src/server.c:6365-6417).
 */
function infoKeysizesLines(server: RedisServerState): string[] {
  const lines: string[] = []
  for (const [index, database] of server.databases.entries()) {
    const entries = database.readEntries()
    for (const [type, label] of KEYSIZES_TYPES) {
      const bins = new Map<number, number>()
      for (const { value } of entries) {
        if (value.type !== type) continue
        const size = keySize(value)
        const bin = size === 0 ? 0 : 2 ** Math.floor(Math.log2(size))
        bins.set(bin, (bins.get(bin) ?? 0) + 1)
      }
      if (bins.size === 0) continue
      const counts = [...bins]
        .sort(([a], [b]) => a - b)
        .map(([bin, count]) => `${binLabel(bin)}=${count}`)
      lines.push(`db${index}_distrib_${label}:${counts.join(',')}`)
    }
  }
  return lines
}

function keySize(value: StoredView<RedisDataValue>): number {
  switch (value.type) {
    case 'string':
      return value.value.length
    case 'list':
      return value.values.length
    case 'set':
    case 'zset':
      return value.members.size
    case 'hash':
      return value.fields.size
    default:
      return 0
  }
}

function binLabel(bin: number): string {
  const units = ['', 'K', 'M', 'G', 'T']
  let unit = 0
  while (bin >= 1024 && unit < units.length - 1) {
    bin /= 1024
    unit++
  }
  return `${bin}${units[unit]}`
}

/** `bytesToHuman` (redis@7.0.15:src/server.c). */
function bytesToHuman(bytes: bigint): string {
  const units = ['K', 'M', 'G', 'T', 'P']
  let scale = 1024n
  if (bytes < scale) {
    return `${bytes}B`
  }
  for (const unit of units) {
    if (bytes < scale * 1024n) {
      return `${(Number(bytes) / Number(scale)).toFixed(2)}${unit}`
    }
    scale *= 1024n
  }
  return `${bytes}B`
}

/**
 * The INFO text. `all` and `everything` select every section (they differ only
 * by the sections modules add). A name asked for twice is printed once, and an
 * unknown one adds nothing: alone it answers an empty string, not an error
 * (clients like ioredis probe with arbitrary names during connection setup).
 */
function buildInfo(
  ctx: RedisExecutionContext,
  requested: readonly string[],
): string {
  const names = new Set(requested.map(name => asciiLowerCase(name)))
  const all = names.has('all') || names.has('everything')
  const defaults = names.size === 0 || names.has('default')

  return infoSections(ctx)
    .filter(
      section =>
        section.since === undefined || ctx.server.profile.has(section.since),
    )
    .filter(
      section =>
        all ||
        (defaults && !section.onRequest) ||
        section.names.some(name => names.has(name)),
    )
    .map(section => `${section.build().join('\r\n')}\r\n`)
    .join('\r\n')
}

/**
 * One CLIENT LIST / CLIENT INFO line, field for field as `catClientInfoString`
 * prints it for the profile's version (see the `client.list.*` gates). The
 * buffer and memory counters (`qbuf`, `rbs`, `tot-mem`, ...) and the network
 * counters have nothing to measure here and read 0.
 */
function formatClientLine(
  session: RedisClientSession,
  profile: CompatibilityProfile,
  tracking: ClientTrackingTable,
): string {
  const { name, libraryName, libraryVersion } = session.attributes
  const redis7 = profile.has('client.list.redis7-fields')
  const fields = [
    `id=${session.clientId}`,
    `addr=${clientPeerAddress(session)}`,
    `laddr=${clientLocalAddress(session)}`,
    `fd=${session.fd ?? -1}`,
    `name=${name?.toString() ?? ''}`,
    `age=${clientAgeSeconds(session)}`,
    `idle=${clientIdleSeconds(session)}`,
    `flags=${clientFlags(session, tracking)}`,
  ]
  if (profile.has('client.list.capa')) {
    fields.push('capa=')
  }
  fields.push(
    `db=${session.selectedDatabase}`,
    `sub=${session.pubsubChannelCount}`,
    `psub=${session.pubsubPatternCount}`,
  )
  if (redis7) {
    fields.push(`ssub=${session.pubsubShardChannelCount}`)
  }
  fields.push(`multi=${session.clientInfoMultiCount}`)
  if (profile.has('client.list.watch')) {
    fields.push(`watch=${session.watchedKeyCount}`)
  }
  fields.push('qbuf=0', 'qbuf-free=0', 'argv-mem=0')
  if (redis7) {
    fields.push('multi-mem=0', 'rbs=0', 'rbp=0')
  }
  fields.push(
    'obl=0',
    'oll=0',
    'omem=0',
    'tot-mem=0',
    'events=r',
    `cmd=${session.lastCommand ?? 'NULL'}`,
    'user=default',
    `redir=${clientTrackingRedirect(session, tracking)}`,
  )
  if (redis7) {
    fields.push(`resp=${session.protocolVersion}`)
  }
  if (profile.has('client.setinfo')) {
    fields.push(
      `lib-name=${libraryName?.toString() ?? ''}`,
      `lib-ver=${libraryVersion?.toString() ?? ''}`,
    )
  }
  if (profile.has('client.list.io-thread')) {
    fields.push('io-thread=0')
  }
  if (profile.has('client.list.net-stats')) {
    fields.push('tot-net-in=0', 'tot-net-out=0', 'tot-cmds=0')
  }

  return `${fields.join(' ')}\n`
}

/**
 * The `flags=` letters, in `catClientInfoString`'s order, for the states this
 * server models: `O` MONITOR, `P` subscribed, `x` in MULTI (until its EXEC
 * has run), `b` blocked, `d` a WATCHed key changed, `c` a close still pending
 * (QUIT under CLIENT REPLY OFF), `r` READONLY (cluster), `e` CLIENT NO-EVICT, `T` CLIENT NO-TOUCH; `N` for none.
 */
function clientFlags(
  session: RedisClientSession,
  trackingTable: ClientTrackingTable,
): string {
  let flags = ''
  if (session.monitoring) flags += 'O'
  if (session.pubsubSubscriptionCount > 0) flags += 'P'
  if (session.queuedCommandCount >= 0) flags += 'x'
  if (isClientBlocked(session)) flags += 'b'
  const tracking = trackingTable.info(session)
  if (tracking.on) flags += 't'
  if (tracking.brokenRedirect) flags += 'R'
  if (tracking.bcast) flags += 'B'
  if (session.isWatchDirty()) flags += 'd'
  if (session.closePending) flags += 'c'
  if (session.clusterReadOnly) flags += 'r'
  if (session.attributes.noEvict) flags += 'e'
  if (session.attributes.noTouch) flags += 'T'
  return flags === '' ? 'N' : flags
}

/** `redir=` / CLIENT GETREDIR: the REDIRECT id while tracking, else -1. */
function clientTrackingRedirect(
  session: RedisClientSession,
  trackingTable: ClientTrackingTable,
): number {
  const tracking = trackingTable.info(session)
  return tracking.on ? tracking.redirect : -1
}

/**
 * CLIENT TRACKING ON | OFF [REDIRECT id] [BCAST] [PREFIX p ...] [OPTIN]
 * [OPTOUT] [NOLOOP]: every option is parsed first, so a syntax error or a bad
 * REDIRECT wins over the mode checks (redis@7.2.4:src/networking.c:3291-3414).
 */
function clientTracking(
  subcommand: Buffer,
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  if (args.length === 0) {
    throw unknownSubcommandError('CLIENT', subcommand, ctx.server.profile)
  }
  let redirect = 0
  const options = {
    bcast: false,
    optin: false,
    optout: false,
    noloop: false,
  }
  const prefixes: Buffer[] = []
  for (let index = 1; index < args.length; index++) {
    const option = asciiLowerCase(args[index].toString('latin1'))
    const moreArgs = index < args.length - 1
    if (option === 'redirect' && moreArgs) {
      index++
      if (redirect !== 0) {
        throw new RedisCommandError(
          'A client can only redirect to a single other client',
        )
      }
      const id = parseClampedLongToken(args[index].toString('latin1'))
      if (id === undefined) {
        throw errors.expectedInteger()
      }
      redirect = id
      if (findClientById(ctx.server.getConnectedClients(), id) === undefined) {
        throw new RedisCommandError(
          'The client ID you want redirect to does not exist',
        )
      }
    } else if (option === 'bcast') {
      options.bcast = true
    } else if (option === 'optin') {
      options.optin = true
    } else if (option === 'optout') {
      options.optout = true
    } else if (option === 'noloop') {
      options.noloop = true
    } else if (option === 'prefix' && moreArgs) {
      index++
      prefixes.push(args[index])
    } else {
      throw errors.syntax()
    }
  }

  const mode = asciiLowerCase(args[0].toString('latin1'))
  if (mode === 'on') {
    ctx.server.clientTracking.enable(ctx.session, {
      redirect,
      ...options,
      prefixes,
    })
  } else if (mode === 'off') {
    ctx.server.clientTracking.disable(ctx.session)
  } else {
    throw errors.syntax()
  }
  return ok()
}

/** CLIENT TRACKINGINFO: flags (a set), redirect and prefixes. */
function clientTrackingInfo(
  session: RedisClientSession,
  trackingTable: ClientTrackingTable,
): RedisResult {
  const tracking = trackingTable.info(session)
  const flags = [tracking.on ? 'on' : 'off']
  if (tracking.bcast) flags.push('bcast')
  if (tracking.optin) {
    flags.push('optin')
    if (tracking.caching) flags.push('caching-yes')
  }
  if (tracking.optout) {
    flags.push('optout')
    if (tracking.caching) flags.push('caching-no')
  }
  if (tracking.noloop) flags.push('noloop')
  if (tracking.brokenRedirect) flags.push('broken_redirect')
  return RedisResult.create(
    RedisValue.map([
      [value('flags'), RedisValue.set(flags.map(flag => value(flag)))],
      [
        value('redirect'),
        RedisValue.integer(clientTrackingRedirect(session, trackingTable)),
      ],
      [
        value('prefixes'),
        RedisValue.array(
          tracking.prefixes.map(prefix => RedisValue.bulkString(prefix)),
        ),
      ],
    ]),
  )
}

/** The filters that Valkey 9.0 also takes as NOT-*; an unset one is no filter. */
type ClientConditions = {
  /** An empty set (Valkey 8.1 `ID` with no ids) matches no client. */
  ids?: Set<bigint>
  addr?: string
  laddr?: string
  type?: ClientType
  user?: string
  name?: Buffer
  libraryName?: Buffer
  libraryVersion?: Buffer
  flags?: string
  databaseId?: number
  capabilities?: string
  ip?: string
}

/**
 * The CLIENT KILL filter, and CLIENT LIST's from Valkey 8.1: a client matches
 * when every condition set holds and none of the `not` ones does.
 */
type ClientFilter = ClientConditions & {
  not: ClientConditions
  maxAgeSeconds?: bigint
  idleSeconds?: bigint
  skipMe: boolean
}

/**
 * `getClientType`: master links and replicas have their own types, then a
 * subscribed client is `pubsub`. A MONITOR client is `normal`. This server
 * has neither replication links nor replicas.
 */
type ClientType = 'normal' | 'master' | 'replica' | 'pubsub'

function clientType(session: RedisClientSession): ClientType {
  return session.pubsubSubscriptionCount > 0 ? 'pubsub' : 'normal'
}

/** `getClientTypeByName`, case-insensitive; Valkey 8.0 added `primary`. */
function clientTypeByName(
  name: string,
  profile: CompatibilityProfile,
): ClientType | undefined {
  switch (asciiLowerCase(name)) {
    case 'normal':
      return 'normal'
    case 'slave':
    case 'replica':
      return 'replica'
    case 'pubsub':
      return 'pubsub'
    case 'master':
      return 'master'
    case 'primary':
      return profile.has('client.kill.type-primary') ? 'master' : undefined
    default:
      return undefined
  }
}

/** The value of a TYPE filter. */
function parseClientType(
  value: Buffer,
  profile: CompatibilityProfile,
): ClientType {
  const name = value.toString()
  const type = clientTypeByName(name, profile)
  if (type === undefined) {
    throw new RedisCommandError(`Unknown client type '${name}'`)
  }
  return type
}

function clientPeerAddress(session: RedisClientSession): string {
  return session.clientAddress ?? '127.0.0.1:0'
}

function clientLocalAddress(session: RedisClientSession): string {
  return session.localAddress ?? clientPeerAddress(session)
}

function clientAgeSeconds(session: RedisClientSession): number {
  return Math.max(0, Math.floor((Date.now() - session.connectedAtMs) / 1000))
}

function clientIdleSeconds(session: RedisClientSession): number {
  return Math.max(
    0,
    Math.floor((Date.now() - session.lastInteractionMs) / 1000),
  )
}

/**
 * `CLIENT UNBLOCK id [TIMEOUT|ERROR]`: whether the client was blocked. Real
 * servers check the reason before the id.
 */
function clientUnblock(
  subcommand: Buffer,
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const { profile } = ctx.server
  expectSubcommandArgCount('CLIENT', subcommand, args, { min: 1 }, profile)
  if (args.length > 2 && !profile.has('client.unblock-extra-args')) {
    throw subcommandSyntaxError('CLIENT', subcommand, profile)
  }

  const reason =
    args.length === 2 ? asciiLowerCase(args[1].toString()) : 'timeout'
  if (reason !== 'timeout' && reason !== 'error') {
    throw new RedisCommandError(
      'CLIENT UNBLOCK reason should be TIMEOUT or ERROR',
    )
  }

  const id = Number(parseInt64Token(args[0]))
  const target = findClientById(ctx.server.getConnectedClients(), id)
  if (!target || !unblockClient(target, reason)) {
    return integer(0)
  }
  // The error it sends is one of this command's in INFO.
  if (reason === 'error') {
    const { code, message } = errors.clientUnblocked()
    ctx.server.stats.countError(`${code} ${message}`)
  }
  return integer(1)
}

/**
 * CLIENT PAUSE timeout [WRITE|ALL] (`clientPauseCommand` / the `pause`
 * branch of `clientCommand`): the mode is checked before the timeout
 * (`getTimeoutFromObjectOrReply` in milliseconds), and no mode means ALL.
 */
function clientPause(
  subcommand: Buffer,
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const profile = ctx.server.profile
  expectSubcommandArgCount('CLIENT', subcommand, args, { min: 1 }, profile)
  if (args.length > 2 && !profile.has('client.pause.extra-args')) {
    throw subcommandSyntaxError('CLIENT', subcommand, profile)
  }

  let mode: ClientPauseMode = 'all'
  if (args.length === 2) {
    const token = asciiLowerCase(args[1].toString())
    if (token === 'write') {
      mode = 'write'
    } else if (token !== 'all') {
      throw new RedisCommandError('CLIENT PAUSE mode must be WRITE or ALL')
    }
  }

  const timeout = parseInt64Token(
    args[0],
    () => new RedisCommandError('timeout is not an integer or out of range'),
  )
  if (timeout < 0n) {
    throw errors.timeoutNegative()
  }

  // A timeout of 0 is an end time of 0: already over.
  let endMs = 0
  if (timeout > 0n) {
    const now = BigInt(Date.now())
    if (timeout <= INT64_MAX - now) {
      endMs = Number(timeout + now)
    } else if (profile.has('timeout.ms-overflow-check')) {
      throw errors.timeoutOutOfRange()
    } else {
      // 6.2 / 7.0: `tval + now` wraps negative, an end long past.
      endMs = -1
    }
  }

  ctx.server.clientPause.pause(endMs, mode)
  return ok()
}

const CLIENT_ID_NOT_POSITIVE = 'client-id should be greater than 0'

/** A signed 64-bit integer token (`string2ll`), or `undefined`. */
function tryParseInt64(token: Buffer): bigint | undefined {
  return parseInt64(token.toString())
}

/**
 * The filter form of CLIENT KILL (`clientKillCommand` in networking.c), the
 * options parsed left to right and the first bad one answered. An option
 * without a value is a syntax error, except Valkey 8.1's `ID`, which takes
 * every integer after it (and none) and leaves the first non-integer to be
 * read as the next option. From that release CLIENT LIST takes the same
 * filters, with SKIPME off by default ({@link selectListedClients}). Valkey
 * 9.0 added IDLE, the filters of {@link parseValkey90ClientFilter} and the
 * NOT-* forms.
 */
function parseClientFilter(
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
  { skipMe }: { skipMe: boolean },
): ClientFilter {
  const { profile } = ctx.server
  const valkey90 = profile.has('client.valkey90-filters')
  const filter: ClientFilter = { skipMe, not: {} }

  for (let i = 0; i < args.length; i += 2) {
    const token = asciiLowerCase(args[i].toString())
    const negated = valkey90 && token.startsWith('not-')
    const option = negated ? token.slice('not-'.length) : token
    const conditions = negated ? filter.not : filter

    if (option === 'id' && profile.has('client.kill.id-list')) {
      const ids = (conditions.ids ??= new Set())
      for (i++; i < args.length; i++) {
        const id = tryParseInt64(args[i])
        if (id === undefined) {
          break
        }
        if (id < 1n) {
          throw new RedisCommandError(CLIENT_ID_NOT_POSITIVE)
        }
        ids.add(id)
      }
      // `args[i]` is the next option; the loop step adds 2.
      i -= 2
      continue
    }

    const value = args[i + 1]
    if (value === undefined) {
      throw errors.syntax()
    }

    if (option === 'id') {
      if (profile.has('client.kill.id-positive')) {
        const id = tryParseInt64(value)
        if (id === undefined || id < 1n) {
          throw new RedisCommandError(CLIENT_ID_NOT_POSITIVE)
        }
        filter.ids = new Set([id])
      } else {
        // 6.2 takes any long long; 0 means "no id filter".
        const id = parseInt64Token(value)
        filter.ids = id === 0n ? undefined : new Set([id])
      }
      continue
    }

    if (option === 'maxage' && !negated && profile.has('client.kill.maxage')) {
      const maxAge = tryParseInt64(value)
      if (maxAge === undefined) {
        throw new RedisCommandError('maxage is not an integer or out of range')
      }
      if (maxAge <= 0n) {
        throw new RedisCommandError('maxage should be greater than 0')
      }
      filter.maxAgeSeconds = maxAge
      continue
    }

    if (option === 'type') {
      conditions.type = parseClientType(value, profile)
      continue
    }

    if (option === 'addr') {
      conditions.addr = value.toString()
      continue
    }

    if (option === 'laddr') {
      conditions.laddr = value.toString()
      continue
    }

    if (option === 'user') {
      const user = value.toString()
      if (user !== DEFAULT_ACL_USER) {
        throw new RedisCommandError(`No such user '${user}'`)
      }
      conditions.user = user
      continue
    }

    if (option === 'idle' && !negated && valkey90) {
      const idle = tryParseInt64(value)
      if (idle === undefined) {
        throw new RedisCommandError('idle is not an integer or out of range')
      }
      if (idle <= 0n) {
        throw new RedisCommandError('idle should be greater than 0')
      }
      filter.idleSeconds = idle
      continue
    }

    if (option === 'skipme' && !negated) {
      const skipMe = asciiLowerCase(value.toString())
      if (skipMe === 'yes') {
        filter.skipMe = true
        continue
      }
      if (skipMe === 'no') {
        filter.skipMe = false
        continue
      }
    }

    if (
      valkey90 &&
      parseValkey90ClientFilter(option, value, conditions, {
        negated,
        databaseCount: ctx.server.databases.length,
      })
    ) {
      continue
    }

    throw errors.syntax()
  }

  return filter
}

/** The letters `validateClientFlagFilter` accepts (valkey@9.0.0). */
const CLIENT_FLAG_FILTER = /^[OSMPxbtRBdcuAUreTIiEN]*$/

/** CLIENT CAPA's only capability, `redirect`. */
const CLIENT_CAPA_FILTER = /^r*$/

/**
 * One of the filters Valkey 9.0 added, and has in a NOT-* form too
 * (valkey@9.0.0:src/networking.c:4582-4699), stored in `conditions`. `false`
 * for any other option.
 */
function parseValkey90ClientFilter(
  option: string,
  value: Buffer,
  conditions: ClientConditions,
  { negated, databaseCount }: { negated: boolean; databaseCount: number },
): boolean {
  switch (option) {
    case 'name':
      conditions.name = value
      return true
    case 'lib-name':
      conditions.libraryName = value
      return true
    case 'lib-ver':
      conditions.libraryVersion = value
      return true
    case 'ip':
      conditions.ip = value.toString()
      return true
    case 'flags': {
      const flags = value.toString()
      if (!CLIENT_FLAG_FILTER.test(flags)) {
        throw new RedisCommandError(
          `Unknown flags found in the ${negated ? 'NOT-FLAGS' : 'provided'} filter: ${flags}`,
        )
      }
      conditions.flags = flags
      return true
    }
    case 'capa': {
      const capabilities = value.toString()
      if (!CLIENT_CAPA_FILTER.test(capabilities)) {
        throw new RedisCommandError(
          `Unknown capa found in the ${negated ? 'NOT-CAPA' : 'provided'} filter: ${capabilities}`,
        )
      }
      conditions.capabilities = capabilities
      return true
    }
    case 'db': {
      const label = negated ? 'NOT-DB' : 'DB'
      const id = tryParseInt64(value)
      if (id === undefined || BigInt.asIntN(32, id) !== id) {
        throw new RedisCommandError(
          `${label} is not an integer or out of range`,
        )
      }
      if (id < 0n || id >= BigInt(databaseCount)) {
        throw new RedisCommandError(
          `${label} number should be between 0 and ${databaseCount - 1}`,
        )
      }
      conditions.databaseId = Number(id)
      return true
    }
    default:
      return false
  }
}

function matchesClientFilter(
  session: RedisClientSession,
  ctx: RedisExecutionContext,
  filter: ClientFilter,
): boolean {
  if (filter.skipMe && session === ctx.session) {
    return false
  }
  if (
    filter.maxAgeSeconds !== undefined &&
    BigInt(clientAgeSeconds(session)) < filter.maxAgeSeconds
  ) {
    return false
  }
  if (
    filter.idleSeconds !== undefined &&
    BigInt(clientIdleSeconds(session)) < filter.idleSeconds
  ) {
    return false
  }
  const tracking = ctx.server.clientTracking
  return (
    clientConditionResults(session, tracking, filter).every(Boolean) &&
    !clientConditionResults(session, tracking, filter.not).some(Boolean)
  )
}

/** Whether each condition that is set holds for the client. */
function clientConditionResults(
  session: RedisClientSession,
  tracking: ClientTrackingTable,
  conditions: ClientConditions,
): boolean[] {
  const { ids, addr, laddr, type, user, flags, databaseId, capabilities, ip } =
    conditions
  const { name, libraryName, libraryVersion } = session.attributes
  const results: boolean[] = []
  if (ids !== undefined) results.push(ids.has(BigInt(session.clientId)))
  if (addr !== undefined) results.push(clientPeerAddress(session) === addr)
  if (laddr !== undefined) results.push(clientLocalAddress(session) === laddr)
  if (type !== undefined) results.push(clientType(session) === type)
  // The only user there is, so every client is logged in as it.
  if (user !== undefined) results.push(user === DEFAULT_ACL_USER)
  if (conditions.name !== undefined) {
    results.push(clientAttributeEquals(name, conditions.name))
  }
  if (conditions.libraryName !== undefined) {
    results.push(clientAttributeEquals(libraryName, conditions.libraryName))
  }
  if (conditions.libraryVersion !== undefined) {
    results.push(
      clientAttributeEquals(libraryVersion, conditions.libraryVersion),
    )
  }
  if (flags !== undefined) {
    results.push(clientHasFlags(session, tracking, flags))
  }
  if (databaseId !== undefined) {
    results.push(session.selectedDatabase === databaseId)
  }
  // No client has a capability (CLIENT CAPA is not implemented).
  if (capabilities !== undefined) results.push(capabilities === '')
  if (ip !== undefined) results.push(clientHasIp(session, ip))
  return results
}

/** Setting an attribute to '' unsets it, and an unset one equals nothing. */
function clientAttributeEquals(
  attribute: Buffer | null,
  value: Buffer,
): boolean {
  return attribute !== null && attribute.length > 0 && attribute.equals(value)
}

/**
 * `clientMatchesFlagFilter`: every letter is among the client's `flags=`. `S`
 * (replica) also holds for a MONITOR client, which `flags=` shows as `O` only.
 */
function clientHasFlags(
  session: RedisClientSession,
  tracking: ClientTrackingTable,
  letters: string,
): boolean {
  const flags = clientFlags(session, tracking)
  return [...letters].every(letter =>
    flags.includes(letter === 'S' ? 'O' : letter),
  )
}

/**
 * `clientMatchesIpFilter`: the peer address is `ip:port` or `[ip]:port`, with
 * a port other than 0.
 */
function clientHasIp(session: RedisClientSession, ip: string): boolean {
  const peer = clientPeerAddress(session).replace(/^\[/, '')
  return peer.startsWith(ip) && /^\]?:(?!0)/.test(peer.slice(ip.length))
}

/**
 * The clients CLIENT LIST prints. Up to Valkey 8.0 it takes TYPE with one
 * value or ID with a list, never both (redis@7.0.15:src/networking.c:2998-3033):
 * the ids are answered in argument order, a repeated one repeatedly. Valkey 8.1
 * parses the CLIENT KILL filters instead. One argument is a syntax error in
 * both.
 */
function selectListedClients(
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
): readonly RedisClientSession[] {
  const { profile } = ctx.server
  const clients = ctx.server.getConnectedClients()
  if (args.length === 0) {
    return clients
  }
  if (args.length === 1) {
    throw errors.syntax()
  }

  if (profile.has('client.list.kill-filters')) {
    const filter = parseClientFilter(args, ctx, { skipMe: false })
    return clients.filter(session => matchesClientFilter(session, ctx, filter))
  }

  const option = asciiLowerCase(args[0].toString())
  if (option === 'type' && args.length === 2) {
    const type = parseClientType(args[1], profile)
    return clients.filter(session => clientType(session) === type)
  }
  if (option === 'id') {
    const listed: RedisClientSession[] = []
    for (const token of args.slice(1)) {
      const id = tryParseInt64(token)
      if (id === undefined) {
        throw new RedisCommandError('Invalid client ID')
      }
      const client = findClientById(clients, Number(id))
      if (client !== undefined) {
        listed.push(client)
      }
    }
    return listed
  }
  throw errors.syntax()
}

/** `hello.noauth-proto-wording`: 6.2 and 7.0 leave `<proto>` out. */
function helloNoAuthMessage(profile: CompatibilityProfile): string {
  const form = profile.has('hello.noauth-proto-wording')
    ? 'HELLO <proto> AUTH'
    : 'HELLO AUTH'
  return `HELLO must be called with the client already authenticated, otherwise the ${form} <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time`
}

/**
 * The only user this server knows about. Redis' `requirepass` is the password of
 * the built-in `default` user; without an ACL system (no `ACL SETUSER`) it is
 * the sole valid username — any other is rejected with WRONGPASS. Replace this
 * constant with a real user lookup if/when ACL support lands.
 */
const DEFAULT_ACL_USER = 'default'

/**
 * Authenticate `username`/`password` against the server's `requirepass` (the
 * two-argument `AUTH <user> <pass>` / `HELLO ... AUTH <user> <pass>` form). On
 * success the session is marked authenticated.
 *
 *  - With `requirepass` set: only `default` + the matching password succeeds;
 *    anything else is WRONGPASS.
 *  - Without `requirepass`: the `default` user is `nopass`, so any password for
 *    `default` succeeds (no-op); any other username is WRONGPASS.
 */
function authenticateUser(
  ctx: RedisExecutionContext,
  username: string,
  password: Buffer,
): void {
  if (!ctx.server.requirepass) {
    if (username !== DEFAULT_ACL_USER) {
      throw errors.wrongPass()
    }
    ctx.session.setAuthenticated(true)
    return
  }

  if (
    username !== DEFAULT_ACL_USER ||
    !password.equals(ctx.server.defaultUserPassword)
  ) {
    throw errors.wrongPass()
  }

  ctx.session.setAuthenticated(true)
}

/**
 * Parse HELLO's option list and run its AUTH (it can unlock the connection).
 * From 7.2 (`hello.setname-after-auth`) the options are only collected and
 * checked in order, an invalid name included, and AUTH runs after the last
 * one: a bad option leaves the client unauthenticated, and is answered ahead
 * of WRONGPASS and NOAUTH (redis@7.2.4:src/networking.c:3546-3593). SETNAME is
 * returned as `pendingName` — it must not be applied until the caller has
 * cleared the NOAUTH gate, so a HELLO that fails on a password-protected server
 * leaves connection state untouched. 6.2 and 7.0 run both inline, in option
 * order, before that gate (redis@7.0.15:src/networking.c:3480-3498).
 */
function parseHelloOptions(
  ctx: RedisExecutionContext,
  args: readonly Buffer[],
): { pendingName?: Buffer } {
  const collect = ctx.server.profile.has('hello.setname-after-auth')
  let credentials: { username: string; password: Buffer } | undefined
  let pendingName: Buffer | undefined

  for (let i = 0; i < args.length; i++) {
    const option = asciiLowerCase(args[i].toString())

    if (option === 'auth') {
      if (i + 2 >= args.length) {
        throw errors.helloOptionSyntax(args[i])
      }

      const username = args[i + 1].toString()
      const password = args[i + 2]
      if (collect) {
        credentials = { username, password }
      } else {
        authenticateUser(ctx, username, password)
      }
      i += 2
      continue
    }

    if (option === 'setname') {
      if (i + 1 >= args.length) {
        throw errors.helloOptionSyntax(args[i])
      }

      if (collect) {
        assertValidClientName(args[i + 1])
        pendingName = args[i + 1]
      } else {
        setClientName(ctx.session, args[i + 1])
      }
      i++
      continue
    }

    throw errors.helloOptionSyntax(args[i])
  }

  if (credentials) {
    authenticateUser(ctx, credentials.username, credentials.password)
  }

  return { pendingName }
}

function redactAllMonitorArgs(args: readonly Buffer[]): Buffer[] {
  return args.map(redactedMonitorArg)
}

function redactHelloMonitorArgs(rawArgs: readonly Buffer[]): Buffer[] {
  const args = rawArgs.map(arg => Buffer.from(arg))
  for (let i = 0; i < args.length; i++) {
    if (!equalsAscii(args[i], 'auth')) {
      continue
    }

    redactMonitorArgAt(args, i + 1)
    redactMonitorArgAt(args, i + 2)
    i += 2
  }
  return args
}

function redactMonitorArgAt(args: Buffer[], index: number): void {
  if (index < args.length) {
    args[index] = redactedMonitorArg()
  }
}

export function redactedMonitorArg(): Buffer {
  return Buffer.from('(redacted)')
}

export const pingCommand = defineCommand({
  name: 'ping',
  schema: t.object({
    message: t.optional(t.bulk()),
  }),
  flags: ['readonly', 'fast', 'subscribed'],
  keys: () => [],
  execute: (args, ctx) => {
    if (ctx.session.usesSubscribedReplyMode) {
      return RedisResult.create(
        RedisValue.push('pong', [
          RedisValue.bulkString(Buffer.from(args.message ?? '')),
        ]),
      )
    }

    if (args.message) {
      return bulk(args.message)
    }

    return simpleString('PONG')
  },
})

// Not flagged `subscribed`: RESP2 subscribed mode rejects ECHO in real Redis
// (only RESP3 allows it there), and the subscribed-mode policy keys off that flag.
export const echoCommand = defineCommand({
  name: 'echo',
  schema: t.object({
    message: t.bulk(),
  }),
  flags: ['readonly', 'fast'],
  keys: () => [],
  execute: args => bulk(args.message),
})

export const quitCommand = defineCommand({
  name: 'quit',
  // Real Redis ignores anything after QUIT (arity -1).
  schema: t.object({ ignored: t.variadic(t.bulk()) }),
  // noscript: real 7.0+ refuses QUIT from a script (6.2 has no QUIT command
  // entry at all, so its script sees an unknown command instead).
  // transaction: every version answers QUIT inside MULTI instead of queueing
  // it (7.0+ excludes it from queueMultiCommand, 6.2 answers it before
  // command lookup), and the close drops the queued commands (#567).
  flags: ['readonly', 'fast', 'subscribed', 'transaction', 'noscript'],
  // 6.2 answers QUIT in the connection loop, before call() feeds MONITOR.
  monitor: {
    skip: profile => !profile.has('command.quit-table-entry'),
  },
  keys: () => [],
  execute: () =>
    RedisResult.create(RedisValue.simpleString('OK'), { close: true }),
})

/**
 * Redis 6.2's cross-protocol guard: `POST` and `Host:` are commands that drop
 * the connection (`securityWarningCommand`), so a browser made to send an HTTP
 * request gets nowhere. From 7.0 the two names have no entry and a failed
 * lookup checks for them (see `CommandExecutor.executeRaw`).
 */
export const crossProtocolCommands = [...CROSS_PROTOCOL_NAMES].map(name =>
  defineCommand({
    name,
    until: { redis: '7.0.0', valkey: '7.2.0' },
    schema: t.object({ ignored: t.variadic(t.bulk()) }),
    flags: ['readonly'],
    keys: () => [],
    execute: () => RedisResult.dropConnection(),
  }),
)

export const selectCommand = defineCommand({
  name: 'select',
  schema: t.object({
    database: dbIndexSchema,
  }),
  flags: ['fast'],
  capabilities: { clusterMode: 'singleDb' },
  keys: () => [],
  execute: (args, ctx) => {
    // A script runs its commands on its own client: SELECT there moves the
    // script's later commands, never the caller (#566).
    if (ctx.scriptDatabase) {
      if (args.database < 0 || args.database >= ctx.server.databases.length) {
        throw errors.dbIndexOutOfRange()
      }
      ctx.scriptDatabase.selected = args.database
      return ok()
    }
    ctx.session.selectDatabase(args.database)
    return ok()
  },
})

export const infoCommand = defineCommand({
  name: 'info',
  schema: t.object({
    sections: t.variadic(t.string()),
  }),
  flags: ['readonly', 'admin'],
  keys: () => [],
  execute: (args, ctx) => {
    if (
      args.sections.length > 1 &&
      !ctx.server.profile.has('info.multi-section')
    ) {
      throw errors.syntax()
    }

    return verbatimText(buildInfo(ctx, args.sections))
  },
})

export const clientCommand = defineCommand({
  name: 'client',
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  // noscript: real Redis refuses CLIENT from scripts on every version — every
  // subcommand but HELP on 7.0+ (see lua-runtime's isRefusedFromScript).
  flags: ['readonly', 'admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('client|id', 2),
      commandSubcommandInfo('client|info', 2),
      commandSubcommandInfo('client|kill', -3),
      commandSubcommandInfo('client|list', -2),
      commandSubcommandInfo('client|getname', 2),
      commandSubcommandInfo('client|setname', 3),
      commandSubcommandInfo('client|no-evict', 3),
      commandSubcommandInfo('client|no-touch', 3),
      commandSubcommandInfo('client|pause', -3),
      commandSubcommandInfo('client|unblock', -3),
      commandSubcommandInfo('client|unpause', 2),
      commandSubcommandInfo('client|reply', 3),
      commandSubcommandInfo('client|setinfo', 4),
      commandSubcommandInfo('client|help', 2),
      commandSubcommandInfo('client|tracking', -3),
      commandSubcommandInfo('client|caching', 3),
      commandSubcommandInfo('client|getredir', 2),
      commandSubcommandInfo('client|trackinginfo', 2),
    ],
  },
  keys: () => [],
  execute: (args, ctx) => {
    const subcommand = asciiLowerCase(args.subcommand.toString())

    if (subcommand === 'setname') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        1,
        ctx.server.profile,
      )
      setClientName(ctx.session, args.args[0])
      return ok()
    }

    if (subcommand === 'getname') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return bulk(ctx.session.attributes.name)
    }

    if (subcommand === 'setinfo') {
      if (!ctx.server.profile.has('client.setinfo')) {
        throw unknownSubcommandError(
          'CLIENT',
          args.subcommand,
          ctx.server.profile,
        )
      }

      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        2,
        ctx.server.profile,
      )
      const attribute = asciiLowerCase(args.args[0].toString())
      if (attribute === 'lib-name') {
        ctx.session.attributes.libraryName = args.args[1]
      } else if (attribute === 'lib-ver') {
        ctx.session.attributes.libraryVersion = args.args[1]
      }
      return ok()
    }

    if (subcommand === 'no-evict') {
      if (!ctx.server.profile.has('client.no-evict')) {
        throw unknownSubcommandError(
          'CLIENT',
          args.subcommand,
          ctx.server.profile,
        )
      }

      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        1,
        ctx.server.profile,
      )
      const mode = asciiLowerCase(args.args[0].toString())
      if (mode === 'on') {
        ctx.session.attributes.noEvict = true
        return ok()
      }
      if (mode === 'off') {
        ctx.session.attributes.noEvict = false
        return ok()
      }

      throw errors.syntax()
    }

    if (subcommand === 'no-touch') {
      if (!ctx.server.profile.has('client.no-touch')) {
        throw unknownSubcommandError(
          'CLIENT',
          args.subcommand,
          ctx.server.profile,
        )
      }

      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        1,
        ctx.server.profile,
      )
      const mode = asciiLowerCase(args.args[0].toString())
      if (mode === 'on') {
        ctx.session.attributes.noTouch = true
        return ok()
      }
      if (mode === 'off') {
        ctx.session.attributes.noTouch = false
        return ok()
      }

      throw errors.syntax()
    }

    if (subcommand === 'pause') {
      return clientPause(args.subcommand, args.args, ctx)
    }

    if (subcommand === 'unpause') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      ctx.server.clientPause.unpause()
      return ok()
    }

    if (subcommand === 'reply') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        1,
        ctx.server.profile,
      )
      const mode = asciiLowerCase(args.args[0].toString())
      if (mode !== 'on' && mode !== 'off' && mode !== 'skip') {
        throw errors.syntax()
      }
      setClientReplyMode(ctx.session, mode)
      // OFF and SKIP add no reply at all. Inside EXEC real Redis then sends
      // the array one element short; here the slot reads +OK (known gap).
      return mode === 'on'
        ? ok()
        : RedisResult.create(RedisValue.simpleString('OK'), {
            omitReply: true,
          })
    }

    if (subcommand === 'kill') {
      const killArgs = args.args
      if (killArgs.length === 0) {
        // Only 6.2 gets here: 7.0+ answer the `client|kill` arity error first.
        throw errors.syntax()
      }
      // One argument is always the legacy `CLIENT KILL <ip:port>`, which may
      // kill the caller and answers +OK or `No such client`.
      const legacy = killArgs.length === 1
      const filter: ClientFilter = legacy
        ? { addr: killArgs[0].toString(), skipMe: false, not: {} }
        : parseClientFilter(killArgs, ctx, { skipMe: true })
      const victims = ctx.server
        .getConnectedClients()
        .filter(session => matchesClientFilter(session, ctx, filter))

      if (legacy && victims.length === 0) {
        throw new RedisCommandError('No such client')
      }

      for (const victim of victims) {
        if (victim !== ctx.session) {
          victim.kill('client kill')
        }
      }

      const reply = legacy
        ? RedisValue.simpleString('OK')
        : RedisValue.integer(victims.length)
      if (!victims.includes(ctx.session)) {
        return RedisResult.create(reply)
      }

      // `disconnect` keeps what the client had already pipelined from
      // running, also when EXEC runs this and hands it on with its own reply.
      return RedisResult.create(reply, { disconnect: true })
    }

    if (subcommand === 'unblock') {
      return clientUnblock(args.subcommand, args.args, ctx)
    }

    if (subcommand === 'id') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return integer(ctx.session.clientId)
    }

    if (subcommand === 'info') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return verbatimText(
        formatClientLine(
          ctx.session,
          ctx.server.profile,
          ctx.server.clientTracking,
        ),
      )
    }

    if (subcommand === 'list') {
      const lines = selectListedClients(args.args, ctx).map(session =>
        formatClientLine(
          session,
          ctx.server.profile,
          ctx.server.clientTracking,
        ),
      )
      return verbatimText(lines.join(''))
    }

    if (subcommand === 'tracking') {
      return clientTracking(args.subcommand, args.args, ctx)
    }

    if (subcommand === 'caching') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        1,
        ctx.server.profile,
      )
      ctx.server.clientTracking.setCaching(
        ctx.session,
        asciiLowerCase(args.args[0].toString('latin1')),
      )
      return ok()
    }

    if (subcommand === 'getredir') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return integer(
        clientTrackingRedirect(ctx.session, ctx.server.clientTracking),
      )
    }

    if (subcommand === 'trackinginfo') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return clientTrackingInfo(ctx.session, ctx.server.clientTracking)
    }

    if (subcommand === 'help') {
      expectSubcommandArgCount(
        'CLIENT',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return helpReply(clientHelpLines(ctx.server.profile), ctx.server.profile)
    }

    throw unknownSubcommandError('CLIENT', args.subcommand, ctx.server.profile)
  },
})

/**
 * Parse HELLO's protocol-version token. Unlike a generic integer argument,
 * an out-of-range-but-valid integer (e.g. `4`, `0`, `-1`) must produce the
 * protocol-specific `NOPROTO` error rather than the generic `ERR ... out of
 * range`, and a genuinely non-integer token gets HELLO's own wording for the
 * `ERR` case — both only discoverable by checking real Redis's wire replies.
 */
function parseHelloVersion(token: Buffer): 2 | 3 {
  const version = parseInt64Token(token, errors.helloProtocolNotInteger)
  if (version !== 2n && version !== 3n) {
    throw errors.noProto()
  }

  return version === 2n ? 2 : 3
}

export const helloCommand = defineCommand({
  name: 'hello',
  schema: t.object({
    version: t.optional(t.bulk()),
    args: t.variadic(t.bulk()),
  }),
  flags: ['noscript'],
  monitor: {
    redactArgs: redactHelloMonitorArgs,
  },
  keys: () => [],
  execute: (args, ctx) => {
    const version =
      args.version === undefined
        ? ctx.session.protocolVersion
        : parseHelloVersion(args.version)
    const { pendingName } = parseHelloOptions(ctx, args.args)

    // HELLO is refused unless the client is already authenticated or
    // authenticates inline via the AUTH option above, even once CONFIG SET has
    // removed the password (redis@7.0.15:src/networking.c:3500-3508). From
    // 7.2 the gate runs before any SETNAME side effect is applied, so a failed
    // HELLO leaves connection state untouched.
    if (!ctx.session.isAuthenticated) {
      throw new NoAuthError(helloNoAuthMessage(ctx.server.profile))
    }

    if (pendingName !== undefined) {
      setClientName(ctx.session, pendingName)
    }

    ctx.session.setProtocolVersion(version)

    const fields: [RedisValue, RedisValue][] = [
      [value('server'), value(ctx.server.profile.flavor)],
      [value('version'), value(ctx.server.profile.version)],
      [value('proto'), RedisValue.integer(version)],
      [value('id'), RedisValue.integer(ctx.session.clientId)],
      [value('mode'), value(redisMode(ctx))],
      [value('role'), value(ctx.nodeRole ?? 'master')],
      [value('modules'), RedisValue.array([])],
    ]
    const { availabilityZone, profile } = ctx.server
    if (availabilityZone !== '' && profile.has('hello.availability-zone')) {
      fields.push([value('availability_zone'), value(availabilityZone)])
    }

    if (version === 3) {
      return RedisResult.create(RedisValue.map(fields))
    }

    return RedisResult.create(RedisValue.array(fields.flat()))
  },
})

function serverIdentityLines(ctx: RedisExecutionContext): string[] {
  const profile = ctx.server.profile
  if (profile.flavor === 'redis') {
    return [`redis_version:${profile.version}`]
  }

  return [
    `redis_version:${VALKEY_REDIS_COMPAT_VERSION}`,
    'server_name:valkey',
    `valkey_version:${profile.version}`,
  ]
}

export const authCommand = defineCommand({
  name: 'auth',
  schema: t.object({
    args: t.variadic(t.bulk(), { min: 1 }),
  }),
  flags: ['noscript'],
  monitor: {
    redactArgs: redactAllMonitorArgs,
  },
  keys: () => [],
  execute: (args, ctx) => {
    // The schema guarantees at least one argument.
    if (args.args.length > 2) {
      throw errors.syntax()
    }

    // Single-arg AUTH targets the default user. When no password is configured
    // Redis answers with a dedicated hint instead of authenticating.
    if (args.args.length === 1) {
      if (!ctx.server.requirepass) {
        throw errors.noPasswordConfigured()
      }
      authenticateUser(ctx, DEFAULT_ACL_USER, args.args[0])
      return ok()
    }

    authenticateUser(ctx, args.args[0].toString(), args.args[1])
    return ok()
  },
})

export const resetCommand = defineCommand({
  name: 'reset',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: t.object({}),
  // 'transaction' makes RESET bypass MULTI queueing and run immediately, like
  // EXEC/DISCARD/WATCH — it aborts the in-flight transaction via
  // discardTransaction() instead of being queued until EXEC (matches real
  // Redis, which excludes RESET from queueMultiCommand).
  // noscript: real Redis refuses RESET from a script on every version.
  flags: ['admin', 'subscribed', 'transaction', 'noscript'],
  keys: () => [],
  execute: (_args, ctx) => {
    const { attributes } = ctx.session
    attributes.name = null
    attributes.libraryName = null
    attributes.libraryVersion = null
    attributes.noEvict = false
    attributes.noTouch = false
    resetClientReplyMode(ctx.session)
    ctx.session.resetPushProducers()
    ctx.session.resetPubSub()
    ctx.session.discardTransaction()
    ctx.session.unwatch()
    ctx.session.selectDatabase(0)
    ctx.session.setProtocolVersion(2)
    ctx.session.setClusterReadOnly(false)
    ctx.session.setAuthenticated(!ctx.server.requirepass)
    return simpleString('RESET')
  },
})

export const timeCommand = defineCommand({
  name: 'time',
  schema: t.object({}),
  flags: ['readonly', 'random', 'fast'],
  keys: () => [],
  execute: () => {
    const now = Date.now()
    const seconds = Math.floor(now / 1000)
    const microseconds = (now % 1000) * 1000
    return array([
      RedisValue.bulkString(Buffer.from(seconds.toString())),
      RedisValue.bulkString(Buffer.from(microseconds.toString())),
    ])
  },
})

export const lastsaveCommand = defineCommand({
  name: 'lastsave',
  schema: t.object({}),
  flags: ['readonly', 'fast'],
  keys: () => [],
  execute: (_args, ctx) => integer(ctx.server.persistence.lastSave),
})

export const aclCommand = defineCommand({
  name: 'acl',
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('acl|whoami', 2),
      commandSubcommandInfo('acl|dryrun', -4),
      commandSubcommandInfo('acl|help', 2),
    ],
  },
  keys: () => [],
  execute: (args, ctx) => {
    const subcommand = asciiLowerCase(args.subcommand.toString())

    if (subcommand === 'whoami') {
      expectSubcommandArgCount(
        'ACL',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return bulk(Buffer.from(DEFAULT_ACL_USER))
    }

    if (subcommand === 'dryrun') {
      if (!ctx.server.profile.has('acl.dryrun')) {
        throw unknownSubcommandError('ACL', args.subcommand, ctx.server.profile)
      }

      expectSubcommandArgCount(
        'ACL',
        args.subcommand,
        args.args,
        { min: 2 },
        ctx.server.profile,
      )

      const username = args.args[0].toString()
      if (username !== DEFAULT_ACL_USER) {
        throw new RedisCommandError(`User '${username}' not found`)
      }

      const command = args.args[1]
      if (!ctx.executor.getCommandDefinition(command.toString())) {
        throw new RedisCommandError(`Command '${command.toString()}' not found`)
      }
      try {
        ctx.executor.plan(command, args.args.slice(2))
      } catch (err) {
        // A 7.0+ lookup resolves `command|subcommand` as one name, so an
        // unknown subcommand is an unknown command here too (acl.c).
        if (err instanceof UnknownSubcommandError) {
          throw new RedisCommandError(
            `Command '${command.toString()}' not found`,
          )
        }
        throw err
      }
      return ok()
    }

    if (subcommand === 'help') {
      expectSubcommandArgCount(
        'ACL',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return helpReply(aclHelpLines(ctx.server.profile), ctx.server.profile)
    }

    throw unknownSubcommandError('ACL', args.subcommand, ctx.server.profile)
  },
})

export const slowlogCommand = defineCommand({
  name: 'slowlog',
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['readonly', 'admin'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('slowlog|get', -2),
      commandSubcommandInfo('slowlog|len', 2),
      commandSubcommandInfo('slowlog|reset', 2),
      commandSubcommandInfo('slowlog|help', 2),
    ],
  },
  keys: () => [],
  execute: (args, ctx) => {
    const subcommand = asciiLowerCase(args.subcommand.toString())

    if (subcommand === 'get') {
      // `slowlog|get` is -2 in the table: lookup lets any count through, and
      // more than one argument is the subcommand syntax error everywhere.
      if (args.args.length > 1) {
        throw subcommandSyntaxError(
          'SLOWLOG',
          args.subcommand,
          ctx.server.profile,
        )
      }
      if (args.args.length === 1) {
        const count = args.args[0].toString()
        if (!isIntegerToken(count) || Number(count) < -1) {
          throw new RedisCommandError(
            'count should be greater than or equal to -1',
          )
        }
      }
      return array([])
    }

    if (subcommand === 'len') {
      expectSubcommandArgCount(
        'SLOWLOG',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return integer(0)
    }

    if (subcommand === 'reset') {
      expectSubcommandArgCount(
        'SLOWLOG',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return ok()
    }

    if (subcommand === 'help') {
      expectSubcommandArgCount(
        'SLOWLOG',
        args.subcommand,
        args.args,
        0,
        ctx.server.profile,
      )
      return helpReply(slowlogHelpLines(ctx.server.profile), ctx.server.profile)
    }

    throw unknownSubcommandError('SLOWLOG', args.subcommand, ctx.server.profile)
  },
})

export const shutdownCommand = defineCommand({
  name: 'shutdown',
  schema: t.object({
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  keys: () => [],
  execute: (args, ctx) => {
    const options = parseShutdownOptions(args.args, ctx)
    if (options.has('abort')) {
      throw new RedisCommandError('No shutdown in progress.')
    }

    // SAFE keeps a voting primary, one that serves slots, up
    // (`finishShutdown`, valkey@9.0.0 server.c:4706).
    if (
      options.has('safe') &&
      !options.has('force') &&
      ctx.server.clusterEnabled &&
      ctx.nodeRole !== 'replica'
    ) {
      throw new RedisCommandError('Errors trying to SHUTDOWN. Check logs.')
    }

    return RedisResult.serverExit()
  },
})

type ShutdownOption = 'nosave' | 'save' | 'now' | 'force' | 'abort' | 'safe'

/**
 * Redis 6.2 takes a single SAVE or NOSAVE; from 7.0 the options are flags, in
 * any order and repeated at will. ABORT goes with no other, nor SAVE with
 * NOSAVE.
 */
function parseShutdownOptions(
  args: readonly Buffer[],
  { server: { profile } }: RedisExecutionContext,
): ReadonlySet<ShutdownOption> {
  const hasFlags = profile.has('shutdown.now-force-abort')
  if (!hasFlags && args.length > 1) {
    throw errors.syntax()
  }

  const options = new Set<ShutdownOption>()
  for (const arg of args) {
    const option = asciiLowerCase(arg.toString())
    switch (option) {
      case 'save':
      case 'nosave':
        break
      case 'now':
      case 'force':
      case 'abort':
        if (!hasFlags) {
          throw errors.syntax()
        }
        break
      case 'safe':
        if (!profile.has('shutdown.safe')) {
          throw errors.syntax()
        }
        break
      default:
        throw errors.syntax()
    }
    options.add(option)
  }

  if (
    (options.has('abort') && options.size > 1) ||
    (options.has('save') && options.has('nosave'))
  ) {
    throw errors.syntax()
  }

  return options
}

export const connectionCommands = [
  pingCommand,
  echoCommand,
  quitCommand,
  ...crossProtocolCommands,
  selectCommand,
  infoCommand,
  clientCommand,
  helloCommand,
  authCommand,
  resetCommand,
  timeCommand,
  lastsaveCommand,
  aclCommand,
  slowlogCommand,
  shutdownCommand,
]
