import type { ClientTrackingTable } from '../state/client-tracking'
import type { CompatibilityProfile } from './compatibility'
import type { RedisClientSession } from './redis-context'
import { asCString } from './subcommand-errors'

/**
 * One CLIENT LIST / CLIENT INFO line, field for field as `catClientInfoString`
 * prints it for the profile's version (see the `client.list.*` gates). The
 * buffer and memory counters (`qbuf`, `rbs`, `tot-mem`, ...) and the network
 * counters have nothing to measure here and read 0. The user's name is bytes
 * held as latin1; the rest is ASCII.
 */
export function clientInfoLine(
  session: RedisClientSession,
  profile: CompatibilityProfile,
  tracking: ClientTrackingTable,
  now: number,
): string {
  const { name, libraryName, libraryVersion, redirectCapable } =
    session.attributes
  const redis7 = profile.has('client.list.redis7-fields')
  const fields = [
    `id=${session.clientId}`,
    `addr=${clientPeerAddress(session)}`,
    `laddr=${clientLocalAddress(session)}`,
    `fd=${session.fd ?? -1}`,
    `name=${cStringText(name)}`,
    `age=${clientAgeSeconds(session, now)}`,
    `idle=${clientIdleSeconds(session, now)}`,
    `flags=${clientFlags(session, tracking)}`,
  ]
  if (profile.has('client.list.capa')) {
    fields.push(`capa=${redirectCapable ? 'r' : ''}`)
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
    `user=${session.user.name}`,
    `redir=${clientTrackingRedirect(session, tracking)}`,
  )
  if (redis7) {
    fields.push(`resp=${session.protocolVersion}`)
  }
  if (profile.has('client.setinfo')) {
    fields.push(
      `lib-name=${cStringText(libraryName)}`,
      `lib-ver=${cStringText(libraryVersion)}`,
    )
  }
  if (profile.has('client.list.io-thread')) {
    fields.push('io-thread=0')
  }
  if (profile.has('client.list.net-stats')) {
    fields.push('tot-net-in=0', 'tot-net-out=0', 'tot-cmds=0')
  }

  return fields.join(' ')
}

/** An attribute as the line's `%s` prints it: up to the first NUL. */
function cStringText(attribute: Buffer | null): string {
  return attribute === null ? '' : asCString(attribute).toString()
}

/**
 * The `flags=` letters, in `catClientInfoString`'s order, for the states this
 * server models: `O` MONITOR, `P` subscribed, `x` in MULTI (until its EXEC
 * has run), `b` blocked, `d` a WATCHed key changed, `c` a close still pending
 * (QUIT under CLIENT REPLY OFF), `r` READONLY (cluster), `e` CLIENT NO-EVICT,
 * `T` CLIENT NO-TOUCH, `I` CLIENT IMPORT-SOURCE; `N` for none.
 */
export function clientFlags(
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
  if (session.attributes.importSource) flags += 'I'
  return flags === '' ? 'N' : flags
}

/** `redir=` / CLIENT GETREDIR: the REDIRECT id while tracking, else -1. */
export function clientTrackingRedirect(
  session: RedisClientSession,
  trackingTable: ClientTrackingTable,
): number {
  const tracking = trackingTable.info(session)
  return tracking.on ? tracking.redirect : -1
}

/**
 * Whether `session` is parked in a blocking command (BLPOP, XREAD BLOCK, ...):
 * the clients real Redis flags `CLIENT_BLOCKED` (`flags=b` in CLIENT LIST,
 * counted by INFO's `blocked_clients`).
 */
export function isClientBlocked(session: RedisClientSession): boolean {
  return session.attributes.blockedCommands.size > 0
}

export function clientPeerAddress(session: RedisClientSession): string {
  return session.clientAddress ?? '127.0.0.1:0'
}

export function clientLocalAddress(session: RedisClientSession): string {
  return session.localAddress ?? clientPeerAddress(session)
}

export function clientAgeSeconds(
  session: RedisClientSession,
  now: number,
): number {
  return Math.max(0, Math.floor((now - session.connectedAtMs) / 1000))
}

export function clientIdleSeconds(
  session: RedisClientSession,
  now: number,
): number {
  return Math.max(0, Math.floor((now - session.lastInteractionMs) / 1000))
}
