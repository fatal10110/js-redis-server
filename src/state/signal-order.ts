import type { CompatibilityProfile } from '../core/compatibility'

/**
 * Where real Redis signals a key as modified (`signalModifiedKey`, which tells
 * the clients that track it) among the keyspace events of the change: `first`,
 * ahead of them; `event`, after the command's own event but ahead of the `del`
 * of a collection it emptied; `last`, after them all. `none` leaves the signal
 * to a later step of the same command.
 */
export type SignalOrder = 'first' | 'event' | 'last' | 'none'

/**
 * The order of every keyspace event whose change is not signalled `first`,
 * by event name. Commands that share an event name but not the order say so
 * with `RedisDatabase.signalling`. Probed on the pinned version of every
 * profile (#927).
 */
export function signalOrders(
  profile: CompatibilityProfile,
): ReadonlyMap<string, SignalOrder> {
  const orders = new Map<string, SignalOrder>()
  const last = ['lpop', 'rpop', 'ltrim', 'spop', 'zrem', 'xtrim', 'hpersist']
  for (const event of last) orders.set(event, 'last')

  const eventsFirst = profile.has('signal.events-first')
  for (const event of ['zpopmin', 'zpopmax']) {
    orders.set(event, eventsFirst ? 'last' : 'event')
  }
  if (eventsFirst) {
    orders.set('lrem', 'last')
    orders.set('xadd', 'last')
  }
  if (profile.has('signal.hash-ttl-events-first')) {
    orders.set('hexpire', 'last')
    orders.set('hexpired', 'event')
  }
  return orders
}
