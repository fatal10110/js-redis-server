import { RedisCommandError } from '../core/redis-error'
import { REDIS_CLUSTER_SLOT_COUNT } from '../state'
import { parseInt64InRange } from './helpers'

/** `getSlotOrReply`: an integer in 0..16383. */
export function parseClusterSlot(token: Buffer): number {
  return Number(
    parseInt64InRange(
      token,
      0n,
      BigInt(REDIS_CLUSTER_SLOT_COUNT - 1),
      () => new RedisCommandError('Invalid or out of range slot'),
    ),
  )
}
