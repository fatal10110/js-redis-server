import type { RedisDatabase } from './database'
import type { RedisDataValue, StoredView } from './data-types'
import type { HashEncodingRules } from './hash-encoding'
import type { ListEncodingRules } from './list-encoding'
import type { EncodingLimits } from './rdb/payload'
import type { SetEncodingRules } from './set-encoding'
import type { ZsetEncodingRules } from './zset-encoding'

// A real replica runs the commands of its master itself, so it encodes a value
// by its own CONFIG limits and by what it went through there (#930). A copy of
// the master's value cannot tell what that gives. So a write that depends on
// the limits also says how a replica makes it: the steps of a change in place,
// or the way to build a value stored whole.

/** Everything in a server's configuration that decides an encoding. */
export type EncodingRules = {
  readonly hash: HashEncodingRules
  readonly list: ListEncodingRules
  readonly set: SetEncodingRules
  readonly zset: ZsetEncodingRules
  /** What loading an RDB payload goes by. */
  readonly limits: EncodingLimits
}

/** The replica a change of its master is applied to. */
export type ReplicaContext = {
  readonly databases: readonly RedisDatabase[]
  /** The rules under the replica's live configuration. */
  encodingRules(): EncodingRules
  /**
   * What the last replicated deletion removed: RENAME and MOVE delete the
   * source, then add the same object under its new name.
   */
  lastDeleted?: RedisDataValue
}

/** One step of a change in place, on the replica's own value. */
export type ReplayStep = (value: RedisDataValue, rules: EncodingRules) => void

/** The value a write stores whole, as `replica` makes it; null if unknown. */
export type ReplicaValue = (
  replica: ReplicaContext,
) => StoredView<RedisDataValue> | null

export type ReplicaReplay =
  | {
      readonly kind: 'update'
      /**
       * How many elements the value had. None: the steps start from nothing.
       * A replica whose own value has another number has lost track of it
       * (DEBUG RELOAD NOSAVE loads an old one), so it takes the master's.
       */
      readonly from: number
      readonly steps: readonly ReplayStep[]
    }
  | { readonly kind: 'store'; readonly value: ReplicaValue }

/** Whether CONFIG limits decide how a server holds a value of `type`. */
export function hasLimitedEncoding(type: RedisDataValue['type']): boolean {
  return type === 'hash' || type === 'list' || type === 'set' || type === 'zset'
}

/** The elements of a value of such a type; 0 for any other. */
export function elementCount(value: StoredView<RedisDataValue>): number {
  switch (value.type) {
    case 'hash':
      return value.fields.size
    case 'list':
      return value.values.length
    case 'set':
    case 'zset':
      return value.members.size
    default:
      return 0
  }
}

/** What `replica` itself holds under `key`, past its deadline or not. */
export function replicaValueOf(
  replica: ReplicaContext,
  database: number,
  key: Buffer,
): StoredView<RedisDataValue> | null {
  return replica.databases[database]?.storedEntry(key)?.value ?? null
}
