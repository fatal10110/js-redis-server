import type { RedisServerState } from '../state'
import type { EncodingRules } from '../state/replica-replay'
import { configuredEncodingLimits } from './config'
import { hashEncodingRules } from './hashes'
import { listEncodingRules } from './lists/helpers'
import { setEncodingRules } from './sets'
import { zsetEncodingRules } from './zsets/helpers'

/** Every server setting that decides an encoding, as it is now. */
export function encodingRules(server: RedisServerState): EncodingRules {
  return {
    hash: hashEncodingRules(server),
    list: listEncodingRules(server),
    set: setEncodingRules(server),
    zset: zsetEncodingRules(server),
    limits: configuredEncodingLimits(server),
  }
}
