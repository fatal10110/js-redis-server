import type { Int64 } from '../../core/int64'
import { isEmptyCollection } from '../database'
import type { RedisFunctionLibrary } from '../function-registry'
import { accessFrequency, idleSeconds, newKeyAccess } from '../key-access'
import type { RedisServerState } from '../server-state'
import {
  deserializeValue,
  rdbFormatFor,
  serializeValue,
  type EncodingLimits,
} from './payload'

// The RDB file of a server, which DEBUG RELOAD saves and loads (#119). It
// stays in memory: only the values are in the RDB format, so a value comes
// back the way a real server rebuilds it, in the encoding it now fits.

type SavedKey = {
  readonly key: Buffer
  /** The value's type byte and `rdbSaveObject()` body. */
  readonly value: Buffer
  readonly expiresAt?: Int64
  /** Seconds, saved under an LRU policy only. */
  readonly idle?: number
  /** Saved under an LFU policy only. */
  readonly frequency?: number
}

export type RdbFile = {
  /** The keys of each database, by its number. */
  readonly databases: readonly (readonly SavedKey[])[]
  readonly functions: readonly RedisFunctionLibrary[]
}

/**
 * `rdbSave()`: the contents of `server`, expired keys included. An empty hash
 * (Valkey's HSETEX can leave one) is left out: loading the file skips it.
 */
export function saveRdbFile(
  server: RedisServerState,
  limits: EncodingLimits,
  maxMemoryPolicy: string,
): RdbFile {
  const format = rdbFormatFor(server.profile)
  const now = server.clock.now()
  return {
    databases: server.databases.map(database =>
      database
        .storedEntries()
        .filter(({ value }) => !isEmptyCollection(value))
        .map(({ key, value, expiresAt, access }) => ({
          key: Buffer.from(key),
          value: serializeValue(value, format, now, limits),
          expiresAt,
          ...(maxMemoryPolicy.endsWith('-lru') && {
            idle: idleSeconds(access, now),
          }),
          ...(maxMemoryPolicy.endsWith('-lfu') && {
            frequency: accessFrequency(access, now),
          }),
        })),
    ),
    functions: server.functionRegistry.list(),
  }
}

/**
 * `rdbLoad()`: adds the contents of `file` to `server`, replacing what is
 * there already with `merge`. Without it, a key or library that exists makes
 * the load fail: false, and nothing is loaded. (A real server answers that way
 * for a library; for a key it panics.)
 */
export function loadRdbFile(
  server: RedisServerState,
  file: RdbFile,
  limits: EncodingLimits,
  merge: boolean,
): boolean {
  if (!merge && overlaps(server, file)) return false

  if (file.functions.length > 0) {
    try {
      server.functionRegistry.restore(file.functions, 'replace')
    } catch {
      // Another library has one of the functions.
      return false
    }
  }

  const format = rdbFormatFor(server.profile)
  const now = server.clock.now()
  for (const [id, keys] of file.databases.entries()) {
    const database = server.getDatabase(id)
    for (const { key, value, expiresAt, idle, frequency } of keys) {
      const access = newKeyAccess(now)
      const loaded = deserializeValue(value, format, limits)
      if (loaded.type === 'vectorset') {
        loaded.uid = server.allocateVectorSetUid()
      }
      database.load({
        key: Buffer.from(key),
        value: loaded,
        expiresAt,
        access: {
          at: idle === undefined ? access.at : now - idle * 1000,
          frequency: frequency ?? access.frequency,
        },
      })
    }
  }
  return true
}

function overlaps(server: RedisServerState, file: RdbFile): boolean {
  return (
    file.functions.some(({ name }) => server.functionRegistry.has(name)) ||
    file.databases.some((keys, id) =>
      keys.some(({ key }) => server.getDatabase(id).storedEntry(key) !== null),
    )
  )
}
