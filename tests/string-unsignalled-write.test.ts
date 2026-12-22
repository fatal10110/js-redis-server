import { describe, test } from 'node:test'
import assert from 'node:assert'

import { RedisServerState } from '../src/state/server-state'

// The write BITFIELD makes when every operation FAILed its overflow check but
// the string was created or grown for them: stored, never signalled (#703).
describe('RedisDatabase.set({ unsignalled })', () => {
  test('stores the value and emits only `new`, for a created key', () => {
    const server = new RedisServerState({ activeExpiryIntervalMs: false })
    try {
      const db = server.getDatabase(0)
      const key = Buffer.from('k')
      const events: string[] = []
      const keyEvents: string[] = []
      db.subscribe(event => events.push(event.type))
      db.subscribeKey(key, event => keyEvents.push(event.type))

      db.setString(key, Buffer.alloc(1), { unsignalled: true })
      assert.deepStrictEqual(events, ['new'])
      db.setString(key, Buffer.alloc(3), { unsignalled: true })
      assert.deepStrictEqual(events, ['new'])
      assert.deepStrictEqual(db.getString(key), Buffer.alloc(3))
      assert.deepStrictEqual(keyEvents, [])

      db.setString(key, Buffer.alloc(3))
      assert.deepStrictEqual(events, ['new', 'write'])
      assert.deepStrictEqual(keyEvents, ['write'])
    } finally {
      server.close()
    }
  })
})
