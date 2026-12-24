import assert from 'node:assert/strict'
import { describe, test } from 'node:test'

import {
  accessed,
  accessFrequency,
  idleSeconds,
  newKeyAccess,
} from '../src/state/key-access'
import { RandomSource } from '../src/core/random-source'
import { RedisDatabase } from '../src/state'

const MINUTE = 60_000

describe('key access data (#117)', () => {
  test('idle time counts whole clock seconds', () => {
    const access = newKeyAccess(10_900)
    assert.equal(idleSeconds(access, 10_999), 0)
    assert.equal(idleSeconds(access, 11_000), 1)
    assert.equal(idleSeconds(access, 10_000), 0)
  })

  test('the counter starts at 5, always rises once, and decays', () => {
    const random = new RandomSource()
    const access = newKeyAccess(0)
    assert.equal(accessFrequency(access, 0), 5)
    const once = accessed(access, true, 0, random)
    assert.equal(accessFrequency(once, 0), 6)
    assert.equal(accessFrequency(accessed(once, false, 0, random), 0), 6)
    assert.equal(accessFrequency(once, 2 * MINUTE), 4)
    assert.equal(accessFrequency(once, 60 * MINUTE), 0)
    const full = { at: 0, frequency: 255 }
    assert.equal(accessFrequency(accessed(full, true, 0, random), 0), 255)
  })

  test('a command is one access, however often it reads the key', () => {
    const db = new RedisDatabase(0)
    const key = Buffer.from('k')
    const frequency = () => db.getAccess(key)?.frequency
    db.withOrigin('set').setString(key, Buffer.from('v'))
    assert.equal(frequency(), 5)

    const command = { name: 'get' }
    const quiet = db.withOrigin(command, undefined, false, false)
    quiet.readString(key)
    assert.equal(frequency(), 5)

    const get = db.withOrigin(command)
    get.readString(key)
    get.getType(key)
    get.withOrigin('nested').readString(key)
    assert.equal(frequency(), 6)
  })
})
