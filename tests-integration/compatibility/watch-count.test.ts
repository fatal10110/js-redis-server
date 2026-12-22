import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * CLIENT INFO's `watch=` once a watched key was touched (#747): Redis 7.0+ and
 * Valkey drop every watch of the client then (`touchWatchedKey`), and WATCH
 * registers nothing on a client that is already dirty. A flush only marks the
 * client (`touchAllWatchedKeysInDb`). The field is printed from Redis 7.4 and
 * Valkey 8.0; `flags=d` and EXEC are the same on every version. Checked
 * against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const printsWatch = !['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(
  activeProfile,
)

// A database no other suite selects: the flush test empties it.
const DB = '12'

describe(`CLIENT INFO watch= (${activeProfile}, ${testRunner.getBackendName()})`, () => {
  let watcher: RawRedisConnection
  let other: RawRedisConnection
  let key: string
  let second: string
  let third: string

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    watcher = await RawRedisConnection.connect('127.0.0.1', port)
    other = await RawRedisConnection.connect('127.0.0.1', port)
    await expectReply(watcher, ['SELECT', DB], '+OK\r\n')
    await expectReply(other, ['SELECT', DB], '+OK\r\n')
  })

  beforeEach(async () => {
    await expectReply(watcher, ['UNWATCH'], '+OK\r\n')
    const tag = randomKey()
    key = `watchcount:${tag}:1`
    second = `watchcount:${tag}:2`
    third = `watchcount:${tag}:3`
  })

  after(async () => {
    watcher?.close()
    other?.close()
    await testRunner.cleanup()
  })

  async function expectWatch(flags: 'N' | 'd', count: number): Promise<void> {
    watcher.write(commandFrame('CLIENT', 'INFO'))
    const info = (await watcher.readRawFrame()).toString()
    assert.strictEqual(/ flags=(\S*)/.exec(info)?.[1], flags)
    assert.strictEqual(
      / watch=(\S*)/.exec(info)?.[1],
      printsWatch ? String(count) : undefined,
    )
  }

  const leave: [name: string, commands: [args: string[], reply: string][]][] = [
    [
      'EXEC',
      [
        [['MULTI'], '+OK\r\n'],
        [['PING'], '+QUEUED\r\n'],
        [['EXEC'], '*-1\r\n'],
      ],
    ],
    [
      'DISCARD',
      [
        [['MULTI'], '+OK\r\n'],
        [['DISCARD'], '+OK\r\n'],
      ],
    ],
    ['UNWATCH', [[['UNWATCH'], '+OK\r\n']]],
    [
      'RESET',
      [
        [['RESET'], '+RESET\r\n'],
        [['SELECT', DB], '+OK\r\n'],
      ],
    ],
  ]
  for (const [name, commands] of leave) {
    test(`is 0 from the first touch until ${name}, then counts again`, async () => {
      await send(other, ['SET', key, '1'])
      await expectReply(watcher, ['WATCH', key, second], '+OK\r\n')
      await expectWatch('N', 2)
      await send(other, ['SET', key, '2'])
      await expectWatch('d', 0)
      await expectReply(watcher, ['WATCH', third], '+OK\r\n')
      await expectWatch('d', 0)

      for (const [args, reply] of commands) {
        await expectReply(watcher, args, reply)
      }
      await expectWatch('N', 0)
      await expectReply(watcher, ['WATCH', third], '+OK\r\n')
      await expectWatch('N', 1)
    })
  }

  test('is 0 once a watched key expired and was removed', async () => {
    await expectReply(watcher, ['SET', key, '1', 'PX', '300'], '+OK\r\n')
    await expectReply(watcher, ['WATCH', key, second], '+OK\r\n')
    await expectWatch('N', 2)
    await sleep(350)
    await expectReply(other, ['GET', key], '$-1\r\n')
    await expectWatch('d', 0)
  })

  test('stays after a flush, until a watched key is written', async () => {
    await send(other, ['SET', key, '1'])
    await expectReply(watcher, ['WATCH', key, second], '+OK\r\n')
    await expectReply(other, ['FLUSHDB'], '+OK\r\n')
    await expectWatch('d', 2)
    await expectReply(watcher, ['WATCH', third], '+OK\r\n')
    await expectWatch('d', 2)
    await send(other, ['SET', second, '1'])
    await expectWatch('d', 0)

    await expectReply(watcher, ['MULTI'], '+OK\r\n')
    await expectReply(watcher, ['PING'], '+QUEUED\r\n')
    await expectReply(watcher, ['EXEC'], '*-1\r\n')
  })

  test('counts missing keys through a flush', async () => {
    await expectReply(watcher, ['WATCH', key, second], '+OK\r\n')
    await expectReply(other, ['FLUSHDB'], '+OK\r\n')
    await expectWatch('N', 2)
  })
})
