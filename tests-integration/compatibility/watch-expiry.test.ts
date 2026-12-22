import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'
import { invalidate, TrackingClient } from '../raw-tcp/tracking-client'

/**
 * What aborts an EXEC under WATCH besides a plain write (#699): expiry, a
 * flush, and a PFCOUNT that stores its cardinality. Redis 7.0+ and Valkey
 * ignore the removal of a key that had already expired at WATCH; 6.2 aborts
 * while that key is still in memory, which a real server's active expiry
 * races, so `tests/watch-expiry.test.ts` covers 6.2 there. Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'

// A database no other suite selects: the flush test empties it.
const DB = '13'

describe(`WATCH dirtiness (${activeProfile}, ${testRunner.getBackendName()})`, () => {
  let port: number
  let watcher: RawRedisConnection
  let other: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    watcher = await RawRedisConnection.connect('127.0.0.1', port)
    other = await RawRedisConnection.connect('127.0.0.1', port)
    await expectReply(watcher, ['SELECT', DB], '+OK\r\n')
    await expectReply(other, ['SELECT', DB], '+OK\r\n')
  })

  after(async () => {
    watcher?.close()
    other?.close()
    await testRunner.cleanup()
  })

  async function expectExec(outcome: 'aborts' | 'commits'): Promise<void> {
    await expectReply(watcher, ['MULTI'], '+OK\r\n')
    await expectReply(watcher, ['PING'], '+QUEUED\r\n')
    await expectReply(
      watcher,
      ['EXEC'],
      outcome === 'aborts' ? '*-1\r\n' : '*1\r\n+PONG\r\n',
    )
  }

  test('a key that expires after WATCH aborts EXEC', async () => {
    const key = `watchexp:${randomKey()}`
    await expectReply(watcher, ['SET', key, '1', 'PX', '100'], '+OK\r\n')
    await expectReply(watcher, ['WATCH', key], '+OK\r\n')
    await sleep(130)
    await expectExec('aborts')
  })

  test(
    'a key already expired at WATCH does not abort EXEC when it is removed',
    { skip: legacy ? '6.2 depends on when active expiry runs' : false },
    async () => {
      const removals = [['GET'], ['DEL'], []]
      for (const removal of removals) {
        const key = `watchexp:${randomKey()}`
        await expectReply(watcher, ['SET', key, '1', 'PX', '5'], '+OK\r\n')
        await sleep(15)
        await expectReply(watcher, ['WATCH', key], '+OK\r\n')
        if (removal.length > 0) await send(other, [...removal, key])
        else await sleep(300)
        await expectExec('commits')
      }
    },
  )

  test('a write to a key already expired at WATCH aborts EXEC', async () => {
    const key = `watchexp:${randomKey()}`
    await expectReply(watcher, ['SET', key, '1', 'PX', '5'], '+OK\r\n')
    await sleep(15)
    await expectReply(watcher, ['WATCH', key], '+OK\r\n')
    await expectReply(other, ['SET', key, '2'], '+OK\r\n')
    await expectExec('aborts')
  })

  test('FLUSHDB aborts EXEC only when the watched key exists', async () => {
    const key = `watchexp:${randomKey()}`
    await expectReply(watcher, ['WATCH', key], '+OK\r\n')
    await expectReply(other, ['FLUSHDB'], '+OK\r\n')
    await expectExec('commits')

    await expectReply(other, ['SET', key, '1'], '+OK\r\n')
    await expectReply(watcher, ['WATCH', key], '+OK\r\n')
    await expectReply(other, ['FLUSHDB'], '+OK\r\n')
    await expectExec('aborts')
  })

  describe('PFCOUNT', () => {
    const count = (key: string) => ['PFCOUNT', key]
    const cases: {
      name: string
      setup: (key: string) => string[][]
      command: (key: string) => string[]
      outcome: 'aborts' | 'commits'
    }[] = [
      {
        name: 'after PFADD stores the count',
        setup: key => [['PFADD', key, 'a', 'b']],
        command: count,
        outcome: 'aborts',
      },
      {
        name: 'of an empty HyperLogLog stores the count',
        setup: key => [['PFADD', key]],
        command: count,
        outcome: 'aborts',
      },
      {
        name: 'after PFMERGE stores the count',
        setup: key => [
          ['PFADD', key, 'a'],
          ['PFCOUNT', key],
          ['PFMERGE', key],
        ],
        command: count,
        outcome: 'aborts',
      },
      {
        name: 'from a script stores the count',
        setup: key => [['PFADD', key, 'a']],
        command: key => [
          'EVAL',
          "return redis.call('PFCOUNT', KEYS[1])",
          '1',
          key,
        ],
        outcome: 'aborts',
      },
      {
        name: 'of a changed HyperLogLog stores the count again',
        setup: key => [
          ['PFADD', key, 'a'],
          ['PFCOUNT', key],
          ['PFADD', key, 'b', 'c', 'd'],
        ],
        command: count,
        outcome: 'aborts',
      },
      {
        name: 'reads a stored count',
        setup: key => [
          ['PFADD', key, 'a', 'b'],
          ['PFCOUNT', key],
        ],
        command: count,
        outcome: 'commits',
      },
      {
        name: 'reads a stored count after a PFADD that changes nothing',
        setup: key => [
          ['PFADD', key, 'a', 'b'],
          ['PFCOUNT', key],
          ['PFADD', key, 'a'],
        ],
        command: count,
        outcome: 'commits',
      },
      {
        name: 'reads the count a copied value carries',
        setup: key => [
          ['PFADD', `${key}:src`, 'a', 'b'],
          ['PFCOUNT', `${key}:src`],
          ['COPY', `${key}:src`, key],
        ],
        command: count,
        outcome: 'commits',
      },
      {
        name: 'of several keys stores nothing',
        setup: key => [['PFADD', key, 'a', 'b']],
        command: key => ['PFCOUNT', key, `${key}:missing`],
        outcome: 'commits',
      },
      {
        name: 'of a missing key stores nothing',
        setup: () => [],
        command: count,
        outcome: 'commits',
      },
    ]

    for (const { name, setup, command, outcome } of cases) {
      test(`${name}: EXEC ${outcome}`, async () => {
        const key = `watchexp:{${randomKey()}}`
        for (const args of setup(key)) await send(other, args)
        await expectReply(watcher, ['WATCH', key], '+OK\r\n')
        await send(other, command(key))
        await expectExec(outcome)
      })
    }

    test('run by the watching client itself aborts EXEC', async () => {
      const key = `watchexp:${randomKey()}`
      await expectReply(other, ['PFADD', key, 'a', 'b'], ':1\r\n')
      await expectReply(watcher, ['WATCH', key], '+OK\r\n')
      await expectReply(watcher, ['PFCOUNT', key], ':2\r\n')
      await expectExec('aborts')
    })

    test('storing the count keeps the TTL and the later counts', async () => {
      const key = `watchexp:${randomKey()}`
      await expectReply(other, ['PFADD', key, 'a', 'b'], ':1\r\n')
      await expectReply(other, ['EXPIRE', key, '1000'], ':1\r\n')
      await expectReply(other, ['PFCOUNT', key], ':2\r\n')
      await expectReply(other, ['PFCOUNT', key], ':2\r\n')
      await expectReply(other, ['PERSIST', key], ':1\r\n')
      await expectReply(other, ['PFADD', key, 'a', 'b'], ':0\r\n')
      await expectReply(other, ['PFADD', key, 'c'], ':1\r\n')
      await expectReply(other, ['PFCOUNT', key], ':3\r\n')
      await expectReply(other, ['PFMERGE', `${key}:m`, key], '+OK\r\n')
      await expectReply(other, ['PFCOUNT', `${key}:m`], ':3\r\n')
    })

    test('storing the count invalidates a tracking client', async () => {
      const key = `watchexp:${randomKey()}`
      const tracker = await TrackingClient.open(port, true, DB)
      try {
        assert.strictEqual(
          await tracker.call('CLIENT', 'TRACKING', 'ON'),
          '+OK\r\n',
        )
        await expectReply(other, ['PFADD', key, 'a', 'b'], ':1\r\n')
        assert.strictEqual(await tracker.call('EXISTS', key), ':1\r\n')
        await expectReply(other, ['PFCOUNT', key], ':2\r\n')
        assert.deepStrictEqual(await tracker.callFrames(2, 'PING'), [
          invalidate(key),
          '+PONG\r\n',
        ])
      } finally {
        tracker.close()
      }
    })
  })
})
