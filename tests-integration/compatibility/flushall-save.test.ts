import {
  after,
  afterEach,
  before,
  describe,
  test,
  type TestContext,
} from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'

import {
  createRedisServer,
  type CompatibilitySpec,
  type RedisServerHandle,
} from '../../src'
import { legacy } from '../profile-wording'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { expectReply } from '../raw-tcp/helpers'
import { RawRedisConnection, respNumber } from '../raw-tcp/raw-connection'

/**
 * FLUSHALL saves the emptied dataset when the server has `save` points, and
 * kills a running background save either way (`flushAllDataAndResetRDB()`,
 * db.c, the same in every version; #834). FLUSHDB does neither.
 *
 * Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0. What the saved file holds is read with DEBUG RELOAD NOSAVE,
 * which a real server from 7.0 on allows only with `enable-debug-command yes`.
 */
const testRunner = new TestRunner()
const isMock = (process.env.TEST_BACKEND ?? 'mock') === 'mock'
const OK = '+OK\r\n'
const SAVE_POINTS = '3600 1'

describe(`FLUSHALL and the RDB file (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection
  let mock: RedisServerHandle | undefined
  let debugAllowed: boolean
  let savePointsBefore: string

  before(async () => {
    let port: number
    if (isMock) {
      mock = await createRedisServer({
        enableDebugCommand: 'yes',
        compatibility: activeProfile as CompatibilitySpec,
      })
      port = mock.port
    } else {
      port = await testRunner.setupRawStandalone()
    }
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    savePointsBefore = (await ask('CONFIG', 'GET', 'save')).split('\r\n')[4]
    const debug = await ask('CONFIG', 'GET', 'enable-debug-command')
    debugAllowed = legacy || debug.includes('\r\nyes\r\n')
  })

  afterEach(async () => {
    await ask('CONFIG', 'SET', 'save', savePointsBefore)
  })

  after(async () => {
    conn?.close()
    await mock?.close()
    await testRunner.cleanup()
  })

  async function ask(...args: string[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  function skips(t: TestContext): boolean {
    if (!debugAllowed) t.skip('needs a server with enable-debug-command yes')
    return !debugAllowed
  }

  const savePoints = (value: string) =>
    expectReply(conn, ['CONFIG', 'SET', 'save', value], OK)

  /** Saves `key`; a background save of an earlier test may still run. */
  async function saveWith(key: string): Promise<void> {
    await expectReply(conn, ['SET', key, '1'], OK)
    await eventually(() => expectReply(conn, ['SAVE'], OK))
  }

  async function reloads(key: string, reply: string): Promise<void> {
    await expectReply(conn, ['DEBUG', 'RELOAD', 'NOSAVE'], OK)
    await expectReply(conn, ['GET', key], reply)
  }

  async function exec(...commands: string[][]): Promise<string> {
    await expectReply(conn, ['MULTI'], OK)
    for (const command of commands) {
      await expectReply(conn, command, '+QUEUED\r\n')
    }
    return ask('EXEC')
  }

  async function lastSave(): Promise<number> {
    conn.write(commandFrame('LASTSAVE'))
    return respNumber(await conn.readFrame())
  }

  /** Whether `command`, run in a later second, moves LASTSAVE. */
  async function movesLastSave(command: string): Promise<boolean> {
    await saveWith(randomKey())
    const saved = await lastSave()
    await delay(1100)
    await expectReply(conn, [command], OK)
    return (await lastSave()) > saved
  }

  test('with save points FLUSHALL moves LASTSAVE, FLUSHDB does not', async () => {
    await savePoints(SAVE_POINTS)
    assert.strictEqual(await movesLastSave('FLUSHALL'), true)
    assert.strictEqual(await movesLastSave('FLUSHDB'), false)
  })

  test('without save points FLUSHALL leaves LASTSAVE', async () => {
    await savePoints('')
    assert.strictEqual(await movesLastSave('FLUSHALL'), false)
  })

  test('with save points every FLUSHALL saves the empty dataset', async t => {
    if (skips(t)) return
    await savePoints(SAVE_POINTS)
    const key = randomKey()
    for (const flush of [
      () => expectReply(conn, ['FLUSHALL'], OK),
      () => expectReply(conn, ['FLUSHALL', 'SYNC'], OK),
      () => expectReply(conn, ['FLUSHALL', 'ASYNC'], OK),
      () =>
        expectReply(conn, ['EVAL', "return redis.call('FLUSHALL')", '0'], OK),
      async () => assert.strictEqual(await exec(['FLUSHALL']), `*1\r\n${OK}`),
    ]) {
      await saveWith(key)
      await flush()
      await reloads(key, '$-1\r\n')
    }
  })

  test('the file is kept without save points, and by FLUSHDB', async t => {
    if (skips(t)) return
    const key = randomKey()
    for (const [points, flush] of [
      ['', 'FLUSHALL'],
      [SAVE_POINTS, 'FLUSHDB'],
    ]) {
      await savePoints(points)
      await saveWith(key)
      await expectReply(conn, [flush], OK)
      await reloads(key, '$1\r\n1\r\n')
    }
  })

  test(
    'functions are in the file FLUSHALL saves',
    { skip: legacy && 'Redis 6.2 has no functions' },
    async t => {
      if (skips(t)) return
      await savePoints(SAVE_POINTS)
      const name = `f_${randomKey().replace(/\W/g, '_')}`
      await expectReply(
        conn,
        [
          'FUNCTION',
          'LOAD',
          `#!lua name=${name}\nredis.register_function('${name}', function() return 1 end)`,
        ],
        `$${name.length}\r\n${name}\r\n`,
      )
      await expectReply(conn, ['FLUSHALL'], OK)
      await expectReply(conn, ['DEBUG', 'RELOAD', 'NOSAVE'], OK)
      await expectReply(conn, ['FCALL', name, '0'], ':1\r\n')
      await expectReply(conn, ['FUNCTION', 'DELETE', name], OK)
    },
  )

  // 6.2 forks inside the EXEC, so FLUSHALL finds the child running. It is only
  // reaped after the EXEC: until then a save is still in progress.
  test(
    'FLUSHALL kills the background save of its EXEC',
    { skip: !legacy && 'forks no child inside EXEC' },
    async () => {
      const key = randomKey()
      for (const [points, reply] of [
        [SAVE_POINTS, '$-1\r\n'],
        ['', '$1\r\n1\r\n'],
      ]) {
        await savePoints(points)
        await saveWith(key)
        await expectReply(conn, ['SET', key, '2'], OK)
        assert.strictEqual(
          await exec(['BGSAVE'], ['FLUSHALL'], ['BGSAVE'], ['SAVE']),
          `*4\r\n+Background saving started\r\n${OK}` +
            '-ERR Background save already in progress\r\n'.repeat(2),
        )
        await delay(300)
        await reloads(key, reply)
      }
    },
  )

  test(
    'a save scheduled in the EXEC of a FLUSHALL still runs after it',
    { skip: legacy && 'forks at once' },
    async t => {
      if (skips(t)) return
      await savePoints('')
      const key = randomKey()
      await saveWith(key)
      const saved = await lastSave()
      await delay(1100)
      assert.strictEqual(
        await exec(['BGSAVE'], ['FLUSHALL']),
        `*2\r\n+Background saving scheduled\r\n${OK}`,
      )
      await eventually(async () => assert.ok((await lastSave()) > saved))
      await reloads(key, '$-1\r\n')
    },
  )
})
