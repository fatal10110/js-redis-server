import assert from 'node:assert'
import { after, afterEach, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { line, Monitor } from './monitor-lines'
import { RawRedisConnection } from './raw-connection'

/**
 * Whether MONITOR skips a command that CLIENT PAUSE postponed (#776), by the
 * version the server reports: the redis 8.0 stack of CI runs the newest patch,
 * not the preset's 8.0.0. Redis has it from 7.2.0, fixed in 7.4.6 and 8.0.4
 * (never in 7.2); Valkey from 7.2, fixed in 7.2.10, 8.0.5 and 8.1.2.
 */
function hidesPostponed(info: string): boolean {
  const valkey = /^valkey_version:(\S+)/m.exec(info)?.[1]
  const version = valkey ?? /^redis_version:(\S+)/m.exec(info)?.[1]
  assert.ok(version, 'INFO server has no version')
  const [major, minor, patch] = version.split('.').map(Number)
  const fixedIn: Record<string, number> = valkey
    ? { '7.2': 10, '8.0': 5, '8.1': 2 }
    : { '7.2': Infinity, '7.4': 6, '8.0': 4 }
  return patch < (fixedIn[`${major}.${minor}`] ?? 0)
}

const testRunner = new TestRunner()

const suite = `Raw TCP MONITOR of commands CLIENT PAUSE postponed (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, () => {
  let port: number
  let hides: boolean
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    const connection = await connect()
    connection.write(commandFrame('INFO', 'server'))
    hides = hidesPostponed((await connection.readRawFrame()).toString())
  })

  afterEach(async () => {
    // Real servers are shared: never leave a WRITE pause behind (an ALL pause
    // here is short and lapses on its own).
    await expectReply(await connect(), ['CLIENT', 'UNPAUSE'], '+OK\r\n')
    for (const connection of connections) connection.close()
    connections.length = 0
  })

  after(async () => {
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** A client and an issuer of pauses, with a MONITOR following the client. */
  async function setup() {
    const client = await connect()
    const issuer = await connect()
    const monitor = new Monitor(await connect())
    await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
    await monitor.follow(client)
    return { client, issuer, monitor, key: `monitor-pause:${randomKey()}` }
  }

  const pauseWrites = (issuer: RawRedisConnection) =>
    expectReply(issuer, ['CLIENT', 'PAUSE', '10000', 'WRITE'], '+OK\r\n')
  const unpause = (issuer: RawRedisConnection) =>
    expectReply(issuer, ['CLIENT', 'UNPAUSE'], '+OK\r\n')

  /** Send `commands` in one write; the first one must be left unanswered. */
  async function sendPostponed(
    connection: RawRedisConnection,
    commands: string[][],
  ): Promise<{ replies: Promise<string[]> }> {
    connection.write(Buffer.concat(commands.map(argv => commandFrame(...argv))))
    let answered = false
    const replies = (async () => {
      const read: string[] = []
      while (read.length < commands.length) {
        read.push((await connection.readRawFrame()).toString())
        answered = true
      }
      return read
    })()
    await delay(100)
    assert.ok(!answered, `${commands[0].join(' ')} was not postponed`)
    return { replies }
  }

  type Case = {
    name: string
    mode: 'WRITE' | 'ALL'
    /** Sent by the client before the pause. */
    before?: (key: string) => string[][]
    /** Sent in one write during the pause. */
    commands: (key: string) => string[][]
    /** Indexes in `before` + `commands` (default none) that go unseen. */
    hidden?: number[]
  }
  const cases: Case[] = [
    {
      name: 'a write',
      mode: 'WRITE',
      commands: k => [['SET', k, 'v']],
      hidden: [0],
    },
    {
      name: 'a read, under ALL',
      mode: 'ALL',
      commands: k => [['GET', k]],
      hidden: [0],
    },
    {
      name: 'a command that fails',
      mode: 'WRITE',
      before: k => [['SET', k, 'v']],
      commands: k => [['LPUSH', k, 'x']],
      hidden: [1],
    },
    {
      name: 'only the first of a pipeline',
      mode: 'WRITE',
      commands: k => [
        ['SET', k, '1'],
        ['SET', k, '2'],
        ['GET', k],
      ],
      hidden: [0],
    },
    {
      name: 'a blocking command served at once',
      mode: 'WRITE',
      before: k => [['RPUSH', k, 'x']],
      commands: k => [['BLPOP', k, '0']],
      hidden: [1],
    },
    {
      name: 'an EXEC, not what it runs',
      mode: 'WRITE',
      before: k => [['MULTI'], ['SET', k, 'v']],
      commands: () => [['EXEC']],
      hidden: [2],
    },
    {
      name: 'MULTI of a pipelined transaction, under ALL',
      mode: 'ALL',
      commands: k => [['MULTI'], ['SET', k, 'v'], ['EXEC']],
      hidden: [0],
    },
    {
      name: 'not a command postponed before MULTI queued it',
      mode: 'WRITE',
      before: () => [['MULTI']],
      commands: k => [['SET', k, 'v'], ['EXEC']],
    },
  ]

  for (const { name, mode, before: first, commands, hidden } of cases) {
    test(`skipped where the version does: ${name}`, async () => {
      const { client, issuer, monitor, key } = await setup()
      const early = first?.(key) ?? []
      for (const command of early) await send(client, command)

      if (mode === 'WRITE') {
        await pauseWrites(issuer)
      } else {
        await expectReply(issuer, ['CLIENT', 'PAUSE', '400', 'ALL'], '+OK\r\n')
      }
      const sent = commands(key)
      const { replies } = await sendPostponed(client, sent)
      if (mode === 'WRITE') await unpause(issuer)
      await replies

      const expected = [...early, ...sent].filter(
        (_, index) => !(hides && hidden?.includes(index)),
      )
      assert.deepStrictEqual(await monitor.rest(client), expected.map(line))
    })
  }

  test('a command postponed twice', async () => {
    const { client, issuer, monitor, key } = await setup()
    await pauseWrites(issuer)
    const set = ['SET', key, 'v']
    const { replies } = await sendPostponed(client, [set])
    issuer.write(
      Buffer.concat([
        commandFrame('CLIENT', 'UNPAUSE'),
        commandFrame('CLIENT', 'PAUSE', '10000', 'WRITE'),
      ]),
    )
    assert.strictEqual((await issuer.readRawFrame()).toString(), '+OK\r\n')
    assert.strictEqual((await issuer.readRawFrame()).toString(), '+OK\r\n')
    await unpause(issuer)
    assert.deepStrictEqual(await replies, ['+OK\r\n'])
    assert.deepStrictEqual(await monitor.rest(client), hides ? [] : [line(set)])
  })

  test('a blocking command that blocks once the pause is over', async () => {
    const { client, issuer, monitor, key } = await setup()
    const writer = await connect()
    await monitor.follow(writer)
    await pauseWrites(issuer)
    const blpop = ['BLPOP', key, '0']
    const { replies } = await sendPostponed(client, [blpop])
    await unpause(issuer)
    // Let it block before the push that wakes it.
    await delay(100)
    const push = ['RPUSH', key, 'x']
    await send(writer, push)
    await replies
    assert.deepStrictEqual(
      await monitor.rest(client),
      hides ? [line(push)] : [line(blpop), line(push)],
    )
  })

  test('a postponed push that wakes a client blocked before the pause', async () => {
    const { client, issuer, monitor, key } = await setup()
    const writer = await connect()
    await monitor.follow(writer)
    const blpop = ['BLPOP', key, '0']
    client.write(commandFrame(...blpop))
    assert.strictEqual(await monitor.next(), line(blpop))
    await pauseWrites(issuer)
    const push = ['RPUSH', key, 'x']
    const { replies } = await sendPostponed(writer, [push])
    await unpause(issuer)
    await replies
    await client.readRawFrame()
    assert.deepStrictEqual(
      await monitor.rest(client),
      hides ? [] : [line(push)],
    )
  })

  test('a script is shown on every version: EVAL feeds itself', async () => {
    const { client, issuer, monitor, key } = await setup()
    await pauseWrites(issuer)
    const evalCommand = ['EVAL', "return redis.call('incr',KEYS[1])", '1', key]
    const { replies } = await sendPostponed(client, [evalCommand])
    await unpause(issuer)
    assert.deepStrictEqual(await replies, [':1\r\n'])
    assert.deepStrictEqual(await monitor.rest(client, key), [
      line(evalCommand),
      line(['incr', key]),
    ])
  })
})
