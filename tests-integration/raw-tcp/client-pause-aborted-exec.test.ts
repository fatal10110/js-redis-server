import assert from 'node:assert'
import { after, afterEach, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { hidesPostponed, line, Monitor } from './monitor-lines'
import { RawRedisConnection } from './raw-connection'

/** Redis 7.0 stops queueing once a WATCHed key was touched. */
const touchStopsQueue = activeProfile !== 'redis-6.2'
/** Valkey 8.0 also drops what was queued before the transaction was aborted. */
const abortEmptiesQueue = activeProfile.startsWith('valkey')

const NIL = '*-1\r\n'
const ABORTED =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'

type Case = {
  name: string
  /** Sent before the pause; `touch` is a write to the key by another client. */
  before: (key: string) => (string[] | 'touch')[]
  reply: string
  /** Whether a WRITE pause holds the EXEC back. */
  postponed: boolean
}

const cases: Case[] = [
  {
    name: 'a WATCHed key touched before MULTI',
    before: k => [['WATCH', k], 'touch', ['MULTI'], ['SET', k, '2']],
    reply: NIL,
    postponed: !touchStopsQueue,
  },
  {
    name: 'a WATCHed key the client itself changed before MULTI',
    before: k => [['WATCH', k], ['SET', k, '1'], ['MULTI'], ['SET', k, '2']],
    reply: NIL,
    postponed: !touchStopsQueue,
  },
  {
    name: 'a WATCHed key touched before the write was sent',
    before: k => [
      ['WATCH', k],
      ['MULTI'],
      ['GET', k],
      'touch',
      ['SET', k, '2'],
    ],
    reply: NIL,
    postponed: !touchStopsQueue,
  },
  {
    name: 'a WATCHed key touched after the write was queued',
    before: k => [['WATCH', k], ['MULTI'], ['SET', k, '2'], 'touch'],
    reply: NIL,
    postponed: !abortEmptiesQueue,
  },
  {
    name: 'a command refused before the write',
    before: k => [['MULTI'], ['NOSUCH'], ['SET', k, '2']],
    reply: ABORTED,
    postponed: false,
  },
  {
    name: 'an unknown command after the write',
    before: k => [['MULTI'], ['SET', k, '2'], ['NOSUCH']],
    reply: ABORTED,
    postponed: !abortEmptiesQueue,
  },
  {
    name: 'a wrong arity between two writes',
    before: k => [['MULTI'], ['SET', k, '2'], ['GET'], ['SET', k, '3']],
    reply: ABORTED,
    postponed: !abortEmptiesQueue,
  },
  {
    name: 'a write queued after an aborted transaction was discarded',
    before: k => [
      ['MULTI'],
      ['NOSUCH'],
      ['DISCARD'],
      ['MULTI'],
      ['SET', k, '2'],
    ],
    reply: '*1\r\n+OK\r\n',
    postponed: true,
  },
]

const testRunner = new TestRunner()

const suite = `Raw TCP CLIENT PAUSE WRITE and the EXEC of an aborted transaction (${testRunner.getBackendName()}, ${activeProfile})`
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
    // Real servers are shared: never leave a pause behind.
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

  for (const { name, before: steps, reply, postponed } of cases) {
    test(`${postponed ? 'held back' : 'answered at once'}: ${name}`, async () => {
      const client = await connect()
      const other = await connect()
      const monitor = new Monitor(await connect())
      await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
      await monitor.follow(client)

      const key = `pause-exec:${randomKey()}`
      for (const step of steps(key)) {
        if (step === 'touch') {
          await send(other, ['SET', key, 'touched'])
        } else {
          await send(client, step)
        }
      }

      await expectReply(other, ['CLIENT', 'PAUSE', '10000', 'WRITE'], '+OK\r\n')
      client.write(commandFrame('EXEC'))
      const exec = client.readRawFrame().then(frame => frame.toString())
      const answered = await Promise.race([
        exec.then(() => true),
        delay(postponed ? 150 : 5000, false, { ref: false }),
      ])
      assert.strictEqual(answered, !postponed)
      await expectReply(other, ['CLIENT', 'UNPAUSE'], '+OK\r\n')
      assert.strictEqual(await exec, reply)

      const lines = await monitor.rest(client)
      assert.strictEqual(
        lines.includes(line(['EXEC'])),
        !(postponed && hides),
        `MONITOR showed ${JSON.stringify(lines)}`,
      )
    })
  }
})
