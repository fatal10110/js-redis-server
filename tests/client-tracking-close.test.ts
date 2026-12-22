import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
} from '../src/internal'

/** What CLIENT TRACKING's table keeps once a client is gone (#715). */
function createServer() {
  const server = new RedisServerState({ compatibility: 'redis-7.2' })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const connect = async () => {
    const session = new ClientSession({ server, executor })
    await run(session, 'HELLO', '3')
    return session
  }
  return { server, connect }
}

const run = (session: ClientSession, command: string, ...args: string[]) =>
  session.execute(
    command,
    args.map(arg => Buffer.from(arg)),
  )

/** The table has no public accessor: key name -> the clients that read it. */
function trackedKeys(server: RedisServerState): Map<string, ClientSession[]> {
  const { table } = server.clientTracking as unknown as {
    table: Map<string, { clients: Set<ClientSession> }>
  }
  return new Map(
    Array.from(table, ([key, entry]) => [key, Array.from(entry.clients)]),
  )
}

const pushes = (session: ClientSession) =>
  session.takePushes().map(push => push.encoded?.toString('latin1'))

const invalidate = (key: string) =>
  `>2\r\n$10\r\ninvalidate\r\n*1\r\n$${key.length}\r\n${key}\r\n`

describe('client tracking table after a close', () => {
  test('closed clients leave no keys behind', async () => {
    const { server, connect } = createServer()
    for (let client = 0; client < 5; client++) {
      const session = await connect()
      await run(session, 'CLIENT', 'TRACKING', 'ON')
      for (let key = 0; key < 4; key++) {
        await run(session, 'GET', `k${client}-${key}`)
      }
      assert.strictEqual(trackedKeys(server).size, 4)
      session.close()
      assert.strictEqual(trackedKeys(server).size, 0)
    }
  })

  test('a key another client read stays tracked for that client', async () => {
    const { server, connect } = createServer()
    const closed = await connect()
    const open = await connect()
    for (const session of [closed, open]) {
      await run(session, 'CLIENT', 'TRACKING', 'ON')
      await run(session, 'GET', 'shared')
    }
    closed.close()
    assert.ok(
      trackedKeys(server)
        .get('shared')
        ?.every(s => s === open),
    )

    const writer = await connect()
    await run(writer, 'SET', 'shared', '1')
    assert.deepStrictEqual(pushes(open), [invalidate('shared')])
  })

  for (const [name, stop] of [
    ['CLIENT TRACKING OFF', ['CLIENT', 'TRACKING', 'OFF']],
    ['RESET', ['RESET']],
  ] as const) {
    test(`${name} keeps the keys until the client closes`, async () => {
      const { server, connect } = createServer()
      const session = await connect()
      await run(session, 'CLIENT', 'TRACKING', 'ON')
      await run(session, 'GET', 'k')
      const [command, ...args] = stop
      await run(session, command, ...args)
      assert.strictEqual(trackedKeys(server).get('k')?.[0], session)
      session.close()
      assert.strictEqual(trackedKeys(server).size, 0)
    })
  }
})
