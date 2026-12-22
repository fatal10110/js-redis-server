import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
} from '../src/internal'

function createServer() {
  const server = new RedisServerState({ activeExpiryIntervalMs: false })
  const executor = createRedisCommandExecutor()
  const connect = () => {
    const session = new ClientSession({ server, executor })
    const run = async (name: string, ...args: string[]) => {
      const result = await session.execute(
        name,
        args.map(arg => Buffer.from(arg)),
      )
      return result.value
    }
    const id = async () => {
      const reply = await run('client', 'ID')
      assert.strictEqual(reply.kind, 'integer')
      return Number(reply.value)
    }
    return { session, run, id }
  }
  return { connect }
}

describe('client ids (#767, #719)', () => {
  test('each server counts its own clients', async () => {
    const servers = [createServer(), createServer()]
    const clients = [1, 2, 3].map(() => servers.map(s => s.connect()))
    for (const [index, row] of clients.entries()) {
      for (const client of row) {
        assert.strictEqual(await client.id(), index + 1)
      }
    }
  })

  test('ids follow the order of connection, whoever asks first', async () => {
    const { connect } = createServer()
    const first = connect()
    const second = connect()
    assert.strictEqual(await second.id(), 2)
    assert.strictEqual(await first.id(), 1)
  })

  test('an id is never reused, and RESET keeps it', async () => {
    const { connect } = createServer()
    const first = connect()
    assert.strictEqual(await first.id(), 1)
    await first.run('reset')
    assert.strictEqual(await first.id(), 1)
    first.session.close()
    assert.strictEqual(await connect().id(), 2)
  })
})
