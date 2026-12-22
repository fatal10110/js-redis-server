import { describe, test } from 'node:test'
import assert from 'node:assert'
import { existsSync } from 'node:fs'
import { connect, type Socket } from 'node:net'
import { once } from 'node:events'
import {
  RedisServerState,
  Resp2Server,
  createRedisCommandExecutor,
} from '../src/internal'
import { createRedisMock, createRedisServer } from '../src/mock'
import { commandFrame } from './shared-test-helpers'

async function openClient(port: number): Promise<Socket> {
  const socket = connect(port, '127.0.0.1')
  await once(socket, 'connect')
  return socket
}

async function call(socket: Socket, ...args: string[]): Promise<string> {
  const [name, ...rest] = args
  socket.write(commandFrame(name, ...rest))
  const [chunk] = (await once(socket, 'data')) as [Buffer]
  return chunk.toString()
}

async function callOnce(port: number, ...args: string[]): Promise<string> {
  const socket = await openClient(port)
  try {
    return await call(socket, ...args)
  } finally {
    socket.destroy()
  }
}

function buildServer(): Resp2Server {
  return new Resp2Server({
    server: new RedisServerState({ activeExpiryIntervalMs: 5 }),
    executor: createRedisCommandExecutor(),
  })
}

describe('port validation (#718)', () => {
  const invalid: Array<[unknown, string]> = [
    ['abc', "Invalid port 'abc'"],
    ['7777', "Invalid port '7777'"],
    [-1, 'Invalid port -1'],
    [65536, 'Invalid port 65536'],
    [1.5, 'Invalid port 1.5'],
    [NaN, 'Invalid port NaN'],
  ]

  for (const [port, message] of invalid) {
    test(`rejects ${JSON.stringify(port)} before it listens`, async () => {
      const options = { port: port as number }
      await assert.rejects(createRedisServer(options), { message })
      await assert.rejects(createRedisMock(options), { message })
      const server = buildServer()
      await assert.rejects(server.listen(port as number), { message })
      assert.strictEqual(server.server.listening, false)
      await server.close()
    })
  }

  test('a string never becomes a unix socket', async () => {
    const path = `listen-${process.pid}.sock`
    await assert.rejects(createRedisServer({ port: path as unknown as number }))
    assert.strictEqual(existsSync(path), false)
  })
})

describe('listen() after close() (#718)', () => {
  test('starts the server again on the same state', async () => {
    const state = new RedisServerState({ activeExpiryIntervalMs: 5 })
    const server = new Resp2Server({
      server: state,
      executor: createRedisCommandExecutor(),
    })
    await server.listen()
    const port = server.getPort()
    await callOnce(port, 'SET', 'kept', 'v')
    await callOnce(port, 'EVAL', 'return 1', '0')
    await server.close()

    await server.listen(port)
    try {
      assert.strictEqual(await callOnce(port, 'GET', 'kept'), '$1\r\nv\r\n')
      assert.strictEqual(
        await callOnce(port, 'EVAL', 'return 2', '0'),
        ':2\r\n',
      )

      // The active expiry cycle runs again: nothing reads the key.
      await callOnce(port, 'SET', 'gone', 'v', 'PX', '10')
      const deadline = Date.now() + 5_000
      while (state.getDatabase(0).size() > 1 && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 10))
      }
      assert.strictEqual(state.getDatabase(0).size(), 1)
    } finally {
      await server.close()
    }
  })

  test('waits for a close in progress', async () => {
    const server = buildServer()
    await server.listen()
    const port = server.getPort()
    const client = await openClient(port)
    client.resume()

    const closing = server.close()
    await server.listen(port)
    await closing
    assert.strictEqual(await callOnce(port, 'PING'), '+PONG\r\n')
    client.destroy()
    await server.close()
  })

  test('a close after it wins', async () => {
    const server = buildServer()
    await server.listen()
    void server.close()
    const listening = server.listen()
    await server.close()
    await listening
    assert.strictEqual(server.server.listening, false)
  })

  test('a cluster replicates again', async () => {
    const cluster = await createRedisServer({
      cluster: { masters: 1, replicas: 1 },
    })
    const [master, replica] = cluster.nodes
    const { port } = master
    await callOnce(port, 'SET', 'before', 'v')
    await cluster.close()
    await cluster.listen()
    try {
      assert.strictEqual(master.port, port)
      await callOnce(port, 'SET', 'after', 'v')
      await callOnce(port, 'DEL', 'before')
      const keys = replica.server
        .getDatabase(0)
        .entriesSnapshot()
        .map(entry => entry.key.toString())
      assert.deepStrictEqual(keys, ['after'])
    } finally {
      await cluster.close()
    }
  })
})
