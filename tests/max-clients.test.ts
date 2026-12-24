import assert from 'node:assert'
import { once } from 'node:events'
import { connect as connectSocket, type Socket } from 'node:net'
import { after, describe, test } from 'node:test'
import {
  RedisClusterTopology,
  RedisServerState,
  Resp2Server,
  createRedisCommandExecutor,
  type CompatibilitySpec,
} from '../src/internal'

/**
 * `maxclients` on the TCP listener (#714). It needs a server of its own, so
 * there is no real-server run of it: the replies were probed on redis-server
 * 7.0.15 started with `--maxclients 2`.
 */
describe('maxclients', () => {
  const cleanups: Array<() => Promise<void> | void> = []

  after(async () => {
    for (const cleanup of cleanups.reverse()) await cleanup()
  })

  async function start(
    options: {
      compatibility?: CompatibilitySpec
      clusterTopology?: RedisClusterTopology
      clusterNodeId?: string
    } = {},
  ) {
    const state = new RedisServerState(options)
    const server = new Resp2Server({
      server: state,
      executor: createRedisCommandExecutor({ compatibility: state.profile }),
    })
    await server.listen(0)
    cleanups.push(() => server.close())
    return { state, port: server.getPort() }
  }

  async function open(port: number): Promise<Socket> {
    const socket = connectSocket(port, '127.0.0.1')
    cleanups.push(() => {
      socket.destroy()
    })
    await once(socket, 'connect')
    return socket
  }

  async function ask(socket: Socket, inline: string): Promise<string> {
    socket.write(`${inline}\r\n`)
    const [chunk] = await once(socket, 'data')
    return chunk.toString()
  }

  /** Everything the server sends until it closes the connection. */
  async function readToClose(socket: Socket): Promise<string> {
    let text = ''
    socket.on('data', chunk => (text += chunk.toString()))
    await once(socket, 'close')
    return text
  }

  test('a connection past the limit gets the error and is closed', async () => {
    const { port } = await start({ compatibility: 'redis-7.0' })
    const first = await open(port)
    assert.strictEqual(await ask(first, 'CONFIG SET maxclients 2'), '+OK\r\n')
    const second = await open(port)
    assert.strictEqual(await ask(second, 'PING'), '+PONG\r\n')

    const third = await open(port)
    // Sent before the refusal is read, as clients that pipeline a handshake do.
    third.write('PING\r\n')
    assert.strictEqual(
      await readToClose(third),
      '-ERR max number of clients reached\r\n',
    )
    const stats = await ask(first, 'INFO stats')
    assert.match(stats, /^rejected_connections:1\r$/m)

    second.destroy()
    let retried = await open(port)
    // The server notices the closed connection on a later tick.
    while ((await ask(retried, 'PING')) !== '+PONG\r\n') {
      retried = await open(port)
    }

    assert.strictEqual(await ask(first, 'CONFIG RESETSTAT'), '+OK\r\n')
    assert.match(await ask(first, 'INFO stats'), /^rejected_connections:0\r$/m)
  })

  test('lowering it below the open connections keeps them', async () => {
    const { port } = await start()
    const first = await open(port)
    const second = await open(port)
    assert.strictEqual(await ask(second, 'PING'), '+PONG\r\n')
    assert.strictEqual(await ask(first, 'CONFIG SET maxclients 1'), '+OK\r\n')
    assert.strictEqual(await ask(second, 'PING'), '+PONG\r\n')
    assert.strictEqual(
      await ask(first, 'CONFIG GET maxclients'),
      '*2\r\n$10\r\nmaxclients\r\n$1\r\n1\r\n',
    )
    assert.match(await ask(first, 'INFO clients'), /^maxclients:1\r$/m)
  })

  test('a cluster node words it for its bus connections too', async () => {
    const clusterNodeId = 'a'.repeat(40)
    const clusterTopology = new RedisClusterTopology([
      {
        id: clusterNodeId,
        host: '127.0.0.1',
        port: 7000,
        role: 'master',
        slots: [[0, 16383]],
      },
    ])
    const { state, port } = await start({ clusterTopology, clusterNodeId })
    state.maxClients = 0
    assert.strictEqual(
      await readToClose(await open(port)),
      '-ERR max number of clients + cluster connections reached\r\n',
    )
  })
})
