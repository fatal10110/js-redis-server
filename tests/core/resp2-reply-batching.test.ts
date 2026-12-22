import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { connect, Socket } from 'node:net'
import { once } from 'node:events'
import {
  RedisServerState,
  Resp2Server,
  createRedisCommandExecutor,
} from '../../src/internal'
import { commandFrame } from '../shared-test-helpers'

/**
 * Real Redis collects the replies to everything it parsed from one read in the
 * client's output buffer and writes them together before it sleeps
 * (`handleClientsWithPendingWrites`), on sockets with TCP_NODELAY set (#686).
 */
describe('Resp2Server reply batching', () => {
  let server: Resp2Server
  let client: Socket
  /** Each chunk the server handed to an accepted socket, in order. */
  let writes: string[]
  let received: string

  beforeEach(async () => {
    writes = []
    received = ''
    server = new Resp2Server({
      server: new RedisServerState(),
      executor: createRedisCommandExecutor(),
    })
    server.server.on('connection', (socket: Socket) => {
      const write = socket.write.bind(socket) as (...args: unknown[]) => boolean
      socket.write = ((chunk: Buffer, ...rest: unknown[]) => {
        writes.push(chunk.toString('latin1'))
        return write(chunk, ...rest)
      }) as typeof socket.write
    })
    await server.listen(0)
    client = await open()
    client.on('data', chunk => (received += chunk.toString('latin1')))
  })

  afterEach(async () => {
    client.destroy()
    await server.close()
  })

  async function open(): Promise<Socket> {
    const socket = connect(server.getPort(), '127.0.0.1')
    await once(socket, 'connect')
    return socket
  }

  async function receive(expected: string): Promise<void> {
    while (received.length < expected.length) {
      await once(client, 'data')
    }
    assert.strictEqual(received, expected)
  }

  test('answers a pipeline with one write', async () => {
    const replies = '+OK\r\n$1\r\nv\r\n:1\r\n'
    client.write(
      Buffer.concat([
        commandFrame('SET', 'k', 'v'),
        commandFrame('GET', 'k'),
        commandFrame('DEL', 'k'),
      ]),
    )
    await receive(replies)
    assert.deepStrictEqual(writes, [replies])
  })

  test('answers MULTI ... EXEC with one write', async () => {
    const replies = '+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n$1\r\nv\r\n'
    client.write(
      Buffer.concat([
        commandFrame('MULTI'),
        commandFrame('SET', 'k', 'v'),
        commandFrame('GET', 'k'),
        commandFrame('EXEC'),
      ]),
    )
    await receive(replies)
    assert.deepStrictEqual(writes, [replies])
  })

  test('pushes a command makes for its own client join the batch', async () => {
    client.write(
      Buffer.concat([
        commandFrame('MONITOR'),
        commandFrame('PING'),
        commandFrame('PING'),
      ]),
    )
    while ((received.match(/"PING"\r\n/g) ?? []).length < 2) {
      await once(client, 'data')
    }
    assert.match(
      received,
      /^\+OK\r\n\+PONG\r\n\+[^\r]*"PING"\r\n\+PONG\r\n\+[^\r]*"PING"\r\n$/,
    )
    assert.deepStrictEqual(writes, [received])
  })

  test('a blocking command does not hold back the replies before it', async () => {
    client.write(
      Buffer.concat([commandFrame('PING'), commandFrame('BLPOP', 'k', '0')]),
    )
    await receive('+PONG\r\n')

    const other = await open()
    other.write(commandFrame('RPUSH', 'k', 'v'))
    await receive('+PONG\r\n*2\r\n$1\r\nk\r\n$1\r\nv\r\n')
    other.destroy()
  })

  test('CLIENT PAUSE does not hold back the replies before the paused command', async () => {
    client.write(
      Buffer.concat([
        commandFrame('CLIENT', 'PAUSE', '100', 'WRITE'),
        commandFrame('SET', 'k', 'v'),
      ]),
    )
    await receive('+OK\r\n')
    await receive('+OK\r\n+OK\r\n')
  })

  test('sets TCP_NODELAY on accepted sockets', async () => {
    const setNoDelay = mock.method(Socket.prototype, 'setNoDelay')
    try {
      const accepted = once(server.server, 'connection')
      const other = await open()
      const [socket] = (await accepted) as [Socket]
      const calls = setNoDelay.mock.calls.filter(call => call.this === socket)
      assert.deepStrictEqual(
        calls.map(call => call.arguments),
        [[true]],
      )
      other.destroy()
    } finally {
      setNoDelay.mock.restore()
    }
  })
})
