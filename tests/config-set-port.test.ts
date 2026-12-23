import assert from 'node:assert'
import { once } from 'node:events'
import { connect, createServer, type AddressInfo, type Socket } from 'node:net'
import { describe, test, type TestContext } from 'node:test'
import type { CompatibilitySpec } from '../src/internal'
import { createRedisMock, type CreateRedisMockOptions } from '../src/mock'
import { commandFrame } from './shared-test-helpers'

/**
 * CONFIG SET port moves the TCP listener (#728). It would take a shared server
 * away from its other clients, so there is no real-server run of it: the
 * replies were probed on one-off redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
 * 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
describe('CONFIG SET port', () => {
  async function start(t: TestContext, options?: CreateRedisMockOptions) {
    const mock = await createRedisMock(options)
    t.after(() => mock.close())
    return mock
  }

  async function open(t: TestContext, port: number): Promise<Socket> {
    const socket = connect(port, '127.0.0.1')
    t.after(() => {
      socket.destroy()
    })
    await once(socket, 'connect')
    return socket
  }

  async function ask(socket: Socket, ...args: string[]): Promise<string> {
    socket.write(commandFrame(...args))
    const [chunk] = await once(socket, 'data')
    return chunk.toString()
  }

  function portReply(port: number | string): string {
    const text = String(port)
    return `*2\r\n$4\r\nport\r\n$${text.length}\r\n${text}\r\n`
  }

  /** A port nothing listens on: the OS just handed it out. */
  async function freePort(): Promise<number> {
    const server = createServer().listen(0, '127.0.0.1')
    await once(server, 'listening')
    const { port } = server.address() as AddressInfo
    server.close()
    await once(server, 'close')
    return port
  }

  async function assertRefused(t: TestContext, port: number): Promise<void> {
    await assert.rejects(open(t, port), { code: 'ECONNREFUSED' })
  }

  test('listens on the new port only and keeps the open connections', async t => {
    const mock = await start(t)
    const first = await open(t, mock.port)
    const port = await freePort()

    assert.strictEqual(
      await ask(first, 'CONFIG', 'SET', 'port', String(port)),
      '+OK\r\n',
    )
    assert.strictEqual(
      await ask(first, 'CONFIG', 'GET', 'port'),
      portReply(port),
    )
    assert.match(
      await ask(first, 'INFO', 'server'),
      new RegExp(`^tcp_port:${port}\r$`, 'm'),
    )
    const second = await open(t, port)
    assert.strictEqual(await ask(second, 'PING'), '+PONG\r\n')
    await assertRefused(t, mock.port)
    assert.deepStrictEqual(mock.addresses(), [{ host: '127.0.0.1', port }])
  })

  test('0 stops listening, also from a transaction', async t => {
    const mock = await start(t)
    const client = await open(t, mock.port)

    assert.strictEqual(await ask(client, 'MULTI'), '+OK\r\n')
    assert.strictEqual(
      await ask(client, 'CONFIG', 'SET', 'port', '0'),
      '+QUEUED\r\n',
    )
    assert.strictEqual(
      await ask(client, 'CONFIG', 'GET', 'port'),
      '+QUEUED\r\n',
    )
    assert.strictEqual(
      await ask(client, 'EXEC'),
      `*2\r\n+OK\r\n${portReply(0)}`,
    )
    await assertRefused(t, mock.port)

    const back = String(mock.port)
    assert.strictEqual(
      await ask(client, 'CONFIG', 'SET', 'port', back),
      '+OK\r\n',
    )
    assert.strictEqual(await ask(await open(t, mock.port), 'PING'), '+PONG\r\n')
  })

  const refusals: Array<[CompatibilitySpec, (port: string) => string]> = [
    [
      'redis-6.2',
      port => `Invalid argument '${port}' for CONFIG SET 'port' - `,
    ],
    [
      'redis-8.0',
      () => "CONFIG SET failed (possibly related to argument 'port') - ",
    ],
  ]
  for (const [compatibility, lead] of refusals) {
    test(`a taken port is refused and changes nothing (${compatibility})`, async t => {
      const taken = await start(t)
      const mock = await start(t, { compatibility })
      const client = await open(t, mock.port)
      const port = String(taken.port)

      assert.strictEqual(
        await ask(client, 'CONFIG', 'SET', 'port', port),
        `-ERR ${lead(port)}Unable to listen on this port. Check server logs.\r\n`,
      )
      assert.strictEqual(
        await ask(client, 'CONFIG', 'GET', 'port'),
        portReply(mock.port),
      )
      if (compatibility === 'redis-8.0') {
        await ask(client, 'CONFIG', 'SET', 'timeout', '7', 'port', port)
        assert.strictEqual(
          await ask(client, 'CONFIG', 'GET', 'timeout'),
          '*2\r\n$7\r\ntimeout\r\n$1\r\n0\r\n',
        )
      }
      assert.strictEqual(
        await ask(await open(t, mock.port), 'PING'),
        '+PONG\r\n',
      )
    })
  }

  test('reset() moves it back', async t => {
    const mock = await start(t)
    const startup = mock.addresses()
    const client = await open(t, mock.port)
    assert.strictEqual(
      await ask(client, 'CONFIG', 'SET', 'port', '0'),
      '+OK\r\n',
    )
    await mock.reset()
    assert.deepStrictEqual(mock.addresses(), startup)
    assert.strictEqual(
      await ask(await open(t, mock.port), 'CONFIG', 'GET', 'port'),
      portReply(mock.port),
    )
  })

  test('close() stops a moved server and drops connections of both ports', async t => {
    const mock = await start(t)
    const first = await open(t, mock.port)
    const port = await freePort()
    await ask(first, 'CONFIG', 'SET', 'port', String(port))
    const second = await open(t, port)
    await ask(second, 'PING')

    const dropped = [first, second].map(socket => {
      socket.on('error', () => {})
      return once(socket.resume(), 'close')
    })
    await mock.close()
    await Promise.all(dropped)
    await assertRefused(t, port)
  })

  test('a cluster node announces the port it moved to', async t => {
    const mock = await start(t, { cluster: { masters: 2 } })
    const [moving, other] = mock.addresses()
    const port = await freePort()
    const client = await open(t, moving.port)
    assert.strictEqual(
      await ask(client, 'CONFIG', 'SET', 'port', String(port)),
      '+OK\r\n',
    )

    // `b` hashes to slot 3300, of the first master.
    assert.strictEqual(
      await ask(await open(t, other.port), 'GET', 'b'),
      `-MOVED 3300 127.0.0.1:${port}\r\n`,
    )
    assert.strictEqual(mock.addresses()[0].port, port)
    await mock.reset()
    assert.deepStrictEqual(mock.addresses(), [moving, other])
  })
})
