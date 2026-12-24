import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { connect, createServer, type Socket } from 'node:net'
import { once } from 'node:events'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../src/mock'
import { commandFrame } from './shared-test-helpers'

async function openClient(port: number): Promise<Socket> {
  const socket = connect(port, '127.0.0.1')
  await once(socket, 'connect')
  return socket
}

async function call(socket: Socket, ...args: string[]): Promise<string> {
  socket.write(commandFrame(...args))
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

function closed(socket: Socket): Promise<unknown> {
  socket.resume()
  return once(socket, 'close')
}

async function assertRefused(port: number): Promise<void> {
  const [err] = (await once(connect(port, '127.0.0.1'), 'error')) as [
    NodeJS.ErrnoException,
  ]
  assert.strictEqual(err.code, 'ECONNREFUSED')
}

const targets: Record<string, CreateRedisMockOptions> = {
  standalone: {},
  cluster: { cluster: { masters: 2, replicas: 1 } },
}

async function startMock(
  t: TestContext,
  options: CreateRedisMockOptions = {},
): Promise<RedisMock> {
  const mock = await createRedisMock(options)
  t.after(() => mock.close())
  return mock
}

// `{b}` is in a slot of the first master, the node `mock.port` belongs to.
for (const [name, options] of Object.entries(targets)) {
  describe(`mock lifecycle, ${name} (#723)`, { timeout: 20_000 }, () => {
    test('close({ force: true }) does not wait for clients', async t => {
      const mock = await startMock(t, options)
      const idle = await openClient(mock.port)
      const blocked = await openClient(mock.port)
      await call(idle, 'PING')
      blocked.write(commandFrame('BLPOP', '{b}list', '0'))
      await call(idle, 'PING')

      const ended = Promise.all([closed(idle), closed(blocked)])
      await mock.close({ force: true })
      await ended
      await assertRefused(mock.port)
    })

    test('disconnectClients() drops every connection and nothing else', async t => {
      const mock = await startMock(t, options)
      const addresses = mock.addresses()
      const clients = await Promise.all(
        addresses.map(({ port }) => openClient(port)),
      )
      const blocked = await openClient(mock.port)
      await call(clients[0], 'SET', '{b}key', 'v')
      await call(clients[0], 'CONFIG', 'SET', 'maxmemory', '100mb')
      blocked.write(commandFrame('BLPOP', '{b}list', '0'))
      await call(clients[0], 'PING')

      const ended = Promise.all([...clients, blocked].map(closed))
      const disconnected = mock.disconnectClients()
      // The blocked client is gone already: it does not take the element.
      await mock.seed([{ key: '{b}list', type: 'list', value: ['a'] }])
      await disconnected
      await ended

      assert.deepStrictEqual(mock.addresses(), addresses)
      for (const { port } of addresses) {
        assert.strictEqual(await callOnce(port, 'PING'), '+PONG\r\n')
      }
      assert.strictEqual(
        await callOnce(mock.port, 'GET', '{b}key'),
        '$1\r\nv\r\n',
      )
      assert.strictEqual(await callOnce(mock.port, 'LLEN', '{b}list'), ':1\r\n')
      assert.match(
        await callOnce(mock.port, 'CONFIG', 'GET', 'maxmemory'),
        /104857600/,
      )
    })

    test('disconnectClients() leaves only later clients in CLIENT LIST', async t => {
      const mock = await startMock(t, options)
      const old = await openClient(mock.port)
      await call(old, 'CLIENT', 'SETNAME', 'old')
      const ended = closed(old)
      await mock.disconnectClients()
      await ended
      await mock.disconnectClients()

      const list = await callOnce(mock.port, 'CLIENT', 'LIST')
      assert.strictEqual(list.match(/\bid=/g)?.length, 1)
      assert.doesNotMatch(list, /name=old/)
    })

    test('restart() keeps what a real server saves on shutdown', async t => {
      const mock = await startMock(t, options)
      const { port, url } = mock
      const addresses = mock.addresses()
      const client = await openClient(port)
      await call(client, 'SET', '{b}key', 'v', 'EX', '1000')
      const library =
        "#!lua name=lib\nredis.register_function('one', function() return 1 end)"
      await call(client, 'FUNCTION', 'LOAD', library)
      const sha = (await call(client, 'SCRIPT', 'LOAD', 'return 1')).slice(
        5,
        45,
      )
      await call(client, 'CONFIG', 'SET', 'maxmemory', '100mb')
      await call(client, 'ACL', 'SETUSER', 'bob', 'on', 'nopass', '+@all')

      const ended = closed(client)
      await mock.restart()
      await ended

      assert.strictEqual(mock.url, url)
      assert.deepStrictEqual(mock.addresses(), addresses)
      const again = await openClient(port)
      assert.strictEqual(await call(again, 'GET', '{b}key'), '$1\r\nv\r\n')
      assert.match(await call(again, 'TTL', '{b}key'), /^:(999|1000)\r\n$/)
      assert.strictEqual(await call(again, 'FCALL', 'one', '0'), ':1\r\n')
      assert.strictEqual(
        await call(again, 'SCRIPT', 'EXISTS', sha),
        '*1\r\n:0\r\n',
      )
      assert.strictEqual(
        await call(again, 'CONFIG', 'GET', 'maxmemory'),
        '*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n',
      )
      assert.strictEqual(
        await call(again, 'ACL', 'USERS'),
        '*1\r\n$7\r\ndefault\r\n',
      )
      again.destroy()
    })

    test('restart() keeps the password the mock was created with', async t => {
      const mock = await startMock(t, { ...options, requirepass: 'secret' })
      await mock.restart()
      assert.match(await callOnce(mock.port, 'PING'), /^-NOAUTH /)
      assert.strictEqual(await callOnce(mock.port, 'AUTH', 'secret'), '+OK\r\n')
    })

    test('restart() comes back on the startup port after CONFIG SET port', async t => {
      const mock = await startMock(t, options)
      const spare = createServer().listen(0, '127.0.0.1')
      await once(spare, 'listening')
      const { port: moved } = spare.address() as { port: number }
      spare.close()
      await once(spare, 'close')

      for (const to of [String(moved), '0']) {
        assert.strictEqual(
          await callOnce(mock.port, 'CONFIG', 'SET', 'port', to),
          '+OK\r\n',
        )
        assert.strictEqual(mock.addresses()[0].port, Number(to))
        await mock.restart()
        assert.strictEqual(mock.addresses()[0].port, mock.port)
        assert.strictEqual(await callOnce(mock.port, 'PING'), '+PONG\r\n')
      }
      await assertRefused(moved)
    })

    test('restart() starts a closed mock again', async t => {
      const mock = await startMock(t, options)
      await callOnce(mock.port, 'SET', '{b}key', 'v')
      await mock.close()
      await mock.restart()
      assert.strictEqual(
        await callOnce(mock.port, 'GET', '{b}key'),
        '$1\r\nv\r\n',
      )
    })

    test('concurrent restarts settle with the mock listening', async t => {
      const mock = await startMock(t, options)
      await Promise.all([mock.restart(), mock.restart(), mock.restart()])
      for (const { port } of mock.addresses()) {
        assert.strictEqual(await callOnce(port, 'PING'), '+PONG\r\n')
      }
    })

    test('a close during a restart wins', async t => {
      const mock = await startMock(t, options)
      const restarted = mock.restart()
      await mock.close()
      await restarted
      for (const { port } of mock.addresses()) await assertRefused(port)
    })

    test('a restart whose port is taken rejects and can be repeated', async t => {
      const mock = await startMock(t, options)
      const ports = mock.addresses().map(address => address.port)
      await mock.close()
      const taker = createServer().listen(ports.at(-1), '127.0.0.1')
      await once(taker, 'listening')

      await assert.rejects(mock.restart(), { code: 'EADDRINUSE' })
      for (const port of ports.slice(0, -1)) await assertRefused(port)

      taker.close()
      await once(taker, 'close')
      await mock.restart()
      assert.strictEqual(await callOnce(mock.port, 'PING'), '+PONG\r\n')
    })
  })
}

test('a restarted cluster replicates again (#723)', async t => {
  const mock = await startMock(t, { cluster: { masters: 1, replicas: 1 } })
  await mock.restart()
  await callOnce(mock.port, 'SET', 'key', 'v')
  const [, replica] = mock.nodes!
  assert.strictEqual(replica.server.getDatabase(0).size(), 1)
})
