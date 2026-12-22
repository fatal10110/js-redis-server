import { describe, test } from 'node:test'
import assert from 'node:assert'
import { connect, type AddressInfo, type Socket } from 'node:net'
import { once } from 'node:events'
import { networkInterfaces } from 'node:os'
import {
  RedisServerState,
  Resp2Server,
  createRedisCommandExecutor,
} from '../src/internal'
import { createRedisCluster } from '../src/cluster-server'
import { createRedisMock, createRedisServer } from '../src/mock'
import { commandFrame } from './shared-test-helpers'

type Closable = { host: string; port: number; close(): Promise<void> }

function buildServer(host?: string): Resp2Server {
  return new Resp2Server({
    server: new RedisServerState(),
    executor: createRedisCommandExecutor(),
    host,
  })
}

async function openClient(port: number, host = '127.0.0.1'): Promise<Socket> {
  const socket = connect(port, host)
  await once(socket, 'connect')
  return socket
}

async function ping(socket: Socket): Promise<void> {
  socket.write(commandFrame('PING'))
  const [chunk] = (await once(socket, 'data')) as [Buffer]
  assert.strictEqual(chunk.toString(), '+PONG\r\n')
}

function boundAddress(server: Resp2Server): string {
  return (server.server.address() as AddressInfo).address
}

/** The socket servers behind a cluster, which its public API does not expose. */
function clusterServers(cluster: object): Resp2Server[] {
  return (cluster as { servers: Resp2Server[] }).servers
}

describe('close() with clients connected (#688)', () => {
  const targets: Record<string, () => Promise<Closable>> = {
    'createRedisServer standalone': () => createRedisServer(),
    'createRedisMock standalone': () => createRedisMock(),
    'createRedisMock cluster': () =>
      createRedisMock({ cluster: { masters: 2, replicas: 1 } }),
  }

  for (const [name, create] of Object.entries(targets)) {
    test(
      `${name}: ends idle and blocked clients and settles`,
      { timeout: 10_000 },
      async () => {
        const target = await create()
        const idle = await openClient(target.port, target.host)
        const blocked = await openClient(target.port, target.host)
        await ping(idle)
        await ping(blocked)
        // Hash tag of a slot the first master owns in the cluster case.
        blocked.write(commandFrame('BLPOP', '{b}list', '0'))
        await ping(idle)

        const ended = [idle, blocked].map(socket => once(socket, 'close'))
        idle.resume()
        blocked.resume()
        await target.close()
        await Promise.all(ended)

        const refused = connect(target.port, target.host)
        const [err] = (await once(refused, 'error')) as [NodeJS.ErrnoException]
        assert.strictEqual(err.code, 'ECONNREFUSED')
      },
    )

    test(`${name}: a repeated close resolves`, async () => {
      const target = await create()
      await Promise.all([target.close(), target.close()])
      await target.close()
    })
  }

  test('a concurrent close waits for the one in progress', async () => {
    const state = new RedisServerState()
    const server = new Resp2Server({
      server: state,
      executor: createRedisCommandExecutor(),
    })
    let released = 0
    state.onClose(() => released++)
    await server.listen(0)
    const client = await openClient(server.getPort())
    await ping(client)
    client.resume()

    void server.close()
    await server.close()
    assert.strictEqual(released, 1)
    client.destroy()
  })

  test('close before listen resolves', async () => {
    await buildServer().close()
    await createRedisCluster({ masters: 2, basePort: 0 }).close()
  })

  test('close right after an unawaited listen leaves nothing bound', async () => {
    const server = buildServer()
    const listening = server.listen(0)
    await server.close()
    await listening
    assert.strictEqual(server.server.address(), null)
  })

  test(
    'cluster: close right after an unawaited listen leaves nothing bound',
    { timeout: 10_000 },
    async () => {
      const cluster = createRedisCluster({ masters: 3, basePort: 0 })
      const listening = cluster.listen()
      await cluster.close()
      await listening
      // A node bound after close() would show up within a few loop turns.
      await new Promise(resolve => setTimeout(resolve, 100))
      assert.deepStrictEqual(
        clusterServers(cluster).map(server => server.server.address()),
        [null, null, null],
      )
    },
  )

  test(
    'cluster: close during a listen that fails settles both',
    { timeout: 10_000 },
    async () => {
      const cluster = createRedisCluster({
        masters: 2,
        basePort: 0,
        host: '192.0.2.1',
      })
      const listening = assert.rejects(cluster.listen(), {
        code: 'EADDRNOTAVAIL',
      })
      await cluster.close()
      await listening
    },
  )
})

describe('bind host (#689)', () => {
  const external = Object.values(networkInterfaces())
    .flat()
    .find(info => info?.family === 'IPv4' && !info.internal)?.address

  test('binds loopback only by default', async t => {
    const server = buildServer()
    await server.listen(0)
    try {
      assert.strictEqual(boundAddress(server), '127.0.0.1')
      assert.strictEqual(server.getAddress(), `127.0.0.1:${server.getPort()}`)
      if (!external) {
        t.diagnostic('no external IPv4 interface to try')
        return
      }
      const socket = connect(server.getPort(), external)
      const [err] = (await once(socket, 'error')) as [NodeJS.ErrnoException]
      assert.strictEqual(err.code, 'ECONNREFUSED')
    } finally {
      await server.close()
    }
  })

  test('binds and announces an explicit host', async () => {
    const handle = await createRedisServer({ host: 'localhost' })
    try {
      assert.ok(['127.0.0.1', '::1'].includes(boundAddress(handle.server)))
      assert.strictEqual(handle.host, 'localhost')
      assert.strictEqual(handle.server.getAddress(), `localhost:${handle.port}`)
    } finally {
      await handle.close()
    }

    const mock = await createRedisMock({ host: 'localhost' })
    try {
      assert.strictEqual(mock.host, 'localhost')
      assert.strictEqual(mock.url, `redis://localhost:${mock.port}`)
      assert.deepStrictEqual(mock.addresses(), [
        { host: 'localhost', port: mock.port },
      ])
    } finally {
      await mock.close()
    }
  })

  test('rejects listen on a host that is not local', async () => {
    // TEST-NET-1 (RFC 5737): never assigned to an interface.
    const server = buildServer('192.0.2.1')
    await assert.rejects(server.listen(0), { code: 'EADDRNOTAVAIL' })
    await server.close()
  })

  test('a wildcard host binds every interface and hands out loopback', async () => {
    const handle = await createRedisServer({ host: '0.0.0.0' })
    try {
      assert.strictEqual(boundAddress(handle.server), '0.0.0.0')
      assert.strictEqual(handle.server.getAddress(), `0.0.0.0:${handle.port}`)
      assert.strictEqual(handle.host, '127.0.0.1')
      if (external) {
        const client = await openClient(handle.port, external)
        await ping(client)
        client.destroy()
      }
    } finally {
      await handle.close()
    }
  })

  test('cluster nodes bind and announce the host', async () => {
    const boundHosts = (cluster: object) =>
      clusterServers(cluster).map(boundAddress)

    const cases = [
      { host: undefined, bound: '127.0.0.1', announced: '127.0.0.1' },
      { host: '0.0.0.0', bound: '0.0.0.0', announced: '127.0.0.1' },
    ]
    for (const { host, bound, announced } of cases) {
      const cluster = await createRedisServer({ cluster: { masters: 2 }, host })
      try {
        assert.deepStrictEqual(boundHosts(cluster), [bound, bound])
        for (const nodes of [cluster.nodes, cluster.topology.nodes]) {
          assert.deepStrictEqual(
            nodes.map(node => node.host),
            [announced, announced],
          )
        }
      } finally {
        await cluster.close()
      }
    }

    const mock = await createRedisMock({
      cluster: { masters: 2 },
      host: 'localhost',
    })
    try {
      assert.deepStrictEqual(
        mock.addresses().map(address => address.host),
        ['localhost', 'localhost'],
      )
    } finally {
      await mock.close()
    }
  })
})
