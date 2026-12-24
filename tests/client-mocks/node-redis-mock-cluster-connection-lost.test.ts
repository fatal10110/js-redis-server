import { test, describe } from 'node:test'
import assert from 'node:assert'
import {
  ClientClosedError,
  DisconnectsClientError,
  SocketClosedUnexpectedlyError,
} from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockCluster,
} from '../../src/client-mocks/node-redis-mock'
import { keyHashSlot } from '../../src/state/cluster-topology'

// #774 on a cluster client: only the node that closed is concerned. Observed
// through real node-redis 6.0.0 createCluster() against Redis 8.0.0.

function recordEvents(cluster: NodeRedisMockCluster): string[] {
  const events: string[] = []
  for (const name of [
    'error',
    'node-error',
    'node-reconnecting',
    'disconnect',
  ]) {
    cluster.on(name, (...args: unknown[]) => {
      const error = args.find(arg => arg instanceof Error)
      events.push(error ? `${name} ${error.constructor.name}` : name)
    })
  }
  return events
}

/** Run a keyless command on the node of key `a`. */
async function onOwnerOfA(
  cluster: NodeRedisMockCluster,
  command: string[],
): Promise<unknown> {
  const { master } = cluster.slots[keyHashSlot(Buffer.from('a'))]
  return (await cluster.nodeClient(master)).sendCommand(command)
}

const LOST = 'node-error SocketClosedUnexpectedlyError'

describe('node-redis cluster mock: a node closes the connection', () => {
  for (const command of [['QUIT'], ['POST', 'x']]) {
    test(`${command[0]}: that node reconnects`, async () => {
      const cluster = await createNodeRedisMock({ cluster: { masters: 3 } })
      try {
        const events = recordEvents(cluster)
        await cluster.set('a', '1')
        const closing = onOwnerOfA(cluster, command)
        if (command[0] === 'QUIT') {
          assert.strictEqual(await closing, 'OK')
          await assert.rejects(cluster.get('a'), SocketClosedUnexpectedlyError)
        } else {
          await assert.rejects(closing, SocketClosedUnexpectedlyError)
        }
        assert.strictEqual(await cluster.get('a'), '1')
        await assert.rejects(
          cluster.multi().set('a', '2').addCommand('a', false, command).exec(),
          SocketClosedUnexpectedlyError,
        )
        assert.strictEqual(await cluster.get('a'), '1')
        assert.strictEqual(cluster.isOpen, true)
        assert.deepStrictEqual(events, [
          ...[LOST, 'node-reconnecting'],
          ...[LOST, 'node-reconnecting'],
        ])
      } finally {
        await cluster.quit()
      }
    })
  }

  test('reconnectStrategy: false leaves that node closed, the others open', async () => {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 3 },
      socket: { reconnectStrategy: false },
    })
    try {
      const events = recordEvents(cluster)
      await assert.rejects(
        onOwnerOfA(cluster, ['POST', 'x']),
        SocketClosedUnexpectedlyError,
      )
      await assert.rejects(cluster.get('a'), ClientClosedError)
      await assert.rejects(
        cluster.multi().set('a', '2').exec(),
        ClientClosedError,
      )
      // Another node's key.
      assert.strictEqual(await cluster.set('b', '1'), 'OK')
      assert.strictEqual(cluster.isOpen, true)
      assert.deepStrictEqual(events, [LOST, LOST])
    } finally {
      await cluster.quit()
    }
  })

  test("reconnectStrategy: false: commands issued from the first 'node-error' listener", async () => {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 3 },
      socket: { reconnectStrategy: false },
    })
    try {
      const events = recordEvents(cluster)
      const issued = new Promise<void>((resolve, reject) => {
        cluster.once('node-error', () => {
          Promise.all([
            assert.rejects(cluster.get('a'), ClientClosedError),
            assert.rejects(
              cluster.multi().set('a', '2').exec(),
              ClientClosedError,
            ),
          ]).then(() => resolve(), reject)
        })
      })
      assert.strictEqual(await onOwnerOfA(cluster, ['QUIT']), 'OK')
      await issued
      await assert.rejects(cluster.get('a'), ClientClosedError)
      assert.deepStrictEqual(events, [LOST, LOST])
    } finally {
      await cluster.quit()
    }
  })

  for (const [strategy, socket] of [
    ['default', {}],
    ['false', { reconnectStrategy: false }],
  ] as const) {
    for (const [close, error] of [
      ['destroy', DisconnectsClientError],
      ['disconnect', DisconnectsClientError],
      ['quit', SocketClosedUnexpectedlyError],
    ] as const) {
      test(`${close}() from a 'node-error' listener ends it (reconnectStrategy: ${strategy})`, async () => {
        const cluster = await createNodeRedisMock({
          cluster: { masters: 3 },
          socket,
        })
        const events = recordEvents(cluster)
        cluster.once('node-error', () => void cluster[close]())
        await assert.rejects(onOwnerOfA(cluster, ['POST', 'x']), error)
        await new Promise(resolve => setTimeout(resolve, 20))
        assert.deepStrictEqual(events, [LOST, 'disconnect'])
      })
    }
  }

  // The strategy has decided by then: real node-redis goes on, too.
  test('destroy() from the reconnectStrategy', async () => {
    const cluster: NodeRedisMockCluster = await createNodeRedisMock({
      cluster: { masters: 3 },
      socket: {
        reconnectStrategy: () => {
          cluster.destroy()
          return 10
        },
      },
    })
    const events = recordEvents(cluster)
    await assert.rejects(
      onOwnerOfA(cluster, ['POST', 'x']),
      SocketClosedUnexpectedlyError,
    )
    assert.deepStrictEqual(events, [LOST, 'disconnect', 'node-reconnecting'])
  })
})
