import { test, describe } from 'node:test'
import assert from 'node:assert'
import { ClientClosedError, SocketClosedUnexpectedlyError } from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockCluster,
} from '../../src/client-mocks/node-redis-mock'

// #774 on a cluster client: only the node that closed is concerned. Observed
// through real node-redis 6.0.0 createCluster() against Redis 8.0.0.

function recordEvents(cluster: NodeRedisMockCluster): string[] {
  const events: string[] = []
  for (const name of ['error', 'node-error', 'node-reconnecting']) {
    cluster.on(name, (...args: unknown[]) => {
      const error = args.find(arg => arg instanceof Error)
      events.push(error ? `${name} ${error.constructor.name}` : name)
    })
  }
  return events
}

const LOST = 'node-error SocketClosedUnexpectedlyError'

describe('node-redis cluster mock: a node closes the connection', () => {
  for (const command of [['QUIT'], ['POST', 'x']]) {
    test(`${command[0]}: that node reconnects`, async () => {
      const cluster = await createNodeRedisMock({ cluster: { masters: 3 } })
      try {
        const events = recordEvents(cluster)
        await cluster.set('a', '1')
        const closing = cluster.sendCommand('a', false, command)
        if (command[0] === 'QUIT') {
          assert.strictEqual(await closing, 'OK')
          await assert.rejects(cluster.get('a'), SocketClosedUnexpectedlyError)
        } else {
          await assert.rejects(closing, SocketClosedUnexpectedlyError)
        }
        assert.strictEqual(await cluster.get('a'), '1')
        await assert.rejects(
          cluster.multi().set('a', '2').addCommand(command).exec(),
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
        cluster.sendCommand('a', false, ['POST', 'x']),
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
})
