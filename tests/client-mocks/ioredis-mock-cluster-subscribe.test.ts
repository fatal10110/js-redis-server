import { describe, test, beforeEach, afterEach, mock } from 'node:test'
import assert from 'node:assert'
import { once } from 'node:events'
import net from 'node:net'
import { setTimeout } from 'node:timers/promises'
import type { Cluster, Redis } from 'ioredis'
import { createIoredisMock } from '../../src/index'

/** The dedicated connection ioredis keeps for a cluster client's subscriptions. */
function subscriberConnection(cluster: Cluster) {
  const { subscriber } = cluster as unknown as {
    subscriber: { getInstance(): Redis | null }
  }
  const connection = subscriber.getInstance()
  assert.ok(connection, 'the cluster client has no subscriber connection')
  return connection
}

describe('createIoredisMock — cluster pub/sub without a TCP socket', () => {
  const tcpConnect = mock.method(net.Socket.prototype, 'connect')
  let cluster: Cluster

  beforeEach(async () => {
    tcpConnect.mock.resetCalls()
    cluster = (await createIoredisMock({ cluster: { masters: 3 } })) as Cluster
  })

  afterEach(async () => {
    await cluster.quit()
    assert.strictEqual(
      tcpConnect.mock.callCount(),
      0,
      'a TCP socket was opened',
    )
  })

  test('subscribe receives a message published through the cluster', async () => {
    const received = once(cluster, 'message')
    assert.strictEqual(await cluster.subscribe('news'), 1)

    await cluster.publish('news', 'hello')

    assert.deepStrictEqual(await received, ['news', 'hello'])
  })

  test('psubscribe receives a message published through the cluster', async () => {
    const received = once(cluster, 'pmessage')
    assert.strictEqual(await cluster.psubscribe('ne*'), 1)

    await cluster.publish('news', 'hello')

    assert.deepStrictEqual(await received, ['ne*', 'news', 'hello'])
  })

  test('a lost subscriber connection is replaced and resubscribed', async () => {
    await cluster.subscribe('news')
    const lost = subscriberConnection(cluster)
    lost.disconnect()

    let received: unknown[] | undefined
    cluster.once('message', (...args) => (received = args))
    while (!received) {
      await cluster.publish('news', 'hello')
      await setTimeout(1)
    }

    assert.deepStrictEqual(received, ['news', 'hello'])
    assert.notStrictEqual(subscriberConnection(cluster), lost)
  })

  test('a duplicate, and a duplicate of it, subscribe on their own', async () => {
    const duplicate = cluster.duplicate()
    const nested = duplicate.duplicate([], {
      redisOptions: { connectionName: 'nested' },
    })
    try {
      for (const client of [duplicate, nested]) {
        const received = once(client, 'message')
        await client.subscribe('news')
        await cluster.publish('news', 'hello')
        assert.deepStrictEqual(await received, ['news', 'hello'])
        await client.unsubscribe('news')
      }
    } finally {
      await Promise.all([duplicate.quit(), nested.quit()])
    }
  })

  test('a duplicate that outlives the original does not dial its nodes', async () => {
    const duplicate = cluster.duplicate()
    await duplicate.subscribe('news')
    const lost = subscriberConnection(duplicate)

    await cluster.quit()
    // ioredis replaces the subscriber connection as soon as it ends.
    const ended = once(lost, 'end')
    lost.disconnect()
    await ended

    assert.strictEqual(await duplicate.quit(), 'OK')
  })
})
