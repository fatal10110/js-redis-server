import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import clusterKeySlot from 'cluster-key-slot'
import { RedisClusterType } from 'redis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

/**
 * #850: the node a slot leaves unsubscribes the slot's shard channels with a
 * `sunsubscribe` push, on which node-redis subscribes their listeners on the
 * new owner. The slot is moved back the same way at the end.
 */
const testRunner = new TestRunner()

describe(`Shard subscription on a slot that moves (node-redis, ${testRunner.getBackendName()})`, () => {
  let cluster: RedisClusterType

  before(async () => {
    cluster = (await testRunner.setupNodeRedisCluster()) as RedisClusterType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('the listener follows the slot', { timeout: 30_000 }, async () => {
    const channel = `slot-loss:${randomKey()}`
    const slot = String(clusterKeySlot(channel))
    const { master: source } = cluster.slots[Number(slot)]
    const target = cluster.masters.find(node => node !== source)
    assert.ok(target)
    const nodes = {
      source: { id: source.id, client: await cluster.nodeClient(source) },
      target: { id: target.id, client: await cluster.nodeClient(target) },
    }
    const move = async (
      from: typeof nodes.source,
      to: typeof nodes.source,
    ): Promise<void> => {
      for (const [client, action, id] of [
        [to.client, 'IMPORTING', from.id],
        [from.client, 'MIGRATING', to.id],
        [to.client, 'NODE', to.id],
        [from.client, 'NODE', to.id],
      ] as const) {
        assert.strictEqual(
          await client.sendCommand(['CLUSTER', 'SETSLOT', slot, action, id]),
          'OK',
        )
      }
    }

    const received: string[] = []
    /** Publishes until the listener has it: it is away while it moves. */
    const heard = async (message: string) => {
      while (!received.includes(message)) {
        await cluster.sPublish(channel, message)
        await sleep(20)
      }
    }
    await cluster.sSubscribe(channel, message => received.push(message))
    await heard('before')
    await move(nodes.source, nodes.target)
    try {
      await heard('after')
    } finally {
      await move(nodes.target, nodes.source)
    }
    await heard('back')
    await cluster.sUnsubscribe(channel)
  })
})
