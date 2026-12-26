import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import { ClientClosedError, SimpleError } from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockCluster,
  type NodeRedisMockClusterOptions,
} from '../../src/client-mocks/node-redis-mock'
import { keyHashSlot } from '../../src/state/cluster-topology'

// #490: a cluster facade's node clients and pub/sub. The parity with real
// node-redis is in tests-integration/node-redis/socketless-parity-surface;
// here is what needs the facade's own control: which node serves a read, and a
// slot that moves under a subscription.

const slotOf = (key: string) => keyHashSlot(Buffer.from(key))

async function until(condition: () => Promise<boolean>): Promise<void> {
  for (let i = 0; i < 200; i++) {
    if (await condition()) {
      return
    }
    await new Promise(resolve => setTimeout(resolve, 5))
  }
  assert.fail('condition never held')
}

describe('node-redis mock cluster: node clients', () => {
  const clusters: NodeRedisMockCluster[] = []

  afterEach(() => {
    while (clusters.length > 0) {
      clusters.pop()?.destroy()
    }
  })

  async function makeCluster(
    options: Partial<NodeRedisMockClusterOptions> = {},
  ): Promise<NodeRedisMockCluster> {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 3, ...options },
    })
    clusters.push(cluster)
    return cluster
  }

  test('without useReplicas the replicas stay out of sight', async () => {
    const cluster = await makeCluster({ replicas: 1 })
    assert.deepStrictEqual(cluster.replicas, [])
    assert.deepStrictEqual(
      [...cluster.nodeByAddress.keys()],
      cluster.masters.map(node => node.address),
    )
    const { master } = cluster.slots[0]
    assert.strictEqual(cluster.getSlotRandomNode(0), master)
  })

  test('useReplicas: reads take the nodes of the shard in turn, writes the master', async () => {
    const cluster = await makeCluster({ replicas: 2, useReplicas: true })
    const { master, replicas = [] } = cluster.slots[slotOf('k')]
    assert.strictEqual(replicas.length, 2)
    const nodes = new Set([master, ...replicas])

    const picked = [0, 1, 2].map(() => cluster.getSlotRandomNode(slotOf('k')))
    assert.deepStrictEqual(new Set(picked), nodes)

    const servedBy = async (isReadonly: boolean) => {
      const ids = new Set<unknown>()
      for (let i = 0; i < 3; i++) {
        // Keyed: a keyless command would go to any node of the cluster.
        ids.add(
          await cluster.sendCommand('k', isReadonly, [
            'EVAL_RO',
            "return redis.call('CLUSTER', 'MYID')",
            '1',
            'k',
          ]),
        )
      }
      return ids
    }
    assert.deepStrictEqual(
      await servedBy(true),
      new Set([...nodes].map(node => node.id)),
    )
    assert.deepStrictEqual(await servedBy(false), new Set([master.id]))
  })

  test('useReplicas: a write sent as read-only gets to the master from any replica', async () => {
    const cluster = await makeCluster({ replicas: 2, useReplicas: true })
    for (let i = 1; i <= 6; i++) {
      assert.strictEqual(
        await cluster.sendCommand('k', true, ['INCR', 'n{k}']),
        i,
      )
    }
    // No node of the shard of `b` serves the key.
    const { master } = cluster.slots[slotOf('k')]
    assert.notStrictEqual(cluster.slots[slotOf('b')].master, master)
    await assert.rejects(cluster.sendCommand('b', true, ['INCR', 'n{k}']), {
      name: 'Error',
      message: 'Too many Cluster redirections',
    })
    assert.strictEqual(await cluster.get('n{k}'), '6')
  })

  test('useReplicas: a read-only multi() takes the nodes in turn, one with a write the master', async () => {
    const cluster = await makeCluster({ replicas: 2, useReplicas: true })
    const { master, replicas = [] } = cluster.slots[slotOf('k')]
    const myId = "return redis.call('CLUSTER', 'MYID')"

    const servedBy = async (write: boolean, asPipeline: boolean) => {
      const ids: unknown[] = []
      for (let i = 0; i < 3; i++) {
        const multi = cluster.multi().get('k')
        const queued = write ? multi.set('k', 'v') : multi
        const replies = await queued
          .evalRo(myId, { keys: ['k'] })
          .exec(asPipeline)
        ids.push(replies.at(-1))
      }
      return ids.sort()
    }
    const everyNode = [master, ...replicas].map(node => node.id).sort()
    for (const asPipeline of [false, true]) {
      assert.deepStrictEqual(await servedBy(false, asPipeline), everyNode)
      assert.deepStrictEqual(
        await servedBy(true, asPipeline),
        Array(3).fill(master.id),
      )
    }
  })

  test('multi().addCommand() refuses the standalone form', async () => {
    const cluster = await makeCluster()
    const multi = cluster.multi() as unknown as {
      addCommand(args: string[]): unknown
    }
    assert.throws(() => multi.addCommand(['GET', 'k']), {
      name: 'TypeError',
      message: /addCommand\(firstKey, isReadonly, args\)/,
    })
  })

  test('a duplicate() can turn useReplicas on, and keeps it', async () => {
    const cluster = await makeCluster({ replicas: 1 })
    const view = cluster.duplicate({ useReplicas: true })
    const again = view.duplicate()
    clusters.push(view, again)
    assert.strictEqual(view.replicas.length, 3)
    assert.strictEqual(again.replicas.length, 3)
  })

  test("a replica's node client reads; one without readonly is MOVED", async () => {
    const cluster = await makeCluster({ replicas: 1, useReplicas: true })
    const { replicas = [] } = cluster.slots[slotOf('k')]
    const reader = await cluster.nodeClient(replicas[0])
    assert.strictEqual(await reader.get('k'), null)
    const plain = reader.duplicate({ readonly: false })
    try {
      await assert.rejects(
        plain.get('k'),
        /^SimpleError: MOVED |^Error: MOVED /,
      )
    } finally {
      plain.destroy()
    }
  })

  test('nodeClient() of a closed cluster', async () => {
    const cluster = await makeCluster()
    const [used, unused] = cluster.masters
    const client = await cluster.nodeClient(used)
    await cluster.quit()
    assert.strictEqual(client.isOpen, false)
    await assert.rejects(client.ping(), ClientClosedError)
    await assert.rejects(cluster.nodeClient(unused), ClientClosedError)
    await assert.rejects(
      cluster.subscribe('c', () => {}),
      ClientClosedError,
    )
  })

  test('destroy() ends a quit() held up by a blocked command', async () => {
    const cluster = await makeCluster()
    const popped = cluster.blPop('q', 0)
    // Let it reach its node.
    await new Promise(resolve => setImmediate(resolve))
    const quitting = cluster.quit()
    cluster.destroy()
    await assert.rejects(popped, /Disconnects client/)
    assert.strictEqual(await quitting, undefined)
  })

  test('a shard subscription follows its slot when its client reconnects', async () => {
    const cluster = await makeCluster()
    const slot = slotOf('news')
    const source = cluster.slots[slot].master
    const target = cluster.masters.find(node => node !== source)
    assert.ok(target)
    const got: unknown[] = []
    await cluster.sSubscribe('news', message => got.push(message))
    await cluster.sSubscribe('news', message => got.push(message), true)

    const onSource = await cluster.nodeClient(source)
    const onTarget = await cluster.nodeClient(target)
    const setSlot = ['CLUSTER', 'SETSLOT', String(slot), 'NODE', target.id]
    await onTarget.sendCommand(setSlot)
    await onSource.sendCommand(setSlot)
    assert.strictEqual(cluster.slots[slot].master, target)

    await onSource.sendCommand(['CLIENT', 'KILL', 'TYPE', 'pubsub'])
    await until(async () => (await cluster.sPublish('news', 'x')) === 1)
    await until(async () => got.length >= 2)
    assert.deepStrictEqual(got.slice(0, 2), [Buffer.from('x'), 'x'])

    await cluster.sUnsubscribe('news')
    assert.strictEqual(await cluster.sPublish('news', 'x'), 0)
  })
})

describe('node-redis mock: command options', () => {
  test("the facade's own argument forms work through a view", async () => {
    const client = await createNodeRedisMock()
    try {
      const view = client.withTypeMapping({ 36: Buffer })
      assert.strictEqual(await view.set('a', '1', 'EX', '10'), 'OK')
      assert.strictEqual(await view.sAdd('s', 'x', ['y', 'z']), 3)
      assert.strictEqual(await view.rPush('l', 'x', 'y'), 2)
      assert.deepStrictEqual(await view.lRange('l', 0, -1), [
        Buffer.from('x'),
        Buffer.from('y'),
      ])
      assert.strictEqual(await view.exists('a', 's'), 2)
      assert.strictEqual(await view.del('a', 's', 'l'), 3)
    } finally {
      await client.quit()
    }
  })

  test('commandOptions is the default a view overrides', async () => {
    const client = await createNodeRedisMock({
      commandOptions: { typeMapping: { 36: Buffer } },
    })
    try {
      await client.set('k', 'v')
      assert.deepStrictEqual(await client.get('k'), Buffer.from('v'))
      assert.strictEqual(await client.withTypeMapping({}).get('k'), 'v')
      await client.hSet('h', 'f', 'v')
      await assert.rejects(client.withTypeMapping({}).incr('h'), SimpleError)
    } finally {
      await client.quit()
    }
  })
})
