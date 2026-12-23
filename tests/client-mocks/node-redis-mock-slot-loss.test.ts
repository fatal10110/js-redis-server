import { test, describe } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { createNodeRedisMock } from '../../src/client-mocks/node-redis-mock'

// #850: the node a slot leaves unsubscribes the slot's shard channels, and
// node-redis (6.0.1+) subscribes their listeners on the new owner. `news` is
// slot 5161, `{news}2` too, `foo` 12182.

async function until(condition: () => Promise<boolean>): Promise<void> {
  for (let i = 0; i < 200; i++) {
    if (await condition()) return
    await sleep(5)
  }
  assert.fail('condition never held')
}

for (const RESP of [2, 3] as const) {
  describe(`node-redis mock: a slot leaves the node (RESP${RESP})`, () => {
    test('the cluster client moves the listeners to the new owner', async () => {
      const cluster = await createNodeRedisMock({
        cluster: { masters: 3 },
        RESP,
      })
      try {
        const source = cluster.slots[5161].master
        const target = cluster.masters.find(node => node !== source)
        assert.ok(target)
        const got: unknown[] = []
        const listen = (message: unknown) => got.push(message)
        await cluster.sSubscribe('news', listen)
        await cluster.sSubscribe('news', listen, true)
        await cluster.sSubscribe('{news}2', listen)
        await cluster.sSubscribe('foo', listen)

        for (const owner of [target, source]) {
          for (const node of [target, source]) {
            const client = await cluster.nodeClient(node)
            await client.sendCommand([
              'CLUSTER',
              'SETSLOT',
              '5161',
              'NODE',
              owner.id,
            ])
          }
          assert.strictEqual(cluster.slots[5161].master, owner)

          for (const channel of ['news', '{news}2', 'foo']) {
            got.length = 0
            await until(async () => (await cluster.sPublish(channel, 'x')) > 0)
            const expected =
              channel === 'news' ? [Buffer.from('x'), 'x'] : ['x']
            await until(async () => got.length >= expected.length)
            assert.deepStrictEqual(got, expected, channel)
          }
        }

        await cluster.sUnsubscribe('news')
        assert.strictEqual(await cluster.sPublish('news', 'x'), 0)
      } finally {
        cluster.destroy()
      }
    })
  })
}
