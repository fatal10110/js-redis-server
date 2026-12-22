import { test, describe, beforeEach, afterEach } from 'node:test'
import assert from 'node:assert'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
} from '../../src/client-mocks/node-redis-mock'

// #712: the `bufferMode` argument of the pub/sub methods. Each expectation was
// observed through real node-redis 6.0.0 against Redis 8.0.0, at RESP2 and
// RESP3.

const PAYLOAD = Buffer.from([0x00, 0xff, 0xfe])

for (const RESP of [2, 3] as const) {
  describe(`node-redis mock: buffer listeners (RESP${RESP})`, () => {
    let publisher: NodeRedisMockClient
    let client: NodeRedisMockClient
    let got: unknown[][]
    const listener = (...args: unknown[]) => {
      got.push(args)
    }

    beforeEach(async () => {
      publisher = await createNodeRedisMock({ RESP })
      client = publisher.duplicate()
      got = []
    })

    afterEach(async () => {
      await client.quit()
      await publisher.quit()
    })

    /** Publishes, and returns what the listeners were called with. */
    async function delivered(payload: string | Buffer): Promise<unknown[][]> {
      got = []
      await publisher.sendCommand(['PUBLISH', 'news', payload])
      await new Promise(resolve => setTimeout(resolve, 20))
      return got
    }

    test('subscribe(channel, listener, true) delivers Buffers', async () => {
      await client.subscribe('news', listener, true)
      assert.deepStrictEqual(await delivered(PAYLOAD), [
        [PAYLOAD, Buffer.from('news')],
      ])
    })

    test('pSubscribe(pattern, listener, true) delivers Buffers', async () => {
      await client.pSubscribe('ne*', listener, true)
      assert.deepStrictEqual(await delivered(PAYLOAD), [
        [PAYLOAD, Buffer.from('news')],
      ])
    })

    test('buffer listeners run before string ones, and one function may be both', async () => {
      await client.subscribe('news', listener)
      await client.subscribe('news', listener, true)
      assert.deepStrictEqual(await delivered(PAYLOAD), [
        [PAYLOAD, Buffer.from('news')],
        [PAYLOAD.toString(), 'news'],
      ])
    })

    test('unsubscribe() removes the listener of the given mode only', async () => {
      await client.subscribe('news', listener)
      await client.subscribe('news', listener, true)
      await client.pSubscribe('ne*', listener, true)

      await client.unsubscribe('news', listener)
      await client.pUnsubscribe('ne*', listener) // not a string listener
      const asBuffers = [Buffer.from('x'), Buffer.from('news')]
      assert.deepStrictEqual(await delivered('x'), [asBuffers, asBuffers])

      await client.unsubscribe('news', listener, true)
      await client.pUnsubscribe('ne*', listener, true)
      assert.strictEqual(
        await publisher.sendCommand(['PUBLISH', 'news', 'x']),
        0,
      )
    })

    test('buffer listeners survive quit() and connect()', async () => {
      await client.subscribe('news', listener, true)
      await client.quit()
      await client.connect()
      assert.deepStrictEqual(await delivered(PAYLOAD), [
        [PAYLOAD, Buffer.from('news')],
      ])
    })

    test("a listener writing to its Buffer does not change another client's", async () => {
      const other = publisher.duplicate()
      const seen: Buffer[] = []
      await client.subscribe('news', message => message.fill('X'), true)
      await other.subscribe('news', message => seen.push(message), true)
      await delivered('hello')
      assert.deepStrictEqual(seen, [Buffer.from('hello')])
      await other.quit()
    })
  })
}
