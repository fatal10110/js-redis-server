import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import { ClientClosedError, DisconnectsClientError, WatchError } from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
  type NodeRedisMockCluster,
} from '../../src/client-mocks/node-redis-mock'
import { keyHashSlot } from '../../src/state/cluster-topology'

// #640: multi().execAsPipeline() and running one multi more than once. Every
// outcome was observed through real node-redis 6.0.0 against Redis 7.4.4 and
// 8.0.0 (the cluster ones: a three-master Redis 8.0.0), at RESP2 and RESP3.
// `discard()` is the facade's own: node-redis' multi has none.

const WRONGTYPE =
  'WRONGTYPE Operation against a key holding the wrong kind of value'

for (const RESP of [2, 3] as const) {
  describe(`node-redis mock: multi() pipelines and re-runs (RESP${RESP})`, () => {
    const clients: (NodeRedisMockClient | NodeRedisMockCluster)[] = []

    afterEach(() => {
      while (clients.length > 0) {
        const client = clients.pop()
        if (client?.isOpen) {
          client.destroy()
        }
      }
    })

    async function makeClient(): Promise<NodeRedisMockClient> {
      const client = (await createNodeRedisMock({
        RESP,
      })) as NodeRedisMockClient
      clients.push(client)
      return client
    }

    async function makeCluster(): Promise<NodeRedisMockCluster> {
      const cluster = (await createNodeRedisMock({
        cluster: { masters: 3 },
        RESP,
      })) as NodeRedisMockCluster
      clients.push(cluster)
      return cluster
    }

    async function rejection(promise: Promise<unknown>): Promise<Error> {
      try {
        await promise
      } catch (err) {
        assert.ok(err instanceof Error)
        return err
      }
      assert.fail('expected a rejection')
    }

    test('execAsPipeline() resolves the transformed replies, without MULTI', async () => {
      const c = await makeClient()
      assert.deepStrictEqual(
        await c.multi().set('k', 'v').get('k').execAsPipeline(),
        ['OK', 'v'],
      )
      const [, score, hash] = await c
        .multi()
        .zAdd('z', { score: 2.5, value: 'a' })
        .zScore('z', 'a')
        .hGetAll('missing')
        .execAsPipeline()
      assert.strictEqual(score, 2.5)
      assert.deepStrictEqual({ ...(hash as object) }, {})
      // Inside a MULTI the second one would be refused as nested.
      assert.deepStrictEqual(
        await c
          .multi()
          .addCommand(['MULTI'])
          .ping()
          .addCommand(['EXEC'])
          .execAsPipeline(),
        ['OK', 'QUEUED', ['PONG']],
      )
    })

    test('a command refused for its arity rejects as SimpleError; the others ran', async () => {
      const c = await makeClient()
      const err = await rejection(
        c
          .multi()
          .set('q', '1')
          .addCommand(['GET'])
          .set('q2', '1')
          .execAsPipeline(),
      )
      assert.strictEqual(err.constructor.name, 'SimpleError')
      assert.strictEqual(
        err.message,
        "ERR wrong number of arguments for 'get' command",
      )
      assert.strictEqual(await c.get('q'), '1')
      assert.strictEqual(await c.get('q2'), '1')
    })

    test('the first runtime error rejects as SimpleError; the others ran', async () => {
      const c = await makeClient()
      await c.rPush('list', 'x')
      const err = await rejection(
        c
          .multi()
          .incr('list')
          .set('r', '1')
          .addCommand(['GET'])
          .execAsPipeline(),
      )
      assert.strictEqual(err.constructor.name, 'SimpleError')
      assert.strictEqual(err.message, WRONGTYPE)
      assert.strictEqual(await c.get('r'), '1')
    })

    test('an error rejects at once, while a later command is still blocked', async () => {
      const c = await makeClient()
      const other = c.duplicate()
      clients.push(other)
      await c.rPush('list', 'x')
      const err = await rejection(
        c
          .multi()
          .incr('list')
          .addCommand(['BLPOP', 'none', '0'])
          .execAsPipeline(),
      )
      assert.strictEqual(err.message, WRONGTYPE)
      // The BLPOP still holds the connection until it is answered.
      const next = c.lLen('none')
      await other.rPush('none', ['1', '2'])
      assert.strictEqual(await next, 1)
    })

    test('an argument the encoder refuses rejects first; the others ran', async () => {
      const c = await makeClient()
      await c.rPush('list', 'x')
      const err = await rejection(
        c
          .multi()
          .incr('list')
          .addCommand(['SET', 'a', 5 as unknown as string])
          .set('r', '1')
          .execAsPipeline(),
      )
      assert.ok(err instanceof TypeError)
      assert.strictEqual(
        err.message,
        '"arguments[2]" must be of type "string | Buffer", got number instead.',
      )
      assert.strictEqual(await c.get('r'), '1')
    })

    test('exec(true), EXEC, execTyped and execAsPipelineTyped', async () => {
      const c = await makeClient()
      await c.rPush('list', 'x')
      const m = c.multi().ping()
      for (const run of [
        () => m.exec(true),
        () => m.EXEC(),
        () => m.EXEC(true),
        () => m.execTyped(),
        () => m.execTyped(true),
        () => m.execAsPipelineTyped(),
      ]) {
        assert.deepStrictEqual(await run(), ['PONG'])
      }
      const failing = c.multi().incr('list')
      const names = [
        (await rejection(failing.exec())).constructor.name,
        (await rejection(failing.exec(true))).constructor.name,
      ]
      assert.deepStrictEqual(names, ['MultiErrorReply', 'SimpleError'])
    })

    test('one multi runs again on every call, with what was queued since', async () => {
      const c = await makeClient()
      const m = c.multi().incr('n')
      assert.deepStrictEqual(await m.exec(), [1])
      assert.deepStrictEqual(await m.exec(), [2])
      assert.deepStrictEqual(await m.execAsPipeline(), [3])
      assert.deepStrictEqual(await m.ping().exec(), [4, 'PONG'])
    })

    test('a command queued while a run is pending belongs to the next one', async () => {
      const c = await makeClient()
      for (const pipeline of [false, true]) {
        const m = c.multi().ping()
        const first = m.exec(pipeline)
        m.ping()
        assert.deepStrictEqual(await first, ['PONG'])
        assert.deepStrictEqual(await m.exec(pipeline), ['PONG', 'PONG'])
      }
    })

    test('an empty queue resolves [], and a pipeline does so on a closed client', async () => {
      const c = await makeClient()
      assert.deepStrictEqual(await c.multi().exec(), [])
      assert.deepStrictEqual(await c.multi().execAsPipeline(), [])
      c.destroy()
      assert.deepStrictEqual(await c.multi().execAsPipeline(), [])
      await assert.rejects(c.multi().ping().execAsPipeline(), ClientClosedError)
    })

    test('destroy() rejects a pipeline that is still running', async () => {
      const c = await makeClient()
      const pending = c
        .multi()
        .ping()
        .addCommand(['BLPOP', 'none', '0'])
        .ping()
        .execAsPipeline()
      const rejected = assert.rejects(pending, DisconnectsClientError)
      await new Promise(resolve => setTimeout(resolve, 20))
      c.destroy()
      await rejected
    })

    test('a pipeline ignores the WATCH and leaves it for exec()', async () => {
      const c = await makeClient()
      const other = c.duplicate()
      clients.push(other)
      await c.watch('w')
      await other.set('w', 'z')
      const m = c.multi().get('w')
      assert.deepStrictEqual(await m.execAsPipeline(), ['z'])
      await assert.rejects(m.exec(), WatchError)
      // The WATCH is spent: the same multi now runs.
      assert.deepStrictEqual(await m.exec(), ['z'])
    })

    test('a HELLO in the pipeline moves the replies after it', async () => {
      const c = await makeClient()
      await c.zAdd('z', { score: 2.5, value: 'a' })
      const zscore = ['ZSCORE', 'z', 'a']
      const [before, , after] = await c
        .multi()
        .addCommand(zscore)
        .addCommand(['HELLO', RESP === 2 ? '3' : '2'])
        .addCommand(zscore)
        .execAsPipeline()
      assert.deepStrictEqual(
        [before, after],
        RESP === 2 ? ['2.5', 2.5] : [2.5, '2.5'],
      )
    })

    test('select() is remembered for a reconnect if it succeeded itself', async () => {
      const c = await makeClient()
      const database = async () => {
        c.destroy()
        await c.connect()
        const info = await c.sendCommand(['CLIENT', 'INFO'])
        return /\bdb=(\d+)/.exec(String(info))?.[1]
      }
      await rejection(c.multi().select(99).select(98).execAsPipeline())
      assert.strictEqual(await database(), '0')
      await rejection(c.multi().select(3).addCommand(['GET']).execAsPipeline())
      assert.strictEqual(await database(), '3')
      await c.multi().addCommand(['select', '4']).ping().execAsPipeline()
      assert.strictEqual(await database(), '4')
      await rejection(c.multi().select(5).select(99).execAsPipeline())
      assert.strictEqual(await database(), '5')
    })

    test('discard() ends the multi, also after a run', async () => {
      const c = await makeClient()
      const m = c.multi().incr('n')
      await m.exec()
      await m.discard()
      const discarded = { message: 'this multi has already been discarded' }
      await assert.rejects(m.exec(), discarded)
      await assert.rejects(m.execAsPipeline(), discarded)
      assert.strictEqual(await c.get('n'), '1')
    })

    test('cluster: runs on the node of the first key, across its slots', async () => {
      const cluster = await makeCluster()
      const [a, sameNode] = keysOnNodes(cluster, true)
      assert.deepStrictEqual(
        await cluster
          .multi()
          .set(a, 'x')
          .set(sameNode, 'y')
          .get(a)
          .execAsPipeline(),
        ['OK', 'OK', 'x'],
      )
      assert.deepStrictEqual(await cluster.multi().ping().execAsPipeline(), [
        'PONG',
      ])
      assert.deepStrictEqual(await cluster.multi().execAsPipeline(), [])
      const m = cluster.multi().incr(`{${a}}n`)
      assert.deepStrictEqual(await m.exec(), [1])
      assert.deepStrictEqual(await m.exec(), [2])
      assert.deepStrictEqual(await m.execAsPipeline(), [3])
    })

    test('cluster: a key of another node rejects with its MOVED; the others ran', async () => {
      const cluster = await makeCluster()
      const [a, elsewhere] = keysOnNodes(cluster, false)
      const err = await rejection(
        cluster
          .multi()
          .set(a, 'x')
          .set(elsewhere, 'y')
          .set(`{${a}}2`, 'z')
          .execAsPipeline(),
      )
      assert.strictEqual(err.constructor.name, 'SimpleError')
      assert.match(err.message, /^MOVED \d+ \S+:\d+$/)
      assert.strictEqual(await cluster.get(a), 'x')
      assert.strictEqual(await cluster.get(elsewhere), null)
      assert.strictEqual(await cluster.get(`{${a}}2`), 'z')

      const routed = await rejection(
        cluster.multi(elsewhere).set(a, 'x').execAsPipeline(),
      )
      assert.match(routed.message, /^MOVED /)
    })
  })
}

/** Two keys of different slots, on the same master or on two of them. */
function keysOnNodes(
  cluster: NodeRedisMockCluster,
  same: boolean,
): [string, string] {
  const slotOf = (key: string) => keyHashSlot(Buffer.from(key))
  const nodeOf = (key: string) => cluster.slots[slotOf(key)].master.id
  for (let i = 0; ; i++) {
    const key = `k${i}`
    if (slotOf(key) !== slotOf('a') && (nodeOf(key) === nodeOf('a')) === same) {
      return ['a', key]
    }
  }
}
