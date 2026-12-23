import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import {
  createClient,
  createCluster,
  type RedisClientType,
  type RedisClusterType,
} from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
  type NodeRedisMockCluster,
} from '../../src/index'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'

/**
 * `createNodeRedisMock()` against real node-redis for `multi()`'s
 * `execAsPipeline()` and repeated runs (#640) and for RESP3 doubles (#636).
 * Each case runs on the facade and through the real client on the TCP
 * backend, and the outcomes must be deep-equal: on the real backend, real
 * Redis and real node-redis are the oracle. See socketless-parity.test.ts.
 */
const testRunner = new TestRunner()
const skip =
  testRunner.backend === 'socketless'
    ? 'needs a TCP backend for the reference node-redis client'
    : false

type Outcome = { reply: unknown } | { error: string; errorClass: string }

async function outcome(run: () => Promise<unknown>): Promise<Outcome> {
  try {
    return { reply: await run() }
  } catch (err) {
    const error = err as Error
    // A MOVED names the node, whose address the two clusters do not share.
    const message = error.message.replace(/^(MOVED \d+) .*$/, '$1')
    return { error: message, errorClass: error.constructor.name }
  }
}

/** Both sides, typed as the real client so its typed methods are what runs. */
type Pair<T> = { ref: T; mock: T }

/** Run `steps` on both sides and compare each outcome. */
async function assertSame<T>(
  { ref, mock }: Pair<T>,
  steps: ((client: T) => Promise<unknown>)[],
): Promise<void> {
  for (const [index, step] of steps.entries()) {
    assert.deepStrictEqual(
      await outcome(() => step(mock)),
      await outcome(() => step(ref)),
      `step ${index}`,
    )
  }
}

describe(
  `node-redis multi and double parity (${testRunner.getBackendName()})`,
  { skip },
  () => {
    const clients: { destroy(): void }[] = []
    let port: number

    before(async () => {
      if (skip) {
        return
      }
      port = await testRunner.setupRawStandalone()
    })

    after(async () => {
      destroyAll(clients)
      await testRunner.cleanup()
    })

    async function connect(RESP: 2 | 3): Promise<Pair<RedisClientType>> {
      const ref = createClient({
        url: `redis://127.0.0.1:${port}`,
        RESP,
      }) as RedisClientType
      ref.on('error', () => {})
      await ref.connect()
      const facade = (await createNodeRedisMock({
        RESP,
        compatibility: activeProfile,
      })) as NodeRedisMockClient
      clients.push(ref, facade)
      return { ref, mock: facade as unknown as RedisClientType }
    }

    for (const RESP of [2, 3] as const) {
      describe(`RESP${RESP}`, () => {
        const namespace = () => {
          const tag = `{parity-pipeline:${RESP}:${randomKey()}}`
          return (suffix: string) => `${tag}:${suffix}`
        }

        test('execAsPipeline(): replies and errors', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          await assertSame(pair, [
            c =>
              c
                .multi()
                .rPush(k('list'), 'x')
                .zAdd(k('z'), { score: 2.5, value: 'a' })
                .zScore(k('z'), 'a')
                .zRangeWithScores(k('z'), 0, -1)
                .execAsPipeline(),
            c =>
              c
                .multi()
                .set(k('q'), '1')
                .addCommand(['GET'])
                .set(k('q2'), '1')
                .execAsPipeline(),
            c =>
              c
                .multi()
                .incr(k('list'))
                .set(k('r'), '1')
                .addCommand(['GET'])
                .execAsPipeline(),
            c =>
              c
                .multi()
                .incr(k('list'))
                .addCommand(['SET', k('bad'), 5 as unknown as string])
                .set(k('s'), '1')
                .execAsPipeline(),
            c => c.mGet([k('q'), k('q2'), k('r'), k('s'), k('bad')]),
            c =>
              c
                .multi()
                .addCommand(['MULTI'])
                .ping()
                .addCommand(['EXEC'])
                .execAsPipeline(),
            c => c.multi().execAsPipeline(),
            c => c.multi().incr(k('list')).exec(true),
            c => c.multi().incr(k('list')).exec(),
          ])
        })

        test('one multi runs again on every call', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          await assertSame(pair, [
            async c => {
              const m = c.multi().incr(k('n'))
              const runs = [await m.exec(), await m.execAsPipeline()]
              const pending = m.exec()
              m.ping()
              return [...runs, await pending, await m.exec()]
            },
          ])
        })

        test('a WATCH outlives a pipeline and is spent by exec()', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          await assertSame(pair, [
            async c => {
              const other = c.duplicate()
              other.on('error', () => {})
              await other.connect()
              clients.push(other)
              await c.watch(k('w'))
              await other.set(k('w'), 'z')
              const m = c.multi().get(k('w'))
              return [
                await outcome(() => m.execAsPipeline()),
                await outcome(() => m.exec()),
                await outcome(() => m.exec()),
              ]
            },
          ])
        })

        test('a queued select() that succeeded is kept on reconnect', async () => {
          const pair = await connect(RESP)
          const databaseAfterReconnect = async (c: RedisClientType) => {
            c.destroy()
            await c.connect()
            const info = String(await c.sendCommand(['CLIENT', 'INFO']))
            return /\bdb=(\d+)/.exec(info)?.[1]
          }
          await assertSame(pair, [
            c => c.multi().select(3).addCommand(['GET']).execAsPipeline(),
            databaseAfterReconnect,
            c => c.multi().addCommand(['select', '4']).ping().execAsPipeline(),
            databaseAfterReconnect,
            c => c.multi().select(5).select(99).execAsPipeline(),
            databaseAfterReconnect,
            c => c.multi().select(6).select(99).exec(),
            databaseAfterReconnect,
            c => c.multi().select(7).addCommand(['GET']).exec(),
            databaseAfterReconnect,
            c => c.multi().select(8).exec(),
            databaseAfterReconnect,
          ])
        })

        test('doubles read the same', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const scores = [
            0.30000000000000004,
            -0.30000000000000004,
            0.1234567890123456,
            5e-324,
            1.7976931348623157e308,
            123456789012345680000,
            16451534676035586000,
            -230848090637657760,
            236606479552035968,
            1e-7,
            3e300,
            42,
            -Infinity,
          ]
          await assertSame(pair, [
            c =>
              c.zAdd(
                k('z'),
                scores.map((score, i) => ({ score, value: `m${i}` })),
              ),
            c => c.zRangeWithScores(k('z'), 0, -1),
            c => c.zScore(k('z'), 'm0'),
            c => c.zIncrBy(k('z'), 0, 'm0'),
            c => c.zmScore(k('z'), ['m0', 'm1', 'missing']),
            c => c.sendCommand(['ZRANGE', k('z'), '0', '-1', 'WITHSCORES']),
            c =>
              c.geoAdd(k('g'), [
                {
                  longitude: 13.361389,
                  latitude: 38.115556,
                  member: 'Palermo',
                },
                {
                  longitude: 15.087269,
                  latitude: 37.502669,
                  member: 'Catania',
                },
              ]),
            c => c.geoPos(k('g'), ['Palermo', 'Catania']),
            c => c.sendCommand(['GEOPOS', k('g'), 'Palermo', 'Catania']),
            c => c.geoDist(k('g'), 'Palermo', 'Catania', 'km'),
            c =>
              c.geoSearchWith(
                k('g'),
                'Catania',
                { radius: 200, unit: 'km' },
                ['WITHCOORD', 'WITHDIST'],
                { SORT: 'ASC' },
              ),
          ])
        })
      })
    }
  },
)

describe(
  `node-redis cluster multi parity (${testRunner.getBackendName()})`,
  { skip: skip || needsCluster.skip },
  () => {
    const clients: { destroy(): void }[] = []

    after(async () => {
      destroyAll(clients)
      await testRunner.cleanup()
    })

    for (const RESP of [2, 3] as const) {
      test(`RESP${RESP}: execAsPipeline() runs on one node and follows no redirect`, async () => {
        await testRunner.setupNodeRedisCluster()
        const ref = createCluster({
          rootNodes: testRunner
            .getClusterPorts()
            .map(p => ({ url: `redis://127.0.0.1:${p}` })),
          RESP,
        }) as RedisClusterType
        ref.on('error', () => {})
        await ref.connect()
        const facade = (await createNodeRedisMock({
          cluster: { masters: 3 },
          RESP,
        })) as NodeRedisMockCluster
        clients.push(ref, facade)
        const pair = { ref, mock: facade as unknown as RedisClusterType }

        // A slot at each end of the keyspace: two masters, however it is split.
        const first = keyInSlots(0, 1000)
        const last = keyInSlots(15383, 16383)
        await assertSame(pair, [
          c => c.multi().set(first, 'x').get(first).execAsPipeline(),
          c =>
            c
              .multi()
              .set(first, 'a')
              .set(last, 'b')
              .set(`{${first}}2`, 'c')
              .execAsPipeline(),
          c => c.get(first),
          c => c.get(last),
          c => c.get(`{${first}}2`),
          c => c.multi(last).set(first, 'x').execAsPipeline(),
          c => c.multi().ping().execAsPipeline(),
          c => c.multi().execAsPipeline(),
          async c => {
            const m = c.multi().incr(`{${first}}n`)
            return [await m.exec(), await m.exec(), await m.execAsPipeline()]
          },
        ])
      })
    }
  },
)

function destroyAll(clients: { destroy(): void }[]): void {
  for (const client of clients) {
    try {
      client.destroy()
    } catch {
      // already closed
    }
  }
}

/** A fresh key (no hash tag of its own) whose slot is in `[start, end]`. */
function keyInSlots(start: number, end: number): string {
  for (;;) {
    const key = `parity-pipeline-${randomKey()}`
    const slot = clusterKeySlot(key)
    if (slot >= start && slot <= end) {
      return key
    }
  }
}
