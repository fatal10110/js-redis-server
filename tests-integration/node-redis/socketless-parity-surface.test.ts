import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import {
  createClient,
  createCluster,
  RESP_TYPES,
  type RedisClientType,
  type RedisClusterType,
} from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
  type NodeRedisMockCluster,
} from '../../src/index'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, eventually, randomKey } from '../utils'

/**
 * `createNodeRedisMock()` against real node-redis for the client surface of
 * #490: type mappings, scan iterators, sharded pub/sub, malformed arguments,
 * and a cluster client's `nodeClient()` / `replicas` / pub/sub. Each case runs
 * on the facade and through the real client on the TCP backend, and the
 * outcomes must be deep-equal: on the real backend, real Redis and real
 * node-redis are the oracle. See socketless-parity.test.ts.
 */
const testRunner = new TestRunner()
const skip =
  testRunner.backend === 'socketless'
    ? 'needs a TCP backend for the reference node-redis client'
    : false
const hasShardedPubSub = activeProfile !== 'redis-6.2'

type Outcome = { reply: unknown } | { error: string; errorClass: string }

async function outcome(run: () => unknown): Promise<Outcome> {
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
  steps: ((client: T) => unknown)[],
): Promise<void> {
  for (const [index, step] of steps.entries()) {
    assert.deepStrictEqual(
      await outcome(() => step(mock)),
      await outcome(() => step(ref)),
      `step ${index}`,
    )
  }
}

function destroyAll(clients: { destroy(): void }[]): void {
  for (const client of clients) {
    try {
      client.destroy()
    } catch {
      // already closed
    }
  }
}

/** Every batch of a scan iterator, flattened and sorted. */
async function drain<T>(batches: AsyncIterable<T[]>): Promise<T[]> {
  const all: T[] = []
  for await (const batch of batches) {
    assert.ok(Array.isArray(batch))
    all.push(...batch)
  }
  const text = (item: T) => JSON.stringify(item)
  return all.sort((a, b) => (text(a) < text(b) ? -1 : 1))
}

const any = <T>(value: unknown): T => value as T

/** The parts of both clients the `abortSignal` cases use. */
type Abortable = Pick<
  RedisClientType,
  'withCommandOptions' | 'set' | 'get' | 'incr' | 'blPop'
>

/** A SET issued while the client reconnects, aborted on `event`. */
async function abortOn(
  client: RedisClientType,
  event: 'connect' | 'ready',
  key: string,
): Promise<unknown[]> {
  const controller = new AbortController()
  const ready = new Promise(resolve => client.once('ready', resolve))
  client.once(event, () => controller.abort())
  const issued = new Promise<Outcome>(resolve =>
    client.once('reconnecting', () =>
      resolve(
        outcome(() =>
          client.sendCommand(['SET', key, '1'], {
            abortSignal: controller.signal,
          }),
        ),
      ),
    ),
  )
  const id = String(await client.sendCommand(['CLIENT', 'ID']))
  await outcome(() =>
    client.sendCommand(['CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no']),
  )
  await ready
  return [await issued, await client.get(key)]
}

/**
 * node-redis writes a command on the `setImmediate` after the call: until then
 * an abort drops it, from then on it changes nothing.
 */
function abortCases(
  key: (suffix: string) => string,
): ((client: Abortable) => unknown)[] {
  const during =
    (when: () => unknown, call: (view: Abortable) => Promise<unknown>) =>
    async (client: Abortable) => {
      const controller = new AbortController()
      const options = { abortSignal: controller.signal }
      const result = outcome(() =>
        call(any<Abortable>(client.withCommandOptions(options))),
      )
      await when()
      controller.abort()
      return result
    }
  const [text, count, list] = [key('abort'), key('count'), key('list')]
  return [
    during(
      () => undefined,
      c => c.set(text, 'same tick'),
    ),
    c => c.get(text),
    during(
      () => Promise.resolve(),
      c => c.set(text, 'microtask'),
    ),
    c => c.get(text),
    during(
      () => new Promise(resolve => setTimeout(resolve, 20)),
      c => c.set(text, 'written'),
    ),
    c => c.get(text),
    during(
      () => new Promise(resolve => setTimeout(resolve, 20)),
      c => c.blPop(list, 0.1),
    ),
    // Only the aborted command is dropped; the others keep their order.
    async c => {
      const controller = new AbortController()
      const view = any<Abortable>(
        c.withCommandOptions({ abortSignal: controller.signal }),
      )
      const calls = [c.incr(count), view.incr(count), c.incr(count)]
      const results = Promise.all(calls.map(call => outcome(() => call)))
      controller.abort()
      return results
    },
    // A signal nobody aborts leaves the order alone too.
    async c => {
      const { signal } = new AbortController()
      const view = any<Abortable>(c.withCommandOptions({ abortSignal: signal }))
      return Promise.all([c.incr(count), view.incr(count), c.incr(count)])
    },
  ]
}

describe(
  `node-redis client surface parity (${testRunner.getBackendName()})`,
  { skip },
  () => {
    const clients: { destroy(): void }[] = []
    let port: number

    before(async () => {
      if (!skip) {
        port = await testRunner.setupRawStandalone()
      }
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
      facade.on('error', () => {})
      clients.push(ref, facade)
      return { ref, mock: facade as unknown as RedisClientType }
    }

    for (const RESP of [2, 3] as const) {
      describe(`RESP${RESP}`, () => {
        const namespace = () => {
          const tag = `{parity-surface:${RESP}:${randomKey()}}`
          return (suffix: string) => `${tag}:${suffix}`
        }

        test('withTypeMapping() maps every reply type', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          await assertSame(pair, [
            c => c.set(k('s'), Buffer.from([0xff, 0x00, 0x41])),
            c => c.hSet(k('h'), { f: 'v', n: '7' }),
            c => c.zAdd(k('z'), { score: 1.5, value: 'a' }),
            c => c.sAdd(k('set'), 'm'),
          ])
          for (const mapping of [
            { [RESP_TYPES.BLOB_STRING]: Buffer },
            { [RESP_TYPES.SIMPLE_STRING]: Buffer },
            { [RESP_TYPES.NUMBER]: String },
            { [RESP_TYPES.DOUBLE]: String },
            { [RESP_TYPES.MAP]: Map },
            { [RESP_TYPES.MAP]: Array },
            { [RESP_TYPES.SET]: Set },
            {},
          ]) {
            const typed = (c: RedisClientType) =>
              any<RedisClientType>(c.withTypeMapping(any(mapping)))
            await assertSame(pair, [
              c => typed(c).get(k('s')),
              c => typed(c).get(k('missing')),
              c => typed(c).set(k('t'), 'x'),
              c => typed(c).incr(k('n')),
              c => typed(c).hGetAll(k('h')),
              c => typed(c).hGet(k('h'), 'f'),
              c => typed(c).zScore(k('z'), 'a'),
              c => typed(c).zRangeWithScores(k('z'), 0, -1),
              c => typed(c).sMembers(k('set')),
              c => typed(c).incr(k('h')),
              c => typed(c).sendCommand(['HGETALL', k('h')]),
              c =>
                typed(c).eval(
                  "return {1, 'a', {redis.status_reply('OK')}}",
                  {},
                ),
              c =>
                typed(c)
                  .multi()
                  .get(k('s'))
                  .hGetAll(k('h'))
                  .zScore(k('z'), 'a')
                  .addCommand(['HGETALL', k('h')])
                  .exec(),
              c =>
                typed(c).multi().get(k('s')).hGetAll(k('h')).execAsPipeline(),
              c =>
                c.sendCommand(['GET', k('s')], { typeMapping: any(mapping) }),
              // The client it came from is untouched.
              c => c.hGet(k('h'), 'f'),
            ])
          }
        })

        test('a view shares the client: options stack, state is one', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const buffers = any<never>({ [RESP_TYPES.BLOB_STRING]: Buffer })
          await assertSame(pair, [
            c => c.set(k('s'), 'v'),
            c =>
              c
                .withTypeMapping(buffers)
                .withCommandOptions({ asap: true })
                .get(k('s')),
            c =>
              c
                .withCommandOptions({ typeMapping: buffers })
                .withTypeMapping({})
                .get(k('s')),
            c => c.withTypeMapping(buffers).select(2),
            async c =>
              /\bdb=(\d+)/.exec(
                String(await c.sendCommand(['CLIENT', 'INFO'])),
              )?.[1],
            c => c.withTypeMapping(buffers).select(0),
            async c => {
              const aborted = AbortSignal.abort()
              return c.withCommandOptions({ abortSignal: aborted }).get(k('s'))
            },
            c => c.sendCommand(['PING'], { abortSignal: AbortSignal.abort() }),
            async c => {
              const dup = c.withTypeMapping(buffers).duplicate()
              dup.on('error', () => {})
              await dup.connect()
              clients.push(dup)
              return dup.get(k('s'))
            },
            async c => {
              const dup = c.duplicate({
                commandOptions: { typeMapping: buffers },
              })
              dup.on('error', () => {})
              await dup.connect()
              clients.push(dup)
              return dup.get(k('s'))
            },
          ])
        })

        test('abortSignal', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const abortSignal = AbortSignal.abort()
          await assertSame(pair, [
            ...any<((c: RedisClientType) => unknown)[]>(abortCases(k)),
            c => c.withCommandOptions({ abortSignal }).select(1),
            async c =>
              /\bdb=(\d+)/.exec(
                String(await c.sendCommand(['CLIENT', 'INFO'])),
              )?.[1],
            // These ignore it.
            c => c.withCommandOptions({ abortSignal }).watch(k('s')),
            c => c.withCommandOptions({ abortSignal }).unwatch(),
            // A batch is dropped whole.
            c => c.withCommandOptions({ abortSignal }).multi().ping().exec(),
            c =>
              c
                .withCommandOptions({ abortSignal })
                .multi()
                .ping()
                .execAsPipeline(),
            ...[false, true].map(pipeline => async (c: RedisClientType) => {
              const controller = new AbortController()
              const result = outcome(() =>
                c
                  .withCommandOptions({ abortSignal: controller.signal })
                  .multi()
                  .incr(k('batch'))
                  .incr(k('batch'))
                  .exec(pipeline as false),
              )
              controller.abort()
              return [await result, await c.get(k('batch'))]
            }),
            // Not sent, so the WATCH still holds for the next exec().
            async c => {
              await c.watch(k('s'))
              const batch = c.withCommandOptions({ abortSignal }).multi().ping()
              const dropped = await outcome(() => batch.exec())
              await c.set(k('s'), 'changed')
              return [
                dropped,
                await outcome(() => c.multi().ping().exec()),
                await outcome(() => c.multi().ping().exec()),
              ]
            },
            // An abort does not wait for what is ahead of the command.
            async c => {
              const popped = c.blPop(k('list'), 0.2)
              const controller = new AbortController()
              const order: string[] = []
              const aborted = outcome(() =>
                c.sendCommand(['PING'], { abortSignal: controller.signal }),
              ).then(result => (order.push('aborted'), result))
              controller.abort()
              await Promise.all([popped.then(() => order.push('pop')), aborted])
              return [order, await aborted]
            },
            // A command issued while the client reconnects is written with
            // the handshake: after 'connect' and before 'ready'.
            c => abortOn(c, 'connect', k('on connect')),
            c => abortOn(c, 'ready', k('on ready')),
            // Closed comes first.
            async c => {
              c.destroy()
              return c.sendCommand(['PING'], { abortSignal })
            },
            c => c.withCommandOptions({ abortSignal }).get(k('s')),
          ])
        })

        test('a client with an aborted abortSignal of its own', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const own = async (c: RedisClientType) => {
            const dup = c.duplicate({
              commandOptions: { abortSignal: AbortSignal.abort() },
            })
            dup.on('error', () => {})
            await dup.connect()
            clients.push(dup)
            return dup
          }
          await assertSame(pair, [
            async c => (await own(c)).get(k('s')),
            async c => (await own(c)).watch(k('s')),
            async c =>
              (await own(c))
                .withCommandOptions({ abortSignal: undefined })
                .unwatch(),
          ])
        })

        test('scan iterators', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const names = Array.from({ length: 300 }, (_, i) => `m${i}`)
          await assertSame(pair, [
            c => c.sAdd(k('set'), names),
            c =>
              c.hSet(k('h'), Object.fromEntries(names.map(n => [n, `v${n}`]))),
            c =>
              c.zAdd(
                k('z'),
                names.map((value, score) => ({ value, score })),
              ),
            c => drain(c.sScanIterator(k('set'))),
            c => drain(c.sScanIterator(k('set'), { MATCH: 'm1*', COUNT: 5 })),
            c => drain(c.hScanIterator(k('h'), { COUNT: 50 })),
            c => drain(c.zScanIterator(k('z'))),
            c => drain(c.sScanIterator(k('missing'))),
            c => drain(c.scanIterator({ MATCH: k('*'), COUNT: 1000 })),
            c =>
              drain(
                c.scanIterator({ MATCH: k('*'), TYPE: 'hash', COUNT: 1000 }),
              ),
            c => drain(c.sScanIterator(k('h'))),
            // Every reply is a batch of its own, an empty one included.
            async c => {
              const batches: unknown[] = []
              for await (const batch of c.sScanIterator(k('missing'))) {
                batches.push(batch)
              }
              return batches
            },
          ])
          await assertSame(pair, [
            c => drain(c.hScanValuesIterator(k('h'))),
            async c => {
              const typed = c.withTypeMapping(
                any({ [RESP_TYPES.BLOB_STRING]: Buffer }),
              )
              return (await drain(typed.sScanIterator(k('set')))).length
            },
          ])
          if (activeProfile === 'redis-7.4' || activeProfile === 'redis-8.0') {
            await assertSame(pair, [
              c => drain(c.hScanNoValuesIterator(k('h'))),
            ])
          }
        })

        test('malformed arguments fail as node-redis fails them', async () => {
          const pair = await connect(RESP)
          const k = namespace()
          const bad = any<string>
          await assertSame(pair, [
            c => c.get(bad(undefined)),
            c => c.get(bad(5)),
            c => c.set(k('s'), bad(undefined)),
            c => c.set(k('s'), bad(null)),
            c => c.set(k('s'), 'v', { EX: any(null) }),
            c => c.set(k('s'), 'v', { expiration: any({ type: 'EX' }) }),
            c => c.del(bad(undefined)),
            c => c.del([]),
            c => c.exists(bad(7)),
            c => c.incr(bad({})),
            c => c.expire(k('s'), any(undefined)),
            c => c.ttl(bad(undefined)),
            c => c.hSet(k('h'), any(null)),
            c => c.hSet(k('h'), any(undefined)),
            c => c.hSet(k('h'), 'f', any(undefined)),
            c => c.hSet(k('h'), {}),
            c => c.hGet(k('h'), bad(undefined)),
            c => c.hGetAll(bad(undefined)),
            c => c.lPush(k('l'), bad(undefined)),
            c => c.rPush(k('l'), [bad(3)]),
            c => c.lRange(k('l'), any(undefined), 1),
            c => c.sAdd(k('set'), bad(null)),
            c => c.sMembers(bad(1)),
            c => c.zAdd(k('z'), any(undefined)),
            c => c.zAdd(k('z'), any({ value: 'a' })),
            c => c.zAdd(k('z'), any({ score: 1 })),
            c => c.zAdd(k('z'), []),
            c => c.zRange(k('z'), any(undefined), -1),
            c => c.zRangeWithScores(k('z'), 0, any(undefined)),
            c => c.zUnionStore(k('d'), []),
            c => c.zUnionStore(k('d'), any(undefined)),
            c => c.mSet(any(undefined)),
            c => c.mSet([]),
            c => c.eval(bad(undefined), {}),
            c => c.eval('return 1', any(undefined)),
            c => c.publish(k('ch'), bad(undefined)),
            c => c.multi().set(k('s'), bad(undefined)).exec(),
            c => c.multi().hSet(k('h'), any(null)).exec(),
            c => c.multi().get(bad(undefined)).exec(),
            c => c.exists(k('s')),
          ])
        })

        test('sSubscribe() / sUnsubscribe()', async () => {
          const { ref, mock } = await connect(RESP)
          const k = namespace()
          const run = async (c: RedisClientType) => {
            const publisher = c.duplicate()
            publisher.on('error', () => {})
            await publisher.connect()
            clients.push(publisher)
            const got: unknown[] = []
            const listener = (message: string, channel: string) =>
              got.push([message, channel])
            const subscribed = await outcome(() =>
              c.sSubscribe(k('a'), listener),
            )
            if ('error' in subscribed) {
              return [subscribed, c.isPubSubActive]
            }
            await c.SSUBSCRIBE(
              [k('a'), k('b')],
              (message, channel) => got.push([message, channel]),
              true,
            )
            const steps: unknown[] = [subscribed, c.isPubSubActive]
            steps.push(await publisher.sPublish(k('a'), '1'))
            steps.push(await publisher.sPublish(k('b'), '2'))
            // Not a shard message.
            steps.push(await publisher.publish(k('a'), 'x'))
            await eventually(async () => assert.strictEqual(got.length, 3))
            await c.sUnsubscribe(k('a'), listener)
            steps.push(await publisher.sPublish(k('a'), '3'))
            await eventually(async () => assert.strictEqual(got.length, 4))
            // Subscribed again on the next connection.
            c.destroy()
            await c.connect()
            steps.push(await publisher.sPublish(k('b'), '4'))
            await eventually(async () => assert.strictEqual(got.length, 5))
            await c.SUNSUBSCRIBE()
            steps.push(
              await publisher.sPublish(k('a'), '5'),
              await publisher.sPublish(k('b'), '5'),
              c.isPubSubActive,
            )
            return [...steps, got]
          }
          const [mocked, real] = [await run(mock), await run(ref)]
          assert.deepStrictEqual(mocked, real)
          assert.strictEqual(mocked.length > 2, hasShardedPubSub)
        })
      })
    }
  },
)

describe(
  `node-redis cluster surface parity (${testRunner.getBackendName()})`,
  { skip: skip || needsCluster.skip },
  () => {
    const clients: { destroy(): void }[] = []

    after(async () => {
      destroyAll(clients)
      await testRunner.cleanup()
    })

    async function connect(
      RESP: 2 | 3,
      useReplicas: boolean,
    ): Promise<Pair<RedisClusterType>> {
      const harness = (await testRunner.setupNodeRedisCluster({
        replicasPerMaster: 1,
      })) as RedisClusterType
      // A real cluster lists a replica only once the nodes agree on it.
      await eventually(async () => {
        const ranges = any<unknown[][]>(
          await harness.sendCommand(undefined, true, ['CLUSTER', 'SLOTS']),
        )
        assert.ok(ranges.every(([, , , replica]) => replica))
      })
      const ref = createCluster({
        rootNodes: testRunner
          .getClusterPorts()
          .map(port => ({ url: `redis://127.0.0.1:${port}` })),
        RESP,
        useReplicas,
      }) as RedisClusterType
      ref.on('error', () => {})
      await ref.connect()
      const facade = (await createNodeRedisMock({
        cluster: { masters: 3, replicas: 1, useReplicas },
        RESP,
        compatibility: activeProfile,
      })) as NodeRedisMockCluster
      clients.push(ref, facade)
      return { ref, mock: facade as unknown as RedisClusterType }
    }

    for (const RESP of [2, 3] as const) {
      const key = () => `parity-surface-${randomKey()}`

      for (const useReplicas of [false, true]) {
        test(`RESP${RESP}: masters, replicas, nodeByAddress (useReplicas: ${useReplicas})`, async () => {
          const pair = await connect(RESP, useReplicas)
          const k = key()
          await assertSame(pair, [
            c => c.masters.length,
            c => c.replicas.map(node => node.readonly),
            c => c.nodeByAddress.size,
            c =>
              [...c.masters, ...c.replicas].every(
                node => c.nodeByAddress.get(node.address) === node,
              ),
            c => c.slots[0].replicas?.length,
            c => c.slots[0].replicas?.every(node => c.replicas.includes(node)),
            c => c.set(k, 'v'),
            c =>
              eventually(async () => {
                for (let i = 0; i < 4; i++) {
                  assert.strictEqual(await c.get(k), 'v')
                }
              }),
            async c => {
              const roles = new Set<unknown>()
              for (let i = 0; i < 4; i++) {
                const reply = await c.sendCommand(k, true, ['ROLE'])
                roles.add(any<unknown[]>(reply)[0])
              }
              return [...roles].sort()
            },
          ])
        })
      }

      test(`RESP${RESP}: nodeClient() is the node's own connection`, async () => {
        const pair = await connect(RESP, true)
        const k = key()
        const owner = async (c: RedisClusterType) =>
          c.nodeClient(c.slots[clusterKeySlot(k)].master)
        await assertSame(pair, [
          async c => (await owner(c)) === (await owner(c)),
          async c => (await owner(c)).set(k, 'v'),
          async c => (await owner(c)).isReady,
          async c => {
            const { master } = c.slots[clusterKeySlot(k)]
            const other = c.masters.find(node => node !== master)
            return (await c.nodeClient(other!)).get(k)
          },
          // The cluster client's commands run on that same connection.
          async c =>
            (await (await owner(c)).clientId()) ===
            any<unknown[]>(await c.multi().set(k, 'v').clientId().exec())[1],
          async c => {
            await (await owner(c)).watch(k)
            await c.set(k, 'changed')
            return c.multi().set(k, 'lost').exec()
          },
          c => c.get(k),
          async c => {
            const replica = await c.nodeClient(c.replicas[0])
            return any<unknown[]>(await replica.sendCommand(['ROLE']))[0]
          },
          async c => {
            const node = await owner(c)
            const dup = node.duplicate()
            dup.on('error', () => {})
            await dup.connect()
            clients.push(dup)
            return [
              await dup.get(k),
              (await dup.sendCommand(['CLIENT', 'ID'])) ===
                (await node.sendCommand(['CLIENT', 'ID'])),
            ]
          },
          c =>
            c.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: any(Buffer) }).get(k),
        ])
      })

      test(`RESP${RESP}: command options`, async () => {
        const pair = await connect(RESP, false)
        const k = key()
        const buffers = any<never>({ [RESP_TYPES.BLOB_STRING]: Buffer })
        const numbers = any<never>({ [RESP_TYPES.NUMBER]: String })
        const maps = any<never>({ [RESP_TYPES.MAP]: Map })
        await assertSame(pair, [
          c => c.hSet(k, 'f', 'v'),
          // A batch takes the options of the cluster client.
          c =>
            c
              .withTypeMapping(buffers)
              .multi()
              .hGet(k, 'f')
              .hGetAll(k)
              .execAsPipeline(),
          c => c.withTypeMapping(maps).multi().hGetAll(k).execAsPipeline(),
          c =>
            c
              .withTypeMapping(numbers)
              .multi()
              .hIncrBy(k, 'n', 1)
              .execAsPipeline(),
          c => c.withTypeMapping(buffers).multi().hGet(k, 'f').exec(),
          ...[false, true].map(
            pipeline => (c: RedisClusterType) =>
              c
                .withCommandOptions({ abortSignal: AbortSignal.abort() })
                .multi()
                .hGet(k, 'f')
                .exec(pipeline as false),
          ),
          // withCommandOptions() replaces the options, withTypeMapping() adds.
          c =>
            c
              .withTypeMapping(buffers)
              .withCommandOptions({ asap: true })
              .hGet(k, 'f'),
          c =>
            c
              .withCommandOptions({ abortSignal: AbortSignal.abort() })
              .withTypeMapping(buffers)
              .hGet(k, 'f'),
          c =>
            c.sendCommand(k, true, ['HGET', k, 'f'], {
              abortSignal: AbortSignal.abort(),
            }),
          ...any<((c: RedisClusterType) => unknown)[]>(
            abortCases(suffix => `{${k}}${suffix}`),
          ),
        ])
      })

      test(`RESP${RESP}: an empty first hash tag hashes the whole key`, async () => {
        const pair = await connect(RESP, false)
        // node-redis before 6.3 hashed `{}{x}` as `{x`, unlike the server.
        const keys = Array.from({ length: 12 }, () => `{}{${key()}}`)
        const run = (c: RedisClusterType) =>
          Promise.all(keys.map(k => outcome(() => c.set(k, 'v'))))
        const [mocked, real] = [await run(pair.mock), await run(pair.ref)]
        assert.deepStrictEqual(mocked, real)
        assert.ok(real.every(result => 'reply' in result))
      })

      test(`RESP${RESP}: quit() lets sent commands finish`, async () => {
        const pair = await connect(RESP, false)
        const [k, q] = [key(), key()]
        await assertSame(pair, [
          c => c.set(k, '1'),
          async c => {
            const popped = c.blPop(q, 0.2)
            const read = c.incr(k)
            await new Promise(resolve => setTimeout(resolve, 20))
            await c.quit()
            return [await popped, await read]
          },
        ])
      })

      test(
        `RESP${RESP}: subscribe(), pSubscribe() and sSubscribe()`,
        { skip: !hasShardedPubSub },
        async () => {
          const pair = await connect(RESP, false)
          const k = key()
          await assertSame(pair, [
            async c => {
              const got: string[] = []
              const on = (kind: string) => (message: string, channel: string) =>
                void got.push(`${kind} ${channel} ${message}`)
              await c.subscribe(k, on('c'))
              await c.pSubscribe(`${k}*`, on('p'))
              await c.sSubscribe(k, on('s'))
              const active = c.pubSubNode !== undefined
              await c.publish(k, '1')
              const shard = await c.sPublish(k, '2')
              await eventually(async () => assert.strictEqual(got.length, 3))
              await c.unsubscribe(k)
              const patternsLeft = c.pubSubNode !== undefined
              await c.pUnsubscribe()
              await c.sUnsubscribe(k)
              return [
                active,
                shard,
                got.sort(),
                patternsLeft,
                c.pubSubNode,
                await c.sPublish(k, '3'),
                await c.sUnsubscribe(k),
              ]
            },
            c => c.sSubscribe([`{a}${k}`, `{b}${k}`], () => {}),
            async c => {
              const got: string[] = []
              await c.sSubscribe(k, message => got.push(message))
              // The server drops the subscriber: it reconnects by itself.
              const node = await c.nodeClient(c.slots[clusterKeySlot(k)].master)
              await node.sendCommand(['CLIENT', 'KILL', 'TYPE', 'pubsub'])
              await eventually(async () =>
                assert.strictEqual(await c.sPublish(k, 'again'), 1),
              )
              await eventually(async () => assert.ok(got.length > 0))
              await c.sUnsubscribe(k)
              return got
            },
          ])
        },
      )
    }
  },
)
