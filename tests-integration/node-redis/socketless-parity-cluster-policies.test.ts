import { after, describe, test } from 'node:test'
import assert from 'node:assert'
import { createCluster, RESP_TYPES, type RedisClusterType } from 'redis'
import { createNodeRedisMock, type NodeRedisMockCluster } from '../../src/index'
import { keyHashSlot } from '../../src/state/cluster-topology'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'

/**
 * `createNodeRedisMock({ cluster })` against real node-redis for its
 * cluster-wide commands (#885): multi-key commands split per slot, commands
 * sent to every node or master, `SCAN` over all of them, and redirections.
 * Each case runs on the facade and through the real client on the TCP backend,
 * and the outcomes must be deep-equal. See socketless-parity.test.ts.
 */
const testRunner = new TestRunner()
const skip =
  testRunner.backend === 'socketless'
    ? 'needs a TCP backend for the reference node-redis client'
    : needsCluster.skip

type Step = (cluster: RedisClusterType) => unknown

async function outcome(run: () => unknown): Promise<unknown> {
  try {
    return { reply: await run() }
  } catch (err) {
    const error = err as Error
    // A redirect names a node, whose address the two clusters do not share.
    const message = error.message.replace(/^((MOVED|ASK) \d+) .*$/, '$1')
    return { error: message, errorClass: error.constructor.name }
  }
}

const any = <T>(value: unknown): T => value as T
const slotOf = (key: string) => keyHashSlot(Buffer.from(key))

describe(
  `node-redis cluster-wide commands parity (${testRunner.getBackendName()})`,
  { skip },
  () => {
    const clients: { destroy(): void }[] = []

    after(async () => {
      for (const client of clients) {
        client.destroy()
      }
      await testRunner.cleanup()
    })

    for (const RESP of [2, 3] as const) {
      describe(`RESP${RESP}`, () => {
        /** Run `steps` on both sides and compare each outcome. */
        async function assertSame(steps: Step[]): Promise<void> {
          await testRunner.setupNodeRedisCluster()
          const ref = createCluster({
            rootNodes: testRunner
              .getClusterPorts()
              .map(port => ({ url: `redis://127.0.0.1:${port}` })),
            RESP,
          }) as RedisClusterType
          ref.on('error', () => {})
          await ref.connect()
          const facade = (await createNodeRedisMock({
            cluster: { masters: 3 },
            RESP,
            compatibility: activeProfile,
          })) as NodeRedisMockCluster
          clients.push(ref, facade)
          for (const [index, step] of steps.entries()) {
            assert.deepStrictEqual(
              await outcome(() => step(any(facade))),
              await outcome(() => step(ref)),
              `step ${index}`,
            )
          }
        }

        /** Keys whose slots are spread over the masters. */
        const namespace = () => {
          const run = randomKey()
          return (name: string) => `${name}:policies:${RESP}:${run}`
        }

        test('multi-key commands are split per slot', async () => {
          const k = namespace()
          const all = [...'abcdefgh'].map(k)
          const numbers = any<never>({ [RESP_TYPES.NUMBER]: String })
          const buffers = any<never>({ [RESP_TYPES.BLOB_STRING]: Buffer })
          await assertSame([
            c => c.mSet(all.map((key, i) => [key, String(i)])),
            c => c.mGet([all[5], k('none'), ...all, all[5]]),
            c => c.withTypeMapping(buffers).mGet(all),
            c => c.sendCommand(undefined, true, ['mget', ...all]),
            c => c.exists([...all, all[0], k('none')]),
            c => c.touch(all),
            c => c.withTypeMapping(numbers).del([all[0], all[1]]),
            c => c.unlink(all.slice(0, 4)),
            // Not split: the server refuses them.
            c => c.mSetNX(all.map(key => [key, 'x'])),
            c => c.sUnion(all),
            c => c.rename(all[0], all[1]),
            c => c.multi().mGet(all).exec(),
            c => c.multi().mGet(all).execAsPipeline(),
            // Not splittable: refused by the client.
            c => c.mGet([]),
            c => c.sendCommand(undefined, true, ['MGET']),
            c => c.sendCommand(undefined, false, ['MSET', all[0], '1', all[1]]),
            c => c.del(any(undefined)),
            c =>
              c
                .withCommandOptions({ abortSignal: AbortSignal.abort() })
                .mGet(all),
            c => c.del(all),
          ])
        })

        test('cluster-wide commands reach every master', async () => {
          const k = namespace()
          const names = [...'abcdef'].map(k)
          const script = `return '${k('script')}'`
          await assertSame([
            c => c.mSet(names.map(key => [key, '1'])),
            async c => (await c.keys(k('*'))).sort(),
            c => c.sendCommand(undefined, true, ['KEYS']),
            c => c.ping(),
            c => c.ping('hi'),
            async c => (await c.dbSize()) >= names.length,
            async c =>
              typeof (await c
                .withTypeMapping(any({ [RESP_TYPES.NUMBER]: String }))
                .dbSize()),
            async c => typeof (await c.randomKey()),
            // Loaded on each node, whichever serves the key.
            async c => {
              const sha = await c.scriptLoad(script)
              const replies: unknown[] = [await c.scriptExists([sha, 'none'])]
              for (const key of names) {
                replies.push(await c.evalSha(sha, { keys: [key] }))
              }
              return replies
            },
            c => c.scriptKill(),
            c => c.configSet('no-such-parameter', '1'),
            c => c.eval('return 3'),
            // Any node but always another one, whatever firstKey says.
            async c => {
              const ids = new Set<unknown>()
              for (let i = 0; i < 3; i++) {
                const args = ['CLUSTER', 'MYID']
                ids.add(await c.sendCommand(names[0], true, args))
              }
              return ids.size
            },
            c => c.del(names),
          ])
        })

        test('SCAN walks every master', async () => {
          const k = namespace()
          const names = Array.from({ length: 30 }, (_, i) => k(`scan${i}`))
          const MATCH = k('scan*')
          await assertSame([
            c => c.mSet(names.map(key => [key, '1'])),
            async c => {
              const found = new Set<string>()
              const cursors = new Set<string>()
              let cursor = '0'
              do {
                const reply = await c.scan(cursor, { MATCH, COUNT: 100 })
                cursor = reply.cursor
                cursors.add(cursor)
                reply.keys.forEach(key => found.add(key))
              } while (cursor !== '0')
              // One cursor for the whole walk, and the final 0.
              return [[...found].sort(), cursors.size]
            },
            async c => {
              const found = new Set<string>()
              for await (const keys of c.scanIterator({ MATCH, COUNT: 100 })) {
                keys.forEach(key => found.add(key))
              }
              return [...found].sort()
            },
            async c => {
              const found = new Set<string>()
              const typed = c.withTypeMapping(
                any({ [RESP_TYPES.BLOB_STRING]: Buffer }),
              )
              for await (const keys of typed.scanIterator({
                MATCH,
                COUNT: 100,
              })) {
                keys.forEach(key => {
                  assert.ok(Buffer.isBuffer(key))
                  found.add(String(key))
                })
              }
              return [...found].sort()
            },
            c => c.scan('77'),
            c => c.sendCommand(undefined, true, ['SCAN', 'abc']),
            c => c.sendCommand(undefined, true, ['SCAN']),
            c => c.sendCommand(undefined, true, ['SCAN', '0', 'COUNT', 'x']),
            // Leaving an iterator early frees its cursor.
            async c => {
              const [cursor] = [(await c.scan('0', { COUNT: 1 })).cursor]
              for await (const keys of c.scanIterator({ cursor, COUNT: 1 })) {
                assert.ok(Array.isArray(keys))
                break
              }
              const { error } = any<{ error?: string }>(
                await outcome(() => c.scan(cursor)),
              )
              return error?.replace(/"\d+"/, '')
            },
            c => c.del(names),
          ])
        })

        test('the keyed scan iterators', async () => {
          const k = namespace()
          const drain = async (batches: AsyncIterable<unknown[]>) => {
            const all: unknown[] = []
            for await (const batch of batches) {
              all.push(...batch)
            }
            return all.map(item => JSON.stringify(item)).sort()
          }
          await assertSame([
            c => c.hSet(k('h'), { a: '1', b: '2' }),
            c => c.sAdd(k('s'), ['x', 'y']),
            c => c.zAdd(k('z'), { score: 1.5, value: 'm' }),
            c => drain(c.hScanIterator(k('h'))),
            c => drain(c.hScanValuesIterator(k('h'))),
            c => drain(c.sScanIterator(k('s'))),
            c => drain(c.zScanIterator(k('z'))),
            c => drain(c.sScanIterator(k('h'))),
            c => c.del([k('h'), k('s'), k('z')]),
          ])
        })

        test('redirections', async () => {
          const k = namespace()
          const key = k('moved')
          const owner = (c: RedisClusterType, name: string) =>
            c.slots[slotOf(name)].master
          /** A key of another master, which the cluster asks for `key`. */
          const elsewhere = (c: RedisClusterType) => {
            for (let i = 0; ; i++) {
              const other = k(`other${i}`)
              if (owner(c, other) !== owner(c, key)) {
                return other
              }
            }
          }
          await assertSame([
            c => c.set(key, 'v'),
            c => c.sendCommand(undefined, true, ['GET', key]),
            c => c.sendCommand(elsewhere(c), true, ['GET', key]),
            c => c.multi(elsewhere(c)).get(key).exec(),
            c => c.multi(elsewhere(c)).get(key).execAsPipeline(),
            c => c.del(key),
            // The key is not on the source of its open slot: ASK.
            async c => {
              const slot = String(slotOf(key))
              const from = owner(c, key)
              const to = owner(c, elsewhere(c))
              const [source, target] = [
                await c.nodeClient(from),
                await c.nodeClient(to),
              ]
              const setSlot = ['CLUSTER', 'SETSLOT', slot]
              try {
                await target.sendCommand([...setSlot, 'IMPORTING', from.id])
                await source.sendCommand([...setSlot, 'MIGRATING', to.id])
                return [
                  await outcome(() => c.multi().set(key, 'asked').exec()),
                  await outcome(() => c.multi().get(key).execAsPipeline()),
                  await outcome(() => c.get(key)),
                  await outcome(() => c.mGet([key, elsewhere(c)])),
                  await outcome(() => c.del([key, elsewhere(c)])),
                ]
              } finally {
                await target.sendCommand([...setSlot, 'STABLE'])
                await source.sendCommand([...setSlot, 'STABLE'])
              }
            },
          ])
        })
      })
    }
  },
)
