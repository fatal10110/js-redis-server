import { after, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { createCluster, type RedisClusterType } from 'redis'
import { createNodeRedisMock, type NodeRedisMockCluster } from '../../src/index'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, eventually, randomKey } from '../utils'

/**
 * `createNodeRedisMock({ cluster })` against real node-redis for the node a
 * cluster's `multi()` runs on and for its `addCommand(firstKey, isReadonly,
 * args)` (#896). Each case runs on the facade and through the real client on
 * the TCP backend, and the outcomes must be deep-equal: on the real backend,
 * real Redis and real node-redis are the oracle. See socketless-parity.test.ts.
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
    const message = error.message.replace(/(MOVED \d+) .*$/, '$1')
    return { error: message, errorClass: error.constructor.name }
  }
}

type Step = (client: RedisClusterType) => Promise<unknown>

describe(
  `node-redis cluster multi routing parity (${testRunner.getBackendName()})`,
  { skip: skip || needsCluster.skip },
  () => {
    const clients: { destroy(): void }[] = []

    after(async () => {
      for (const client of clients) {
        client.destroy()
      }
      await testRunner.cleanup()
    })

    /** Run `steps` on the facade and the real client and compare each outcome. */
    async function assertSame(
      { RESP, useReplicas }: { RESP: 2 | 3; useReplicas: boolean },
      steps: Step[],
    ): Promise<void> {
      const harness = (await testRunner.setupNodeRedisCluster({
        replicasPerMaster: 1,
      })) as RedisClusterType
      // A real cluster lists a replica only once the nodes agree on it.
      await eventually(async () => {
        const ranges = (await harness.sendCommand(undefined, true, [
          'CLUSTER',
          'SLOTS',
        ])) as unknown as unknown[][]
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
      clients.push(ref)
      const facade = (await createNodeRedisMock({
        cluster: { masters: 3, replicas: 1, useReplicas },
        RESP,
        compatibility: activeProfile,
      })) as NodeRedisMockCluster
      clients.push(facade)
      const mock = facade as unknown as RedisClusterType
      for (const [index, step] of steps.entries()) {
        assert.deepStrictEqual(
          await outcome(() => step(mock)),
          await outcome(() => step(ref)),
          `step ${index}`,
        )
      }
    }

    type Multi = ReturnType<RedisClusterType['multi']>

    /**
     * The role of the node that served each of four runs. Both clients start at
     * a random node of the shard, so the turns are told from a master on.
     */
    async function roles(
      build: () => Multi,
      run: (multi: Multi) => Promise<unknown> = multi => multi.exec(),
    ): Promise<unknown[]> {
      const served: unknown[] = []
      for (let i = 0; i < 4; i++) {
        const replies = (await run(build())) as unknown[]
        served.push((replies.at(-1) as unknown[])[0])
      }
      return served[0] === 'slave' ? [...served.slice(1), served[0]] : served
    }

    for (const RESP of [2, 3] as const) {
      const key = () => `parity-cluster-multi-${randomKey()}`

      test(`RESP${RESP}: addCommand(firstKey, isReadonly, args)`, async () => {
        const k = key()
        // A slot at each end of the keyspace: two masters, however it is split.
        const first = keyInSlots(0, 1000)
        const last = keyInSlots(15383, 16383)
        await assertSame({ RESP, useReplicas: false }, [
          c => c.multi().addCommand(k, false, ['SET', k, 'v']).exec(),
          c => c.multi().addCommand(k, true, ['GET', k]).exec(),
          c => c.multi().addCommand(k, true, ['GET', k]).execAsPipeline(),
          c => c.multi().addCommand(k, undefined, ['GET', k]).exec(true),
          c =>
            c
              .multi()
              .get(k)
              .addCommand(undefined, true, ['STRLEN', k])
              .addCommand(k, true, ['GET', k], reply => [reply, 'transformed'])
              .exec(),
          c =>
            c
              .multi()
              .addCommand(k, true, ['GET', k], reply => [reply, 'transformed'])
              .execAsPipeline(),
          c => c.multi().set(k, 'x').addCommand(k, true, ['GET']).exec(),
          c => c.multi().set(k, 'x').addCommand(k, true, ['GET']).exec(true),
          // `firstKey` picks the node, whatever the command's own keys.
          c => c.multi().addCommand(first, false, ['GET', last]).exec(),
          c =>
            c.multi().addCommand(first, false, ['GET', last]).execAsPipeline(),
          // Without one the client gets there by following the MOVED.
          c => c.multi().addCommand(undefined, false, ['GET', last]).exec(),
          // `multi(routing)` and an earlier command win over it.
          c => c.multi(last).addCommand(first, false, ['GET', last]).exec(),
          c =>
            c.multi().get(last).addCommand(first, false, ['GET', last]).exec(),
        ])
      })

      test(`RESP${RESP}: useReplicas serves a read-only multi() by the nodes of the shard in turn`, async () => {
        const k = key()
        const role = ['ROLE']
        await assertSame({ RESP, useReplicas: true }, [
          c => roles(() => c.multi(k).addCommand(undefined, true, role)),
          c => roles(() => c.multi().addCommand(k, true, role)),
          c =>
            roles(
              () => c.multi().addCommand(k, true, role),
              multi => multi.execAsPipeline(),
            ),
          // Typed commands: by their definition, else by the command table.
          c => roles(() => c.multi().get(k).addCommand(k, true, role)),
          c => roles(() => c.multi().hGetAll(k).addCommand(k, true, role)),
          c => roles(() => c.multi(k).ping().addCommand(k, true, role)),
          // One that is not read-only sends the whole batch to the master.
          c => roles(() => c.multi().set(k, 'v').addCommand(k, true, role)),
          c => roles(() => c.multi().addCommand(k, false, role)),
          c => roles(() => c.multi().addCommand(k, undefined, role)),
          c => roles(() => c.multi(k).dbSize().addCommand(k, true, role)),
          c =>
            roles(
              () => c.multi().set(k, 'v').addCommand(k, true, role),
              multi => multi.execAsPipeline(),
            ),
          // A write called read-only is MOVED by the replica, and the client
          // takes a node of the shard again until it is the master.
          async c => {
            const write = () =>
              c.multi().addCommand(k, true, ['SET', k, 'v']).exec()
            return [await write(), await write()]
          },
          // A pipeline follows no redirect: it succeeds on the master only. The
          // real client starts its turns anew, at random, after each MOVED.
          async c => {
            const outcomes = new Set<string>()
            for (let i = 0; i < 100 && outcomes.size < 2; i++) {
              const multi = c.multi().addCommand(k, true, ['SET', k, 'v'])
              outcomes.add(
                JSON.stringify(await outcome(() => multi.execAsPipeline())),
              )
            }
            return [...outcomes].sort()
          },
        ])
      })

      test(`RESP${RESP}: without useReplicas the master serves a read-only multi()`, async () => {
        const k = key()
        await assertSame({ RESP, useReplicas: false }, [
          c => roles(() => c.multi(k).addCommand(k, true, ['ROLE'])),
        ])
      })
    }
  },
)

/** A fresh key (no hash tag of its own) whose slot is in `[start, end]`. */
function keyInSlots(start: number, end: number): string {
  for (;;) {
    const key = `parity-cluster-multi-${randomKey()}`
    const slot = clusterKeySlot(key)
    if (slot >= start && slot <= end) {
      return key
    }
  }
}
