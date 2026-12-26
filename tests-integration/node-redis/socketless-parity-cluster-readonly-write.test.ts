import { after, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { createCluster, type RedisClusterType } from 'redis'
import { createNodeRedisMock, type NodeRedisMockCluster } from '../../src/index'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, eventually, randomKey } from '../utils'

/**
 * `createNodeRedisMock({ cluster })` against real node-redis for a write that
 * `sendCommand(firstKey, isReadonly, args)` calls read-only: a replica answers
 * it `MOVED`, and the client picks a node for the `firstKey` again (#975). Each
 * case runs on the facade and through the real client on the TCP backend, and
 * the outcomes must be deep-equal: on the real backend, real Redis and real
 * node-redis are the oracle. See socketless-parity.test.ts.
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
  `node-redis cluster read-only write parity (${testRunner.getBackendName()})`,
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

    /** Enough calls in a row to start at the master and at the replica. */
    async function times(
      run: () => Promise<unknown>,
      count = 8,
    ): Promise<Outcome[]> {
      const outcomes: Outcome[] = []
      for (let i = 0; i < count; i++) {
        outcomes.push(await outcome(run))
      }
      return outcomes
    }

    for (const RESP of [2, 3] as const) {
      for (const useReplicas of [true, false]) {
        test(`RESP${RESP}, useReplicas ${useReplicas}: a write sent as read-only reaches the master`, async () => {
          // A slot at each end of the keyspace: two masters, however it is split.
          const k = keyInSlots(0, 1000)
          const elsewhere = keyInSlots(15383, 16383)
          const n = `{${k}}n`
          await assertSame({ RESP, useReplicas }, [
            c => times(() => c.sendCommand(k, true, ['SET', k, 'v'])),
            c => c.sendCommand(k, false, ['GET', k]),
            // Each write is applied once, by the master.
            c => times(() => c.sendCommand(k, true, ['INCR', n])),
            c => times(() => c.sendCommand(k, false, ['INCR', n])),
            c => times(() => c.sendCommand(undefined, true, ['INCR', n])),
            // The master's own error reply is no redirect.
            c => times(() => c.sendCommand(k, true, ['LPUSH', k, 'v'])),
            // No node of the `firstKey`'s shard serves the key. Each call takes the
            // real client 17 tries, with a look at the topology after each.
            c =>
              times(() => c.sendCommand(elsewhere, true, ['SET', k, 'x']), 2),
            c =>
              times(() => c.sendCommand(elsewhere, false, ['SET', k, 'x']), 2),
            c => times(() => c.sendCommand(elsewhere, true, ['GET', k]), 2),
            c => c.sendCommand(k, false, ['GET', k]),
          ])
        })
      }
    }
  },
)

/** A fresh key (no hash tag of its own) whose slot is in `[start, end]`. */
function keyInSlots(start: number, end: number): string {
  for (;;) {
    const key = `parity-cluster-readonly-write-${randomKey()}`
    const slot = clusterKeySlot(key)
    if (slot >= start && slot <= end) {
      return key
    }
  }
}
