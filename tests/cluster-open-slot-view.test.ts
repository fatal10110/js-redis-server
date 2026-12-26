import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { createByteCluster, masterIds } from './valkey-cluster'

// Which nodes list a slot open for resharding on their own CLUSTER NODES line:
// the replicas too from Valkey 8.0 (#957), whose old owner drops a slot that
// moved without being told (#948). Captured from real clusters of three masters
// and three replicas (redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0, valkey 7.2.5,
// 8.0.0, 8.1.0, 9.0.0). `{b}k` hashes to slot 3300 (A).

const profiles = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const

const [A, B, C] = masterIds
const toB = ` [3300->-${B}]`
const fromA = ` [3300-<-${A}]`
const setslot = 'CLUSTER SETSLOT 3300'

const clusters: { close(): void }[] = []

afterEach(() => {
  while (clusters.length > 0) clusters.pop()?.close()
})

function createCluster(profile: (typeof profiles)[number]) {
  const cluster = createByteCluster(profile, {
    masters: 3,
    replicasPerMaster: 1,
  })
  clusters.push(cluster)
  // The masters come first, then their replicas in order.
  const [a, b, c, replicaA, replicaB] = cluster.nodes.map(node =>
    cluster.connect(node),
  )
  type Client = typeof a

  const ok = async (client: Client, ...commands: string[]) => {
    for (const command of commands) {
      assert.strictEqual(await client(command), '+OK\r\n', command)
    }
  }
  /** What follows `connected` on the lines of `command` that say `myself`. */
  const ownSlots = async (client: Client, command = 'CLUSTER NODES') =>
    [...(await client(command)).matchAll(/ myself,.* connected(.*)/g)]
      .map(([, slots]) => slots.trimEnd())
      .join('\n')
  /** The same without the slots a master serves. */
  const openSlots = async (client: Client) =>
    (await ownSlots(client)).replace(/^( \d+(-\d+)?)*/, '')

  return {
    a,
    b,
    c,
    replicaA,
    replicaB,
    ok,
    ownSlots,
    /** The open slots that A, B and their replicas list. */
    async views() {
      return {
        a: await openSlots(a),
        b: await openSlots(b),
        replicaA: await openSlots(replicaA),
        replicaB: await openSlots(replicaB),
      }
    },
    async open() {
      await ok(b, `${setslot} IMPORTING ${A}`)
      await ok(a, `${setslot} MIGRATING ${B}`)
    },
  }
}

const closed = { a: '', b: '', replicaA: '', replicaB: '' }

for (const profile of profiles) {
  const valkey = profile.startsWith('valkey')
  const onReplica = (slot: string) => (valkey ? slot : '')

  describe(`${profile}: the open slots of CLUSTER NODES`, () => {
    test("a replica lists its master's from Valkey 8.0 (#957)", async () => {
      const { a, b, ok, open, views } = createCluster(profile)
      await open()
      assert.deepStrictEqual(await views(), {
        a: toB,
        b: fromA,
        replicaA: onReplica(toB),
        replicaB: onReplica(fromA),
      })

      await ok(a, `${setslot} STABLE`)
      await ok(b, `${setslot} STABLE`)
      assert.deepStrictEqual(await views(), closed)
    })

    test('CLUSTER REPLICAS shows them to the replica itself only', async () => {
      const { a, replicaA, open, ownSlots } = createCluster(profile)
      await open()
      const command = `CLUSTER REPLICAS ${A}`
      assert.strictEqual(await ownSlots(replicaA, command), onReplica(toB))
      assert.doesNotMatch(await a(command), /\[/)
    })

    test('the old owner keeps a moved slot until Valkey 8.0 (#948)', async () => {
      const { a, b, ok, open, ownSlots, views } = createCluster(profile)
      await ok(a, 'SET {b}k v')
      await open()
      await ok(b, `${setslot} NODE ${B}`)
      assert.strictEqual(
        await ownSlots(a),
        ` 0-3299 3301-5460${valkey ? '' : toB}`,
      )
      assert.deepStrictEqual(await views(), {
        ...closed,
        a: valkey ? '' : toB,
      })

      // Its keys of the slot go right after the move.
      for (let i = 0; i < 5; i++) await nextLoop()
      await ok(a, `${setslot} NODE ${B}`)
      assert.deepStrictEqual(await views(), closed)
    })

    test('whichever node was told of the move', async () => {
      const { a, c, ok, open, ownSlots } = createCluster(profile)
      await open()
      await ok(c, `${setslot} NODE ${C}`)
      assert.strictEqual(
        await ownSlots(a),
        ` 0-3299 3301-5460${valkey ? '' : toB}`,
      )
    })

    test('a slot assigned to its owner again stays open', async () => {
      const { b, ok, open, views } = createCluster(profile)
      await open()
      const before = await views()
      await ok(b, `${setslot} NODE ${A}`)
      assert.deepStrictEqual(await views(), before)
    })
  })
}
