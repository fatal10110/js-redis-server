import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { ClientSession, type RedisValue } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'
import { redirectBlockedClients } from '../src/commands/blocking'

// #890, #900: a command that CLIENT PAUSE held back is routed again when it is
// processed again, and EXEC does not route a queue that a touched WATCH emptied.
// The replies were captured from real clusters of two masters and two replicas:
// redis 6.2.14, 7.0.15, 7.2.17, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. A Valkey
// node holds CLUSTER SETSLOT back too, so there it was sent first (to masters
// without replicas, as it waits for those); here the topology is changed
// directly. `{b}` hashes to slot 3300.

const SLOT = 3300
const ASK = `-ASK ${SLOT} 127.0.0.1:7001`
const MOVED = `-MOVED ${SLOT} 127.0.0.1:7001`
const EXECABORT = '-EXECABORT Transaction discarded because of previous errors.'
const TRYAGAIN = '-TRYAGAIN Multiple keys request during rehashing of slot'
const CROSSSLOT = "-CROSSSLOT Keys in request don't hash to the same slot"
const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const

function show(value: RedisValue): string {
  switch (value.kind) {
    case 'error':
      return `-${value.code} ${value.message}`
    case 'simple-string':
      return `+${value.value}`
    case 'bulk-string':
      return value.value === null ? 'nil' : value.value.toString()
    case 'verbatim':
      return value.value.toString()
    case 'integer':
      return `:${value.value}`
    case 'null':
    case 'null-array':
      return 'nil'
    case 'array':
      return `[${value.items.map(show).join(',')}]`
    case 'map-pairs':
      return `[${value.entries.map(pair => `[${pair.map(show).join(',')}]`).join(',')}]`
    default:
      return JSON.stringify(value)
  }
}

for (const compatibility of PROFILES) {
  describe(`a slot opened while a command waits (${compatibility})`, () => {
    const valkey = compatibility.startsWith('valkey')
    const closing: Array<() => void> = []

    afterEach(() => {
      for (const close of closing.splice(0)) close()
    })

    function createCluster() {
      const { nodes } = buildClusterNodes({
        masters: 2,
        replicasPerMaster: 1,
        basePort: 7000,
        compatibility,
        replicaUpdateDelayMs: 0,
      })
      const [source, target] = nodes.filter(node => node.role === 'master')
      const replicaOf = (master: typeof source) => {
        const replica = nodes.find(
          node => node.state.clusterNode?.masterId === master.id,
        )
        assert.ok(replica)
        return replica
      }
      for (const { state } of nodes) closing.push(() => state.close())
      const topology = source.state.clusterTopology
      assert.ok(topology)
      const connect = (node: typeof source) => {
        const session = new ClientSession({
          server: node.state,
          executor: node.executor,
        })
        return async (...args: string[]): Promise<string> => {
          const [name, ...rest] = args.map(arg => Buffer.from(arg))
          return show((await session.execute(name, rest)).value)
        }
      }
      return {
        source,
        target,
        replicaOf,
        topology,
        connect,
        open() {
          topology.setImporting(target.id, SLOT, source.id)
          topology.setMigrating(source.id, SLOT, target.id)
        },
        give: () => topology.assignSlot(SLOT, target.id),
      }
    }

    /** The reply to `command`, held back while `change` happens. */
    async function held(
      cluster: ReturnType<typeof createCluster>,
      client: (...args: string[]) => Promise<string>,
      command: string[],
      change: () => void,
    ): Promise<string> {
      const admin = cluster.connect(cluster.source)
      await admin('CLIENT', 'PAUSE', '60000', 'WRITE')
      const reply = client(...command)
      await new Promise(resolve => setImmediate(resolve))
      change()
      await admin('CLIENT', 'UNPAUSE')
      return reply
    }

    test('a held command is routed again', async () => {
      for (const change of ['open', 'give'] as const) {
        const cluster = createCluster()
        const client = cluster.connect(cluster.source)
        assert.strictEqual(
          await held(cluster, client, ['SET', '{b}k', '1'], cluster[change]),
          change === 'open' ? ASK : MOVED,
        )
        assert.match(
          await client('INFO', 'commandstats'),
          /cmdstat_set:calls=0,.*rejected_calls=1,failed_calls=0/,
        )
      }
    })

    test('a held EXEC is routed again, and discarded', async () => {
      for (const change of ['open', 'give'] as const) {
        const cluster = createCluster()
        const client = cluster.connect(cluster.source)
        await client('MULTI')
        assert.strictEqual(await client('SET', '{b}k', '1'), '+QUEUED')
        assert.strictEqual(
          await held(cluster, client, ['EXEC'], cluster[change]),
          change === 'open' ? ASK : MOVED,
        )
        assert.strictEqual(await client('EXEC'), '-ERR EXEC without MULTI')
      }
    })

    test('a held command refused as it is queued is not in the queue', async () => {
      for (const [before, atExec] of [
        [[], ASK],
        [['GET', '{b}here'], TRYAGAIN],
        [['SET', 'c', '1'], CROSSSLOT],
      ] as const) {
        const cluster = createCluster()
        const client = cluster.connect(cluster.source)
        await client('SET', '{b}here', '1')
        await client('MULTI')
        if (before.length > 0) {
          assert.strictEqual(await client(...before), '+QUEUED')
        }
        const reply = await held(
          cluster,
          client,
          ['SET', '{b}k', '1'],
          cluster.open,
        )
        if (compatibility === 'valkey-9.0') {
          // It looks the keys up at EXEC only.
          assert.strictEqual(reply, '+QUEUED')
          assert.strictEqual(await client('EXEC'), atExec)
          continue
        }
        assert.strictEqual(reply, ASK)
        assert.strictEqual(await client('EXEC'), EXECABORT)
      }
    })

    test('a held command the ACL refuses now is not in the queue', async () => {
      for (const before of [[], ['GET', '{b}here'], ['GET', 'c']]) {
        const cluster = createCluster()
        const client = cluster.connect(cluster.source)
        const admin = cluster.connect(cluster.source)
        await client('SET', '{b}here', '1')
        await client('MULTI')
        if (before.length > 0) {
          assert.strictEqual(await client(...before), '+QUEUED')
        }
        const reply = await held(cluster, client, ['SET', '{b}k', '1'], () => {
          void admin('ACL', 'SETUSER', 'default', '-set')
          cluster.open()
        })
        assert.match(reply, /^-NOPERM /)
        assert.strictEqual(await client('EXEC'), EXECABORT)
      }
    })

    test('EXEC of a slot given away after a touched WATCH', async () => {
      for (const touched of [false, true]) {
        const cluster = createCluster()
        const client = cluster.connect(cluster.source)
        const other = cluster.connect(cluster.source)
        await client('SET', '{b}w', '0')
        await client('WATCH', '{b}w')
        await client('MULTI')
        await client('SET', '{b}w', '1')
        if (touched) await other('SET', '{b}w', 't')
        cluster.give()
        assert.strictEqual(
          await client('EXEC'),
          touched && valkey ? 'nil' : MOVED,
        )
      }
    })

    test('a client blocked on an imported slot is not redirected', async () => {
      const cluster = createCluster()
      cluster.open()
      const replica = cluster.replicaOf(cluster.target)
      for (const node of valkey
        ? [cluster.target, replica]
        : [cluster.target]) {
        const client = cluster.connect(node)
        if (node === replica) await client('READONLY')
        await client('ASKING')
        const blocked = client('XREAD', 'BLOCK', '0', 'STREAMS', '{b}s', '$')
        await new Promise(resolve => setImmediate(resolve))
        redirectBlockedClients(node.state)
        const writer = cluster.connect(cluster.target)
        await writer('ASKING')
        await writer('XADD', '{b}s', '1-1', 'f', 'v')
        assert.strictEqual(await blocked, '[[{b}s,[[1-1,[f,v]]]]]')
        await writer('ASKING')
        await writer('DEL', '{b}s')
      }
    })
  })
}
