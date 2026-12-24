import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { ServerClock } from '../src/core/clock'
import { CLUSTER_HELP } from '../tests-integration/raw-tcp/cluster-help-fixture'
import { createByteCluster } from './valkey-cluster'

// #923: CLUSTER HELP, REPLICAS / SLAVES, COUNT-FAILURE-REPORTS and LINKS, as
// clusters of redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
// valkey-server 8.0.0, 9.0.0 answer them.

type ProfileName = keyof typeof CLUSTER_HELP
const PROFILES = Object.keys(CLUSTER_HELP) as ProfileName[]
const NOW = Date.UTC(2030, 0, 1)
const stoppedClock = (now = NOW) =>
  Object.assign(new ServerClock(), { now: () => now })

/** Up to 7.2 the nodes also gossip to a node about itself. */
const hearsOfItself = (profile: ProfileName) =>
  ['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(profile)

function open(t: TestContext, ...args: Parameters<typeof createByteCluster>) {
  const cluster = createByteCluster(...args)
  t.after(() => cluster.close())
  return cluster
}

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`
const statuses = (lines: readonly string[]) =>
  `*${lines.length}\r\n${lines.map(line => `+${line}\r\n`).join('')}`

/** What a wrong argument count gets: 6.2 echoes the name as sent. */
const arityError = (profile: ProfileName, sent: string) =>
  profile === 'redis-6.2'
    ? `-ERR Unknown subcommand or wrong number of arguments for '${sent}'. Try CLUSTER HELP.\r\n`
    : `-ERR wrong number of arguments for 'cluster|${sent.toLowerCase()}' command\r\n`

for (const profile of PROFILES) {
  describe(`CLUSTER node queries (${profile})`, () => {
    test('HELP', async t => {
      const run = open(t, profile).connect()
      const help = statuses(CLUSTER_HELP[profile])
      assert.strictEqual(await run('CLUSTER HELP'), help)
      assert.strictEqual(
        await run(['EVAL', "return redis.pcall('cluster', 'help')", '0']),
        help,
      )
      await run('HELLO 3')
      assert.strictEqual(await run('cluster help'), help)
    })

    test('REPLICAS and SLAVES list the CLUSTER NODES lines', async t => {
      const cluster = open(t, profile, {
        masters: 2,
        replicasPerMaster: 2,
        clock: stoppedClock(),
      })
      const [first, second] = cluster.nodes
      const replicas = cluster.topology.nodes.filter(
        node => node.masterId === first.id,
      )
      assert.strictEqual(replicas.length, 2)
      const line = (node: (typeof replicas)[number], myself: boolean) => {
        const seen = myself ? 'myself,slave' : 'slave'
        const pong = myself && !hearsOfItself(profile) ? 0 : NOW
        return `${node.id} ${node.host}:${node.port}@${node.port + 10000} ${seen} ${first.id} 0 ${pong} 1 connected`
      }

      const onSecond = cluster.connect(second)
      const expected = `*2\r\n${replicas.map(node => bulk(line(node, false))).join('')}`
      for (const name of ['REPLICAS', 'SLAVES', 'replicas']) {
        assert.strictEqual(
          await onSecond(`CLUSTER ${name} ${first.id}`),
          expected,
        )
      }
      const nodes = await onSecond('CLUSTER NODES')
      for (const node of replicas) {
        assert.ok(nodes.includes(`\n${line(node, false)}\n`), nodes)
      }

      const own = cluster.nodes.find(({ id }) => id === replicas[0].id)
      const onReplica = cluster.connect(own)
      assert.strictEqual(
        await onReplica(`CLUSTER REPLICAS ${first.id}`),
        `*2\r\n${bulk(line(replicas[0], true))}${bulk(line(replicas[1], false))}`,
      )
      const seenByReplica = await onReplica('CLUSTER NODES')
      assert.ok(
        seenByReplica.includes(`${line(replicas[0], true)}\n`),
        seenByReplica,
      )

      assert.strictEqual(
        await onSecond(`CLUSTER REPLICAS ${replicas[0].id}`),
        '-ERR The specified node is not a master\r\n',
      )
    })

    test("a node's own pong time is in whole seconds, or 0", async t => {
      const ownPong = async (nodes: { masters: number }) => {
        const clock = stoppedClock(NOW + 678)
        const run = open(t, profile, { ...nodes, clock }).connect()
        const reply = await run('CLUSTER NODES')
        return / myself,master - 0 (\d+) /.exec(reply)?.[1]
      }
      assert.strictEqual(
        await ownPong({ masters: 3 }),
        hearsOfItself(profile) ? `${NOW}` : '0',
      )
      // Two nodes have no third one to gossip about.
      assert.strictEqual(await ownPong({ masters: 2 }), '0')
      assert.strictEqual(await ownPong({ masters: 1 }), '0')
    })

    test('a master without replicas has none', async t => {
      const cluster = open(t, profile)
      const [{ id }] = cluster.nodes
      const run = cluster.connect()
      assert.strictEqual(await run(`CLUSTER REPLICAS ${id}`), '*0\r\n')
      assert.strictEqual(await run(`CLUSTER SLAVES ${id}`), '*0\r\n')
    })

    test('COUNT-FAILURE-REPORTS is 0 for every known node', async t => {
      const cluster = open(t, profile, { replicasPerMaster: 1 })
      const run = cluster.connect()
      for (const { id } of cluster.nodes) {
        assert.strictEqual(
          await run(`CLUSTER COUNT-FAILURE-REPORTS ${id}`),
          ':0\r\n',
        )
      }
    })

    test('an unknown node', async t => {
      const cluster = open(t, profile)
      const [{ id }] = cluster.nodes
      const run = cluster.connect()
      for (const name of ['REPLICAS', 'SLAVES', 'COUNT-FAILURE-REPORTS']) {
        for (const [node, echoed] of [
          ['x', 'x'],
          ['', ''],
          [id.toUpperCase(), id.toUpperCase()],
          [id.slice(0, 39), id.slice(0, 39)],
          ['a\0b', 'a'],
          ['a\r\nb', 'a  b'],
        ]) {
          assert.strictEqual(
            await run(['CLUSTER', name, node]),
            `-ERR Unknown node ${echoed}\r\n`,
          )
        }
        // 6.2 looks up the first 40 bytes, whatever follows them.
        const found = name === 'COUNT-FAILURE-REPORTS' ? ':0\r\n' : '*0\r\n'
        assert.strictEqual(
          await run(`CLUSTER ${name} ${id}x`),
          profile === 'redis-6.2' ? found : `-ERR Unknown node ${id}x\r\n`,
        )
      }
    })

    test('a wrong argument count', async t => {
      const run = open(t, profile).connect()
      for (const [name, ...args] of [
        ['HELP', 'x'],
        ['Help', 'x'],
        ['LINKS', 'x'],
        ['REPLICAS'],
        ['REPLICAS', 'a', 'b'],
        ['Slaves'],
        ['SLAVES', 'a', 'b'],
        ['COUNT-FAILURE-REPORTS'],
        ['COUNT-FAILURE-REPORTS', 'a', 'b'],
      ]) {
        assert.strictEqual(
          await run(['CLUSTER', name, ...args]),
          arityError(profile, name),
        )
      }
    })

    test('in MULTI and in a script', async t => {
      const run = open(t, profile).connect()
      const links =
        profile === 'redis-6.2' ? arityError(profile, 'LINKS') : '*0\r\n'
      await run('MULTI')
      assert.strictEqual(await run('CLUSTER LINKS'), '+QUEUED\r\n')
      assert.strictEqual(await run('CLUSTER REPLICAS x'), '+QUEUED\r\n')
      assert.strictEqual(
        await run('EXEC'),
        `*2\r\n${links}-ERR Unknown node x\r\n`,
      )
      assert.strictEqual(
        await run(['EVAL', "return redis.pcall('CLUSTER', 'LINKS')", '0']),
        links,
      )
    })

    test('LINKS', async t => {
      const cluster = open(t, profile, {
        replicasPerMaster: 2,
        clock: stoppedClock(),
      })
      const run = cluster.connect()
      if (profile === 'redis-6.2') {
        assert.strictEqual(
          await run('CLUSTER links'),
          arityError(profile, 'links'),
        )
        return
      }

      // A pair per peer, none for the node itself. 7.0 reports the bytes of an
      // empty buffer, later versions the memory of an empty queue.
      const size = profile === 'redis-7.0' ? 0 : 48
      const [, ...peers] = cluster.nodes
      const reply = (map: string) =>
        `*4\r\n${peers
          .flatMap(({ id }) =>
            ['to', 'from'].map(
              direction =>
                `${map}\r\n${bulk('direction')}${bulk(direction)}` +
                `${bulk('node')}${bulk(id)}${bulk('create-time')}:${NOW}\r\n` +
                `${bulk('events')}${bulk('r')}` +
                `${bulk('send-buffer-allocated')}:${size}\r\n` +
                `${bulk('send-buffer-used')}:${size}\r\n`,
            ),
          )
          .join('')}`
      assert.strictEqual(await run('CLUSTER LINKS'), reply('*12'))
      await run('HELLO 3')
      assert.strictEqual(await run('CLUSTER LINKS'), reply('%6'))
    })
  })
}

describe('CLUSTER HELP between the profiles', () => {
  // Captured from redis-server 8.2.0, 8.4.0 and valkey-server 8.1.0.
  test('Redis 8.2 adds SLOT-STATS, 8.4 MIGRATION', async t => {
    const slotStats = [...CLUSTER_HELP['redis-8.0']]
    slotStats.splice(
      slotStats.indexOf('SHARDS'),
      0,
      'SLOT-STATS',
      '    Return an array of slot usage statistics for slots assigned to the current node.',
    )
    const migration = [...slotStats]
    migration.splice(
      -2,
      0,
      'MIGRATION IMPORT <start-slot end-slot [start-slot end-slot ...]> |',
      '          STATUS [ID <task-id> | ALL] | CANCEL [ID <task-id> | ALL]',
      '    Start, monitor and cancel slot migration.',
    )
    for (const [flavor, version, lines] of [
      ['redis', '8.2.0', slotStats],
      ['redis', '8.4.0', migration],
      ['valkey', '8.1.0', CLUSTER_HELP['valkey-8.0']],
    ] as const) {
      const run = open(t, { flavor, version }).connect()
      assert.strictEqual(await run('CLUSTER HELP'), statuses(lines))
    }
  })
})
