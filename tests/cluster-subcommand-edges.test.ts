import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { ServerClock } from '../src/core/clock'
import { parseKeyspaceNotifyFlags } from '../src/state'
import { createByteCluster } from './valkey-cluster'

type Options = Parameters<typeof createByteCluster>

/** A clock a test moves on itself. */
class TestClock extends ServerClock {
  private time = 1_700_000_000_000
  override now(): number {
    return this.time
  }
  tick(ms = 1000): void {
    this.time += ms
  }
}

function open(t: TestContext, ...args: Options) {
  const cluster = createByteCluster(...args)
  t.after(() => cluster.close())
  return cluster
}

// #962, captured from cluster nodes of redis-server 6.2.14, 7.0.15 and 7.2.4.
describe('CLUSTER subcommands without arguments', () => {
  const NAMES = ['SHARDS', 'slots', 'NODES', 'Info', 'myid']
  const refused62 = (sent: string) =>
    `-ERR Unknown subcommand or wrong number of arguments for '${sent}'. Try CLUSTER HELP.\r\n`

  test('redis-6.2 has no SHARDS', async t => {
    const run = open(t, 'redis-6.2').connect()
    assert.strictEqual(await run('CLUSTER SHARDS'), refused62('SHARDS'))
    assert.strictEqual(await run('CLUSTER shards'), refused62('shards'))
    assert.strictEqual(
      await run(['EVAL', "return redis.pcall('cluster','shards')", '0']),
      refused62('shards'),
    )
  })

  test('redis-6.2 refuses an argument with the name as sent', async t => {
    const run = open(t, 'redis-6.2').connect()
    for (const name of NAMES) {
      const refused = refused62(name)
      assert.strictEqual(await run(`CLUSTER ${name} x`), refused)
      const script = `return redis.pcall('cluster','${name}','x')`
      assert.strictEqual(await run(['EVAL', script, '0']), refused)
      // The queue takes it: only the command itself refuses.
      assert.strictEqual(await run('MULTI'), '+OK\r\n')
      assert.strictEqual(await run(`CLUSTER ${name} x`), '+QUEUED\r\n')
      assert.strictEqual(await run('EXEC'), `*1\r\n${refused}`)
    }
  })

  for (const profile of [
    'redis-7.0',
    'redis-7.2',
    'redis-7.4',
    'redis-8.0',
    'valkey-8.0',
    'valkey-9.0',
  ] as const) {
    test(`${profile} has SHARDS and its own arity error`, async t => {
      const run = open(t, profile).connect()
      assert.match(await run('CLUSTER SHARDS'), /^\*1\r\n/)
      for (const name of NAMES) {
        assert.strictEqual(
          await run(`CLUSTER ${name} x`),
          `-ERR wrong number of arguments for 'cluster|${name.toLowerCase()}' command\r\n`,
        )
      }
    })
  }
})

// #966, captured from a valkey-server 9.0.0 master and its replica with
// active expiry off. `{06S}` hashes to slot 0.
describe('CLUSTER FLUSHSLOT of an expired key still stored', () => {
  function openShard(t: TestContext) {
    const clock = new TestClock()
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 1, clock })
    const [master, replica] = cluster.nodes
    return { clock, cluster, master, replica }
  }

  test('publishes del on the master and its replica', async t => {
    const { clock, cluster, master, replica } = openShard(t)
    const run = cluster.connect(master)
    await run('SET {06S}e v PX 1')
    await run('SET {06S}live v')
    await run('HSET {06S}h f v')
    await run('HPEXPIRE {06S}h 1 FIELDS 1 f')
    clock.tick(50)

    const events = [master, replica].map(({ state }) => {
      const seen: string[] = []
      state.notifyKeyspaceEvents = parseKeyspaceNotifyFlags('KEA')!
      state.pubsubBroker.psubscribe(Buffer.from('*'), ({ channel, message }) =>
        seen.push(`${channel} ${message}`),
      )
      return seen
    })
    assert.strictEqual(await run('CLUSTER FLUSHSLOT 0'), '+OK\r\n')

    const deleted = ['{06S}e', '{06S}live', '{06S}h'].flatMap(key => [
      `__keyspace@0__:${key} del`,
      `__keyevent@0__:del ${key}`,
    ])
    assert.deepStrictEqual(events, [deleted, deleted])
    for (const node of [master, replica]) {
      const client = cluster.connect(node)
      assert.match(await client('INFO stats'), /\r\nexpired_keys:0\r\n/)
      assert.strictEqual(await client('CLUSTER COUNTKEYSINSLOT 0'), ':0\r\n')
    }
  })

  test('fails EXEC only where the key was live at WATCH', async t => {
    const { clock, cluster, master, replica } = openShard(t)
    const run = cluster.connect(master)
    const watchers = [master, replica].map(node => cluster.connect(node))
    for (const watcher of watchers) await watcher('READONLY')
    const watch = () =>
      Promise.all(watchers.map(watcher => watcher('WATCH {06S}e')))

    for (const [expiredAtWatch, reply] of [
      [true, '*1\r\n+PONG\r\n'],
      [false, '*-1\r\n'],
    ] as const) {
      await run('SET {06S}e v PX 1')
      if (!expiredAtWatch) await watch()
      clock.tick(50)
      if (expiredAtWatch) await watch()
      assert.strictEqual(await run('CLUSTER FLUSHSLOT 0'), '+OK\r\n')
      for (const watcher of watchers) {
        await watcher('MULTI')
        await watcher('PING')
        assert.strictEqual(await watcher('EXEC'), reply)
      }
    }
  })
})

// #954, captured from a valkey-server 9.0.0 replica.
describe('CLUSTER REPLICATE NO ONE and the RDB file', () => {
  for (const [save, saves] of [
    ['3600 1', true],
    ['', false],
  ] as const) {
    test(`save "${save}": ${saves ? 'saves the empty dataset' : 'leaves the file'}`, async t => {
      const clock = new TestClock()
      const cluster = open(t, 'valkey-9.0', {
        replicasPerMaster: 1,
        enableDebugCommand: 'yes',
        clock,
      })
      const [master, run] = cluster.nodes.map(node => cluster.connect(node))
      await run(['CONFIG', 'SET', 'save', save])
      await master('SET k v')
      assert.strictEqual(await run('SAVE'), '+OK\r\n')

      const lastSave = async () =>
        Number((await run('LASTSAVE')).slice(1).trim())
      const before = await lastSave()
      clock.tick()
      assert.strictEqual(await run('CLUSTER REPLICATE NO ONE'), '+OK\r\n')
      const after = await lastSave()
      assert.strictEqual(after, saves ? before + 1 : before)
      assert.strictEqual(await run('DBSIZE'), ':0\r\n')

      // Now a master, which it leaves alone.
      clock.tick()
      assert.strictEqual(await run('CLUSTER REPLICATE NO ONE'), '+OK\r\n')
      assert.strictEqual(await lastSave(), after)

      assert.strictEqual(await run('DEBUG RELOAD NOSAVE'), '+OK\r\n')
      assert.strictEqual(await run('DBSIZE'), saves ? ':0\r\n' : ':1\r\n')
    })
  }
})
