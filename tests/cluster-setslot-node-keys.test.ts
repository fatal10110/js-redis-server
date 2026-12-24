import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { createByteCluster, type ByteClient } from './valkey-cluster'

// What becomes of the keys the old owner still holds when CLUSTER SETSLOT NODE
// reaches the new owner only (#884). Every reply was captured from real
// clusters of three masters and a replica (redis 6.2.14, 7.0.15, 7.2.4, 7.4.4,
// 8.0.0, valkey 8.0.0, 9.0.0; the blocked XREADGROUP on 7.2.17, as 7.2.4
// crashes there). `{b}...` hashes to slot 3300 (master-0), `{c}` to 7365
// (master-0).

const profiles = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const
type Profile = (typeof profiles)[number]

/** Before 7.2 the keys go without a trace, and the replicas keep them. */
const silent = (profile: Profile) =>
  profile === 'redis-6.2' || profile === 'redis-7.0'

const moved = '-MOVED 3300 127.0.0.1:7001\r\n'
const toB = 'CLUSTER SETSLOT 3300 NODE master-1'
const toA = 'CLUSTER SETSLOT 3300 NODE master-0'
const importing = 'CLUSTER SETSLOT 3300 IMPORTING master-0'

const open: { close(): void }[] = []

afterEach(() => {
  while (open.length > 0) open.pop()?.close()
})

function createCluster(profile: Profile, databasesPerNode?: number) {
  const cluster = createByteCluster(profile, {
    masters: 2,
    replicasPerMaster: 1,
    ...(databasesPerNode && { databasesPerNode }),
  })
  open.push(cluster)
  const node = (id: string) => {
    const found = cluster.nodes.find(candidate => candidate.id === id)
    assert.ok(found)
    return found
  }
  const [a, b, replica] = ['master-0', 'master-1', 'replica-0-master-0'].map(
    node,
  )
  return { ...cluster, a, b, replica }
}

/** Lets every node take the turns it has waiting. */
async function settle(): Promise<void> {
  for (let i = 0; i < 5; i++) await nextLoop()
}

async function send(client: ByteClient, ...commands: string[]) {
  for (const command of commands) {
    assert.doesNotMatch(await client(command), /^-/, command)
  }
}

/** The slot goes to `b`, which alone is told. */
async function giveAway({ b, connect }: ReturnType<typeof createCluster>) {
  await send(connect(b), importing, toB)
  await settle()
}

for (const profile of profiles) {
  describe(`${profile}: SETSLOT NODE on the target alone (#884)`, () => {
    test('the old owner deletes its keys of the slot', async () => {
      const cluster = createCluster(profile)
      const { a, replica, connect } = cluster
      const client = connect(a)
      await send(client, 'SET {b}k v', 'RPUSH {b}l v', 'SET {c}k v')
      await settle()
      await giveAway(cluster)

      assert.strictEqual(await client('CLUSTER COUNTKEYSINSLOT 3300'), ':0\r\n')
      assert.strictEqual(await client('DBSIZE'), ':1\r\n')
      assert.strictEqual(await client('GET {c}k'), '$1\r\nv\r\n')
      const onReplica = connect(replica)
      assert.strictEqual(
        await onReplica('CLUSTER COUNTKEYSINSLOT 3300'),
        silent(profile) ? ':2\r\n' : ':0\r\n',
      )
      assert.strictEqual(
        await onReplica('DBSIZE'),
        silent(profile) ? ':3\r\n' : ':1\r\n',
      )
    })

    test('only its replica announces them', async () => {
      const cluster = createCluster(profile)
      const { a, replica, connect } = cluster
      await send(connect(a), 'SET {b}k v')
      await settle()
      const subscribers = []
      for (const node of [a, replica]) {
        await send(connect(node), 'CONFIG SET notify-keyspace-events KEA')
        const subscriber = connect(node)
        await send(subscriber, 'PSUBSCRIBE __key*')
        subscriber.pushes()
        subscribers.push(subscriber)
      }
      await giveAway(cluster)

      const [onSource, onReplica] = subscribers
      assert.strictEqual(onSource.pushes(), '')
      assert.strictEqual(
        onReplica.pushes(),
        silent(profile)
          ? ''
          : '*4\r\n$8\r\npmessage\r\n$6\r\n__key*\r\n$19\r\n__keyspace@0__:{b}k\r\n$3\r\ndel\r\n' +
              '*4\r\n$8\r\npmessage\r\n$6\r\n__key*\r\n$18\r\n__keyevent@0__:del\r\n$4\r\n{b}k\r\n',
      )
    })

    test('WATCH and client-side caching', async () => {
      const cluster = createCluster(profile)
      const { a, replica, connect } = cluster
      await send(connect(a), 'SET {b}k v')
      await settle()
      const watch = async (node: typeof a, key: string) => {
        const client = connect(node)
        await send(client, 'READONLY', `WATCH ${key}`, 'MULTI', 'PING')
        return client
      }
      const onSource = await watch(a, '{b}k')
      const onReplica = await watch(replica, '{b}k')
      const missing = await watch(a, '{b}missing')
      const tracking = connect(a)
      await send(tracking, 'HELLO 3', 'CLIENT TRACKING ON', 'GET {b}k')
      await giveAway(cluster)

      const pong = '*1\r\n+PONG\r\n'
      const expected = silent(profile) ? pong : '*-1\r\n'
      assert.strictEqual(await onSource('EXEC'), expected)
      assert.strictEqual(await onReplica('EXEC'), expected)
      assert.strictEqual(await missing('EXEC'), pong)
      assert.strictEqual(
        tracking.pushes(),
        silent(profile)
          ? ''
          : '>2\r\n$10\r\ninvalidate\r\n*1\r\n$4\r\n{b}k\r\n',
      )
    })

    test('clients blocked on its streams', async () => {
      const cluster = createCluster(profile)
      const { a, connect } = cluster
      await send(
        connect(a),
        'XGROUP CREATE {b}s g $ MKSTREAM',
        'XGROUP CREATE {b}s2 g $ MKSTREAM',
      )
      const replies: Record<string, string> = {}
      const commands = [
        'XREADGROUP GROUP g c BLOCK 0 STREAMS {b}s >',
        'XREADGROUP GROUP g c BLOCK 0 STREAMS {b}s {b}s2 > >',
        'XREAD BLOCK 0 STREAMS {b}s $',
        'BLPOP {b}l 0',
      ]
      const clients = commands.map(command => {
        const client = connect(a)
        void client(command).then(reply => (replies[command] = reply))
        return client
      })
      await settle()
      assert.deepStrictEqual(replies, {})
      await giveAway(cluster)

      const group =
        profile === 'redis-7.0'
          ? '-UNBLOCKED the stream key no longer exists\r\n'
          : moved
      assert.deepStrictEqual(
        commands.map(command => replies[command]),
        [group, group, moved, moved],
      )
      for (const client of clients) {
        assert.strictEqual(await client('PING'), '+PONG\r\n')
      }
    })
  })
}

test('valkey-9.0: the keys of every database (#884)', async () => {
  const cluster = createCluster('valkey-9.0', 4)
  const { a, replica, connect } = cluster
  const clients = []
  for (const database of [0, 1, 2]) {
    const client = connect(a)
    await send(client, `SELECT ${database}`, 'SET {b}k v', 'SET {c}k v')
    clients.push(client)
  }
  const watcher = connect(a)
  await send(watcher, 'SELECT 1', 'WATCH {b}k', 'MULTI', 'PING')
  await settle()
  await giveAway(cluster)

  assert.strictEqual(await watcher('EXEC'), '*-1\r\n')
  for (const [database, client] of clients.entries()) {
    assert.strictEqual(await client('DBSIZE'), ':1\r\n')
    const onReplica = connect(replica)
    await send(onReplica, `SELECT ${database}`)
    assert.strictEqual(await onReplica('DBSIZE'), ':1\r\n')
  }
})

test('a slot that is back by the end of EXEC keeps its keys', async () => {
  const { a, b, connect } = createCluster('redis-8.0')
  const client = connect(a)
  await send(client, 'SET {b}k v')
  await send(connect(b), importing, 'MULTI', toB, toA, 'EXEC')
  await settle()
  assert.strictEqual(await client('GET {b}k'), '$1\r\nv\r\n')
})

test('the source, told next, is not refused for keys it has lost', async () => {
  const cluster = createCluster('redis-8.0')
  const { a, b, connect } = cluster
  await send(connect(a), 'SET {b}k v')
  await send(connect(b), importing)
  await send(connect(a), 'CLUSTER SETSLOT 3300 MIGRATING master-1')
  await send(connect(b), toB)
  // No wait: the deletion is ahead of the next command the source gets.
  const client = connect(a)
  assert.strictEqual(await client(toB), '+OK\r\n')
  assert.strictEqual(await client('CLUSTER COUNTKEYSINSLOT 3300'), ':0\r\n')
  assert.strictEqual(await connect(b)('SET {b}k new'), '+OK\r\n')
})
