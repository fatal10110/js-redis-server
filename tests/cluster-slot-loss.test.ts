import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { createByteCluster, type ByteClient } from './valkey-cluster'

// What the clients of a slot see when it leaves their node (#846, #850).
// Every reply was captured from real clusters of three masters and a replica
// (redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0, valkey 8.0.0, 9.0.0). `b` and
// `{b}...` hash to slot 3300 (master-0), `a` to 15495 (master-1), `{c}` to
// 7365 (master-0).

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
// 6.2 has no shard channels.
const shardProfiles = profiles.slice(1)

const moved = '-MOVED 3300 127.0.0.1:7001\r\n'
const toB = 'CLUSTER SETSLOT 3300 NODE master-1'
const toA = 'CLUSTER SETSLOT 3300 NODE master-0'
const sunsubscribed = (channel: string, left: number, type = '*') =>
  `${type}3\r\n$12\r\nsunsubscribe\r\n$${channel.length}\r\n${channel}\r\n:${left}\r\n`

const open: { close(): void }[] = []

afterEach(() => {
  while (open.length > 0) open.pop()?.close()
})

function createCluster(profile: Profile) {
  const cluster = createByteCluster(profile, {
    masters: 2,
    replicasPerMaster: 1,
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

/** Sends a command that blocks; `reply()` is null while it still does. */
async function block(client: ByteClient, command: string) {
  let reply: string | null = null
  void client(command).then(value => (reply = value))
  await settle()
  assert.strictEqual(reply, null, command)
  return async () => {
    await settle()
    return reply
  }
}

describe('a client blocked on a key whose slot leaves the node (#846)', () => {
  for (const profile of profiles) {
    for (const asked of ['a', 'b'] as const) {
      test(`${profile}: MOVED after SETSLOT NODE on ${asked === 'a' ? 'the source' : 'the target'}`, async () => {
        const cluster = createCluster(profile)
        const { a, b, replica, connect } = cluster
        const commands = [
          'BLPOP {b}l 0',
          'BLPOP {b}l {b}l2 0',
          'BRPOP {b}l 0',
          'BLMOVE {b}l {b}l2 LEFT LEFT 0',
          'BRPOPLPUSH {b}l {b}l2 0',
          'BZPOPMIN {b}z 0',
          'XREAD BLOCK 0 STREAMS {b}s $',
          ...(profile === 'redis-6.2' ? [] : ['BLMPOP 0 1 {b}l LEFT']),
        ]
        const blocked = []
        for (const command of commands) {
          const client = connect(a)
          blocked.push({
            client,
            command,
            reply: await block(client, command),
          })
        }
        const reader = connect(replica)
        assert.strictEqual(await reader('READONLY'), '+OK\r\n')
        blocked.push({
          client: reader,
          command: 'XREAD on the replica',
          reply: await block(reader, 'XREAD BLOCK 0 STREAMS {b}s $'),
        })
        const others = [
          await block(connect(a), 'BLPOP {c}l 0'),
          await block(connect(a), 'WAIT 5 0'),
          await block(connect(b), 'BLPOP a 0'),
        ]

        await connect(b)('CLUSTER SETSLOT 3300 IMPORTING master-0')
        await connect(a)('CLUSTER SETSLOT 3300 MIGRATING master-1')
        for (const { command, reply } of blocked) {
          assert.strictEqual(await reply(), null, command)
        }

        assert.strictEqual(await connect(asked === 'a' ? a : b)(toB), '+OK\r\n')
        for (const { client, command, reply } of blocked) {
          assert.strictEqual(await reply(), moved, command)
          assert.strictEqual(await client('PING'), '+PONG\r\n')
        }
        for (const reply of others) {
          assert.strictEqual(await reply(), null)
        }
      })
    }

    test(`${profile}: how INFO counts it`, async () => {
      const { a, connect } = createCluster(profile)
      const reply = await block(connect(a), 'BZPOPMIN {b}z 0')
      const client = connect(a)
      await client(toB)
      assert.strictEqual(await reply(), moved)
      assert.match(await client('INFO errorstats'), /_MOVED:count=1\r\n/)
      const failed = profile === 'redis-6.2' || profile === 'redis-7.0' ? 0 : 1
      assert.match(
        await client('INFO commandstats'),
        profile === 'valkey-9.0'
          ? /_bzpopmin:calls=1,.*,rejected_calls=1,failed_calls=0\r\n/
          : new RegExp(
              `_bzpopmin:calls=1,.*,rejected_calls=0,failed_calls=${failed}\r\n`,
            ),
      )
    })
  }

  test('a slot that is back by the end of EXEC redirects nobody', async () => {
    const { a, replica, connect } = createCluster('redis-8.0')
    const reply = await block(connect(a), 'BLPOP {b}l 0')
    const reader = connect(replica)
    await reader('READONLY')
    const read = await block(reader, 'XREAD BLOCK 0 STREAMS {b}s $')
    const subscriber = connect(a)
    await subscriber('SSUBSCRIBE {b}1')
    const client = connect(a)
    await client('MULTI')
    await client(toB)
    await client(toA)
    assert.strictEqual(await client('EXEC'), '*2\r\n+OK\r\n+OK\r\n')
    assert.strictEqual(await reply(), null)
    assert.strictEqual(await read(), null)
    // But the node that ran it has unsubscribed its shard subscribers.
    assert.strictEqual(subscriber.pushes(), sunsubscribed('{b}1', 0))
    await client('RPUSH {b}l v')
    assert.strictEqual(await reply(), '*2\r\n$4\r\n{b}l\r\n$1\r\nv\r\n')
  })

  test('an importing node keeps its ASKING client until the slot is closed', async () => {
    const { a, b, connect } = createCluster('redis-8.0')
    const client = connect(b)
    await client('CLUSTER SETSLOT 3300 IMPORTING master-0')
    const asking = connect(b)
    await asking('ASKING')
    const reply = await block(asking, 'BLPOP {b}l 0')
    await connect(a)('CLUSTER SETSLOT 3300 MIGRATING master-1')
    assert.strictEqual(await reply(), null)
    await client('CLUSTER SETSLOT 3300 STABLE')
    assert.strictEqual(await reply(), '-MOVED 3300 127.0.0.1:7000\r\n')
  })

  test('valkey-9.0: REPLICATE NO ONE moves the readers of the replica to its old master', async () => {
    const { replica, connect } = createCluster('valkey-9.0')
    const reader = connect(replica)
    await reader('READONLY')
    const reply = await block(reader, 'XREAD BLOCK 0 STREAMS {b}s $')
    assert.strictEqual(
      await connect(replica)('CLUSTER REPLICATE NO ONE'),
      '+OK\r\n',
    )
    assert.strictEqual(await reply(), '-MOVED 3300 127.0.0.1:7000\r\n')
    assert.strictEqual(await reader('PING'), '+PONG\r\n')
  })
})

describe('shard subscribers of a slot that leaves the node (#850)', () => {
  for (const profile of shardProfiles) {
    for (const asked of ['a', 'b'] as const) {
      test(`${profile}: sunsubscribe after SETSLOT NODE on ${asked === 'a' ? 'the source' : 'the target'}`, async () => {
        const { a, b, replica, connect } = createCluster(profile)
        const both = connect(a)
        await both('SSUBSCRIBE {b}1 {b}2')
        await both('SSUBSCRIBE {c}')
        await both('SUBSCRIBE {b}1')
        const only = connect(a)
        await only('SSUBSCRIBE {b}1')
        const resp3 = connect(a)
        await resp3('HELLO 3')
        await resp3('SSUBSCRIBE {b}1')
        const onReplica = connect(replica)
        await onReplica('SSUBSCRIBE {b}1')
        const clients = [both, only, resp3, onReplica]
        for (const client of clients) client.pushes()

        await connect(b)('CLUSTER SETSLOT 3300 IMPORTING master-0')
        await connect(a)('CLUSTER SETSLOT 3300 MIGRATING master-1')
        await settle()
        for (const client of clients) assert.strictEqual(client.pushes(), '')

        await connect(asked === 'a' ? a : b)(toB)
        await settle()
        // Real servers send the channels in the order of a hash table.
        const frames = both.pushes()
        assert.ok(
          frames === sunsubscribed('{b}1', 2) + sunsubscribed('{b}2', 1) ||
            frames === sunsubscribed('{b}2', 2) + sunsubscribed('{b}1', 1),
          frames,
        )
        assert.strictEqual(only.pushes(), sunsubscribed('{b}1', 0))
        assert.strictEqual(resp3.pushes(), sunsubscribed('{b}1', 0, '>'))
        assert.strictEqual(onReplica.pushes(), sunsubscribed('{b}1', 0))

        // Out of subscribed mode, and the other subscriptions still there.
        assert.strictEqual(await only('GET b'), moved)
        assert.match(await both('GET {c}'), /^-ERR Can't execute 'get'/)
        const client = connect(a)
        assert.strictEqual(
          await client('PUBSUB SHARDCHANNELS'),
          '*1\r\n$3\r\n{c}\r\n',
        )
        assert.strictEqual(await client('SPUBLISH {c} x'), ':1\r\n')
        assert.strictEqual(await client('PUBLISH {b}1 x'), ':1\r\n')

        // Telling the other node too changes nothing.
        both.pushes()
        await connect(asked === 'a' ? b : a)(toB)
        await settle()
        for (const each of clients) assert.strictEqual(each.pushes(), '')
      })
    }

    test(`${profile}: a queued SPUBLISH finds nobody`, async () => {
      const { a, connect } = createCluster(profile)
      const subscriber = connect(a)
      await subscriber('SSUBSCRIBE {b}1')
      const client = connect(a)
      await client('MULTI')
      await client(toB)
      await client('SPUBLISH {b}1 x')
      assert.strictEqual(await client('EXEC'), '*2\r\n+OK\r\n:0\r\n')
      assert.strictEqual(subscriber.pushes(), sunsubscribed('{b}1', 0))
    })
  }

  for (const [profile, replyFirst] of [
    ['redis-7.0', false],
    ['redis-7.2', true],
    ['redis-8.0', true],
    ['valkey-9.0', true],
  ] as const) {
    test(`${profile}: a RESP3 subscriber gives the slot away itself`, async () => {
      const { a, connect } = createCluster(profile)
      const client = connect(a)
      await client('HELLO 3')
      await client('SSUBSCRIBE {b}1')
      // `pushes()` holds what went out before the reply, if anything did.
      const session = client.session
      const { afterReply } =
        (
          await session.execute(Buffer.from('CLUSTER'), [
            ...toB
              .split(' ')
              .slice(1)
              .map(word => Buffer.from(word)),
          ])
        ).options ?? {}
      const push = sunsubscribed('{b}1', 0, '>')
      assert.strictEqual(client.pushes(), replyFirst ? '' : push)
      afterReply?.()
      assert.strictEqual(client.pushes(), replyFirst ? push : '')
    })
  }

  for (const [profile, left] of [
    ['redis-7.0', 1],
    ['redis-7.2', 0],
    ['redis-8.0', 0],
    ['valkey-9.0', 0],
  ] as const) {
    test(`${profile}: a subscriber of the importing node`, async () => {
      const { b, connect } = createCluster(profile)
      const client = connect(b)
      await client('CLUSTER SETSLOT 3300 IMPORTING master-0')
      const subscriber = connect(b)
      await subscriber('ASKING')
      assert.strictEqual(
        await subscriber('SSUBSCRIBE {b}1'),
        '*3\r\n$10\r\nssubscribe\r\n$4\r\n{b}1\r\n:1\r\n',
      )
      await client(toB)
      assert.strictEqual(
        subscriber.pushes(),
        left ? '' : sunsubscribed('{b}1', 0),
      )
      assert.strictEqual(await client('SPUBLISH {b}1 x'), `:${left}\r\n`)
    })
  }

  for (const left of [0, 1]) {
    test(`a RESP3 subscriber in MULTI stays there, ${left} channels left`, async () => {
      const { a, connect } = createCluster('redis-8.0')
      const client = connect(a)
      await client('HELLO 3')
      await client('SSUBSCRIBE {b}1')
      if (left) await client('SSUBSCRIBE {c}')
      await client('MULTI')
      await connect(a)(toB)
      assert.strictEqual(client.pushes(), sunsubscribed('{b}1', left, '>'))
      assert.strictEqual(await client('PING'), '+QUEUED\r\n')
      assert.strictEqual(await client('EXEC'), '*1\r\n+PONG\r\n')
    })
  }

  test('valkey-9.0: REPLICATE NO ONE keeps them, until the slot moves', async () => {
    const { a, replica, connect } = createCluster('valkey-9.0')
    const subscriber = connect(replica)
    await subscriber('SSUBSCRIBE {b}1')
    await connect(replica)('CLUSTER REPLICATE NO ONE')
    await settle()
    assert.strictEqual(subscriber.pushes(), '')
    await connect(a)(toB)
    await settle()
    assert.strictEqual(subscriber.pushes(), sunsubscribed('{b}1', 0))
  })
})
