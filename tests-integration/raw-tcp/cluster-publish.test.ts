import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respNumber, respText } from './raw-connection'
import { expectReply, rawSlotOwner, send } from './helpers'

// #695. PUBLISH goes to every node of the cluster (redis@7.4.4
// src/pubsub.c:588-608, the same on 6.2.14 and valkey 9.0.0) while its reply
// counts the receivers of the publishing node only. Keyspace notifications,
// SPUBLISH and the PUBSUB counters do not cross nodes that way.
//
// Another node gets the message over the cluster bus, after the publisher's
// reply, so every delivery is awaited. The bus keeps the order of one node's
// messages: a PUBLISH that follows on the same node is the fence that proves
// nothing was broadcast before it.

const testRunner = new TestRunner()
const hasShardedPubSub = activeProfile !== 'redis-6.2'

const clusterSuite = `Raw TCP cluster PUBLISH (${testRunner.getBackendName()}, ${activeProfile})`
describe(clusterSuite, needsCluster, () => {
  let ports: number[]
  const connections: RawRedisConnection[] = []

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
    assert.strictEqual(ports.length, 6)
    if (process.env.TEST_BACKEND === 'real') {
      await warmUpBus()
    }
  })

  afterEach(() => {
    for (const connection of connections) {
      connection.close()
    }
    connections.length = 0
  })

  after(() => testRunner.cleanup())

  async function connect(port: number): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** A subscriber of `channels` on each of `on`, by port. */
  async function subscribeOn(
    on: readonly number[],
    ...channels: string[]
  ): Promise<Map<number, RawRedisConnection>> {
    const subscribers = new Map<number, RawRedisConnection>()
    for (const port of on) {
      const subscriber = await connect(port)
      subscriber.write(commandFrame('SUBSCRIBE', ...channels))
      for (let i = 0; i < channels.length; i++) {
        await subscriber.readRawFrame()
      }
      subscribers.set(port, subscriber)
    }
    return subscribers
  }

  /**
   * Publish until every node has heard every other one. Valkey 8.0+ closes a
   * new bus link whose first message is a PUBLISH, and loses the message
   * ("Closing link for node that sent a lightweight message ... as its first
   * message on the link"), which a cluster created moments ago runs into.
   */
  async function warmUpBus(): Promise<void> {
    const channel = `publish:${randomKey()}`
    const heard = new Set<string>()
    for (const [port, subscriber] of await subscribeOn(ports, channel)) {
      const listen = async () => {
        while (true) {
          const [, , from] = (await subscriber.readFrame()) as Buffer[]
          heard.add(`${from} to ${port}`)
        }
      }
      // Ends when afterEach closes the connection.
      listen().catch(() => {})
    }

    const pairs = ports.length * ports.length
    for (let round = 0; heard.size < pairs && round < 100; round++) {
      for (const port of ports) {
        await send(await connect(port), ['PUBLISH', channel, `${port}`])
      }
      await sleep(100)
    }
    assert.strictEqual(heard.size, pairs, [...heard].join(', '))
  }

  /**
   * The port of `key`'s master, and of that master's replicas. From CLUSTER
   * NODES: CLUSTER SLOTS leaves out a replica whose replication offset has not
   * been gossiped yet (redis@8.0.0 src/cluster.c:1405-1421).
   */
  async function shardOf(
    key: string,
  ): Promise<{ master: number; replicas: number[] }> {
    const master = (await rawSlotOwner(ports, key)).port
    const conn = await connect(ports[0])
    conn.write(commandFrame('CLUSTER', 'NODES'))
    const nodes = respText(await conn.readFrame())
      .trim()
      .split('\n')
      .map(line => {
        const [id, address, , masterId] = line.split(' ')
        return { id, port: Number(/:(\d+)@/.exec(address)?.[1]), masterId }
      })
    const owner = nodes.find(node => node.port === master)
    assert.ok(owner)
    const replicas = nodes.filter(node => node.masterId === owner.id)
    assert.strictEqual(replicas.length, 1)
    return { master, replicas: replicas.map(node => node.port) }
  }

  test('reaches the channel and pattern subscribers of every node', async () => {
    const channel = `publish:${randomKey()}`
    const pattern = `${channel}*`
    const subscribers = await subscribeOn(ports, channel)
    for (const subscriber of subscribers.values()) {
      await send(subscriber, ['PSUBSCRIBE', pattern])
    }

    const expectEverywhere = async (text: string) => {
      for (const [port, subscriber] of subscribers) {
        assert.strictEqual(
          (await subscriber.readRawFrame()).toString() +
            (await subscriber.readRawFrame()).toString(),
          commandFrame('message', channel, text).toString() +
            commandFrame('pmessage', pattern, channel, text).toString(),
          `node ${port}, ${text}`,
        )
      }
    }

    // Masters and replicas alike: a replica neither redirects nor refuses.
    for (const port of ports) {
      const publisher = await connect(port)

      await expectReply(publisher, ['PUBLISH', channel, `${port}`], ':2\r\n')
      await expectEverywhere(`${port}`)

      await expectReply(publisher, ['MULTI'], '+OK\r\n')
      const queued = ['PUBLISH', channel, `${port} multi`]
      await expectReply(publisher, queued, '+QUEUED\r\n')
      await expectReply(publisher, ['EXEC'], '*1\r\n:2\r\n')
      await expectEverywhere(`${port} multi`)

      const script = `return redis.call('PUBLISH', '${channel}', '${port} eval')`
      await expectReply(publisher, ['EVAL', script, '0'], ':2\r\n')
      await expectEverywhere(`${port} eval`)
    }
  })

  test('the reply and the PUBSUB counters are of the node asked', async () => {
    const channel = `publish:${randomKey()}`
    const [home, ...others] = ports
    const conns = new Map<number, RawRedisConnection>()
    const numpat = async (port: number) => {
      const conn = conns.get(port)!
      conn.write(commandFrame('PUBSUB', 'NUMPAT'))
      return respNumber(await conn.readFrame())
    }
    const before = new Map<number, number>()
    for (const port of ports) {
      conns.set(port, await connect(port))
      before.set(port, await numpat(port))
    }

    const subscriber = (await subscribeOn([home], channel)).get(home)!
    await send(subscriber, ['PSUBSCRIBE', `${channel}:*`])

    for (const port of ports) {
      const local = port === home ? 1 : 0
      const conn = conns.get(port)!
      await expectReply(
        conn,
        ['PUBSUB', 'NUMSUB', channel],
        `*2\r\n$${channel.length}\r\n${channel}\r\n:${local}\r\n`,
      )
      await expectReply(
        conn,
        ['PUBSUB', 'CHANNELS', channel],
        local ? commandFrame(channel) : '*0\r\n',
      )
      assert.strictEqual(await numpat(port), before.get(port)! + local)
    }

    for (const port of others) {
      await expectReply(
        conns.get(port)!,
        ['PUBLISH', channel, `${port}`],
        ':0\r\n',
      )
      assert.strictEqual(
        (await subscriber.readRawFrame()).toString(),
        commandFrame('message', channel, `${port}`).toString(),
      )
    }
  })

  test('keyspace notifications stay on their node', async () => {
    const key = `publish:${randomKey()}`
    const keyspace = `__keyspace@0__:${key}`
    const fence = `fence:${key}`
    const { master, replicas } = await shardOf(key)
    // A real replica announces the write it replicates, itself.
    const watched = ports.filter(port => !replicas.includes(port))
    const flags = new Map<RawRedisConnection, string>()

    try {
      for (const port of watched) {
        const conn = await connect(port)
        conn.write(commandFrame('CONFIG', 'GET', 'notify-keyspace-events'))
        const [, value] = (await conn.readFrame()) as Buffer[]
        flags.set(conn, value.toString())
        await expectReply(
          conn,
          ['CONFIG', 'SET', 'notify-keyspace-events', 'KEA'],
          '+OK\r\n',
        )
      }
      const subscribers = await subscribeOn(watched, keyspace, fence)

      const writer = await connect(master)
      await expectReply(writer, ['SET', key, '1'], '+OK\r\n')
      await expectReply(writer, ['PUBLISH', fence, 'end'], ':1\r\n')

      assert.strictEqual(
        (await subscribers.get(master)!.readRawFrame()).toString(),
        commandFrame('message', keyspace, 'set').toString(),
      )
      for (const [port, subscriber] of subscribers) {
        assert.strictEqual(
          (await subscriber.readRawFrame()).toString(),
          commandFrame('message', fence, 'end').toString(),
          `node ${port}`,
        )
      }
      await expectReply(writer, ['DEL', key], ':1\r\n')
    } finally {
      for (const [conn, value] of flags) {
        await send(conn, ['CONFIG', 'SET', 'notify-keyspace-events', value])
      }
    }
  })

  test(
    'SPUBLISH reaches no channel subscriber of any node',
    { skip: !hasShardedPubSub && 'SPUBLISH is from Redis 7.0' },
    async () => {
      const channel = `publish:${randomKey()}`
      const fence = `fence:${channel}`
      const { master } = await shardOf(channel)
      const subscribers = await subscribeOn(ports, channel, fence)
      const shardSubscriber = await connect(master)
      await send(shardSubscriber, ['SSUBSCRIBE', channel])

      const publisher = await connect(master)
      await expectReply(publisher, ['SPUBLISH', channel, 'shard'], ':1\r\n')
      await expectReply(publisher, ['PUBLISH', fence, 'end'], ':1\r\n')

      assert.strictEqual(
        (await shardSubscriber.readRawFrame()).toString(),
        commandFrame('smessage', channel, 'shard').toString(),
      )
      for (const [port, subscriber] of subscribers) {
        assert.strictEqual(
          (await subscriber.readRawFrame()).toString(),
          commandFrame('message', fence, 'end').toString(),
          `node ${port}`,
        )
      }
    },
  )
})
