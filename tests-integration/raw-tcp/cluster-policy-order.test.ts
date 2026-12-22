import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import {
  expectReply,
  expectReplyPrefix,
  rawShard,
  rawSlotOwner,
  send,
} from './helpers'

// #762, #765, #766. Real servers route a command before the subscribed-context
// check and before NOSUB, abort a transaction whose WATCH was redirected, and
// do not look up the keys of an EXEC whose queue holds a pub/sub command.
// tests/cluster-policy-order.test.ts has the replies that differ between
// versions, captured from real clusters of every profile.

const testRunner = new TestRunner()
const isValkey = activeProfile.startsWith('valkey')
const from70 = { skip: activeProfile === 'redis-6.2' && 'From Redis 7.0' }

const READONLY = "-READONLY You can't write against a read only replica.\r\n"
const CROSSSLOT = "-CROSSSLOT Keys in request don't hash to the same slot\r\n"
const EXECABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'

const suite = `Raw TCP cluster policy order (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]
  const connections: RawRedisConnection[] = []

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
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

  /** A key, the ports of its shard, and a key of another master. */
  async function shardKeys() {
    const local = `order:${randomKey()}`
    const { master, replicas } = await rawShard(ports, local)
    let remote = `order:${randomKey()}`
    let owner = await rawSlotOwner(ports, remote)
    while (owner.port === master) {
      remote = `order:${randomKey()}`
      owner = await rawSlotOwner(ports, remote)
    }
    return {
      local,
      remote,
      master,
      replica: replicas[0],
      other: owner.port,
      movedLocal: `-MOVED ${clusterKeySlot(local)} 127.0.0.1:${master}\r\n`,
      movedRemote: `-MOVED ${clusterKeySlot(remote)} 127.0.0.1:${owner.port}\r\n`,
    }
  }

  async function subscribed(port: number): Promise<RawRedisConnection> {
    const conn = await connect(port)
    await send(conn, ['SUBSCRIBE', `order:${randomKey()}`])
    return conn
  }

  test('a subscribed client gets the routing errors first', async () => {
    const { local, remote, master, replica, movedLocal, movedRemote } =
      await shardKeys()
    const onMaster = await subscribed(master)
    await expectReply(onMaster, ['GET', remote], movedRemote)
    await expectReply(onMaster, ['MOVE', remote, '1'], movedRemote)
    await expectReply(onMaster, ['MGET', local, remote], CROSSSLOT)
    await expectReplyPrefix(
      onMaster,
      ['GET', local],
      "-ERR Can't execute 'get'",
    )
    await expectReplyPrefix(
      onMaster,
      ['MOVE', local, '1'],
      "-ERR Can't execute 'move'",
    )
    await expectReplyPrefix(
      onMaster,
      ['SELECT', '1'],
      "-ERR Can't execute 'select'",
    )

    const onReplica = await subscribed(replica)
    await expectReply(onReplica, ['FLUSHALL'], READONLY)
    await expectReply(onReplica, ['GET', local], movedLocal)
  })

  test('MONITOR does not show a write a replica refused', from70, async () => {
    const { replica } = await shardKeys()
    const monitor = await connect(replica)
    await expectReply(monitor, ['MONITOR'], '+OK\r\n')
    const library = `order:${randomKey()}`
    const conn = await connect(replica)
    await expectReply(conn, ['FUNCTION', 'DELETE', library], READONLY)
    await send(conn, ['SUBSCRIBE', library])
    await expectReply(conn, ['FUNCTION', 'DELETE', library], READONLY)
    await send(conn, ['PING', library])

    // The replica's monitor also shows what its master sends it.
    const shown: string[] = []
    while (!shown.at(-1)?.includes('"PING"')) {
      const line = (await monitor.readRawFrame()).toString()
      if (line.includes(library)) {
        shown.push(line.replace(/^.*?\] /, ''))
      }
    }
    assert.deepStrictEqual(shown, [
      `"SUBSCRIBE" "${library}"\r\n`,
      `"PING" "${library}"\r\n`,
    ])
  })

  test('SUNSUBSCRIBE is routed before NOSUB', from70, async () => {
    const { local, remote, master, movedRemote } = await shardKeys()
    const conn = await connect(master)
    await expectReply(conn, ['SUNSUBSCRIBE', remote], movedRemote)
    await expectReply(conn, ['SUNSUBSCRIBE', local, remote], CROSSSLOT)
    await expectReply(
      conn,
      ['SUNSUBSCRIBE', local],
      activeProfile === 'valkey-8.0'
        ? "-NOSUB 'sunsubscribe' command executed not in subscribed mode\r\n"
        : `*3\r\n$12\r\nsunsubscribe\r\n$${local.length}\r\n${local}\r\n:0\r\n`,
    )
  })

  // Valkey 8.0+ refuses WATCH inside MULTI before it routes it.
  const redisOnly = { skip: isValkey && 'WATCH is no_multi on Valkey 8.0+' }
  test('a redirected WATCH aborts the transaction', redisOnly, async () => {
    const { local, remote, master, replica, movedLocal, movedRemote } =
      await shardKeys()
    const watchInMulti = async (port: number, key: string, reply: string) => {
      const conn = await connect(port)
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['WATCH', key], reply)
      return conn
    }
    for (const [port, key, reply] of [
      [master, remote, movedRemote],
      [replica, local, movedLocal],
    ] as const) {
      const conn = await watchInMulti(port, key, reply)
      await expectReply(conn, ['EXEC'], EXECABORT)
    }
    const served = await watchInMulti(
      master,
      local,
      '-ERR WATCH inside MULTI is not allowed\r\n',
    )
    await expectReply(served, ['EXEC'], '*0\r\n')
  })

  test('EXEC of a queue with PUBLISH on a slot that started to migrate', async () => {
    const { local, master, other } = await shardKeys()
    const slot = String(clusterKeySlot(local))
    const admin = await connect(master)
    const target = await connect(other)
    target.write('*2\r\n$7\r\nCLUSTER\r\n$4\r\nMYID\r\n')
    const targetId = respText(await target.readFrame())
    const channel = `order:${randomKey()}`
    const ask = `-ASK ${slot} 127.0.0.1:${other}\r\n`
    const published = [':0\r\n', '$-1\r\n']

    const exec = async (queue: string[][]) => {
      const conn = await connect(master)
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      for (const command of queue) {
        await expectReply(conn, command, '+QUEUED\r\n')
      }
      await expectReply(
        admin,
        ['CLUSTER', 'SETSLOT', slot, 'MIGRATING', targetId],
        '+OK\r\n',
      )
      return conn
    }
    const publish = ['PUBLISH', channel, 'm']
    const get = ['GET', local]
    const beforeRedis74 = ['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(
      activeProfile,
    )
    try {
      const first = await exec([publish, get])
      await expectReply(
        first,
        ['EXEC'],
        beforeRedis74 ? ask : `*2\r\n${published.join('')}`,
      )
      await expectReply(
        admin,
        ['CLUSTER', 'SETSLOT', slot, 'STABLE'],
        '+OK\r\n',
      )

      // Redis looks the keys ahead of the PUBLISH up, Valkey does not.
      const last = await exec([get, publish])
      await expectReply(
        last,
        ['EXEC'],
        isValkey ? `*2\r\n${published.toReversed().join('')}` : ask,
      )

      // The slot migrates now: a missing key is refused when it is queued,
      // on valkey 9.0 only at EXEC.
      const conn = await connect(master)
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, publish, '+QUEUED\r\n')
      if (activeProfile === 'valkey-9.0') {
        await expectReply(conn, get, '+QUEUED\r\n')
        await expectReply(conn, ['EXEC'], `*2\r\n${published.join('')}`)
      } else {
        await expectReply(conn, get, ask)
        await expectReply(conn, ['EXEC'], EXECABORT)
      }
    } finally {
      await send(admin, ['CLUSTER', 'SETSLOT', slot, 'STABLE'])
    }
  })
})
