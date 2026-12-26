import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import {
  activeProfile,
  commandFrame,
  keyInAnotherSlot,
  randomKey,
} from '../utils'
import { expectReply, rawShard, send } from './helpers'
import { RawRedisConnection, respText } from './raw-connection'

/**
 * `min-replicas-to-write` on the nodes of a cluster (#978): a master counts its
 * replicas, a replica is not concerned, and a client is redirected first.
 * tests/min-replicas-to-write.test.ts has the replies of every version.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const NOREPLICAS = '-NOREPLICAS Not enough good replicas to write.\r\n'
const READONLY = "-READONLY You can't write against a read only replica.\r\n"

const suite = `Raw TCP min-replicas-to-write in a cluster (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  const key = `min-replicas:${randomKey()}`
  let master: RawRedisConnection
  let admin: RawRedisConnection
  let replica: RawRedisConnection
  let moved: string
  let remoteKey: string
  let remotePort: number

  before(async () => {
    const ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
    const shard = await rawShard(ports, key)
    moved = `-MOVED ${clusterKeySlot(key)} 127.0.0.1:${shard.master}\r\n`
    do {
      remoteKey = keyInAnotherSlot(key, () => `min-replicas:${randomKey()}`)
      remotePort = (await rawShard(ports, remoteKey)).master
    } while (remotePort === shard.master)
    master = await RawRedisConnection.connect('127.0.0.1', shard.master)
    admin = await RawRedisConnection.connect('127.0.0.1', shard.master)
    replica = await RawRedisConnection.connect('127.0.0.1', shard.replicas[0])
  })

  beforeEach(() => requireReplicas(admin, '0'))

  after(async () => {
    try {
      if (admin) await requireReplicas(admin, '0')
      if (replica) await requireReplicas(replica, '0')
      if (admin) await send(admin, ['DEL', key])
    } finally {
      master?.close()
      admin?.close()
      replica?.close()
      await testRunner.cleanup()
    }
  })

  function requireReplicas(
    conn: RawRedisConnection,
    count: string,
  ): Promise<void> {
    return expectReply(
      conn,
      ['CONFIG', 'SET', 'min-replicas-to-write', count],
      OK,
    )
  }

  async function goodReplicas(
    conn: RawRedisConnection,
  ): Promise<string | undefined> {
    conn.write(commandFrame('INFO', 'replication'))
    return respText(await conn.readFrame()).match(
      /\r\nconnected_slaves:\d+\r\nmin_slaves_good_slaves:(\d+)\r\n/,
    )?.[1]
  }

  test('a master counts its replicas', async () => {
    await requireReplicas(master, '1')
    assert.strictEqual(await goodReplicas(master), '1')
    await expectReply(master, ['SET', key, 'v'], OK)
    await requireReplicas(master, '2')
    assert.strictEqual(await goodReplicas(master), '1')
    await expectReply(master, ['SET', key, 'x'], NOREPLICAS)
    await expectReply(master, ['GET', key], '$1\r\nv\r\n')
  })

  test('a client is redirected first, a script is not', async () => {
    const remote = `-MOVED ${clusterKeySlot(remoteKey)} 127.0.0.1:${remotePort}\r\n`
    await requireReplicas(master, '2')
    await expectReply(master, ['SET', remoteKey, 'v'], remote)
    const script = `return redis.pcall('set', '${remoteKey}', 'v')`
    await expectReply(
      master,
      ['EVAL', script, '0'],
      activeProfile === 'redis-6.2'
        ? `-@user_script: 1: ${NOREPLICAS}`
        : NOREPLICAS,
    )

    await requireReplicas(admin, '0')
    await expectReply(master, ['MULTI'], OK)
    await expectReply(master, ['SET', key, 'x'], '+QUEUED\r\n')
    await requireReplicas(admin, '2')
    await expectReply(
      master,
      ['EXEC'],
      `-EXECABORT Transaction discarded because of: ${NOREPLICAS.slice(1)}`,
    )
  })

  test('a replica answers for being one', async () => {
    await requireReplicas(replica, '1')
    assert.strictEqual(await goodReplicas(replica), '0')
    await expectReply(replica, ['SET', key, 'x'], moved)
    await expectReply(replica, ['FLUSHALL'], READONLY)
  })
})
