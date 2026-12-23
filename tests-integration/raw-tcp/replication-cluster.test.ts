import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { expectReply, rawShard } from './helpers'
import { RawRedisConnection, respText } from './raw-connection'

// ROLE, INFO replication and WAIT on the nodes of a cluster (#120, #340).
// tests/replication-commands.test.ts has the replies that differ between
// versions, captured from real servers.

const testRunner = new TestRunner()
const suite = `Raw TCP cluster replication (${testRunner.getBackendName()}, ${activeProfile})`

describe(suite, needsCluster, () => {
  const key = `replication:${randomKey()}`
  let master: RawRedisConnection
  let replica: RawRedisConnection
  let masterPort: number
  let replicaPort: number

  before(async () => {
    const ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
    const shard = await rawShard(ports, key)
    masterPort = shard.master
    replicaPort = shard.replicas[0]
    master = await RawRedisConnection.connect('127.0.0.1', masterPort)
    replica = await RawRedisConnection.connect('127.0.0.1', replicaPort)
  })

  after(async () => {
    master?.close()
    replica?.close()
    await testRunner.cleanup()
  })

  async function raw(
    conn: RawRedisConnection,
    ...args: string[]
  ): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  async function info(conn: RawRedisConnection): Promise<Map<string, string>> {
    conn.write(commandFrame('INFO', 'replication'))
    const lines = respText(await conn.readFrame()).split('\r\n')
    return new Map(
      lines
        .filter(line => line.includes(':'))
        .map(line => {
          const colon = line.indexOf(':')
          return [line.slice(0, colon), line.slice(colon + 1)]
        }),
    )
  }

  test('ROLE names the master, and the replica', async () => {
    await eventually(async () => {
      assert.match(
        await raw(replica, 'ROLE'),
        new RegExp(
          `^\\*5\\r\\n\\$5\\r\\nslave\\r\\n\\$9\\r\\n127\\.0\\.0\\.1\\r\\n:${masterPort}\\r\\n\\$9\\r\\nconnected\\r\\n:\\d+\\r\\n$`,
        ),
      )
    })
    await eventually(async () => {
      assert.match(
        await raw(master, 'ROLE'),
        new RegExp(
          `^\\*3\\r\\n\\$6\\r\\nmaster\\r\\n:\\d+\\r\\n\\*1\\r\\n\\*3\\r\\n\\$9\\r\\n127\\.0\\.0\\.1\\r\\n\\$${String(replicaPort).length}\\r\\n${replicaPort}\\r\\n\\$\\d+\\r\\n\\d+\\r\\n$`,
        ),
      )
    })
  })

  test('INFO replication of both ends', async () => {
    const onReplica = await info(replica)
    assert.strictEqual(onReplica.get('role'), 'slave')
    assert.strictEqual(onReplica.get('master_host'), '127.0.0.1')
    assert.strictEqual(onReplica.get('master_port'), String(masterPort))
    assert.strictEqual(onReplica.get('master_link_status'), 'up')
    assert.strictEqual(onReplica.get('connected_slaves'), '0')

    const onMaster = await info(master)
    assert.strictEqual(onMaster.get('role'), 'master')
    assert.strictEqual(onMaster.get('connected_slaves'), '1')
    assert.match(
      onMaster.get('slave0') ?? '',
      new RegExp(
        `^ip=127\\.0\\.0\\.1,port=${replicaPort},state=online,offset=\\d+,lag=\\d+`,
      ),
    )
    assert.strictEqual(
      onReplica.get('master_replid'),
      onMaster.get('master_replid'),
    )
  })

  test('WAIT returns once the replica has the write', async () => {
    await expectReply(master, ['SET', key, 'v'], '+OK\r\n')
    await expectReply(master, ['WAIT', '1', '5000'], ':1\r\n')
    await expectReply(replica, ['READONLY'], '+OK\r\n')
    await expectReply(replica, ['GET', key], '$1\r\nv\r\n')
    await expectReply(master, ['WAIT', '2', '50'], ':1\r\n')
    assert.match(
      await raw(replica, 'WAIT', 'a', 'b'),
      /^-ERR WAIT cannot be used with replica instances\. /,
    )
  })

  test('REPLICAOF and FAILOVER are refused', async () => {
    for (const conn of [master, replica]) {
      await expectReply(
        conn,
        ['REPLICAOF', 'NO', 'ONE'],
        '-ERR REPLICAOF not allowed in cluster mode.\r\n',
      )
      await expectReply(
        conn,
        ['SLAVEOF', 'a', 'b'],
        '-ERR REPLICAOF not allowed in cluster mode.\r\n',
      )
      await expectReply(
        conn,
        ['FAILOVER', 'ABORT'],
        '-ERR FAILOVER not allowed in cluster mode. Use CLUSTER FAILOVER command instead.\r\n',
      )
    }
  })
})
