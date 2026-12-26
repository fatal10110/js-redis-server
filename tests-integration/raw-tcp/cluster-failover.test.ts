import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply, rawShard } from './helpers'

// #960. A replica takes the place of its master and gives it back, so the
// cluster is left as it was. tests/cluster-failover.test.ts has the replies that
// differ between versions, captured from real servers.

const testRunner = new TestRunner()
const OK = '+OK\r\n'

const suite = `Raw TCP cluster failover (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]
  const connections: RawRedisConnection[] = []

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  after(async () => {
    for (const connection of connections) connection.close()
    await testRunner.cleanup()
  })

  async function connect(port: number): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function text(conn: RawRedisConnection, ...command: string[]) {
    conn.write(commandFrame(...command))
    return respText(await conn.readFrame())
  }

  test('refusals', async () => {
    const { master, replicas } = await rawShard(ports, randomKey())
    const onMaster = await connect(master)
    const onReplica = await connect(replicas[0])
    const id = await text(onMaster, 'CLUSTER', 'MYID')
    const replicaId = await text(onReplica, 'CLUSTER', 'MYID')
    const toReplica = '-ERR You should send CLUSTER FAILOVER to a replica\r\n'
    for (const options of [[], ['FORCE'], ['TAKEOVER']]) {
      await expectReply(
        onMaster,
        ['CLUSTER', 'FAILOVER', ...options],
        toReplica,
      )
    }
    for (const conn of [onMaster, onReplica]) {
      await expectReply(
        conn,
        ['CLUSTER', 'FAILOVER', 'x'],
        '-ERR syntax error\r\n',
      )
      await expectReply(
        conn,
        ['CLUSTER', 'REPLICATE', 'abc'],
        '-ERR Unknown node abc\r\n',
      )
    }
    await expectReply(
      onMaster,
      ['CLUSTER', 'REPLICATE', id],
      "-ERR Can't replicate myself\r\n",
    )
    await expectReply(
      onMaster,
      ['CLUSTER', 'REPLICATE', replicaId],
      '-ERR I can only replicate a master, not a replica.\r\n',
    )
  })

  test('the roles swap, and swap back', async () => {
    const key = `failover:${randomKey()}`
    const { master, replicas } = await rawShard(ports, key)
    const old = { port: master, conn: await connect(master) }
    const next = { port: replicas[0], conn: await connect(replicas[0]) }
    const everyNode = await Promise.all(ports.map(connect))
    await expectReply(old.conn, ['SET', key, '0'], OK)

    const failOver = async (
      from: typeof old,
      to: typeof old,
      value: string,
      informed: RawRedisConnection[],
    ) => {
      const id = await text(to.conn, 'CLUSTER', 'MYID')
      const formerId = await text(from.conn, 'CLUSTER', 'MYID')
      // A real replica refuses it while its link to the master is down.
      await eventually(() => expectReply(to.conn, ['CLUSTER', 'FAILOVER'], OK))
      const moved = `-MOVED ${clusterKeySlot(key)} 127.0.0.1:${to.port}\r\n`
      await eventually(
        async () => {
          await expectReply(from.conn, ['SET', key, 'x'], moved)
          for (const conn of informed) {
            const lines = (await text(conn, 'CLUSTER', 'NODES')).split('\n')
            const find = (node: string) =>
              lines.find(line => line.startsWith(node))?.replace('myself,', '')
            assert.match(find(id) ?? '', / master - .* \d+-\d+$/)
            assert.ok(find(formerId)?.includes(` slave ${id} `))
          }
          assert.match(
            await text(from.conn, 'INFO', 'replication'),
            /role:slave\r\n.*master_link_status:up\r\n/s,
          )
          assert.match(
            await text(to.conn, 'INFO', 'replication'),
            /role:master\r\nconnected_slaves:1\r\n/,
          )
        },
        { retries: 200 },
      )
      assert.strictEqual((await rawShard(ports, key)).master, to.port)

      await expectReply(to.conn, ['INCR', key], `:${value}\r\n`)
      await expectReply(from.conn, ['READONLY'], OK)
      await eventually(() =>
        expectReply(from.conn, ['GET', key], `$1\r\n${value}\r\n`),
      )
    }

    // Right after a failover a real replica answers OK and then nothing happens:
    // its master ignores the request, and the other masters give it no vote,
    // until they have heard that it is a replica now (redis@8.0.0
    // src/cluster_legacy.c:3234, 4017). That takes seconds, so only the first
    // failover waits for every node.
    await failOver(old, next, '1', everyNode)
    await failOver(next, old, '2', [next.conn])
    await expectReply(old.conn, ['DEL', key], ':1\r\n')
  })
})
