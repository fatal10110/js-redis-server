import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import {
  RawRedisConnection,
  respNumber,
  respText,
  type RespWireValue,
} from './raw-connection'
import { CLUSTER_HELP } from './cluster-help-fixture'
import { rawShard } from './helpers'

// #923. CLUSTER HELP, REPLICAS / SLAVES, COUNT-FAILURE-REPORTS and LINKS on a
// cluster node, a wrong argument count and an unknown node included. Probed on
// clusters of redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
// valkey-server 8.0.0, 9.0.0.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const UNKNOWN_ID = '0'.repeat(40)
// Up to 7.2 the nodes also gossip to a node about itself, in whole seconds.
const OWN_PING_PONG = ['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(
  activeProfile,
)
  ? '0 \\d+000'
  : '0 0'

const suite = `Raw TCP CLUSTER node queries (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]
  const connections = new Map<number, RawRedisConnection>()

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  after(async () => {
    connections.forEach(connection => connection.close())
    await testRunner.cleanup()
  })

  async function on(port: number): Promise<RawRedisConnection> {
    const connection =
      connections.get(port) ??
      (await RawRedisConnection.connect('127.0.0.1', port))
    connections.set(port, connection)
    return connection
  }

  async function send(port: number, ...args: string[]): Promise<string> {
    const connection = await on(port)
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  async function read(port: number, ...args: string[]): Promise<RespWireValue> {
    const connection = await on(port)
    connection.write(commandFrame(...args))
    return connection.readFrame()
  }

  const myId = async (port: number) =>
    respText(await read(port, 'CLUSTER', 'MYID'))

  test('HELP', async () => {
    const lines = CLUSTER_HELP[activeProfile]
    assert.strictEqual(
      await send(ports[0], 'CLUSTER', 'HELP'),
      `*${lines.length}\r\n${lines.map(line => `+${line}\r\n`).join('')}`,
    )
  })

  test("REPLICAS and SLAVES list a master's replicas", async () => {
    const { master, replicas } = await rawShard(ports, randomKey())
    const [replica] = replicas
    const [masterId, replicaId] = [await myId(master), await myId(replica)]
    const line = (flags: string, pingPong: string) =>
      new RegExp(
        `^\\*1\\r\\n\\$\\d+\\r\\n${replicaId} \\S+:${replica}@\\d+ ${flags} ${masterId} ${pingPong} \\d+ connected\\r\\n$`,
      )
    for (const name of ['REPLICAS', 'SLAVES']) {
      assert.match(
        await send(master, 'CLUSTER', name, masterId),
        line('slave', '\\d+ \\d+'),
      )
      // 0 on every version until the first gossip about the node arrives.
      await eventually(async () =>
        assert.match(
          await send(replica, 'CLUSTER', name, masterId),
          line('myself,slave', OWN_PING_PONG),
        ),
      )
      assert.strictEqual(
        await send(master, 'CLUSTER', name, replicaId),
        '-ERR The specified node is not a master\r\n',
      )
    }
  })

  test('COUNT-FAILURE-REPORTS of a healthy node', async () => {
    const { master, replicas } = await rawShard(ports, randomKey())
    for (const port of [master, replicas[0]]) {
      const id = await myId(port)
      assert.strictEqual(
        await send(master, 'CLUSTER', 'COUNT-FAILURE-REPORTS', id),
        ':0\r\n',
      )
    }
  })

  test('an unknown node and a wrong argument count', async () => {
    const [port] = ports
    for (const name of ['REPLICAS', 'SLAVES', 'COUNT-FAILURE-REPORTS']) {
      for (const id of ['x', UNKNOWN_ID]) {
        assert.strictEqual(
          await send(port, 'CLUSTER', name, id),
          `-ERR Unknown node ${id}\r\n`,
        )
      }
    }
    for (const [name, ...args] of [
      ['HELP', 'x'],
      ['LINKS', 'x'],
      ['REPLICAS'],
      ['SLAVES', 'a', 'b'],
      ['COUNT-FAILURE-REPORTS'],
    ]) {
      assert.strictEqual(
        await send(port, 'CLUSTER', name, ...args),
        legacy
          ? `-ERR Unknown subcommand or wrong number of arguments for '${name}'. Try CLUSTER HELP.\r\n`
          : `-ERR wrong number of arguments for 'cluster|${name.toLowerCase()}' command\r\n`,
      )
    }
  })

  test('LINKS', { skip: legacy }, async () => {
    const [port] = ports
    const own = await myId(port)
    const peers = (await Promise.all(ports.map(myId))).filter(id => id !== own)
    // A real node opens its links one by one, and again after a failure.
    await eventually(async () => {
      const links = await read(port, 'CLUSTER', 'LINKS')
      assert.ok(Array.isArray(links))
      const seen = links.map(link => {
        assert.ok(Array.isArray(link))
        // RESP2: a flat array of the map's keys and values.
        const [direction, to, node, id, created, time, events, ready, ...rest] =
          link
        assert.deepStrictEqual(
          [direction, node, created, events, rest[0], rest[2]].map(respText),
          [
            'direction',
            'node',
            'create-time',
            'events',
            'send-buffer-allocated',
            'send-buffer-used',
          ],
        )
        assert.ok(respNumber(time) > 0)
        assert.match(respText(ready), /^rw?$/)
        assert.ok(respNumber(rest[1]) >= respNumber(rest[3]))
        assert.strictEqual(rest.length, 4)
        return `${respText(id)} ${respText(to)}`
      })
      assert.deepStrictEqual(
        seen.sort(),
        peers.flatMap(id => [`${id} from`, `${id} to`]).sort(),
      )
    })
  })
})
