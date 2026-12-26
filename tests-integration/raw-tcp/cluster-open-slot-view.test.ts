import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply, rawSlotOwner } from './helpers'

// Which nodes list a slot open for resharding on their own CLUSTER NODES line:
// the replicas too from Valkey 8.0 (#957), whose old owner drops a slot that
// moved without being told (#948). Run against real clusters of redis 6.2.14,
// 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. Every test opens a slot
// of its own (a random hash tag) and gives it back to its owner.

const testRunner = new TestRunner()
const valkey = activeProfile.startsWith('valkey')

const OK = '+OK\r\n'
/** Real nodes tell each other of a slot by gossip. */
const GOSSIP = { retries: 100 }

const suite = `Raw TCP view of an open slot (${testRunner.getBackendName()}, ${activeProfile})`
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
    for (const connection of connections) connection.close()
    connections.length = 0
  })

  after(() => testRunner.cleanup())

  async function connect(port: number): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function nodeLines(
    conn: RawRedisConnection,
    ...command: string[]
  ): Promise<string[]> {
    conn.write(commandFrame(...command))
    const reply = await conn.readFrame()
    const lines = Array.isArray(reply)
      ? reply.map(line => respText(line))
      : respText(reply).split('\n')
    return lines.filter(line => line !== '')
  }

  /** The masters, that of `key` first, each with a replica. */
  async function shards(key: string) {
    const owner = (await rawSlotOwner(ports, key)).port
    const lines = await nodeLines(await connect(owner), 'CLUSTER', 'NODES')
    const nodes = lines.map(line => {
      const [id, address, flags, masterId] = line.split(' ')
      const port = Number(/:(\d+)@/.exec(address)?.[1])
      return { id, port, masterId, master: flags.includes('master') }
    })
    const masters = nodes
      .filter(node => node.master)
      .sort((a, b) => Number(b.port === owner) - Number(a.port === owner))
    return Promise.all(
      masters.map(async ({ id, port }) => {
        const replica = nodes.find(node => node.masterId === id)
        assert.ok(replica)
        return {
          id,
          conn: await connect(port),
          replica: await connect(replica.port),
        }
      }),
    )
  }

  /**
   * A slot open from its owner (`source`), which has `key` in it, to another
   * master (`target`).
   */
  async function openSlot() {
    const key = `{view:${randomKey()}}key`
    const slot = String(clusterKeySlot(key))
    const [source, target, third] = await shards(key)
    const setslot = (conn: RawRedisConnection, ...action: string[]) =>
      expectReply(conn, ['CLUSTER', 'SETSLOT', slot, ...action], OK)

    await expectReply(source.conn, ['SET', key, 'v'], OK)
    await setslot(target.conn, 'IMPORTING', source.id)
    await setslot(source.conn, 'MIGRATING', target.id)
    return {
      key,
      slot,
      source,
      target,
      third,
      setslot,
      migrating: `[${slot}->-${target.id}]`,
      importing: `[${slot}-<-${source.id}]`,
      /** The slot as the node's own line lists it, '' if it does not. */
      async view(conn: RawRedisConnection, ...command: string[]) {
        const lines = await nodeLines(
          conn,
          ...(command.length > 0 ? command : ['CLUSTER', 'NODES']),
        )
        const own = lines.filter(line => line.split(' ')[2].includes('myself'))
        assert.strictEqual(own.length, 1)
        return own[0]
          .split(' ')
          .filter(word => word.startsWith(`[${slot}-`))
          .join(' ')
      },
    }
  }

  test("a replica lists its master's open slots from Valkey 8.0", async () => {
    const slot = await openSlot()
    const { key, source, target, migrating, importing, setslot, view } = slot
    const command = ['CLUSTER', 'REPLICAS', source.id]

    assert.strictEqual(await view(source.conn), migrating)
    assert.strictEqual(await view(target.conn), importing)
    await eventually(async () => {
      assert.strictEqual(await view(source.replica), valkey ? migrating : '')
      assert.strictEqual(await view(target.replica), valkey ? importing : '')
    }, GOSSIP)
    // On its line in CLUSTER REPLICAS too, but only if it is the one asked.
    assert.strictEqual(
      await view(source.replica, ...command),
      valkey ? migrating : '',
    )
    for (const line of await nodeLines(source.conn, ...command)) {
      assert.ok(!line.includes('['), line)
    }

    await setslot(source.conn, 'STABLE')
    await setslot(target.conn, 'STABLE')
    await expectReply(source.conn, ['DEL', key], ':1\r\n')
    await eventually(async () => {
      for (const { conn, replica } of [source, target]) {
        assert.strictEqual(await view(conn), '')
        assert.strictEqual(await view(replica), '')
      }
    }, GOSSIP)
  })

  test('the old owner keeps a moved slot open until Valkey 8.0', async () => {
    const slot = await openSlot()
    const { key, source, target, third, migrating, setslot, view } = slot
    const movedTo = async (from: RawRedisConnection, port: number) =>
      eventually(
        () =>
          expectReply(
            from,
            ['GET', key],
            `-MOVED ${slot.slot} 127.0.0.1:${port}\r\n`,
          ),
        GOSSIP,
      )
    const portOf = (conn: RawRedisConnection) =>
      nodeLines(conn, 'CLUSTER', 'NODES').then(lines => {
        const own = lines.find(line => line.includes('myself'))
        return Number(/:(\d+)@/.exec(own ?? '')?.[1])
      })

    await setslot(target.conn, 'NODE', target.id)
    await movedTo(source.conn, await portOf(target.conn))
    assert.strictEqual(await view(source.conn), valkey ? '' : migrating)
    assert.strictEqual(await view(target.conn), '')
    await eventually(async () => {
      assert.strictEqual(await view(source.replica), '')
      assert.strictEqual(await view(target.replica), '')
    }, GOSSIP)

    await setslot(source.conn, 'NODE', target.id)
    assert.strictEqual(await view(source.conn), '')

    // Back to its owner, whose claim the others hear of.
    await setslot(source.conn, 'IMPORTING', target.id)
    await setslot(source.conn, 'NODE', source.id)
    const port = await portOf(source.conn)
    await movedTo(target.conn, port)
    await movedTo(third.conn, port)
  })
})
