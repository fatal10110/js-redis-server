import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually } from '../utils'
import {
  RawRedisConnection,
  respNumber,
  respText,
  type RespWireValue,
} from './raw-connection'

// #858. A node's id is 40 hex digits, the same in every reply of every node.

const testRunner = new TestRunner()

const suite = `Raw TCP cluster node ids (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]
  /** What each node answers to CLUSTER MYID, by its port. */
  const ids = new Map<number, string>()

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
    for (const port of ports) {
      const reply = await ask(port, 'MYID', connection =>
        connection.readRawFrame(),
      )
      const id = /^\$40\r\n([0-9a-f]{40})\r\n$/.exec(reply.toString())?.[1]
      assert.ok(id, reply.toString())
      ids.set(port, id)
    }
  })

  after(() => testRunner.cleanup())

  async function ask<T>(
    port: number,
    subcommand: string,
    read: (connection: RawRedisConnection) => Promise<T>,
  ): Promise<T> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      connection.write(commandFrame('CLUSTER', subcommand))
      return await read(connection)
    } finally {
      connection.close()
    }
  }

  const askArray = async (port: number, subcommand: string) =>
    (await ask(port, subcommand, connection =>
      connection.readFrame(),
    )) as RespWireValue[][]

  const sorted = (values: Iterable<string>) => [...values].sort()

  test('differ between the nodes', () => {
    assert.ok(ids.size > 1)
    assert.strictEqual(new Set(ids.values()).size, ids.size)
  })

  test('CLUSTER NODES', async () => {
    for (const port of ports) {
      // A real node learns the others from the cluster bus.
      await eventually(async () => {
        const reply = await ask(port, 'NODES', connection =>
          connection.readFrame(),
        )
        const lines = respText(reply)
          .trim()
          .split('\n')
          .map(line => line.split(' '))
        assert.deepStrictEqual(
          new Map(
            lines
              .map(([id, address]): [number, string] => [
                Number(/:(\d+)@/.exec(address)?.[1]),
                id,
              ])
              .sort(([a], [b]) => a - b),
          ),
          new Map([...ids].sort(([a], [b]) => a - b)),
        )
        const own = lines.filter(([, , flags]) => flags.includes('myself'))
        assert.deepStrictEqual(
          own.map(([id]) => id),
          [ids.get(port)],
        )
        // A replica names its master by the same id.
        for (const [, , flags, masterId] of lines) {
          if (flags.includes('master')) assert.strictEqual(masterId, '-')
          else assert.ok(sorted(ids.values()).includes(masterId), masterId)
        }
      })
    }
  })

  test('CLUSTER SLOTS', async () => {
    for (const port of ports) {
      const slots = await askArray(port, 'SLOTS')
      assert.ok(slots.length > 0)
      for (const [, , ...nodes] of slots) {
        // A real one leaves out a replica that has replicated nothing yet.
        assert.ok(nodes.length > 0)
        for (const node of nodes as RespWireValue[][]) {
          assert.strictEqual(respText(node[2]), ids.get(respNumber(node[1])))
        }
      }
    }
  })

  test('CLUSTER SHARDS', { skip: activeProfile === 'redis-6.2' }, async () => {
    for (const port of ports) {
      await eventually(async () => {
        const seen: string[] = []
        // RESP2: each shard, and each of its nodes, is a flat list of pairs.
        for (const shard of await askArray(port, 'SHARDS')) {
          const nodes = shard[shard.map(String).indexOf('nodes') + 1]
          for (const node of nodes as RespWireValue[][]) {
            assert.strictEqual(respText(node[0]), 'id')
            seen.push(respText(node[1]))
          }
        }
        assert.deepStrictEqual(sorted(seen), sorted(ids.values()))
      })
    }
  })
})
