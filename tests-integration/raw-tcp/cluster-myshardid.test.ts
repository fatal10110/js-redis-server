import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { rawShard } from './helpers'

// #864. CLUSTER MYSHARDID (Redis 7.2+, Valkey): one id for a master and its
// replicas, another for every other shard.

const testRunner = new TestRunner()
const missing = activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'

const suite = `Raw TCP CLUSTER MYSHARDID (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  after(() => testRunner.cleanup())

  async function shardId(port: number): Promise<string> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      connection.write(commandFrame('CLUSTER', 'MYSHARDID'))
      return (await connection.readRawFrame()).toString()
    } finally {
      connection.close()
    }
  }

  test('is one id per shard', { skip: missing }, async () => {
    const { master, replicas } = await rawShard(ports, randomKey())
    const id = await shardId(master)
    assert.match(id, /^\$40\r\n[0-9a-f]{40}\r\n$/)
    // A real replica learns its master's from the cluster bus.
    await eventually(async () => {
      for (const replica of replicas) {
        assert.strictEqual(await shardId(replica), id)
      }
    })
    const others = ports.filter(
      port => port !== master && !replicas.includes(port),
    )
    assert.ok(others.length > 0)
    for (const port of others) {
      assert.notStrictEqual(await shardId(port), id)
    }
  })
})
