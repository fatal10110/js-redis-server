import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply, rawShard, send } from './helpers'

// #696. A replica refuses writes and serves, for the slots of its master, the
// reads of a READONLY client and shard pub/sub. tests/cluster-replica.test.ts
// has the replies that differ between versions, captured from real servers.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const from70 = { skip: legacy && 'From Redis 7.0' }

const READONLY = "-READONLY You can't write against a read only replica.\r\n"

const suite = `Raw TCP cluster replica (${testRunner.getBackendName()}, ${activeProfile})`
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

  /** Connections to `key`'s master and its replica, and the MOVED it gives. */
  async function connectShard(key: string) {
    const { master, replicas } = await rawShard(ports, key)
    return {
      master: await connect(master),
      replica: await connect(replicas[0]),
      replicaPort: replicas[0],
      moved: `-MOVED ${clusterKeySlot(key)} 127.0.0.1:${master}\r\n`,
    }
  }

  /** Waits until the replica answers `command` with `expected`. */
  async function untilReplica(
    replica: RawRedisConnection,
    command: string[],
    expected: string,
  ): Promise<void> {
    await eventually(() => expectReply(replica, command, expected))
  }

  test('keyless writes are refused and the data stays', async () => {
    const key = `replica:${randomKey()}`
    const { master, replica, moved } = await connectShard(key)
    await expectReply(master, ['SET', key, 'v'], '+OK\r\n')
    await expectReply(replica, ['SET', key, 'x'], moved)
    await expectReply(replica, ['READONLY'], '+OK\r\n')
    await untilReplica(replica, ['GET', key], '$1\r\nv\r\n')

    await expectReply(replica, ['FLUSHALL'], READONLY)
    await expectReply(replica, ['FLUSHDB'], READONLY)
    await expectReply(replica, ['FLUSHALL', 'bad'], READONLY)
    await expectReply(replica, ['MULTI'], '+OK\r\n')
    await expectReply(replica, ['FLUSHALL'], READONLY)
    await expectReply(
      replica,
      ['EXEC'],
      '-EXECABORT Transaction discarded because of previous errors.\r\n',
    )
    await expectReply(
      replica,
      ['EVAL', "return redis.pcall('flushall')", '0'],
      legacy ? `-@user_script: 1: ${READONLY}` : READONLY,
    )

    await expectReply(replica, ['GET', key], '$1\r\nv\r\n')
    await expectReply(master, ['DEL', key], ':1\r\n')
  })

  test('a READONLY client runs scripts on the keys of the replica', async () => {
    const key = `replica:${randomKey()}`
    const { master, replica, moved } = await connectShard(key)
    const get = ['EVAL', "return redis.call('get', KEYS[1])", '1', key]
    const set = ['EVAL', "return redis.pcall('set', KEYS[1], 'x')", '1', key]
    await expectReply(master, ['SET', key, 'v'], '+OK\r\n')

    await expectReply(replica, get, moved)
    await expectReply(replica, ['READONLY'], '+OK\r\n')
    await untilReplica(replica, get, '$1\r\nv\r\n')
    await expectReply(
      replica,
      set,
      legacy ? `-@user_script: 1: ${READONLY}` : READONLY,
    )

    await expectReply(replica, ['MULTI'], '+OK\r\n')
    await expectReply(replica, get, '+QUEUED\r\n')
    await expectReply(replica, ['EXEC'], '*1\r\n$1\r\nv\r\n')
    await expectReply(master, ['DEL', key], ':1\r\n')
  })

  test("the master's functions run on the replica", from70, async () => {
    const key = `replica:${randomKey()}`
    const name = `lib_${randomKey().replace(/\W/g, '_')}`
    const library = `#!lua name=${name}
redis.register_function('${name}_w', function() return 1 end)
redis.register_function{
  function_name='${name}_r',
  callback=function(keys) return redis.call('get', keys[1]) end,
  flags={'no-writes'}
}`
    const { master, replica, moved } = await connectShard(key)
    await expectReply(master, ['SET', key, 'v'], '+OK\r\n')
    await expectReply(
      master,
      ['FUNCTION', 'LOAD', library],
      `$${name.length}\r\n${name}\r\n`,
    )

    try {
      await untilReplica(replica, ['FCALL', `${name}_w`, '0'], READONLY)
      await expectReply(replica, ['FCALL', `${name}_r`, '1', key], moved)
      await expectReply(replica, ['FUNCTION', 'DELETE', name], READONLY)
      await expectReply(
        replica,
        ['FUNCTION', 'LOAD', 'REPLACE', library],
        READONLY,
      )

      await expectReply(replica, ['READONLY'], '+OK\r\n')
      const read = ['FCALL', `${name}_r`, '1', key]
      await untilReplica(replica, read, '$1\r\nv\r\n')
      await expectReply(replica, ['FCALL', `${name}_w`, '1', key], moved)
    } finally {
      await send(master, ['FUNCTION', 'DELETE', name])
      await send(master, ['DEL', key])
    }
    await untilReplica(
      replica,
      ['FCALL', `${name}_w`, '0'],
      '-ERR Function not found\r\n',
    )
  })

  test('shard pub/sub works across the shard', from70, async () => {
    const channel = `replica:${randomKey()}`
    const { master, replica, replicaPort } = await connectShard(channel)
    const publisher = await connect(replicaPort)
    const subscribed = `*3\r\n$10\r\nssubscribe\r\n$${channel.length}\r\n${channel}\r\n:1\r\n`

    await expectReply(publisher, ['SPUBLISH', channel, 'none'], ':0\r\n')
    await expectReply(master, ['SSUBSCRIBE', channel], subscribed)
    await expectReply(replica, ['SSUBSCRIBE', channel], subscribed)

    const { master: masterPort } = await rawShard(ports, channel)
    for (const from of [masterPort, replicaPort]) {
      const text = `from ${from}`
      await expectReply(
        await connect(from),
        ['SPUBLISH', channel, text],
        ':1\r\n',
      )
      for (const subscriber of [master, replica]) {
        assert.strictEqual(
          (await subscriber.readRawFrame()).toString(),
          commandFrame('smessage', channel, text).toString(),
        )
      }
    }
  })
})
