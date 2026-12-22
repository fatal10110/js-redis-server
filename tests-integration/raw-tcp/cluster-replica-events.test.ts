import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createHash } from 'node:crypto'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply, rawShard, send } from './helpers'

// #752: a replica publishes the keyspace events of the commands its master
// propagates, under its own notify-keyspace-events; #763: SCRIPT LOAD reaches
// it on 6.2 only. tests/replica-keyspace-events.test.ts has the whole table.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'

/** What the replica publishes for each command, `new` left out on 6.2. */
const ROWS: readonly (readonly [command: string[], events: string[]])[] = [
  [
    ['SET', 'k', 'v', 'EX', '100'],
    ['new', 'set', 'expire'],
  ],
  [['PERSIST', 'k'], ['persist']],
  [['DEL', 'k'], ['del']],
  [
    ['INCRBYFLOAT', 'k', '1.5'],
    ['new', 'set'],
  ],
  [['DEL', 'k'], ['del']],
  [
    ['SADD', 'k', 'a', 'b'],
    ['new', 'sadd'],
  ],
  [['SPOP', 'k'], ['srem']],
  [['SPOP', 'k', '5'], ['del']],
  [
    ['RPUSH', 'k', '1'],
    ['new', 'rpush'],
  ],
  [
    ['LPOP', 'k'],
    ['lpop', 'del'],
  ],
  // The master announces `expired`.
  [
    ['SET', 'k', 'v', 'PX', '30'],
    ['new', 'set', 'expire', 'del'],
  ],
]

const suite = `Raw TCP cluster replica events (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let ports: number[]
  const connections: RawRedisConnection[] = []
  const changedFlags = new Map<number, string>()

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  afterEach(async () => {
    for (const [port, flags] of changedFlags) {
      const connection = await connect(port)
      await send(connection, ['CONFIG', 'SET', 'notify-keyspace-events', flags])
    }
    changedFlags.clear()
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

  /**
   * The master and the replica of `key`, once the replica follows it: what it
   * gets in its first full sync it does not announce.
   */
  async function syncedShard(key: string) {
    // The nodes of a new cluster take a moment to learn who is a replica.
    const { master, replicas } = await eventually(() => rawShard(ports, key), {
      retries: 200,
    })
    const writer = await connect(master)
    const reader = await connect(replicas[0])
    const probe = `{${key}}sync`
    await expectReply(reader, ['READONLY'], '+OK\r\n')
    await expectReply(writer, ['SET', probe, 'v'], '+OK\r\n')
    await eventually(() => expectReply(reader, ['GET', probe], '$1\r\nv\r\n'), {
      retries: 200,
    })
    await expectReply(writer, ['DEL', probe], ':1\r\n')
    return { master, replica: replicas[0], writer, reader }
  }

  /** Until the end of the test, `port` has these notify-keyspace-events. */
  async function setFlags(port: number, flags: string): Promise<void> {
    const connection = await connect(port)
    connection.write(commandFrame('CONFIG', 'GET', 'notify-keyspace-events'))
    const [, value] = (await connection.readFrame()) as Buffer[]
    changedFlags.set(port, value.toString())
    await expectReply(
      connection,
      ['CONFIG', 'SET', 'notify-keyspace-events', flags],
      '+OK\r\n',
    )
  }

  /** The events of `key` that `port` publishes, one per call. */
  async function listen(port: number, key: string) {
    const subscriber = await connect(port)
    await send(subscriber, ['SUBSCRIBE', `__keyspace@0__:${key}`])
    return async () => {
      const [, , event] = (await subscriber.readFrame()) as Buffer[]
      return respText(event)
    }
  }

  test('a replica announces the commands its master propagates', async () => {
    const key = `events:${randomKey()}`
    const { master, replica, writer } = await syncedShard(key)
    // The flags of the replica count, not those of its master.
    await setFlags(master, '')
    await setFlags(replica, legacy ? 'KA' : 'KAn')
    const nextEvent = await listen(replica, key)

    for (const [command, events] of ROWS) {
      await send(
        writer,
        command.map(arg => (arg === 'k' ? key : arg)),
      )
      const received: string[] = []
      const expected = legacy ? events.filter(name => name !== 'new') : events
      while (received.length < expected.length) {
        received.push(await nextEvent())
      }
      assert.deepStrictEqual(received, expected, command.join(' '))
    }
  })

  test('a replica announces what the propagated command finds there', async () => {
    const key = `events:${randomKey()}`
    const source = `{${key}}source`
    const { replica, writer } = await syncedShard(key)
    await setFlags(replica, 'KAm')
    const nextEvent = await listen(replica, key)

    await send(writer, ['GET', key])
    await send(writer, ['PFADD', source, 'a'])
    // The GET is not propagated; the PFMERGE is, and misses its destination.
    await send(writer, ['PFMERGE', key, source])
    await send(writer, ['DEL', key, source])
    await send(writer, ['XGROUP', 'CREATE', key, 'g', '0', 'MKSTREAM'])
    // The replica never learns of this consumer; 6.2 announces it anyway.
    const read = ['XREADGROUP', 'GROUP', 'g', 'idle', 'STREAMS', key, '0']
    await send(writer, read)
    await send(writer, ['XGROUP', 'DELCONSUMER', key, 'g', 'idle'])
    await send(writer, ['DEL', key])

    const expected = [
      'keymiss',
      'pfadd',
      'del',
      'xgroup-create',
      ...(legacy ? ['xgroup-delconsumer'] : []),
      'del',
    ]
    const received: string[] = []
    while (received.length < expected.length) {
      received.push(await nextEvent())
    }
    assert.deepStrictEqual(received, expected)
  })

  test('neither a silent replica nor another shard announces them', async () => {
    const key = `events:${randomKey()}`
    const fence = `fence:${key}`
    const { master, replica, writer, reader } = await syncedShard(key)
    const silent = ports.filter(port => port !== master)
    for (const port of ports) {
      await setFlags(port, port === replica ? '' : 'KA')
    }
    const subscribers = new Map<number, RawRedisConnection>()
    for (const port of silent) {
      const subscriber = await connect(port)
      await send(subscriber, ['SUBSCRIBE', `__keyspace@0__:${key}`])
      await send(subscriber, ['SUBSCRIBE', `${fence}:${port}`])
      subscribers.set(port, subscriber)
    }

    await expectReply(writer, ['SET', key, 'v'], '+OK\r\n')
    await eventually(() => expectReply(reader, ['GET', key], '$1\r\nv\r\n'))
    for (const [port, subscriber] of subscribers) {
      await send(await connect(port), ['PUBLISH', `${fence}:${port}`, 'end'])
      assert.strictEqual(
        (await subscriber.readRawFrame()).toString(),
        commandFrame('message', `${fence}:${port}`, 'end').toString(),
        `node ${port}`,
      )
    }
    await expectReply(writer, ['DEL', key], ':1\r\n')
  })

  test('SCRIPT LOAD reaches the replica on 6.2 only', async () => {
    const key = `script:${randomKey()}`
    const { writer, reader } = await syncedShard(key)

    const known = async (script: string) => {
      const sha = createHash('sha1').update(script).digest('hex')
      // The write that follows on the same link proves the replica caught up.
      await expectReply(writer, ['SET', key, sha], '+OK\r\n')
      await eventually(() =>
        expectReply(reader, ['GET', key], `$40\r\n${sha}\r\n`),
      )
      const reply: number[] = []
      for (const connection of [writer, reader]) {
        connection.write(commandFrame('SCRIPT', 'EXISTS', sha))
        reply.push(Number(((await connection.readFrame()) as unknown[])[0]))
      }
      return reply
    }

    const loaded = `return '${key}'`
    await send(writer, ['SCRIPT', 'LOAD', loaded])
    assert.deepStrictEqual(await known(loaded), [1, legacy ? 1 : 0])
    const evaluated = `return '${key}:eval'`
    await send(writer, ['EVAL', evaluated, '0'])
    assert.deepStrictEqual(await known(evaluated), [1, 0])
    await expectReply(writer, ['DEL', key], ':1\r\n')
  })
})
