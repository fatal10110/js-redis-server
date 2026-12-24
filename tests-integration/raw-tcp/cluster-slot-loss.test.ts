import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply } from './helpers'

// What the clients of a slot see when it is resharded: one blocked on a key
// is answered MOVED (#846), shard subscribers are unsubscribed (#850), on the
// replica too, and valkey 9.0 refuses MOVE and COPY to another database while
// the slot is open (#807). An old owner told by the new one deletes the keys it
// still holds (#884). Run against real clusters of redis 6.2.14, 7.0.15, 7.2.4,
// 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. Every test moves a slot of its own, and
// moves it back.

const testRunner = new TestRunner()

type Node = {
  id: string
  host: string
  port: number
  masterId: string
  slots: string[]
}

const clusterSuite = `Raw TCP clients of a slot that is resharded (${testRunner.getBackendName()}, ${activeProfile})`
describe(clusterSuite, needsCluster, () => {
  let ports: number[]
  const connections: RawRedisConnection[] = []

  before(async () => {
    ports = await testRunner.setupRawCluster({ replicasPerMaster: 1 })
  })

  after(async () => {
    for (const connection of connections) connection.close()
    await testRunner.cleanup()
  })

  async function connect(node: Node): Promise<RawRedisConnection> {
    const conn = await RawRedisConnection.connect(node.host, node.port)
    connections.push(conn)
    return conn
  }

  async function clusterNodes(): Promise<Node[]> {
    const conn = await RawRedisConnection.connect('127.0.0.1', ports[0])
    try {
      conn.write(commandFrame('CLUSTER', 'NODES'))
      return respText(await conn.readFrame())
        .trim()
        .split('\n')
        .map(line => {
          const [id, address, , masterId, , , , , ...slots] = line.split(' ')
          const [, host, port] = /^(.*):(\d+)@/.exec(address) ?? []
          return {
            id,
            host: host || '127.0.0.1',
            port: Number(port),
            masterId,
            slots,
          }
        })
    } finally {
      conn.close()
    }
  }

  /** Waits until the nodes agree on an epoch of its own for each master. */
  async function epochsSettled(conns: RawRedisConnection[]): Promise<void> {
    const deadline = Date.now() + 20_000
    for (;;) {
      const views: string[][] = []
      for (const conn of conns) {
        conn.write(commandFrame('CLUSTER', 'NODES'))
        views.push(
          respText(await conn.readFrame())
            .trim()
            .split('\n')
            .map(line => line.split(' '))
            .filter(([, , flags]) => flags.includes('master'))
            .map(([id, , , , , , epoch]) => `${epoch} ${id}`)
            .sort(),
        )
      }
      const [first, ...others] = views
      const epochs = new Set(first.map(entry => entry.split(' ')[0]))
      if (
        epochs.size === first.length &&
        others.every(view => view.join() === first.join())
      ) {
        return
      }
      assert.ok(Date.now() < deadline, `epochs: ${JSON.stringify(views)}`)
      await delay(50)
    }
  }

  /** The source, its replica, and another master of a random slot. */
  async function pickSlot() {
    const tag = `{slot-loss:${randomKey()}}`
    const slot = clusterKeySlot(tag)
    const nodes = await clusterNodes()
    const source = nodes.find(({ slots }) =>
      slots.some(range => {
        const [min, max = min] = range.split('-').map(Number)
        return min <= slot && slot <= max
      }),
    )
    assert.ok(source)
    const target = nodes.find(
      ({ id, slots }) => id !== source.id && slots.length > 0,
    )
    const replica = nodes.find(({ masterId }) => masterId === source.id)
    assert.ok(target && replica)
    const onSource = await connect(source)
    const onTarget = await connect(target)
    const setSlot = (conn: RawRedisConnection, ...args: string[]) =>
      expectReply(
        conn,
        ['CLUSTER', 'SETSLOT', String(slot), ...args],
        '+OK\r\n',
      )
    return {
      tag,
      number: String(slot),
      source,
      replica,
      onSource,
      onTarget,
      moved: `-MOVED ${slot} ${target.host}:${target.port}\r\n`,
      /**
       * Only the new owner is told. The source believes it for the greater
       * epoch, so not while the last move's epochs still collide.
       */
      async take() {
        await epochsSettled([onSource, onTarget])
        await setSlot(onTarget, 'IMPORTING', source.id)
        await setSlot(onTarget, 'NODE', target.id)
      },
      async open() {
        await setSlot(onTarget, 'IMPORTING', source.id)
        await setSlot(onSource, 'MIGRATING', target.id)
      },
      async giveAway() {
        await setSlot(onTarget, 'NODE', target.id)
        await setSlot(onSource, 'NODE', target.id)
      },
      async takeBack() {
        await setSlot(onSource, 'IMPORTING', target.id)
        await setSlot(onSource, 'NODE', source.id)
        await setSlot(onTarget, 'NODE', source.id)
      },
      async close() {
        await setSlot(onTarget, 'STABLE')
        await setSlot(onSource, 'STABLE')
      },
    }
  }

  const readText = async (conn: RawRedisConnection) =>
    (await conn.readRawFrame()).toString()

  test('blocked clients are MOVED to the new owner', async () => {
    const slot = await pickSlot()
    const { tag, source, replica, moved } = slot
    const blocked: RawRedisConnection[] = []
    for (const command of [
      ['BLPOP', `${tag}l`, `${tag}l2`, '0'],
      ['BLMOVE', `${tag}l`, `${tag}l2`, 'LEFT', 'LEFT', '0'],
      ['BZPOPMIN', `${tag}z`, '0'],
      ['XREAD', 'BLOCK', '0', 'STREAMS', `${tag}s`, '$'],
    ]) {
      const conn = await connect(source)
      conn.write(commandFrame(...command))
      blocked.push(conn)
    }
    const reader = await connect(replica)
    await expectReply(reader, ['READONLY'], '+OK\r\n')
    reader.write(commandFrame('XREAD', 'BLOCK', '0', 'STREAMS', `${tag}s`, '$'))
    blocked.push(reader)

    await slot.open()
    await slot.giveAway()
    try {
      for (const conn of blocked) {
        assert.strictEqual(await readText(conn), moved)
        await expectReply(conn, ['PING'], '+PONG\r\n')
      }
    } finally {
      await slot.takeBack()
    }
  })

  test(
    'shard subscribers are unsubscribed',
    { skip: activeProfile === 'redis-6.2' && 'no shard channels' },
    async () => {
      const slot = await pickSlot()
      const { tag, source, replica, onSource, moved } = slot
      const frame = (
        name: string,
        channel: string,
        count: number,
        type = '*',
      ) =>
        `${type}3\r\n$${name.length}\r\n${name}\r\n$${channel.length}\r\n${channel}\r\n:${count}\r\n`
      const [one, two] = [`${tag}1`, `${tag}2`]

      const resp2 = await connect(source)
      await expectReply(resp2, ['SSUBSCRIBE', one], frame('ssubscribe', one, 1))
      await expectReply(resp2, ['SSUBSCRIBE', two], frame('ssubscribe', two, 2))
      const resp3 = await connect(source)
      resp3.write(commandFrame('HELLO', '3'))
      await resp3.readRawFrame()
      await expectReply(
        resp3,
        ['SSUBSCRIBE', one],
        frame('ssubscribe', one, 1, '>'),
      )
      await expectReply(
        resp3,
        ['SUBSCRIBE', one],
        frame('subscribe', one, 1, '>'),
      )
      const onReplica = await connect(replica)
      await expectReply(
        onReplica,
        ['SSUBSCRIBE', one],
        frame('ssubscribe', one, 1),
      )

      await slot.open()
      await slot.giveAway()
      try {
        // In the order of a hash table.
        const frames = [await readText(resp2), await readText(resp2)]
        const inOrder = (first: string, second: string) => [
          frame('sunsubscribe', first, 1),
          frame('sunsubscribe', second, 0),
        ]
        assert.deepStrictEqual(
          frames,
          frames[0].includes(one) ? inOrder(one, two) : inOrder(two, one),
        )
        assert.strictEqual(
          await readText(resp3),
          frame('sunsubscribe', one, 0, '>'),
        )
        assert.strictEqual(
          await readText(onReplica),
          frame('sunsubscribe', one, 0),
        )
        // Out of subscribed mode; the plain subscription stays.
        await expectReply(resp2, ['GET', one], moved)
        await expectReply(onSource, ['PUBLISH', one, 'x'], ':1\r\n')
        assert.strictEqual(
          await readText(resp3),
          `>3\r\n$7\r\nmessage\r\n$${one.length}\r\n${one}\r\n$1\r\nx\r\n`,
        )
      } finally {
        await slot.takeBack()
      }
    },
  )

  test('the old owner deletes the keys it still holds', async () => {
    const slot = await pickSlot()
    const { tag, source, replica, onSource } = slot
    const [key, stream] = [`${tag}k`, `${tag}s`]
    // Before 7.2 they go without a trace, and the replica keeps them.
    const silent = ['redis-6.2', 'redis-7.0'].includes(activeProfile)
    // A real redis 7.2.4 crashes on the blocked client; 7.2.17 answers MOVED.
    const blocks =
      activeProfile !== 'redis-7.2' ||
      testRunner.getBackendName() === 'Mock Redis Server'
    const waitForCount = async (conn: RawRedisConnection, count: number) => {
      const deadline = Date.now() + 10_000
      let reply: string
      do {
        conn.write(commandFrame('CLUSTER', 'COUNTKEYSINSLOT', slot.number))
        reply = await readText(conn)
        if (reply === `:${count}\r\n`) return
        await delay(20)
      } while (Date.now() < deadline)
      assert.strictEqual(reply, `:${count}\r\n`)
    }

    await expectReply(onSource, ['SET', key, 'v'], '+OK\r\n')
    await expectReply(
      onSource,
      ['XGROUP', 'CREATE', stream, 'g', '$', 'MKSTREAM'],
      '+OK\r\n',
    )
    const onReplica = await connect(replica)
    await waitForCount(onReplica, 2)
    await expectReply(onReplica, ['READONLY'], '+OK\r\n')
    const watchers = [await connect(source), onReplica]
    for (const conn of watchers) {
      await expectReply(conn, ['WATCH', key], '+OK\r\n')
    }
    const tracking = await connect(source)
    tracking.write(commandFrame('HELLO', '3'))
    await tracking.readRawFrame()
    await expectReply(tracking, ['CLIENT', 'TRACKING', 'ON'], '+OK\r\n')
    await expectReply(tracking, ['GET', key], '$1\r\nv\r\n')
    const blocked = await connect(source)
    if (blocks) {
      const group = ['XREADGROUP', 'GROUP', 'g', 'c']
      blocked.write(
        commandFrame(...group, 'BLOCK', '0', 'STREAMS', stream, '>'),
      )
    }

    await slot.take()
    await waitForCount(onSource, 0)
    try {
      if (blocks) {
        assert.strictEqual(
          await readText(blocked),
          activeProfile === 'redis-7.0'
            ? '-UNBLOCKED the stream key no longer exists\r\n'
            : slot.moved,
        )
      }
      if (!silent) {
        assert.strictEqual(
          await readText(tracking),
          `>2\r\n$10\r\ninvalidate\r\n*1\r\n$${key.length}\r\n${key}\r\n`,
        )
      }
      await expectReply(tracking, ['PING'], '+PONG\r\n')
      await waitForCount(await connect(replica), silent ? 2 : 0)
      for (const conn of watchers) {
        await expectReply(conn, ['MULTI'], '+OK\r\n')
        await expectReply(conn, ['PING'], '+QUEUED\r\n')
        await expectReply(
          conn,
          ['EXEC'],
          silent ? '*1\r\n+PONG\r\n' : '*-1\r\n',
        )
      }
    } finally {
      await slot.takeBack()
    }
  })

  test('MOVE and COPY to another database on an open slot', async () => {
    const slot = await pickSlot()
    const { tag, source, onSource } = slot
    const key = `${tag}k`
    const missing = `${tag}missing`
    const tryAgain =
      '-TRYAGAIN Multiple keys request during rehashing of slot\r\n'
    await expectReply(onSource, ['SET', key, 'v'], '+OK\r\n')
    const queued = await connect(source)
    await expectReply(queued, ['MULTI'], '+OK\r\n')
    await expectReply(queued, ['MOVE', key, '1'], '+QUEUED\r\n')
    await slot.open()
    try {
      if (activeProfile === 'valkey-9.0') {
        for (const command of [
          ['MOVE', key, '1'],
          ['MOVE', missing, 'x'],
          ['COPY', key, key, 'DB', '1'],
          ['COPY', missing, key, 'DB', '1'],
        ]) {
          await expectReply(onSource, command, tryAgain)
          await expectReply(slot.onTarget, command, tryAgain)
        }
        await expectReply(queued, ['EXEC'], tryAgain)
        return
      }
      const notAllowed = '-ERR MOVE is not allowed in cluster mode\r\n'
      await expectReply(onSource, ['MOVE', key, '1'], notAllowed)
      await expectReply(queued, ['EXEC'], `*1\r\n${notAllowed}`)
    } finally {
      await expectReply(onSource, ['DEL', key], ':1\r\n')
      await slot.close()
    }
  })
})
