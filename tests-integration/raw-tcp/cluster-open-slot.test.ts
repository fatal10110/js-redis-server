import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply, rawSlotOwner, send } from './helpers'

// Who else goes by a slot open for resharding: a replica of either side from
// Valkey 8.0, a blocked command that a ready key makes run again from 7.2
// (#890), and an EXEC whose queue a touched WATCH emptied, which goes by it no
// more (#900). Run against real clusters of redis 6.2.14, 7.0.15, 7.2.17,
// 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. Every test opens a slot of its own (a
// random hash tag) and closes it again.

const testRunner = new TestRunner()
const profileIn = (...names: string[]) => names.includes(activeProfile)
const valkey = activeProfile.startsWith('valkey')
const valkey9 = activeProfile === 'valkey-9.0'
const reexecutes = !profileIn('redis-6.2', 'redis-7.0')
// The keys of a queue are looked up as they are queued, before Valkey 9.0.
const queuedReply = (refusal: string) => (valkey9 ? QUEUED : refusal)

const OK = '+OK\r\n'
const NIL = '$-1\r\n'
const NIL_ARRAY = '*-1\r\n'
const QUEUED = '+QUEUED\r\n'
const TRYAGAIN = '-TRYAGAIN Multiple keys request during rehashing of slot\r\n'
const CROSSSLOT = "-CROSSSLOT Keys in request don't hash to the same slot\r\n"
const READONLY = "-READONLY You can't write against a read only replica.\r\n"
const EXECABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'
const NON_LOCAL =
  '-ERR Script attempted to access a non local key in a cluster node\r\n'

const suite = `Raw TCP clients of an open slot (${testRunner.getBackendName()}, ${activeProfile})`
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

  async function readonly(port: number): Promise<RawRedisConnection> {
    const connection = await connect(port)
    await expectReply(connection, ['READONLY'], OK)
    return connection
  }

  /** The reply that ends a blocked command. */
  async function readText(connection: RawRedisConnection): Promise<string> {
    return (await connection.readRawFrame()).toString()
  }

  /** The masters, that of `key` first, each with a replica. */
  async function shards(key: string) {
    const owner = (await rawSlotOwner(ports, key)).port
    const conn = await connect(ports[0])
    conn.write(commandFrame('CLUSTER', 'NODES'))
    const nodes = respText(await conn.readFrame())
      .trim()
      .split('\n')
      .map(line => {
        const [id, address, flags, masterId] = line.split(' ')
        const port = Number(/:(\d+)@/.exec(address)?.[1])
        return { id, port, masterId, master: flags.includes('master') }
      })
    const masters = nodes
      .filter(node => node.master)
      .sort((a, b) => Number(b.port === owner) - Number(a.port === owner))
    return masters.map(({ id, port }) => {
      const replica = nodes.find(node => node.masterId === id)
      assert.ok(replica)
      return { id, port, replica: replica.port }
    })
  }

  /**
   * A slot that `open()` makes MIGRATING from its owner (`source`) to another
   * master (`target`). `close()` drops its `keys` and makes it stable again.
   */
  async function pickSlot() {
    const tag = `{open:${randomKey()}}`
    const slot = String(clusterKeySlot(tag))
    const [source, target] = await shards(tag)
    const onSource = await connect(source.port)
    const onTarget = await connect(target.port)
    const keys = {
      here: `${tag}here`,
      missing: `${tag}missing`,
      gone: `${tag}gone`,
      stream: `${tag}stream`,
    }
    return {
      tag,
      keys,
      source,
      target,
      onSource,
      onTarget,
      ask: `-ASK ${slot} 127.0.0.1:${target.port}\r\n`,
      moved: `-MOVED ${slot} 127.0.0.1:${source.port}\r\n`,
      async open() {
        const setslot = ['CLUSTER', 'SETSLOT', slot]
        await expectReply(onTarget, [...setslot, 'IMPORTING', source.id], OK)
        await expectReply(onSource, [...setslot, 'MIGRATING', target.id], OK)
      },
      async close() {
        for (const conn of [onTarget, onSource]) {
          await send(conn, ['CLUSTER', 'SETSLOT', slot, 'STABLE'])
        }
        await send(onSource, ['DEL', ...Object.values(keys)])
      },
    }
  }

  /** The replies to `commands`, all sent on `conn`. */
  async function expectReplies(
    conn: RawRedisConnection,
    replies: Array<[command: string[], reply: string]>,
  ): Promise<void> {
    for (const [command, reply] of replies) {
      await expectReply(conn, command, reply)
    }
  }

  test("a replica of the source goes by its master's open slot from Valkey 8.0", async () => {
    const slot = await pickSlot()
    const { here, missing, gone } = slot.keys
    const ask = (otherwise: string) => (valkey ? slot.ask : otherwise)
    const tryAgain = (otherwise: string) => (valkey ? TRYAGAIN : otherwise)
    const script = (body: string, ...keys: string[]) => [
      'EVAL',
      `return redis.pcall(${body})`,
      String(keys.length),
      ...keys,
    ]
    await expectReply(slot.onSource, ['SET', here, '1'], OK)
    await slot.open()
    try {
      const replica = await readonly(slot.source.replica)
      await eventually(() => expectReply(replica, ['GET', here], '$1\r\n1\r\n'))
      await eventually(() => expectReply(replica, ['GET', missing], ask(NIL)))
      await expectReplies(replica, [
        [['MGET', missing, gone], ask(`*2\r\n${NIL}${NIL}`)],
        [['MGET', here, missing], tryAgain(`*2\r\n$1\r\n1\r\n${NIL}`)],
        [['EXISTS', missing], ask(':0\r\n')],
        // Ahead of the MOVED a write gets on a replica.
        [['SET', missing, '1'], ask(slot.moved)],
        [['SET', here, '1'], slot.moved],
        [['MOVE', here, '1'], valkey9 ? TRYAGAIN : slot.moved],
        // MIGRATE runs on a master with the slot open, not on a replica.
        [['MIGRATE', '127.0.0.1', '1', missing, '0', '1000'], ask(slot.moved)],
        [['ASKING'], OK],
        [['GET', missing], ask(NIL)],
        [script(`'get', KEYS[1]`, missing), ask(NIL)],
        [script(`'get', '${missing}'`, here), valkey ? NON_LOCAL : NIL],
      ])

      const other = await connect(slot.source.replica)
      await expectReply(other, ['GET', missing], slot.moved)
      await expectReply(other, ['READONLY'], OK)
      await expectReply(other, ['GET', missing], ask(NIL))
      await expectReply(other, ['READWRITE'], OK)
      await expectReply(other, ['GET', missing], slot.moved)
    } finally {
      await slot.close()
    }
  })

  test('a transaction on a replica of the source', async () => {
    const slot = await pickSlot()
    const { here, missing } = slot.keys
    await expectReply(slot.onSource, ['SET', here, '1'], OK)
    await slot.open()
    try {
      const replica = await readonly(slot.source.replica)
      await eventually(() => expectReply(replica, ['GET', here], '$1\r\n1\r\n'))
      await expectReplies(replica, [
        [['MULTI'], OK],
        [['GET', missing], valkey ? queuedReply(slot.ask) : QUEUED],
        [['EXEC'], !valkey ? `*1\r\n${NIL}` : valkey9 ? slot.ask : EXECABORT],
        [['MULTI'], OK],
        [['MGET', here, missing], valkey ? queuedReply(TRYAGAIN) : QUEUED],
        [
          ['EXEC'],
          !valkey
            ? `*1\r\n*2\r\n$1\r\n1\r\n${NIL}`
            : valkey9
              ? TRYAGAIN
              : EXECABORT,
        ],
        // Valkey 9.0 leaves the keys to EXEC, so the write is what counts.
        [['MULTI'], OK],
        [
          ['SET', missing, '1'],
          activeProfile === 'valkey-8.0' ? slot.ask : slot.moved,
        ],
        [['EXEC'], EXECABORT],
      ])
    } finally {
      await slot.close()
    }
  })

  test('a replica of the target serves a client that sent ASKING from Valkey 8.0', async () => {
    const slot = await pickSlot()
    const { here, missing } = slot.keys
    const { moved } = slot
    const served = (reply: string) => (valkey ? reply : moved)
    await slot.open()
    try {
      const replica = await readonly(slot.target.replica)
      await expectReplies(replica, [
        [['GET', here], moved],
        [['ASKING'], OK],
        [['GET', here], served(NIL)],
        [['GET', here], moved],
        [['ASKING'], OK],
        [['MGET', here, missing], served(TRYAGAIN)],
        [['ASKING'], OK],
        [['SET', here, '1'], served(READONLY)],
        [['ASKING'], OK],
        [['MULTI'], OK],
        [['GET', here], served(QUEUED)],
        [['EXEC'], valkey ? `*1\r\n${NIL}` : EXECABORT],
        [['ASKING'], OK],
        [['MULTI'], OK],
        [['MGET', here, missing], valkey ? queuedReply(TRYAGAIN) : moved],
        [['EXEC'], valkey9 ? TRYAGAIN : EXECABORT],
      ])
      const other = await connect(slot.target.replica)
      await expectReply(other, ['ASKING'], OK)
      await expectReply(other, ['GET', here], moved)
    } finally {
      await slot.close()
    }
  })

  // A real redis 7.2.4 crashes on these; 7.2.17 answers.
  const crashes =
    activeProfile === 'redis-7.2' &&
    testRunner.getBackendName() !== 'Mock Redis Server' &&
    process.env.REDIS_CLUSTER_PORTS === undefined
  const blocking = { skip: crashes && 'redis 7.2.4 crashes' }

  /**
   * Block `conn` in `command`, and return once the node counts it as blocked.
   * The function returned asserts that it still does.
   */
  async function block(
    conn: RawRedisConnection,
    port: number,
    command: string[],
  ): Promise<() => Promise<void>> {
    const name = `blocked:${randomKey()}`
    await expectReply(conn, ['CLIENT', 'SETNAME', name], OK)
    conn.write(commandFrame(...command))
    const admin = await connect(port)
    const isBlocked = async () => {
      admin.write(commandFrame('CLIENT', 'LIST'))
      const line = respText(await admin.readFrame())
        .split('\n')
        .find(client => client.includes(`name=${name} `))
      assert.match(line ?? '', / flags=[a-zA-Z]*b/)
    }
    await eventually(isBlocked)
    return isBlocked
  }

  const readGroup = (...keys: string[]) => [
    ...['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0', 'STREAMS'],
    ...keys,
    ...keys.map(() => '>'),
  ]

  test(
    'a blocked XREADGROUP that runs again is routed again from 7.2',
    blocking,
    async () => {
      const slot = await pickSlot()
      const { stream, here } = slot.keys
      const create = (key: string) =>
        expectReply(
          slot.onSource,
          ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
          OK,
        )
      const unblocked = '-UNBLOCKED the stream key no longer exists\r\n'
      for (const [keys, reply] of [
        [[stream], slot.ask],
        [[here, stream], TRYAGAIN],
      ] as const) {
        for (const key of keys) await create(key)
        const blocked = await connect(slot.source.port)
        await block(blocked, slot.source.port, readGroup(...keys))
        await slot.open()
        try {
          await expectReply(slot.onSource, ['DEL', stream], ':1\r\n')
          if (activeProfile === 'redis-6.2') {
            // 6.2 keeps it blocked.
            blocked.close()
          } else {
            assert.strictEqual(
              await readText(blocked),
              reexecutes ? reply : unblocked,
            )
            await expectReply(blocked, ['PING'], '+PONG\r\n')
          }
        } finally {
          await slot.close()
        }
      }
    },
  )

  test(
    'a blocked XREADGROUP whose key is still there is served',
    blocking,
    async () => {
      const slot = await pickSlot()
      const { stream } = slot.keys
      await expectReply(
        slot.onSource,
        ['XGROUP', 'CREATE', stream, 'g', '$', 'MKSTREAM'],
        OK,
      )
      const blocked = await connect(slot.source.port)
      await block(blocked, slot.source.port, readGroup(stream))
      await slot.open()
      try {
        await send(slot.onSource, ['XADD', stream, '1-1', 'f', 'v'])
        assert.strictEqual(
          await readText(blocked),
          `*1\r\n*2\r\n$${stream.length}\r\n${stream}\r\n` +
            '*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n',
        )
      } finally {
        await slot.close()
      }
    },
  )

  const read = (stream: string, missing: string, id = '$') => [
    ...['XREAD', 'BLOCK', '0', 'STREAMS', stream, missing, id, '$'],
  ]
  const entry = (stream: string, id: string) =>
    `*1\r\n*2\r\n$${stream.length}\r\n${stream}\r\n` +
    `*1\r\n*2\r\n$3\r\n${id}\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n`

  test(
    'a blocked XREAD with a missing key is TRYAGAIN once an entry wakes it',
    blocking,
    async () => {
      const slot = await pickSlot()
      const { stream, missing } = slot.keys
      const add = (id: string) =>
        send(slot.onSource, ['XADD', stream, id, 'f', 'v'])
      await add('1-1')
      const createGroup = () =>
        expectReply(slot.onSource, ['XGROUP', 'CREATE', stream, 'g', '$'], OK)
      const blocked = await connect(slot.source.port)
      const stillBlocked = await block(
        blocked,
        slot.source.port,
        read(stream, missing),
      )
      await slot.open()
      try {
        // None makes the stream ready, so the command does not run again.
        await expectReply(
          slot.onSource,
          ['XTRIM', stream, 'MAXLEN', '0'],
          ':1\r\n',
        )
        await expectReply(slot.onSource, ['EXPIRE', stream, '100'], ':1\r\n')
        await createGroup()
        await stillBlocked()
        await add('2-1')
        assert.strictEqual(
          await readText(blocked),
          reexecutes ? TRYAGAIN : entry(stream, '2-1'),
        )
      } finally {
        await slot.close()
      }

      // Destroying a group makes the stream ready too.
      await add('1-1')
      await createGroup()
      const reader = await connect(slot.source.port)
      const readerBlocked = await block(
        reader,
        slot.source.port,
        read(stream, missing),
      )
      await slot.open()
      try {
        await expectReply(
          slot.onSource,
          ['XGROUP', 'DESTROY', stream, 'g'],
          ':1\r\n',
        )
        if (!reexecutes) {
          await readerBlocked()
          await add('2-1')
        }
        assert.strictEqual(
          await readText(reader),
          reexecutes ? TRYAGAIN : entry(stream, '2-1'),
        )
      } finally {
        await slot.close()
      }

      // An entry that is not the one it waits for makes it run again too.
      if (!reexecutes) return
      await add('1-1')
      const waiting = await connect(slot.source.port)
      await block(waiting, slot.source.port, read(stream, missing, '9-0'))
      await slot.open()
      try {
        await add('2-1')
        assert.strictEqual(await readText(waiting), TRYAGAIN)
      } finally {
        await slot.close()
      }
    },
  )

  test(
    'a READONLY client blocked on a replica of the source',
    blocking,
    async () => {
      const slot = await pickSlot()
      const { stream, missing } = slot.keys
      await send(slot.onSource, ['XADD', stream, '1-1', 'f', 'v'])
      const blocked = await readonly(slot.source.replica)
      await eventually(() => expectReply(blocked, ['XLEN', stream], ':1\r\n'))
      await block(blocked, slot.source.replica, read(stream, missing))
      await slot.open()
      try {
        await send(slot.onSource, ['XADD', stream, '2-1', 'f', 'v'])
        assert.strictEqual(
          await readText(blocked),
          valkey ? TRYAGAIN : entry(stream, '2-1'),
        )
      } finally {
        await slot.close()
      }
    },
  )

  test('EXEC after a touched WATCH does not route the queue from Valkey 8.0', async () => {
    const slot = await pickSlot()
    const { here, missing } = slot.keys
    const conn = await connect(slot.source.port)
    const run = async (
      queue: string[][],
      touch: (() => Promise<void>) | undefined,
      reply: string,
    ) => {
      await expectReply(slot.onSource, ['SET', here, '0'], OK)
      await expectReply(conn, ['WATCH', here], OK)
      await expectReply(conn, ['MULTI'], OK)
      for (const command of queue) await expectReply(conn, command, QUEUED)
      await touch?.()
      await slot.open()
      try {
        await expectReply(conn, ['EXEC'], reply)
        await expectReply(conn, ['EXEC'], '-ERR EXEC without MULTI\r\n')
      } finally {
        await slot.close()
      }
    }
    const touch = () => expectReply(slot.onSource, ['SET', here, 't'], OK)
    const nil = (otherwise: string) => (valkey ? NIL_ARRAY : otherwise)

    await run([['GET', missing]], undefined, slot.ask)
    await run([['GET', missing]], touch, nil(slot.ask))
    await run(
      [['MGET', here, missing]],
      touch,
      nil(activeProfile === 'redis-6.2' ? slot.ask : TRYAGAIN),
    )
  })

  test('EXEC of a cross-slot queue after a touched WATCH', async () => {
    const slot = await pickSlot()
    const { here } = slot.keys
    let other: string
    do {
      other = `{open:${randomKey()}}`
    } while (
      clusterKeySlot(other) === clusterKeySlot(here) ||
      (await rawSlotOwner(ports, other)).port !== slot.source.port
    )
    const conn = await connect(slot.source.port)
    const touches: Array<[(() => Promise<void>) | undefined, string]> = [
      [undefined, CROSSSLOT],
      [
        () => expectReply(slot.onSource, ['SET', here, 't'], OK),
        valkey ? NIL_ARRAY : CROSSSLOT,
      ],
      [
        // The lookup removes the key once it has expired.
        async () => {
          await expectReply(slot.onSource, ['PEXPIRE', here, '1'], ':1\r\n')
          await eventually(() =>
            expectReply(slot.onSource, ['EXISTS', here], ':0\r\n'),
          )
        },
        valkey ? NIL_ARRAY : CROSSSLOT,
      ],
    ]
    try {
      for (const [touch, reply] of touches) {
        await expectReply(slot.onSource, ['SET', here, '0'], OK)
        await expectReplies(conn, [
          [['WATCH', here], OK],
          [['MULTI'], OK],
          [['SET', here, '1'], QUEUED],
          [['SET', other, '1'], QUEUED],
        ])
        await touch?.()
        await expectReply(conn, ['EXEC'], reply)
        await expectReply(conn, ['EXEC'], '-ERR EXEC without MULTI\r\n')
        await expectReply(conn, ['GET', other], NIL)
      }
    } finally {
      await slot.close()
    }
  })
})
