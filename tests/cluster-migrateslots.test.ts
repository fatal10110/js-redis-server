import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { createByteCluster, type ByteClient } from './valkey-cluster'
import { parseKeyspaceNotifyFlags } from '../src/state'

// #845: CLUSTER MIGRATESLOTS, GETSLOTMIGRATIONS and CANCELSLOTMIGRATIONS of
// Valkey 9.0. Every reply, event and push was captured from real valkey 9.0.0
// clusters (two masters with a replica each, four databases). `bar` and
// `{bar}...` hash to slot 5061 (master-0), `foo` to 12182 (master-1).

const open: { close(): void }[] = []

afterEach(() => {
  while (open.length > 0) open.pop()?.close()
})

function createCluster(options: { masters?: number } = {}) {
  const cluster = createByteCluster('valkey-9.0', {
    masters: 2,
    replicasPerMaster: 1,
    databasesPerNode: 4,
    ...options,
  })
  open.push(cluster)
  const node = (id: string) => {
    const found = cluster.nodes.find(candidate => candidate.id === id)
    assert.ok(found)
    return found
  }
  return {
    ...cluster,
    a: node('master-0'),
    b: node('master-1'),
    replicaOfA: node('replica-0-master-0'),
    replicaOfB: node('replica-0-master-1'),
  }
}

async function settle(): Promise<void> {
  for (let i = 0; i < 10; i++) await nextLoop()
}

async function assertReplies(
  run: ByteClient,
  rows: readonly (readonly [string | string[], string])[],
) {
  for (const [command, reply] of rows) {
    assert.strictEqual(await run(command), reply, String(command))
  }
}

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`
const error = (text: string) => `-ERR ${text}\r\n`
const OK = '+OK\r\n'
const QUEUED = '+QUEUED\r\n'
const migrate = 'CLUSTER MIGRATESLOTS SLOTSRANGE 5061 5061 NODE master-1'
const moved = '-MOVED 5061 127.0.0.1:7001\r\n'
const NONE = error('No migrations ongoing')

/** A job's entry, its name and times replaced. */
function entry(
  operation: 'EXPORT' | 'IMPORT',
  ranges: string,
  state: string,
  { message = '', tracking = false, target = 'master-1', resp3 = false } = {},
): string {
  const head = resp3 ? `%${tracking ? 9 : 11}` : `*${tracking ? 18 : 22}`
  return [
    `${head}\r\n`,
    bulk('name') + '<name>',
    bulk('operation') + bulk(operation),
    bulk('slot_ranges') + bulk(ranges),
    tracking ? '' : bulk('target_node') + bulk(target),
    tracking ? '' : bulk('source_node') + bulk('master-0'),
    bulk('create_time') + '<time>',
    bulk('last_update_time') + '<time>',
    bulk('last_ack_time') + '<time>',
    bulk('state') + bulk(state),
    bulk('message') + bulk(message),
    bulk('cow_size') + ':0\r\n',
  ].join('')
}

const masked = (reply: string) =>
  reply
    .replace(/\$40\r\n[0-9a-f]{40}\r\n/g, '<name>')
    .replace(/_time\r\n:\d{10}\r\n/g, '_time\r\n<time>')

async function assertJobs(run: ByteClient, entries: string[]) {
  assert.strictEqual(
    masked(await run('CLUSTER GETSLOTMIGRATIONS')),
    `*${entries.length}\r\n${entries.join('')}`,
  )
}

describe('CLUSTER MIGRATESLOTS arguments (valkey-9.0)', () => {
  test('are refused as a whole', async () => {
    const { a, connect } = createCluster()
    const run = connect(a)
    const syntax = error('syntax error')
    const slot = error('Invalid or out of range slot')
    const none = error('No slot ranges specified')
    const arity = (name: string) =>
      error(`wrong number of arguments for 'cluster|${name}' command`)
    const go = 'CLUSTER MIGRATESLOTS'
    const unknown = '0'.repeat(40)
    await assertReplies(run, [
      ['CLUSTER GETSLOTMIGRATIONS', '*0\r\n'],
      ['CLUSTER CANCELSLOTMIGRATIONS', NONE],
      ['CLUSTER GETSLOTMIGRATIONS x', arity('getslotmigrations')],
      ['CLUSTER CANCELSLOTMIGRATIONS x', arity('cancelslotmigrations')],
      [go, arity('migrateslots')],
      [`${go} SLOTSRANGE`, arity('migrateslots')],
      [`${go} x y`, syntax],
      [
        `${go} SLOTSRANGE 0`,
        // Arity -4: `SLOTSRANGE 0` is enough to get here.
        error('No end slot for final slot range'),
      ],
      [`${go} SLOTSRANGE x y`, none],
      [`${go} SLOTSRANGE NODE x`, none],
      [`${go} SLOTSRANGE 0 x`, slot],
      [`${go} SLOTSRANGE -1 2`, slot],
      [`${go} SLOTSRANGE 0 16384`, slot],
      [
        `${go} SLOTSRANGE 2 1`,
        error('Start slot number 2 is greater than end slot number 1.'),
      ],
      [
        `${go} SLOTSRANGE 0 1 1 2 NODE master-1`,
        error('Slot range 1-2 overlaps with previous range 0-1.'),
      ],
      [`${go} SLOTSRANGE 0 1`, syntax],
      [`${go} SLOTSRANGE 0 1 NODE`, syntax],
      [`${go} SLOTSRANGE 0 1 FOO x`, syntax],
      [`${go} SLOTSRANGE 0 1 NODE master-1 x`, syntax],
      [`${go} SLOTSRANGE 0 1 NODE master-1 SLOTSRANGE`, none],
      [
        `${go} SLOTSRANGE 0 16383 NODE master-1`,
        error('Requested slots span multiple shards'),
      ],
      [
        `${go} SLOTSRANGE 12182 12182 NODE master-0`,
        error('Slots are not served by this node.'),
      ],
      [
        `${go} SLOTSRANGE 0 1 NODE master-1 SLOTSRANGE 1 2 NODE master-1`,
        error('Slot ranges in migrations overlap'),
      ],
      [`${go} SLOTSRANGE 0 1 NODE nosuch`, error('Invalid node name: nosuch')],
      [
        [...`${go} SLOTSRANGE 0 1 NODE`.split(' '), 'a\r\nb'],
        error('Invalid node name: a  b'),
      ],
      [
        [...`${go} SLOTSRANGE 0 1 NODE`.split(' '), 'a\0b'],
        error('Invalid node name: a'),
      ],
      [
        `${go} SLOTSRANGE 0 1 NODE ${unknown}`,
        error(`Unknown node name: ${unknown}`),
      ],
      [
        `${go} SLOTSRANGE 0 1 NODE master-0`,
        error('Target node can not be this node.'),
      ],
      [
        `${go} SLOTSRANGE 0 1 NODE master-1 SLOTSRANGE 2 3 NODE nosuch`,
        error('Invalid node name: nosuch'),
      ],
    ])
    await settle()
    await assertReplies(run, [['CLUSTER GETSLOTMIGRATIONS', '*0\r\n']])
  })

  test('a replica and slots opened by hand', async () => {
    const { a, replicaOfA, connect } = createCluster()
    await assertReplies(connect(replicaOfA), [
      [
        'CLUSTER MIGRATESLOTS x y',
        error('Slot migration can only be used on primary nodes.'),
      ],
      ['CLUSTER GETSLOTMIGRATIONS', '*0\r\n'],
      ['CLUSTER CANCELSLOTMIGRATIONS', NONE],
    ])
    await assertReplies(connect(a), [
      ['CLUSTER SETSLOT 7 MIGRATING master-1', OK],
      [migrate, error('Slots are being manually migrated')],
      ['CLUSTER SETSLOT 12182 IMPORTING master-1', OK],
      [migrate, error('Slots are being manually imported')],
    ])
  })

  for (const profile of ['redis-6.2', 'redis-8.0', 'valkey-8.0'] as const) {
    test(`are an unknown subcommand on ${profile}`, async () => {
      const cluster = createByteCluster(profile)
      open.push(cluster)
      const run = cluster.connect()
      for (const name of [
        'MIGRATESLOTS SLOTSRANGE 0 1 NODE master-0',
        'GETSLOTMIGRATIONS',
        'CANCELSLOTMIGRATIONS',
      ]) {
        const sent = name.split(' ')[0]
        assert.strictEqual(
          await run(`CLUSTER ${name}`),
          profile === 'redis-6.2'
            ? error(
                `Unknown subcommand or wrong number of arguments for '${sent}'. Try CLUSTER HELP.`,
              )
            : error(`unknown subcommand '${sent}'. Try CLUSTER HELP.`),
        )
      }
    })
  }
})

describe('CLUSTER MIGRATESLOTS (valkey-9.0)', () => {
  test('moves the slot and its keys of every database', async () => {
    const { a, b, replicaOfA, replicaOfB, connect } = createCluster()
    const onA = connect(a)
    const onB = connect(b)
    await onA('SET bar 1')
    await onA('SET {bar}t 1 EX 1000')
    await onA('SET a{b}c other')
    await onA('SELECT 1')
    await onA('SET {bar}1 1')
    await onA('SELECT 0')
    assert.strictEqual(await onA(migrate), OK)
    await settle()

    await assertReplies(onA, [
      ['GET bar', moved],
      ['CLUSTER COUNTKEYSINSLOT 5061', ':0\r\n'],
      ['DBSIZE', ':1\r\n'],
      [migrate, error('Slots are not served by this node.')],
      ['CLUSTER CANCELSLOTMIGRATIONS', NONE],
    ])
    await assertReplies(onB, [
      ['GET bar', '$1\r\n1\r\n'],
      ['TTL {bar}t', ':1000\r\n'],
      ['CLUSTER COUNTKEYSINSLOT 5061', ':2\r\n'],
      ['SELECT 1', OK],
      ['GET {bar}1', '$1\r\n1\r\n'],
      ['CLUSTER CANCELSLOTMIGRATIONS', NONE],
    ])
    await assertReplies(connect(replicaOfA), [['DBSIZE', ':1\r\n']])
    await assertReplies(connect(replicaOfB), [['DBSIZE', ':2\r\n']])

    await assertJobs(onA, [entry('EXPORT', '5061-5061', 'success')])
    await assertJobs(onB, [entry('IMPORT', '5061-5061', 'success')])
    await assertJobs(connect(replicaOfA), [])
    await assertJobs(connect(replicaOfB), [
      entry('IMPORT', '5061-5061', 'success', { tracking: true }),
    ])
    await onB('HELLO 3')
    await assertJobs(onB, [
      entry('IMPORT', '5061-5061', 'success', { resp3: true }),
    ])
    const name = /\$40\r\n(\w+)/
    assert.strictEqual(
      name.exec(await onA('CLUSTER GETSLOTMIGRATIONS'))?.[1],
      name.exec(await onB('CLUSTER GETSLOTMIGRATIONS'))?.[1],
    )
  })

  test('several groups: the first is the newest job', async () => {
    const { a, b, connect, topology } = createCluster({ masters: 3 })
    const run = connect(a)
    await assertReplies(run, [
      [
        'cluster migrateslots slotsrange 7 7 2 3 node master-1 slotsrange 9 9 node master-2 slotsrange 5 5 node master-1',
        OK,
      ],
    ])
    await settle()
    await assertJobs(run, [
      entry('EXPORT', '7-7 2-3', 'success'),
      entry('EXPORT', '9-9', 'success', { target: 'master-2' }),
      entry('EXPORT', '5-5', 'success'),
    ])
    // A real target lists them in the order they reached it: this or 5-5 first.
    await assertJobs(connect(b), [
      entry('IMPORT', '7-7 2-3', 'success'),
      entry('IMPORT', '5-5', 'success'),
    ])
    assert.deepStrictEqual(
      [1, 2, 3, 4, 5, 7, 9].map(slot => topology.getSlotOwner(slot)?.id),
      [
        'master-0',
        'master-1',
        'master-1',
        'master-0',
        'master-1',
        'master-1',
        'master-2',
      ],
    )
  })

  test('two nodes trade slots at the same time', async () => {
    const { a, b, connect, topology } = createCluster()
    await Promise.all([
      connect(a)('CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE master-1'),
      connect(b)('CLUSTER MIGRATESLOTS SLOTSRANGE 12182 12182 NODE master-0'),
    ])
    await settle()
    assert.strictEqual(topology.getSlotOwner(1)?.id, 'master-1')
    assert.strictEqual(topology.getSlotOwner(12182)?.id, 'master-0')
  })

  test('the new owner has the greatest config epoch', async () => {
    const { a, b, connect } = createCluster()
    const epochs = async (run: ByteClient) =>
      (await run('CLUSTER INFO')).match(/(current|my)_epoch:\d+/g)
    // master-1 has it already.
    await connect(a)('CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE master-1')
    await settle()
    assert.deepStrictEqual(await epochs(connect(b)), [
      'current_epoch:2',
      'my_epoch:2',
    ])
    await connect(b)('CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE master-0')
    await settle()
    assert.deepStrictEqual(await epochs(connect(a)), [
      'current_epoch:3',
      'my_epoch:3',
    ])
  })

  test('a target that refuses fails the job', async () => {
    const { a, b, replicaOfB, connect, topology } = createCluster()
    const run = connect(a)
    const failed = (why: string, target = 'master-1') =>
      entry('EXPORT', '1-1', 'failed', {
        message: `Received error during handshake to target: -ERR ${why}\r\n`,
        target,
      })
    const go = 'CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE'
    await assertReplies(run, [[`${go} ${replicaOfB.id}`, OK]])
    await settle()
    await connect(b)('CLUSTER SETSLOT 100 IMPORTING master-0')
    await assertReplies(run, [[`${go} master-1`, OK]])
    await settle()
    await connect(b)('CLUSTER SETSLOT 100 STABLE')
    await connect(b)('CLUSTER SETSLOT 12182 MIGRATING master-0')
    await assertReplies(run, [[`${go} master-1`, OK]])
    await settle()
    await assertJobs(run, [
      failed('Slots are being manually migrated'),
      failed('Slots are being manually imported'),
      failed(
        'Slot migration can only be used on primary nodes.',
        replicaOfB.id,
      ),
    ])
    await assertJobs(connect(b), [])
    assert.strictEqual(topology.getSlotOwner(1)?.id, 'master-0')
  })

  test('is in progress until its EXEC is over', async () => {
    const { a, b, connect, topology } = createCluster()
    const run = connect(a)
    const connecting = entry('EXPORT', '5061-5061', 'connecting')
    const exec = async (...commands: string[]) => {
      await run('MULTI')
      for (const command of commands) {
        assert.strictEqual(await run(command), QUEUED, command)
      }
      return masked(await run('EXEC'))
    }

    assert.strictEqual(
      await exec(migrate, 'CLUSTER CANCELSLOTMIGRATIONS'),
      `*2\r\n${OK}${OK}`,
    )
    await settle()
    await assertJobs(run, [entry('EXPORT', '5061-5061', 'cancelled')])
    assert.strictEqual(topology.getSlotOwner(5061)?.id, 'master-0')

    await run('CONFIG SET cluster-slot-migration-log-max-len 0')
    await assertJobs(run, [])
    assert.strictEqual(
      await exec(migrate, 'FLUSHDB', 'CLUSTER GETSLOTMIGRATIONS'),
      `*3\r\n${OK}${OK}*0\r\n`,
    )
    await run('CONFIG SET cluster-slot-migration-log-max-len 1000')
    await exec(migrate, 'FLUSHALL')
    await assertJobs(run, [
      entry('EXPORT', '5061-5061', 'failed', { message: 'Data was flushed' }),
    ])
    await settle()
    assert.strictEqual(topology.getSlotOwner(5061)?.id, 'master-0')
    await run('CONFIG SET cluster-slot-migration-log-max-len 0')
    await assertJobs(run, [])

    const busy = error('Slot export in progress.')
    assert.strictEqual(
      await exec(
        migrate,
        'CLUSTER GETSLOTMIGRATIONS',
        migrate,
        'CLUSTER SETSLOT 1 STABLE',
        'CLUSTER SETSLOT x STABLE',
        'CLUSTER FLUSHSLOT 5061',
      ),
      `*6\r\n${OK}*1\r\n${connecting}${error('I am already migrating slot 5061.')}${busy}${busy}${OK}`,
    )
    await settle()
    assert.strictEqual(topology.getSlotOwner(5061)?.id, 'master-1')
    await assertReplies(run, [['CLUSTER SETSLOT 1 STABLE', OK]])
    await assertReplies(connect(b), [['CLUSTER SETSLOT 1 STABLE', OK]])
  })

  test('fails when the slot goes elsewhere meanwhile', async () => {
    const { a, b, connect, topology } = createCluster()
    const run = connect(a)
    // The migration needs a turn of the target.
    const turn = await b.state.turnQueue.waitTurn()
    await run(migrate)
    topology.assignSlot(5061, b.id)
    turn.release()
    await settle()
    await assertJobs(run, [
      entry('EXPORT', '5061-5061', 'failed', {
        message: 'Slots are no longer owned by myself',
      }),
    ])
  })

  test('runs from scripts, EVAL_RO included', async () => {
    const { a, connect } = createCluster()
    const run = connect(a)
    const call = (...args: string[]) =>
      `return redis.pcall('cluster',${args.map(arg => `'${arg}'`).join(',')})`
    for (const evaluate of ['EVAL', 'EVAL_RO']) {
      await assertReplies(run, [
        [[evaluate, call('getslotmigrations'), '0'], '*0\r\n'],
        [[evaluate, call('cancelslotmigrations'), '0'], NONE],
        [
          [
            evaluate,
            call('migrateslots', 'slotsrange', '1', '1', 'node', 'x'),
            '0',
          ],
          error('Invalid node name: x'),
        ],
      ])
    }
  })
})

describe('what the clients see of a migration (valkey-9.0)', () => {
  test('keyspace events, on the target and the replicas only', async () => {
    const { nodes, a, b, connect } = createCluster()
    const run = connect(a)
    const many = (count: number, item: (index: number) => string) =>
      Array.from({ length: count }, (_, index) => item(index)).join(' ')
    for (const command of [
      'SET bar 1',
      'SET {bar}t 1 EX 1000',
      `RPUSH {bar}l ${many(130, i => `e${i}`)}`,
      `SADD {bar}s ${many(130, i => `m${i}`)}`,
      `ZADD {bar}z ${many(128, i => `${i} m${i}`)}`,
      `HSET {bar}h ${many(130, i => `f${i} v`)}`,
      'HSET {bar}hx f v g v',
      'HEXPIRE {bar}hx 1000 FIELDS 1 f',
      'XADD {bar}x 1-1 f v',
      'XADD {bar}x 2-1 f v',
      'XGROUP CREATE {bar}x g 0',
      'XREADGROUP GROUP g c COUNT 1 STREAMS {bar}x >',
      'XGROUP CREATECONSUMER {bar}x g c2',
      'XGROUP CREATE {bar}xe g $ MKSTREAM',
      'SELECT 1',
      'SET {bar}1 1',
    ]) {
      const reply = await run(command)
      assert.ok(!reply.startsWith('-'), `${command}: ${reply}`)
    }
    await settle()
    const events = new Map<string, string[]>()
    for (const { id, state } of nodes) {
      const seen: string[] = []
      events.set(id, seen)
      state.notifyKeyspaceEvents = parseKeyspaceNotifyFlags('AEn')!
      state.pubsubBroker.psubscribe(Buffer.from('*'), ({ channel, message }) =>
        seen.push(`${channel} ${message}`.replace('__keyevent@', '')),
      )
    }
    await run(migrate)
    await settle()
    const imported = [
      ...['new', 'set'].map(event => `0__:${event} bar`),
      ...['new', 'set', 'expire'].map(event => `0__:${event} {bar}t`),
      ...['new', 'rpush', 'rpush', 'rpush'].map(name => `0__:${name} {bar}l`),
      ...['new', 'sadd', 'sadd', 'sadd'].map(name => `0__:${name} {bar}s`),
      ...['new', 'zadd', 'zadd'].map(event => `0__:${event} {bar}z`),
      ...['new', 'hset', 'hset', 'hset'].map(name => `0__:${name} {bar}h`),
      ...['new', 'hset', 'hexpire', 'hset'].map(name => `0__:${name} {bar}hx`),
      ...[
        'new',
        'xadd',
        'xadd',
        'xsetid',
        'xgroup-create',
        'xgroup-createconsumer',
        'xgroup-createconsumer',
      ].map(event => `0__:${event} {bar}x`),
      ...['new', 'xadd', 'xtrim', 'xsetid', 'xgroup-create'].map(
        event => `0__:${event} {bar}xe`,
      ),
      ...['new', 'set'].map(event => `1__:${event} {bar}1`),
    ]
    assert.deepStrictEqual(events.get('master-0'), [])
    assert.deepStrictEqual(events.get('master-1'), imported)
    assert.deepStrictEqual(events.get('replica-0-master-1'), imported)
    assert.deepStrictEqual(events.get('replica-0-master-0'), [
      ...['', 't', 'l', 's', 'z', 'h', 'hx', 'x', 'xe'].map(
        name => `0__:del ${name ? `{bar}${name}` : 'bar'}`,
      ),
      '1__:del {bar}1',
    ])

    // The consumers are made anew: `c` by the claim of its entry.
    const consumers = await connect(b)('XINFO CONSUMERS {bar}x g')
    assert.match(
      consumers,
      /\$1\r\nc\r\n\$7\r\npending\r\n:1\r\n\$4\r\nidle\r\n:\d+\r\n\$8\r\ninactive\r\n:\d+\r\n/,
    )
    assert.match(
      consumers,
      /\$2\r\nc2\r\n\$7\r\npending\r\n:0\r\n\$4\r\nidle\r\n:\d+\r\n\$8\r\ninactive\r\n:-1\r\n/,
    )
  })

  // The target gets a key as commands, so it encodes the value anew.
  const long = 'x'.repeat(100)
  const rebuilt: readonly {
    write: readonly string[]
    source: string
    target: string
    /** Under {@link limits}, where it differs. */
    limited?: string
  }[] = [
    { write: ['APPEND K a', 'APPEND K b'], source: 'raw', target: 'embstr' },
    { write: ['APPEND K 12', 'APPEND K 3'], source: 'raw', target: 'int' },
    { write: ['PFADD K a b'], source: 'raw', target: 'embstr' },
    {
      write: ['SET K 1', 'INCRBYFLOAT K 1'],
      source: 'embstr',
      target: 'int',
    },
    {
      write: ['SADD K 3 1 2 x', 'SREM K x'],
      source: 'listpack',
      target: 'intset',
      limited: 'hashtable',
    },
    {
      write: [`SADD K a ${long}`, `SREM K ${long}`],
      source: 'hashtable',
      target: 'listpack',
    },
    {
      write: ['SADD K a b c'],
      source: 'listpack',
      target: 'listpack',
      limited: 'hashtable',
    },
    {
      write: [`ZADD K 1 a 2 ${long}`, `ZREM K ${long}`],
      source: 'skiplist',
      target: 'listpack',
      limited: 'skiplist',
    },
    {
      write: [`HSET K f v g ${long}`, 'HDEL K g'],
      source: 'hashtable',
      target: 'listpack',
      limited: 'hashtable',
    },
    {
      write: ['HSET K f v', 'HEXPIRE K 1000 FIELDS 1 f'],
      source: 'hashtable',
      target: 'hashtable',
    },
    {
      write: [`RPUSH K ${`${'x'.repeat(3000)} `.repeat(3)}y`, 'LPOP K 1'],
      source: 'quicklist',
      target: 'listpack',
      limited: 'quicklist',
    },
  ]
  const limits = {
    'set-max-intset-entries': '2',
    'set-max-listpack-entries': '2',
    'zset-max-listpack-entries': '0',
    'hash-max-listpack-entries': '0',
    'list-max-listpack-size': '1',
  }

  for (const limited of [false, true]) {
    test(`encodings, ${limited ? "the target's limits lowered" : 'default limits'}`, async () => {
      const { a, b, replicaOfB, connect } = createCluster()
      const run = connect(a)
      const onB = connect(b)
      const onReplica = connect(replicaOfB)
      await onReplica('READONLY')
      if (limited) {
        for (const [name, value] of Object.entries(limits)) {
          assert.strictEqual(await onB(`CONFIG SET ${name} ${value}`), OK)
        }
      }
      for (const [index, { write, source }] of rebuilt.entries()) {
        const key = `{bar}${index}`
        for (const command of write) {
          const reply = await run(command.replace(' K', ` ${key}`))
          assert.ok(!reply.startsWith('-'), `${command}: ${reply}`)
        }
        assert.strictEqual(
          await run(`OBJECT ENCODING ${key}`),
          bulk(source),
          write.join(),
        )
      }
      await run(migrate)
      await settle()
      for (const [index, row] of rebuilt.entries()) {
        const command = `OBJECT ENCODING {bar}${index}`
        const expected = bulk((limited && row.limited) || row.target)
        assert.strictEqual(await onB(command), expected, row.write.join())
        if (!limited) {
          assert.strictEqual(await onReplica(command), expected)
        }
      }
    })
  }

  test('what depends on the encoding: a score of -0, stream nodes', async () => {
    const { a, b, connect } = createCluster()
    const run = connect(a)
    const onB = connect(b)
    const scores = 'ZRANGE {bar}z 0 -1 WITHSCORES'
    await run(`ZADD {bar}z -0 a 2 ${long}`)
    await run(`ZREM {bar}z ${long}`)
    assert.strictEqual(await run(scores), `*2\r\n${bulk('a')}${bulk('-0')}`)
    for (const key of ['{bar}x', '{bar}y']) {
      for (let id = 1; id <= 150; id++) await run(`XADD ${key} ${id}-1 f v`)
      await run(`XTRIM ${key} MAXLEN 90`)
    }
    assert.strictEqual(await run('XTRIM {bar}x MAXLEN ~ 50'), ':40\r\n')

    await run(migrate)
    await settle()
    assert.strictEqual(await onB(scores), `*2\r\n${bulk('a')}${bulk('0')}`)
    assert.strictEqual(await onB('XTRIM {bar}y MAXLEN ~ 50'), ':0\r\n')
  })

  test('WATCH, tracking, blocked clients and shard subscribers', async () => {
    const { a, b, replicaOfA, connect } = createCluster()
    const run = connect(a)
    await run('SET bar 1')
    await run('XGROUP CREATE {bar}x g $ MKSTREAM')
    const watchers = [
      ['WATCH bar', '*-1\r\n'],
      ['WATCH {bar}missing', '*1\r\n+PONG\r\n'],
      ['WATCH a{b}c', '*1\r\n+PONG\r\n'],
    ].map(([watch, exec]) => ({ client: connect(a), watch, exec }))
    for (const { client, watch } of watchers) await client(watch)
    const onReplica = connect(replicaOfA)
    await onReplica('READONLY')
    await onReplica('WATCH bar')

    const trackers = [a, b].map(node => connect(node))
    const reader = connect(a)
    for (const tracker of trackers) {
      await tracker('HELLO 3')
      await tracker('CLIENT TRACKING ON BCAST')
    }
    await reader('HELLO 3')
    await reader('CLIENT TRACKING ON')
    await reader('GET bar')

    const subscriber = connect(a)
    await subscriber('SSUBSCRIBE {bar}ch')
    subscriber.pushes()
    const blocked = [
      connect(a)('BLPOP {bar}list 0'),
      connect(a)('XREADGROUP GROUP g c BLOCK 0 STREAMS {bar}x >'),
    ]
    await settle()
    for (const tracker of trackers) tracker.pushes()

    await run(migrate)
    await settle()
    assert.deepStrictEqual(await Promise.all(blocked), [moved, moved])
    assert.strictEqual(
      subscriber.pushes(),
      `*3\r\n${bulk('sunsubscribe')}${bulk('{bar}ch')}:0\r\n`,
    )
    const invalidated = (...keys: string[]) =>
      `>2\r\n${bulk('invalidate')}*${keys.length}\r\n${keys.map(bulk).join('')}`
    assert.strictEqual(reader.pushes(), invalidated('bar'))
    for (const tracker of trackers) {
      assert.strictEqual(tracker.pushes(), invalidated('bar', '{bar}x'))
    }
    for (const { client, watch, exec } of [
      ...watchers,
      { client: onReplica, watch: 'replica', exec: '*-1\r\n' },
    ]) {
      await client('MULTI')
      await client('PING')
      assert.strictEqual(await client('EXEC'), exec, watch)
    }
  })
})

describe('the databases of a cluster node (valkey-9.0)', () => {
  test('COUNTKEYSINSLOT and GETKEYSINSLOT use the selected one', async () => {
    const { a, connect } = createCluster()
    const run = connect(a)
    const count = 'CLUSTER COUNTKEYSINSLOT 5061'
    const keys = 'CLUSTER GETKEYSINSLOT 5061 10'
    const script =
      "redis.call('select',1) return redis.call('cluster','countkeysinslot',5061)"
    await run('SET bar 1')
    await run('SELECT 1')
    await run('MSET bar 1 {bar}1 1')
    await assertReplies(run, [
      [count, ':2\r\n'],
      [keys, `*2\r\n${bulk('bar')}${bulk('{bar}1')}`],
      ['SELECT 0', OK],
      [count, ':1\r\n'],
      [keys, `*1\r\n${bulk('bar')}`],
      [['EVAL', script, '0'], ':2\r\n'],
      ['MULTI', OK],
      ['SELECT 1', QUEUED],
      [count, QUEUED],
      ['SELECT 2', QUEUED],
      [count, QUEUED],
      [keys, QUEUED],
      ['EXEC', `*5\r\n${OK}:2\r\n${OK}:0\r\n*0\r\n`],
    ])
  })

  test('SETSLOT NODE looks for keys in every one', async () => {
    const { a, connect } = createCluster()
    const run = connect(a)
    const held = error(
      "Can't assign hashslot 5061 to a different node while I still hold keys for this hash slot.",
    )
    await run('SELECT 3')
    await run('SET bar 1')
    await assertReplies(run, [
      ['SELECT 0', OK],
      ['CLUSTER SETSLOT 5061 NODE master-1', held],
      ['CLUSTER SETSLOT 5061 MIGRATING master-1', OK],
      ['CLUSTER SETSLOT 5061 NODE master-1', held],
      ['CLUSTER FLUSHSLOT 5061', OK],
      ['CLUSTER SETSLOT 5061 NODE master-1', OK],
    ])
  })
})
