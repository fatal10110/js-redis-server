import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { createByteCluster } from './valkey-cluster'
import { parseKeyspaceNotifyFlags } from '../src/state'

// #652: CLUSTER SETSLOT's TIMEOUT, FLUSHSLOT and REPLICATE NO ONE. Every reply
// was captured from real valkey 8.0.0 and 9.0.0 clusters of one and two nodes.
// `foo` hashes to slot 12182.

type Options = Parameters<typeof createByteCluster>

function open(t: TestContext, ...args: Options) {
  const cluster = createByteCluster(...args)
  t.after(() => cluster.close())
  return cluster
}

const SLOT_ERROR = '-ERR Invalid or out of range slot\r\n'
const subcommandError = (name: string) =>
  `-ERR unknown subcommand or wrong number of arguments for '${name}'. Try CLUSTER HELP.\r\n`

async function assertReplies(
  run: (command: string) => Promise<string>,
  rows: readonly (readonly [command: string, reply: string])[],
) {
  for (const [command, reply] of rows) {
    assert.strictEqual(await run(command), reply, command)
  }
}

describe('CLUSTER SETSLOT ... TIMEOUT', () => {
  for (const profile of ['valkey-8.0', 'valkey-9.0'] as const) {
    test(`is checked after the action (${profile})`, async t => {
      const cluster = open(t, profile, { masters: 2 })
      const [own, other] = cluster.nodes
      const run = cluster.connect()
      const notInteger = '-ERR timeout is not an integer or out of range\r\n'
      await assertReplies(run, [
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT 10', '+OK\r\n'],
        ['CLUSTER SETSLOT 1 STABLE timeout 0', '+OK\r\n'],
        ['CLUSTER SETSLOT 1 STABLE FOO 1', '+OK\r\n'],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT 1 x', '+OK\r\n'],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT', '-ERR Missing timeout value\r\n'],
        [
          'CLUSTER SETSLOT 1 STABLE x TIMEOUT',
          '-ERR Missing timeout value\r\n',
        ],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT x', notInteger],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT 1.5', notInteger],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT TIMEOUT', notInteger],
        ['CLUSTER SETSLOT 1 STABLE TIMEOUT -1', '-ERR timeout is negative\r\n'],
        [
          'CLUSTER SETSLOT 1 STABLE TIMEOUT 1 TIMEOUT -1',
          '-ERR timeout is negative\r\n',
        ],
        [
          'CLUSTER SETSLOT 1 STABLE TIMEOUT 9223372036854775807',
          '-ERR timeout is out of range\r\n',
        ],
        ['CLUSTER SETSLOT x STABLE TIMEOUT x', SLOT_ERROR],
        [
          'CLUSTER SETSLOT 1 NODE nosuch TIMEOUT x',
          '-ERR Unknown node nosuch\r\n',
        ],
        [
          'CLUSTER SETSLOT 1 TIMEOUT 10',
          '-ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP\r\n',
        ],
        // A refused timeout leaves the slot as it was.
        [`CLUSTER SETSLOT 1 MIGRATING ${other.id} TIMEOUT x`, notInteger],
        [`CLUSTER SETSLOT 1 NODE ${other.id} TIMEOUT x`, notInteger],
      ])
      assert.deepStrictEqual(cluster.topology.openSlots(own.id), [])
      assert.strictEqual(cluster.topology.getSlotOwner(1)?.id, own.id)
      await assertReplies(run, [
        [`CLUSTER SETSLOT 1 MIGRATING ${other.id} TIMEOUT 5`, '+OK\r\n'],
        [`CLUSTER SETSLOT 1 NODE ${other.id} TIMEOUT 5`, '+OK\r\n'],
      ])
      assert.strictEqual(cluster.topology.getSlotOwner(1)?.id, other.id)
    })
  }
})

describe('CLUSTER FLUSHSLOT', () => {
  test('deletes the keys of a slot', async t => {
    const run = open(t, 'valkey-9.0').connect()
    await run('MSET {foo}1 a {foo}2 b')
    await run('SET bar 1')
    await assertReplies(run, [
      ['CLUSTER FLUSHSLOT 12182', '+OK\r\n'],
      ['CLUSTER COUNTKEYSINSLOT 12182', ':0\r\n'],
      ['DBSIZE', ':1\r\n'],
      ['CLUSTER FLUSHSLOT 12182 ASYNC', '+OK\r\n'],
      ['CLUSTER FLUSHSLOT 12182 sync', '+OK\r\n'],
      ['CLUSTER FLUSHSLOT 12182 NOW', '-ERR syntax error\r\n'],
      ['CLUSTER FLUSHSLOT x', SLOT_ERROR],
      ['CLUSTER FLUSHSLOT 16384', SLOT_ERROR],
      [
        'CLUSTER FLUSHSLOT',
        "-ERR wrong number of arguments for 'cluster|flushslot' command\r\n",
      ],
      ['CLUSTER FLUSHSLOT 1 ASYNC x', subcommandError('FLUSHSLOT')],
    ])
  })

  test('announces each key in every database and dirties WATCH', async t => {
    const cluster = open(t, 'valkey-9.0', { databasesPerNode: 2 })
    const [{ state }] = cluster.nodes
    const run = cluster.connect()
    await run('SET foo 1')
    await run('SELECT 1')
    await run('SET foo 2')
    const watcher = cluster.connect()
    await watcher('WATCH foo')
    const events: string[] = []
    state.notifyKeyspaceEvents = parseKeyspaceNotifyFlags('KEA')!
    state.pubsubBroker.psubscribe(Buffer.from('*'), ({ channel, message }) =>
      events.push(`${channel} ${message}`),
    )
    await assertReplies(run, [
      ['CLUSTER FLUSHSLOT 12182', '+OK\r\n'],
      ['DBSIZE', ':0\r\n'],
      ['SELECT 0', '+OK\r\n'],
      ['DBSIZE', ':0\r\n'],
    ])
    assert.deepStrictEqual(events, [
      '__keyspace@0__:foo del',
      '__keyevent@0__:del foo',
      '__keyspace@1__:foo del',
      '__keyevent@1__:del foo',
    ])
    await watcher('MULTI')
    await watcher('PING')
    assert.strictEqual(await watcher('EXEC'), '*-1\r\n')
  })

  test('is a write for a read-only script', async t => {
    const run = open(t, 'valkey-9.0').connect()
    const refused =
      '-ERR Write commands are not allowed from read-only scripts.\r\n'
    await run('SET foo 1')
    for (const args of ['12182', "'x'", "1,'now'"]) {
      const script = `return redis.pcall('cluster','flushslot',${args})`
      for (const command of [
        ['EVAL_RO', script, '0'],
        ['EVAL', `#!lua flags=no-writes\n${script}`, '0'],
      ]) {
        assert.strictEqual(await run(command), refused, command.join(' '))
      }
    }
    assert.strictEqual(await run('EXISTS foo'), ':1\r\n')
    const flush = "#!lua\nreturn redis.pcall('cluster','flushslot',12182)"
    assert.strictEqual(await run(['EVAL', flush, '0']), '+OK\r\n')
    assert.strictEqual(await run('EXISTS foo'), ':0\r\n')
    const count = "return redis.pcall('cluster','countkeysinslot',12182)"
    assert.strictEqual(await run(['EVAL_RO', count, '0']), ':0\r\n')
  })

  test('tells tracking clients, but not a NOLOOP caller', async t => {
    const cluster = open(t, 'valkey-9.0')
    const invalidated = '>2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nfoo\r\n'
    const flush = "return redis.call('cluster','flushslot',12182)"
    for (const [options, expected] of [
      ['', invalidated],
      [' NOLOOP', ''],
      [' BCAST', invalidated],
      [' BCAST NOLOOP', invalidated],
    ] as const) {
      for (const calls of [
        ['CLUSTER FLUSHSLOT 12182'],
        ['MULTI', 'CLUSTER FLUSHSLOT 12182', 'EXEC'],
        [['EVAL', flush, '0']],
      ]) {
        const caller = cluster.connect()
        const other = cluster.connect()
        await other('SET foo 1')
        for (const [run, mode] of [
          [caller, options],
          [other, ' NOLOOP'],
        ] as const) {
          await run('HELLO 3')
          await run(`CLIENT TRACKING ON${mode}`)
          await run('GET foo')
        }
        // The broadcast of the SET goes out before tracking matters.
        await new Promise(resolve => setImmediate(resolve))
        caller.pushes()
        for (const call of calls) await caller(call)
        await new Promise(resolve => setImmediate(resolve))
        const label = `${options} ${calls.join('; ')}`
        assert.strictEqual(caller.pushes(), expected, label)
        assert.strictEqual(other.pushes(), invalidated, label)
        await caller('CLIENT TRACKING OFF')
        await other('CLIENT TRACKING OFF')
      }
    }
  })

  test('a replica refuses it, and follows its master', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 1 })
    const [master, replica] = cluster.nodes
    await cluster.connect(master)('SET foo 1')
    const onReplica = cluster.connect(replica)
    const refused = "-READONLY You can't write against a read only replica.\r\n"
    await assertReplies(onReplica, [
      ['CLUSTER FLUSHSLOT 12182', refused],
      ['DBSIZE', ':1\r\n'],
    ])
    await cluster.connect(master)('CLUSTER FLUSHSLOT 12182')
    await assertReplies(onReplica, [['DBSIZE', ':0\r\n']])
  })
})

describe('CLUSTER REPLICATE NO ONE', () => {
  test('is a no-op on a master', async t => {
    const cluster = open(t, 'valkey-9.0')
    const run = cluster.connect()
    await run('SET foo 1')
    await assertReplies(run, [
      ['CLUSTER REPLICATE NO ONE', '+OK\r\n'],
      ['cluster replicate no one', '+OK\r\n'],
      ['DBSIZE', ':1\r\n'],
      ['CLUSTER REPLICATE NO TWO', subcommandError('REPLICATE')],
      ['CLUSTER REPLICATE a b c', subcommandError('REPLICATE')],
      [
        'CLUSTER REPLICATE',
        "-ERR wrong number of arguments for 'cluster|replicate' command\r\n",
      ],
      ['MULTI', '+OK\r\n'],
      ['CLUSTER FLUSHSLOT 0', '+QUEUED\r\n'],
      ['CLUSTER REPLICATE NO ONE', '+QUEUED\r\n'],
      ['EXEC', '*2\r\n+OK\r\n+OK\r\n'],
    ])
  })

  test('makes a replica an empty master of its own shard', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 2 })
    const [master, replica, sibling] = cluster.nodes
    const onMaster = cluster.connect(master)
    await onMaster([
      'FUNCTION',
      'LOAD',
      "#!lua name=l\nredis.register_function('f',function() return 1 end)",
    ])
    await onMaster('SET foo 1')

    const run = cluster.connect(replica)
    await run('READONLY')
    assert.strictEqual(await run('GET foo'), '$1\r\n1\r\n')
    await run('WATCH foo')
    await assertReplies(run, [
      ['CLUSTER REPLICATE NO ONE', '+OK\r\n'],
      ['MULTI', '+OK\r\n'],
      ['PING', '+QUEUED\r\n'],
      ['EXEC', '*-1\r\n'],
      ['DBSIZE', ':0\r\n'],
      ['FUNCTION LIST', '*0\r\n'],
      ['GET foo', '-MOVED 12182 127.0.0.1:7000\r\n'],
      ['CLUSTER SLOT-STATS SLOTSRANGE 0 16383', '*0\r\n'],
      ['CLUSTER SETSLOT 1 STABLE', '+OK\r\n'],
    ])

    assert.match(await run('HELLO'), /\$4\r\nrole\r\n\$6\r\nmaster\r\n/)
    assert.match(await run('ROLE'), /^\*3\r\n\$6\r\nmaster\r\n:\d+\r\n\*0\r\n$/)
    const { id, offset } = master.state.replication
    const info = await run('INFO replication')
    assert.match(info, /role:master\r\nconnected_slaves:0\r\n/)
    assert.match(info, new RegExp(`master_replid2:${id}\r\n`))
    assert.match(info, new RegExp(`second_repl_offset:${offset + 1}\r\n`))
    assert.match(info, /repl_backlog_active:1\r\n/)
    assert.doesNotMatch(info, new RegExp(`master_replid:${id}`))

    assert.match(
      await run('CLUSTER NODES'),
      new RegExp(
        `${replica.id} 127\\.0\\.0\\.1:7001@17001 myself,master - 0 \\d+ 0 connected\\n`,
      ),
    )
    const clusterInfo = await onMaster('CLUSTER INFO')
    assert.match(clusterInfo, /cluster_known_nodes:3\r\ncluster_size:1\r\n/)
    assert.match(await onMaster('INFO replication'), /connected_slaves:1\r\n/)
    assert.match(await onMaster('CLUSTER SLOTS'), /^\*1\r\n\*4\r\n/)
    const shards = await onMaster('CLUSTER SHARDS')
    assert.match(shards, /^\*2\r\n/)
    assert.match(shards, /\$5\r\nslots\r\n\*0\r\n/)

    // The old master and its other replica go on without it.
    await onMaster('SET foo 2')
    assert.strictEqual(await run('DBSIZE'), ':0\r\n')
    assert.strictEqual(await cluster.connect(sibling)('DBSIZE'), ':1\r\n')
    cluster.replicationLinks.forEach(link => link.close())
    cluster.replicationLinks.forEach(link => link.reopen())
    assert.strictEqual(await run('DBSIZE'), ':0\r\n')
  })

  test('config epochs: 0 for the new master, a new one on a collision', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 2 })
    const runs = cluster.nodes.map(node => cluster.connect(node))
    const epochs = () =>
      Promise.all(
        runs.map(async run =>
          (await run('CLUSTER INFO'))
            .match(/(?<=(current|my)_epoch:)\d+/g)!
            .join(' '),
        ),
      )
    assert.deepStrictEqual(await epochs(), ['1 1', '1 1', '1 1'])
    await runs[1]('CLUSTER REPLICATE NO ONE')
    assert.deepStrictEqual(await epochs(), ['1 1', '1 0', '1 1'])
    // Both would be at 0: the one with the smaller id moves.
    await runs[2]('CLUSTER REPLICATE NO ONE')
    const [, first, second] = cluster.nodes
    assert.deepStrictEqual(
      await epochs(),
      first.id < second.id ? ['2 1', '2 2', '2 0'] : ['2 1', '2 0', '2 2'],
    )
  })

  test('EXEC does not route the rest of its queue again', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 1 })
    const [master, replica] = cluster.nodes
    const onReplica = cluster.connect(replica)
    await onReplica('READONLY')
    await onReplica('MULTI')
    await onReplica('CLUSTER REPLICATE NO ONE')
    await onReplica('GET bar')
    await assertReplies(onReplica, [
      ['EXEC', '*2\r\n+OK\r\n$-1\r\n'],
      ['GET bar', '-MOVED 5061 127.0.0.1:7000\r\n'],
    ])

    const onMaster = cluster.connect(master)
    await onMaster('MULTI')
    await onMaster(`CLUSTER SETSLOT 5061 NODE ${replica.id}`)
    await onMaster('GET bar')
    await onMaster('SET bar 2')
    await assertReplies(onMaster, [
      ['EXEC', '*3\r\n+OK\r\n$-1\r\n+OK\r\n'],
      ['GET bar', '-MOVED 5061 127.0.0.1:7001\r\n'],
    ])
  })

  test('the new master can take slots and expires its own keys', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 1 })
    const [master, replica] = cluster.nodes
    const run = cluster.connect(replica)
    await run('CLUSTER REPLICATE NO ONE')
    for (const node of [master, replica]) {
      await cluster.connect(node)(`CLUSTER SETSLOT 12182 NODE ${replica.id}`)
    }
    assert.strictEqual(await run('SET foo 1 PX 1'), '+OK\r\n')
    await new Promise(resolve => setTimeout(resolve, 10))
    assert.strictEqual(await run('GET foo'), '$-1\r\n')
    assert.strictEqual(replica.state.getDatabase(0).storedEntries().length, 0)
  })
})

test('a profile without the subcommands refuses them as before', async t => {
  for (const profile of ['redis-7.2', 'redis-8.0', 'valkey-8.0'] as const) {
    await assertReplies(open(t, profile).connect(), [
      [
        'CLUSTER FLUSHSLOT 1',
        "-ERR unknown subcommand 'FLUSHSLOT'. Try CLUSTER HELP.\r\n",
      ],
      [
        'CLUSTER REPLICATE NO ONE',
        "-ERR wrong number of arguments for 'cluster|replicate' command\r\n",
      ],
    ])
  }
  await assertReplies(open(t, 'redis-8.0').connect(), [
    [
      'CLUSTER SETSLOT 1 STABLE TIMEOUT 1',
      '-ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP\r\n',
    ],
  ])
})
