import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { createByteCluster } from './valkey-cluster'

// #960: CLUSTER REPLICATE <node-id> and CLUSTER FAILOVER. Every reply, and every
// effect on the other nodes and their clients, was captured from real clusters
// of three masters with one and two replicas each, on all seven profiles. `foo`
// hashes to slot 12182, of the third master; `k` to 7629, of the second.

const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const
type Profile = (typeof PROFILES)[number]
const isValkey = (profile: Profile) => profile.startsWith('valkey')

type Cluster = ReturnType<typeof createByteCluster>
type Node = Cluster['nodes'][number]
type Connection = ReturnType<Cluster['connect']>

/** Masters a, b and c, then the replicas of each. */
function open(
  t: TestContext,
  profile: Profile,
  replicasPerMaster = 1,
  options: { replicaUpdateDelayMs?: number } = {},
) {
  const cluster = createByteCluster(profile, {
    masters: 3,
    replicasPerMaster,
    ...options,
  })
  t.after(() => cluster.close())
  const [a, b, c, ...replicas] = cluster.nodes
  const replicasOf = (index: number) =>
    replicas.slice(index * replicasPerMaster, (index + 1) * replicasPerMaster)
  return { cluster, a, b, c, replicasOf }
}

async function assertReplies(
  run: Connection,
  rows: readonly (readonly [command: string, reply: string])[],
) {
  for (const [command, reply] of rows) {
    assert.strictEqual(await run(command), reply, command)
  }
}

/** Every node has done what a command left for its next turn. */
async function settled({ nodes }: Cluster) {
  for (let round = 0; round < 3; round++) {
    await Promise.all(nodes.map(({ state }) => state.runInTurn(() => {})))
  }
}

const bulk = (value: string | number) =>
  `$${String(value).length}\r\n${value}\r\n`
const slaveOf = (master: Node, offset: number) =>
  `*5\r\n${bulk('slave')}${bulk('127.0.0.1')}:${master.port}\r\n${bulk('connected')}:${offset}\r\n`
const masterOf = (replicas: Node[], offset: number) =>
  `*3\r\n${bulk('master')}:${offset}\r\n*${replicas.length}\r\n` +
  replicas
    .map(
      ({ port }) =>
        `*3\r\n${bulk('127.0.0.1')}${bulk(port)}${bulk(String(offset))}`,
    )
    .join('')

/** `role masterId epoch slots` of each node, by its id. */
async function nodesTable(run: Connection): Promise<Record<string, string>> {
  const [, ...body] = (await run('CLUSTER NODES')).split('\r\n')
  return Object.fromEntries(
    body
      .join('\r\n')
      .split('\n')
      .filter(line => line.includes(' connected'))
      .map(line => {
        const [id, , flags, master, , , epoch, , ...slots] = line.split(' ')
        return [
          id,
          [flags.replace('myself,', ''), master, epoch, ...slots].join(' '),
        ]
      }),
  )
}

const infoField = (info: string, name: string) =>
  new RegExp(`\\r\\n${name}:([^\\r]*)\\r\\n`).exec(info)?.[1]

const UNBLOCKED =
  '-UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)\r\n'

describe('CLUSTER REPLICATE and FAILOVER refusals', () => {
  for (const profile of PROFILES) {
    test(profile, async t => {
      const { cluster, a, b, replicasOf } = open(t, profile)
      const [replica] = replicasOf(0)
      const [other] = replicasOf(1)
      const onMaster = cluster.connect(a)
      const onReplica = cluster.connect(replica)

      const unknown = profile === 'redis-6.2' ? 'Unknown' : 'unknown'
      const badCall = (name: string) =>
        `-ERR ${unknown} subcommand or wrong number of arguments for '${name}'. Try CLUSTER HELP.\r\n`
      const arity =
        profile === 'redis-6.2'
          ? badCall('REPLICATE')
          : "-ERR wrong number of arguments for 'cluster|replicate' command\r\n"
      const manyArguments =
        profile === 'valkey-9.0' ? badCall('REPLICATE') : arity
      const toReplica = '-ERR You should send CLUSTER FAILOVER to a replica\r\n'
      const manyOptions =
        profile === 'valkey-9.0' ? toReplica : badCall('FAILOVER')
      const syntax = '-ERR syntax error\r\n'

      await assertReplies(onMaster, [
        ['CLUSTER FAILOVER', toReplica],
        ['cluster failover force', toReplica],
        ['CLUSTER FAILOVER TAKEOVER', toReplica],
        ['CLUSTER FAILOVER bogus', syntax],
        ['CLUSTER FAILOVER ABORT', syntax],
        ['CLUSTER FAILOVER FORCE TAKEOVER', manyOptions],
        ['CLUSTER REPLICATE', arity],
        ['CLUSTER REPLICATE a b', manyArguments],
        ['CLUSTER REPLICATE NO x', manyArguments],
        ['CLUSTER REPLICATE abc', '-ERR Unknown node abc\r\n'],
        [
          `CLUSTER REPLICATE ${b.id.toUpperCase()}`,
          `-ERR Unknown node ${b.id.toUpperCase()}\r\n`,
        ],
        [`CLUSTER REPLICATE ${a.id}`, "-ERR Can't replicate myself\r\n"],
        [
          `CLUSTER REPLICATE ${replica.id}`,
          '-ERR I can only replicate a master, not a replica.\r\n',
        ],
        [
          `CLUSTER REPLICATE ${b.id}`,
          '-ERR To set a master the node must be empty and without assigned slots.\r\n',
        ],
      ])
      await assertReplies(onReplica, [
        ['CLUSTER FAILOVER bogus', syntax],
        [`CLUSTER REPLICATE ${replica.id}`, "-ERR Can't replicate myself\r\n"],
        ['CLUSTER REPLICATE abc', '-ERR Unknown node abc\r\n'],
        [
          `CLUSTER REPLICATE ${other.id}`,
          '-ERR I can only replicate a master, not a replica.\r\n',
        ],
      ])
      await settled(cluster)
      assert.strictEqual(replica.state.nodeRole, 'replica')
    })
  }

  test('Valkey 9.0 takes several options', async t => {
    const { cluster, a, replicasOf } = open(t, 'valkey-9.0')
    const [replica] = replicasOf(0)
    const run = cluster.connect(replica)
    await assertReplies(run, [
      ['CLUSTER FAILOVER FORCE x', '-ERR syntax error\r\n'],
      ['CLUSTER FAILOVER FORCE TAKEOVER FORCE', '+OK\r\n'],
    ])
    await settled(cluster)
    assert.strictEqual(a.state.nodeRole, 'replica')
  })
})

describe('CLUSTER FAILOVER', () => {
  for (const profile of PROFILES) {
    test(`swaps a master and its replica (${profile})`, async t => {
      const { cluster, a, b, c, replicasOf } = open(t, profile, 2)
      const [replica, sibling] = replicasOf(2)
      const [onOld, onNew, onSibling, onOther] = [c, replica, sibling, a].map(
        node => cluster.connect(node),
      )
      await onOld('SET foo 1')
      await onOld('SET foo 2')
      const history = infoField(
        await onOld('INFO replication'),
        'master_replid',
      )
      const before = await nodesTable(onOther)
      const shard =
        profile !== 'redis-6.2' && profile !== 'redis-7.0'
          ? await onOld('CLUSTER MYSHARDID')
          : undefined

      assert.strictEqual(await onNew('CLUSTER FAILOVER'), '+OK\r\n')
      await settled(cluster)

      for (const run of [onOld, onNew, onSibling, onOther]) {
        assert.deepStrictEqual(await nodesTable(run), {
          ...before,
          [replica.id]: 'master - 4 10923-16383',
          [c.id]: `slave ${replica.id} 4`,
          [sibling.id]: `slave ${replica.id} 4`,
        })
      }
      for (const [run, epoch] of [
        [onOld, 4],
        [onNew, 4],
        [onSibling, 4],
        [onOther, 1],
      ] as const) {
        const info = await run('CLUSTER INFO')
        assert.match(info, /cluster_state:ok\r\n.*cluster_size:3\r\n/s)
        assert.match(
          info,
          new RegExp(`current_epoch:4\r\ncluster_my_epoch:${epoch}\r\n`),
        )
      }

      assert.strictEqual(await onNew('ROLE'), masterOf([c, sibling], 2))
      assert.strictEqual(await onOld('ROLE'), slaveOf(replica, 2))
      assert.strictEqual(await onSibling('ROLE'), slaveOf(replica, 2))

      const info = await onNew('INFO replication')
      assert.match(info, /role:master\r\nconnected_slaves:2\r\n/)
      const replid = infoField(info, 'master_replid')
      assert.notStrictEqual(replid, history)
      for (const run of [onOld, onNew, onSibling]) {
        const own = await run('INFO replication')
        assert.strictEqual(infoField(own, 'master_replid'), replid)
        assert.strictEqual(infoField(own, 'master_replid2'), history)
        assert.strictEqual(infoField(own, 'master_repl_offset'), '2')
        assert.strictEqual(infoField(own, 'second_repl_offset'), '3')
      }
      const oldInfo = await onOld('INFO replication')
      assert.match(oldInfo, /role:slave\r\nmaster_host:127\.0\.0\.1\r\n/)
      assert.strictEqual(
        infoField(oldInfo, 'master_port'),
        String(replica.port),
      )

      // The new master comes first in the slot's entry, then its replicas.
      const slots = await onOther('CLUSTER SLOTS')
      const entry = slots.slice(slots.indexOf(':10923\r\n:16383\r\n'))
      assert.deepStrictEqual(entry.match(/[0-9a-f]{40}/g), [
        replica.id,
        c.id,
        sibling.id,
      ])
      if (profile !== 'redis-6.2') {
        const shards = await onOther('CLUSTER SHARDS')
        const own = shards.slice(shards.indexOf(':10923\r\n:16383\r\n'))
        assert.deepStrictEqual(
          own.match(/[0-9a-f]{40}|(?<=\$\d\r\n)(master|replica)(?=\r\n)/g),
          profile === 'redis-7.0'
            ? [replica.id, 'master', c.id, 'replica', sibling.id, 'replica']
            : [c.id, 'replica', replica.id, 'master', sibling.id, 'replica'],
        )
      }
      if (shard) {
        assert.strictEqual(await onNew('CLUSTER MYSHARDID'), shard)
        assert.strictEqual(await onOld('CLUSTER MYSHARDID'), shard)
      }

      const moved = `-MOVED 12182 127.0.0.1:${replica.port}\r\n`
      await assertReplies(onOld, [
        ['GET foo', moved],
        ['SET foo 3', moved],
        [
          'FLUSHALL',
          "-READONLY You can't write against a read only replica.\r\n",
        ],
      ])
      await assertReplies(onNew, [
        ['GET foo', '$1\r\n2\r\n'],
        ['SET foo 3', '+OK\r\n'],
      ])
      for (const run of [onOld, onSibling]) {
        await assertReplies(run, [
          ['READONLY', '+OK\r\n'],
          ['GET foo', '$1\r\n3\r\n'],
        ])
      }

      // And back, on the nodes' own terms.
      assert.strictEqual(await onOld('CLUSTER FAILOVER FORCE'), '+OK\r\n')
      await settled(cluster)
      assert.strictEqual(await onOld('GET foo'), '$1\r\n3\r\n')
      assert.strictEqual(await onOld('SET foo 4'), '+OK\r\n')
      const after = await nodesTable(cluster.connect(b))
      assert.strictEqual(after[c.id], 'master - 5 10923-16383')
      assert.strictEqual(after[replica.id], `slave ${c.id} 5`)
      assert.strictEqual(after[sibling.id], `slave ${c.id} 5`)
      assert.strictEqual(
        replica.state.getDatabase(0).getString(Buffer.from('foo'))?.toString(),
        '4',
      )
    })
  }

  test('the roles change after the EXEC or script it is in', async t => {
    const { cluster, a, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(0)
    const run = cluster.connect(replica)
    const ok = '+OK\r\n'
    await assertReplies(run, [
      ['MULTI', ok],
      ['CLUSTER FAILOVER', '+QUEUED\r\n'],
      ['ROLE', '+QUEUED\r\n'],
      ['EXEC', `*2\r\n+OK\r\n${slaveOf(a, 0)}`],
      ['ROLE', masterOf([a], 0)],
    ])
    const back = cluster.connect(a)
    assert.strictEqual(
      await back(['EVAL', "return redis.pcall('cluster','failover')", '0']),
      ok,
    )
    assert.strictEqual(await back('ROLE'), masterOf([replica], 0))
  })

  test('TAKEOVER changes them at once', async t => {
    const { cluster, a, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(0)
    const run = cluster.connect(replica)
    await assertReplies(run, [
      ['MULTI', '+OK\r\n'],
      ['CLUSTER FAILOVER TAKEOVER', '+QUEUED\r\n'],
      ['ROLE', '+QUEUED\r\n'],
      ['EXEC', `*2\r\n+OK\r\n${masterOf([], 0)}`],
      ['ROLE', masterOf([a], 0)],
    ])
    assert.strictEqual(await cluster.connect(a)('ROLE'), slaveOf(replica, 0))
  })

  test('TAKEOVER keeps an epoch that is the greatest already', async t => {
    const { cluster, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(0)
    const run = cluster.connect(replica)
    await assertReplies(run, [
      ['CLUSTER BUMPEPOCH', '+BUMPED 4\r\n'],
      ['CLUSTER FAILOVER TAKEOVER', '+OK\r\n'],
    ])
    assert.match(
      await run('CLUSTER INFO'),
      /current_epoch:4\r\ncluster_my_epoch:4\r\n/,
    )
  })

  test('two replicas asking at once: the second finds a new master', async t => {
    const { cluster, a, replicasOf } = open(t, 'redis-8.0', 2)
    const [first, second] = replicasOf(0)
    const replies = await Promise.all(
      [first, second].map(node => cluster.connect(node)('CLUSTER FAILOVER')),
    )
    assert.deepStrictEqual(replies, ['+OK\r\n', '+OK\r\n'])
    await settled(cluster)
    const roles = [a, first, second].map(({ state }) => state.nodeRole)
    assert.strictEqual(roles.filter(role => role === 'master').length, 1)
    const master = [a, first, second].find(
      ({ state }) => state.nodeRole === 'master',
    )
    assert.strictEqual(master?.state.replicas.length, 2)
  })

  for (const profile of ['redis-8.0', 'valkey-9.0'] as const) {
    for (const option of ['', ' FORCE', ' TAKEOVER']) {
      test(`nodes busy, all of a shard asked: none locks up, ${profile}${option}`, async t => {
        const { cluster, a, replicasOf } = open(t, profile, 2)
        const shard = [a, ...replicasOf(0)]
        const [, first, second] = shard
        const failOver = (node: Node) =>
          cluster.connect(node)(`CLUSTER FAILOVER${option}`)
        // The old master is to answer too once it is a replica.
        for (const busy of [a, second, first]) {
          let release = () => {}
          const held = new Promise<void>(resolve => (release = resolve))
          void busy.state.runInTurn(() => held)
          const replies = shard.map(failOver)
          await new Promise(resolve => setImmediate(resolve))
          release()
          for (const reply of await Promise.all(replies)) {
            assert.match(reply, /^(\+OK|-ERR You should send)/)
          }
          await settled(cluster)

          for (const node of shard) {
            assert.strictEqual(await cluster.connect(node)('PING'), '+PONG\r\n')
          }
          const masters = shard.filter(
            ({ state }) => state.nodeRole === 'master',
          )
          assert.strictEqual(masters.length, 1)
          assert.strictEqual(masters[0].state.replicas.length, 2)
        }
      })
    }
  }

  test('a replica asked by CLUSTER REPLICATE does not wait for its own', async t => {
    const { cluster, a, b, replicasOf } = open(t, 'valkey-9.0')
    const [replica] = replicasOf(0)
    const id = (node: Node) => node.state.clusterNode?.id
    await cluster.connect(a)('CLUSTER FLUSHSLOTS')
    let release = () => {}
    const held = new Promise<void>(resolve => (release = resolve))
    void replica.state.runInTurn(() => held)
    const run = cluster.connect(a)
    assert.strictEqual(await run(`CLUSTER REPLICATE ${id(b)}`), '+OK\r\n')
    assert.strictEqual(await run('PING'), '+PONG\r\n')
    release()
    await settled(cluster)
    assert.strictEqual(replica.state.master, b.state)
  })

  test('without an option the replica catches up first', async t => {
    const delay = { replicaUpdateDelayMs: 60_000 }
    for (const [option, kept] of [
      ['', '$1\r\n1\r\n'],
      [' FORCE', '$-1\r\n'],
      [' TAKEOVER', '$-1\r\n'],
    ]) {
      const { cluster, c, replicasOf } = open(t, 'redis-7.2', 1, delay)
      const [replica] = replicasOf(2)
      const onOld = cluster.connect(c)
      await onOld('SET foo 1')
      const run = cluster.connect(replica)
      assert.strictEqual(await run(`CLUSTER FAILOVER${option}`), '+OK\r\n')
      await settled(cluster)
      assert.strictEqual(await run('GET foo'), kept, option)
      await onOld('READONLY')
      assert.strictEqual(await onOld('GET foo'), kept, option)
    }
  })

  test('the new master expires keys, the old one no longer does', async t => {
    const { cluster, c, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(2)
    const run = cluster.connect(replica)
    await run('CLUSTER FAILOVER')
    await run('SET foo 1 PX 1')
    await new Promise(resolve => setTimeout(resolve, 10))
    assert.strictEqual(c.state.sweepExpired(), 0)
    assert.strictEqual(await cluster.connect(c)('DBSIZE'), ':1\r\n')
    replica.state.sweepExpired()
    assert.strictEqual(await cluster.connect(c)('DBSIZE'), ':0\r\n')
  })

  test('the links close and open again with the new roles', async t => {
    const { cluster, c, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(2)
    const run = cluster.connect(replica)
    await run('CLUSTER FAILOVER')
    cluster.replicationLinks.forEach(link => link.close())
    await run('SET foo 1')
    assert.strictEqual(await cluster.connect(c)('DBSIZE'), ':0\r\n')
    cluster.replicationLinks.forEach(link => link.reopen())
    assert.strictEqual(await cluster.connect(c)('DBSIZE'), ':1\r\n')
    await run('DEL foo')
    assert.strictEqual(await cluster.connect(c)('DBSIZE'), ':0\r\n')
  })
})

describe('the clients of the nodes that change roles', () => {
  /** Resolves with the reply of a command that is blocked now. */
  function block(run: Connection, command: string) {
    const reply = run.session
      .execute(
        Buffer.from(command.split(' ')[0]),
        command
          .split(' ')
          .slice(1)
          .map(word => Buffer.from(word)),
      )
      .then(({ value, options }) => ({
        error: value.kind === 'error' ? value : undefined,
        closes: Boolean(options?.close),
      }))
    return { reply, blocked: () => run.session.attributes.blockedCommands.size }
  }

  for (const profile of PROFILES) {
    test(`blocked clients (${profile})`, async t => {
      const { cluster, c, replicasOf } = open(t, profile, 2)
      const [replica, sibling] = replicasOf(2)
      await cluster.connect(c)('XADD foo 1-1 a b')

      const pop = block(cluster.connect(c), 'BLPOP {foo}l 0')
      const wait = block(cluster.connect(c), 'WAIT 5 0')
      const readers = await Promise.all(
        [c, replica, sibling].map(async node => {
          const run = cluster.connect(node)
          await run('READONLY')
          return block(run, 'XREAD BLOCK 0 STREAMS foo $')
        }),
      )
      await settled(cluster)
      const all = [pop, wait, ...readers]
      assert.deepStrictEqual(
        all.map(({ blocked }) => blocked()),
        [1, 1, 1, 1, 1],
      )

      await cluster.connect(replica)('CLUSTER FAILOVER')
      await settled(cluster)
      const [old, promoted, other] = readers
      assert.strictEqual(promoted.blocked(), 1)
      if (profile === 'valkey-9.0') {
        const { error, closes } = await pop.reply
        assert.deepStrictEqual(
          [error?.code, error?.message.toString(), closes],
          ['MOVED', `12182 127.0.0.1:${replica.port}`, false],
        )
        assert.deepStrictEqual(
          [wait, old, other].map(({ blocked }) => blocked()),
          [1, 1, 1],
        )
        return
      }
      for (const { reply } of [pop, wait, old, other]) {
        const { error, closes } = await reply
        assert.strictEqual(`-${error?.code} ${error?.message}\r\n`, UNBLOCKED)
        assert.strictEqual(closes, true)
      }
    })
  }

  test('a transaction with WATCH answers MOVED', async t => {
    const { cluster, c, replicasOf } = open(t, 'redis-7.2')
    const [replica] = replicasOf(2)
    const run = cluster.connect(c)
    const reader = cluster.connect(c)
    await reader('READONLY')
    for (const each of [run, reader]) {
      await each('WATCH foo')
      await each('MULTI')
      await each('GET foo')
    }
    await cluster.connect(replica)('CLUSTER FAILOVER')
    await settled(cluster)
    assert.strictEqual(
      await run('EXEC'),
      `-MOVED 12182 127.0.0.1:${replica.port}\r\n`,
    )
    // The data was not copied again, so nothing it watches has changed.
    assert.strictEqual(await reader('EXEC'), '*1\r\n$-1\r\n')
  })

  for (const profile of PROFILES.slice(1)) {
    test(`shard subscribers (${profile})`, async t => {
      const { cluster, a, c, replicasOf } = open(t, profile, 2)
      const [replica, sibling] = replicasOf(2)
      const subscribers = [c, replica, sibling].map(node =>
        cluster.connect(node),
      )
      for (const run of subscribers) await run('SSUBSCRIBE foo')
      await cluster.connect(replica)('CLUSTER FAILOVER')
      await settled(cluster)
      const dropped = `*3\r\n${bulk('sunsubscribe')}${bulk('foo')}:0\r\n`
      assert.deepStrictEqual(
        subscribers.map(run => run.pushes()),
        // 7.0 has the new master out of the old one's shard by then.
        [dropped, profile === 'redis-7.0' ? '' : dropped, dropped],
      )

      // SPUBLISH reaches the shard as it is now.
      const [onOld] = subscribers
      await onOld('SSUBSCRIBE foo')
      await cluster.connect(replica)('SPUBLISH foo hi')
      await settled(cluster)
      assert.strictEqual(
        onOld.pushes(),
        `*3\r\n${bulk('smessage')}${bulk('foo')}${bulk('hi')}`,
      )

      // A replica that goes to another shard.
      const run = cluster.connect(sibling)
      await run('SSUBSCRIBE foo')
      await cluster.connect(sibling)(`CLUSTER REPLICATE ${a.id}`)
      assert.strictEqual(
        run.pushes(),
        profile === 'redis-7.0' || profile === 'redis-7.2' ? '' : dropped,
      )
    })
  }
})

describe('CLUSTER REPLICATE', () => {
  for (const profile of PROFILES) {
    test(`a replica changes its master (${profile})`, async t => {
      const { cluster, a, b, c, replicasOf } = open(t, profile)
      const [replica] = replicasOf(1)
      const [other] = replicasOf(2)
      await cluster.connect(b)('SET k 1')
      const onC = cluster.connect(c)
      await onC('SET foo 1')
      if (profile !== 'redis-6.2') {
        await onC([
          'FUNCTION',
          'LOAD',
          "#!lua name=l\nredis.register_function('f',function() return 1 end)",
        ])
      }

      const run = cluster.connect(replica)
      const watcher = cluster.connect(replica)
      await watcher('READONLY')
      await watcher('WATCH k')
      const tracker = cluster.connect(replica)
      await tracker('HELLO 3')
      await tracker('CLIENT TRACKING ON BCAST')
      tracker.pushes()

      await assertReplies(run, [
        ['READONLY', '+OK\r\n'],
        ['GET k', '$1\r\n1\r\n'],
        [`CLUSTER REPLICATE ${c.id}`, '+OK\r\n'],
        ['GET k', `-MOVED 7629 127.0.0.1:${b.port}\r\n`],
        ['GET foo', '$1\r\n1\r\n'],
        ['DBSIZE', ':1\r\n'],
      ])
      assert.strictEqual(tracker.pushes(), '>2\r\n$10\r\ninvalidate\r\n_\r\n')
      await assertReplies(watcher, [
        ['MULTI', '+OK\r\n'],
        ['PING', '+QUEUED\r\n'],
        ['EXEC', '*-1\r\n'],
      ])
      if (profile !== 'redis-6.2') {
        assert.match(await run('FUNCTION LIST'), /library_name/)
      }

      const offset = c.state.replication.offset
      assert.strictEqual(await run('ROLE'), slaveOf(c, offset))
      assert.strictEqual(await onC('ROLE'), masterOf([replica, other], offset))
      assert.strictEqual(await cluster.connect(b)('ROLE'), masterOf([], 1))
      const info = await run('INFO replication')
      assert.strictEqual(
        infoField(info, 'master_replid'),
        c.state.replication.id,
      )
      assert.strictEqual(infoField(info, 'master_replid2'), '0'.repeat(40))
      assert.strictEqual(infoField(info, 'second_repl_offset'), '-1')
      const nodes = await nodesTable(cluster.connect(a))
      assert.strictEqual(nodes[replica.id], `slave ${c.id} 3`)

      await onC('SET foo 2')
      await cluster.connect(b)('SET k 2')
      await assertReplies(run, [
        ['GET foo', '$1\r\n2\r\n'],
        ['DBSIZE', ':1\r\n'],
      ])
    })

    test(`the master it has already (${profile})`, async t => {
      const { cluster, c, replicasOf } = open(t, profile)
      const [replica] = replicasOf(2)
      await cluster.connect(c)('XADD foo 1-1 a b')
      const reader = cluster.connect(replica)
      await reader('READONLY')
      const watcher = cluster.connect(replica)
      await watcher('READONLY')
      await watcher('WATCH foo')
      const blocked = reader('XREAD BLOCK 0 STREAMS foo $')
      await settled(cluster)
      assert.strictEqual(
        await cluster.connect(replica)(`CLUSTER REPLICATE ${c.id}`),
        '+OK\r\n',
      )
      if (isValkey(profile)) {
        assert.strictEqual(reader.session.attributes.blockedCommands.size, 1)
      } else {
        assert.strictEqual(await blocked, UNBLOCKED)
      }
      await watcher('MULTI')
      await watcher('PING')
      assert.strictEqual(await watcher('EXEC'), '*1\r\n+PONG\r\n')
    })

    test(`a master without slots (${profile})`, async t => {
      const { cluster, a, b, c, replicasOf } = open(t, profile)
      const [replica] = replicasOf(2)
      const run = cluster.connect(c)
      await run('SET foo 1')
      await cluster.connect(b)('SET k 1')
      const slots = Array.from({ length: 5461 }, (_, i) => String(10923 + i))
      assert.strictEqual(
        await run(['CLUSTER', 'DELSLOTS', ...slots]),
        '+OK\r\n',
      )
      await assertReplies(run, [
        [
          `CLUSTER REPLICATE ${b.id}`,
          '-ERR To set a master the node must be empty and without assigned slots.\r\n',
        ],
        ['FLUSHALL', '+OK\r\n'],
        [`CLUSTER REPLICATE ${b.id}`, '+OK\r\n'],
      ])
      await settled(cluster)

      // Its own replica goes along: on Valkey to the new master.
      const nodes = await nodesTable(cluster.connect(a))
      const master = isValkey(profile) ? b : c
      assert.strictEqual(nodes[c.id], `slave ${b.id} 2`)
      assert.strictEqual(
        nodes[replica.id],
        `slave ${master.id} ${isValkey(profile) ? 2 : 3}`,
      )
      const offset = b.state.replication.offset
      const onReplica = cluster.connect(replica)
      assert.strictEqual(await onReplica('ROLE'), slaveOf(master, offset))
      assert.strictEqual(await onReplica('DBSIZE'), ':1\r\n')
      const onB = cluster.connect(b)
      await assertReplies(onB, [
        ['CONFIG SET cluster-require-full-coverage no', '+OK\r\n'],
        ['SET {k}2 1', '+OK\r\n'],
      ])
      assert.strictEqual(await run('DBSIZE'), ':2\r\n')
      assert.strictEqual(await onReplica('DBSIZE'), ':2\r\n')
      assert.strictEqual(await onReplica('ROLE'), slaveOf(master, offset + 1))
    })

    test(`FAILOVER of a master without slots (${profile})`, async t => {
      const { cluster, c, replicasOf } = open(t, profile, 2)
      const [replica, sibling] = replicasOf(2)
      const slots = Array.from({ length: 5461 }, (_, i) => String(10923 + i))
      await cluster.connect(c)(['CLUSTER', 'DELSLOTS', ...slots])
      const run = cluster.connect(replica)
      const roles = () =>
        [c, replica, sibling].map(({ state }) => state.master?.clusterNode?.id)

      for (const command of ['CLUSTER FAILOVER', 'CLUSTER FAILOVER FORCE']) {
        const refused = isValkey(profile) && command.endsWith('FORCE')
        assert.strictEqual(
          await run(command),
          refused
            ? '-ERR You should send CLUSTER FAILOVER to a replica\r\n'
            : '+OK\r\n',
        )
        await settled(cluster)
        assert.deepStrictEqual(
          roles(),
          isValkey(profile)
            ? [replica.id, undefined, replica.id]
            : [undefined, c.id, c.id],
        )
      }
      if (isValkey(profile)) return
      assert.strictEqual(await run('CLUSTER FAILOVER TAKEOVER'), '+OK\r\n')
      await settled(cluster)
      assert.deepStrictEqual(roles(), [undefined, undefined, c.id])
    })
  }
})

describe('slots open for resharding across a failover', () => {
  for (const profile of ['redis-7.2', 'valkey-8.0', 'valkey-9.0'] as const) {
    test(profile, async t => {
      const { cluster, a, c, replicasOf } = open(t, profile)
      const [target] = replicasOf(0)
      const [source] = replicasOf(2)
      await cluster.connect(c)(`CLUSTER SETSLOT 12182 MIGRATING ${a.id}`)
      await cluster.connect(a)(`CLUSTER SETSLOT 12182 IMPORTING ${c.id}`)
      await cluster.connect(source)('CLUSTER FAILOVER')
      await cluster.connect(target)('CLUSTER FAILOVER')
      await settled(cluster)

      const openSlot = async (node: Node) =>
        /\[.*\]/.exec(await cluster.connect(node)('CLUSTER NODES'))?.[0]
      const kept = isValkey(profile)
      const out = kept ? `[12182->-${target.id}]` : undefined
      const into = kept ? `[12182-<-${source.id}]` : undefined
      assert.strictEqual(await openSlot(source), out)
      assert.strictEqual(await openSlot(c), out)
      assert.strictEqual(await openSlot(target), into)
      assert.strictEqual(await openSlot(a), into)
      assert.strictEqual(
        await cluster.connect(source)('GET foo'),
        kept ? `-ASK 12182 127.0.0.1:${target.port}\r\n` : '$-1\r\n',
      )
    })
  }
})
