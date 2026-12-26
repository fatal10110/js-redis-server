import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { createByteCluster, masterIds } from './valkey-cluster'

// CLUSTER ADDSLOTS, ADDSLOTSRANGE, DELSLOTS, DELSLOTSRANGE, FLUSHSLOTS,
// BUMPEPOCH, SET-CONFIG-EPOCH and SAVECONFIG (#960). The replies of one node
// were captured from one-node clusters of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4,
// 8.0.0 and valkey 8.0.0, 9.0.0, those of blocked clients and of a replica from
// a master with one replica (6.2.14, 7.0.15, 8.0.0, valkey 9.0.0). That every
// node sees a change at once is the mock's own. `a` hashes to slot 15495, `b`
// to 3300.

const profiles = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const

const OK = '+OK\r\n'
const down = '-CLUSTERDOWN The cluster is down\r\n'
const unserved = '-CLUSTERDOWN Hash slot not served\r\n'
const crossSlot = "-CROSSSLOT Keys in request don't hash to the same slot\r\n"

function open(t: TestContext, ...args: Parameters<typeof createByteCluster>) {
  const cluster = createByteCluster(...args)
  t.after(() => cluster.close())
  return cluster
}

/** Lets every node take the turns it has waiting. */
async function settle(): Promise<void> {
  for (let i = 0; i < 5; i++) await nextLoop()
}

/** Sends each command and checks its reply. */
async function check(
  run: (command: string | string[]) => Promise<string>,
  rows: readonly (readonly [string | string[], string])[],
): Promise<void> {
  for (const [command, reply] of rows) {
    assert.strictEqual(await run(command), reply, String(command))
  }
}

/** `CLUSTER INFO` as an object. */
function info(reply: string): Record<string, string> {
  return Object.fromEntries(
    reply
      .split('\r\n')
      .filter(line => line.includes(':'))
      .map(line => line.split(':')),
  )
}

/** The slots each master's line of `CLUSTER NODES` lists. */
function slotsByMaster(reply: string): string[] {
  return reply
    .split('\n')
    .filter(line => / (myself,)?master /.test(line))
    .map(line => line.split(' ').slice(8).join(' '))
}

for (const profile of profiles) {
  const is62 = profile === 'redis-6.2'
  const wrongCount = (name: string) =>
    is62
      ? `-ERR Unknown subcommand or wrong number of arguments for '${name}'. Try CLUSTER HELP.\r\n`
      : `-ERR wrong number of arguments for 'cluster|${name.toLowerCase()}' command\r\n`

  describe(profile, () => {
    test('wrong argument counts', async t => {
      const run = open(t, profile).connect()
      for (const command of [
        'AddSlots',
        'DELSLOTS',
        'FLUSHSLOTS x',
        'BUMPEPOCH x',
        'saveconfig x',
        'SET-CONFIG-EPOCH',
        'SET-CONFIG-EPOCH 1 2',
        // 6.2 does not have these at all, and says the same.
        'ADDSLOTSRANGE',
        'ADDSLOTSRANGE 1',
        'DelSlotsRange 1 2 3',
      ]) {
        const [name] = command.split(' ')
        assert.strictEqual(await run(`CLUSTER ${command}`), wrongCount(name))
      }
      if (is62) {
        for (const name of ['ADDSLOTSRANGE', 'DELSLOTSRANGE']) {
          assert.strictEqual(await run(`CLUSTER ${name} 1 2`), wrongCount(name))
        }
      }
    })

    test('ADDSLOTS and DELSLOTS check their slots', async t => {
      const run = open(t, profile).connect()
      const invalid = '-ERR Invalid or out of range slot\r\n'
      const busy = '-ERR Slot 1 is already busy\r\n'
      const twice = '-ERR Slot 1 specified multiple times\r\n'
      await check(run, [
        ['CLUSTER ADDSLOTS 1', busy],
        ['CLUSTER ADDSLOTS x', invalid],
        ['CLUSTER ADDSLOTS -1', invalid],
        ['CLUSTER ADDSLOTS 16384', invalid],
        // 6.2 goes slot by slot, later versions read them all first.
        ['CLUSTER ADDSLOTS 1 x', is62 ? busy : invalid],
        ['CLUSTER DELSLOTS 1 1', twice],
        ['CLUSTER DELSLOTS 1 1 x', is62 ? twice : invalid],
        ['CLUSTER DELSLOTS 1 2', OK],
        ['CLUSTER DELSLOTS 3 2', '-ERR Slot 2 is already unassigned\r\n'],
        ['CLUSTER ADDSLOTS 1 1', twice],
        ['CLUSTER ADDSLOTS 1 3', '-ERR Slot 3 is already busy\r\n'],
        ['CLUSTER ADDSLOTS 2 1', OK],
        ['CLUSTER ADDSLOTS 1', busy],
      ])
    })

    if (!is62) {
      test('ADDSLOTSRANGE and DELSLOTSRANGE check pair by pair', async t => {
        const run = open(t, profile).connect()
        const invalid = '-ERR Invalid or out of range slot\r\n'
        const reversed =
          '-ERR start slot number 9 is greater than end slot number 8\r\n'
        await check(run, [
          ['CLUSTER ADDSLOTSRANGE 9 8', reversed],
          ['CLUSTER ADDSLOTSRANGE x 5', invalid],
          ['CLUSTER ADDSLOTSRANGE 9 y', invalid],
          ['CLUSTER ADDSLOTSRANGE 1 5 9 8', '-ERR Slot 1 is already busy\r\n'],
          ['CLUSTER DELSLOTSRANGE 0 5 9 8', reversed],
          [
            'CLUSTER DELSLOTSRANGE 0 5 5 6',
            '-ERR Slot 5 specified multiple times\r\n',
          ],
          ['CLUSTER DELSLOTSRANGE 10 20 5000 5100', OK],
          [
            'CLUSTER DELSLOTSRANGE 5 12',
            '-ERR Slot 10 is already unassigned\r\n',
          ],
        ])
        assert.deepStrictEqual(slotsByMaster(await run('CLUSTER NODES')), [
          '0-9 21-4999 5101-16383',
        ])
        await check(run, [['CLUSTER ADDSLOTSRANGE 5000 5100 10 20', OK]])
        assert.deepStrictEqual(slotsByMaster(await run('CLUSTER NODES')), [
          '0-16383',
        ])
      })
    }

    test('the epochs, and SAVECONFIG', async t => {
      const one = open(t, profile).connect()
      const notInteger = '-ERR value is not an integer or out of range\r\n'
      const negative = '-ERR Invalid config epoch specified: -1\r\n'
      const nonZero = '-ERR Node config epoch is already non-zero\r\n'
      const notAlone =
        '-ERR The user can assign a config epoch only when the node does not know any other node.\r\n'
      await check(one, [
        ['CLUSTER SAVECONFIG', OK],
        ['CLUSTER BUMPEPOCH', '+STILL 1\r\n'],
        ['CLUSTER SET-CONFIG-EPOCH x', notInteger],
        ['CLUSTER SET-CONFIG-EPOCH -1', negative],
        ['CLUSTER SET-CONFIG-EPOCH 0', nonZero],
        ['CLUSTER SET-CONFIG-EPOCH 9', nonZero],
        [
          ['EVAL', "return redis.pcall('cluster','bumpepoch')", '0'],
          '+STILL 1\r\n',
        ],
      ])

      const { nodes, connect } = open(t, profile, {
        masters: 2,
        replicasPerMaster: 1,
      })
      const [a, b, replica] = nodes
      await check(connect(a), [
        ['CLUSTER SET-CONFIG-EPOCH -1', negative],
        ['CLUSTER SET-CONFIG-EPOCH 9', notAlone],
        ['CLUSTER BUMPEPOCH', '+BUMPED 3\r\n'],
        ['CLUSTER BUMPEPOCH', '+STILL 3\r\n'],
      ])
      await check(connect(b), [['CLUSTER BUMPEPOCH', '+BUMPED 4\r\n']])
      // A replica bumps its own, and still reports its master's.
      await check(connect(replica), [
        ['CLUSTER BUMPEPOCH', '+BUMPED 5\r\n'],
        ['CLUSTER BUMPEPOCH', '+STILL 5\r\n'],
      ])
      for (const [node, epoch] of [
        [a, '3'],
        [b, '4'],
        [replica, '3'],
      ] as const) {
        const lines = info(await connect(node)('CLUSTER INFO'))
        assert.strictEqual(lines.cluster_current_epoch, '5')
        assert.strictEqual(lines.cluster_my_epoch, epoch)
      }
    })

    test('a slot without an owner takes the cluster down', async t => {
      const run = open(t, profile).connect()
      const script = "return redis.pcall('get','a')"
      await check(run, [
        ['SET a 1', OK],
        ['SET b 1', OK],
        ['CLUSTER DELSLOTS 3300', OK],
        ['GET b', unserved],
        ['GET a', down],
        ['DEL a', down],
        ['MGET a b', crossSlot],
        ['MGET b a', profile === 'valkey-9.0' ? crossSlot : unserved],
        [['EVAL', 'return 1', '1', 'a'], down],
        [
          ['EVAL', script, '0'],
          is62
            ? '-@user_script: 1: Lua script attempted to execute a command while the cluster is down\r\n'
            : '-ERR Script attempted to execute a command while the cluster is down\r\n',
        ],
        ['PING', '+PONG\r\n'],
        ['DBSIZE', ':2\r\n'],
        ['CLUSTER COUNTKEYSINSLOT 3300', ':1\r\n'],
        ...(is62
          ? []
          : ([
              ['SPUBLISH a m', ':0\r\n'],
              ['SPUBLISH b m', unserved],
            ] as const)),
        ['MULTI', OK],
        ['GET a', down],
        [
          'EXEC',
          '-EXECABORT Transaction discarded because of previous errors.\r\n',
        ],
        ['CLUSTER ADDSLOTS 3300', OK],
        // The key was there all the time.
        ['GET b', '$1\r\n1\r\n'],
        ['GET a', '$1\r\n1\r\n'],
      ])
    })

    test('the state is worked out after the EXEC or the script', async t => {
      const run = open(t, profile).connect()
      await check(run, [
        ['SET a 1', OK],
        ['MULTI', OK],
        ['CLUSTER DELSLOTS 3300', '+QUEUED\r\n'],
        ['CLUSTER INFO', '+QUEUED\r\n'],
      ])
      await run(['EVAL', "return redis.pcall('get','a')", '0'])
      const exec = await run('EXEC')
      assert.match(exec, /cluster_state:ok\r\ncluster_slots_assigned:16383\r\n/)
      assert.ok(exec.endsWith('$1\r\n1\r\n'), exec)
      assert.strictEqual(await run('GET a'), down)

      const script =
        "redis.call('cluster','addslots','3300'); return redis.call('cluster','info')"
      const within = info(await run(['EVAL', script, '0']))
      assert.strictEqual(within.cluster_state, 'fail')
      assert.strictEqual(within.cluster_slots_assigned, '16384')
      assert.strictEqual(await run('GET a'), '$1\r\n1\r\n')
    })

    test('FLUSHSLOTS needs an empty node', async t => {
      const run = open(t, profile).connect()
      await check(run, [
        ['SET a 1', OK],
        [
          'CLUSTER FLUSHSLOTS',
          '-ERR DB must be empty to perform CLUSTER FLUSHSLOTS.\r\n',
        ],
        ['DEL a', ':1\r\n'],
        ['CLUSTER FLUSHSLOTS', OK],
        ['CLUSTER FLUSHSLOTS', OK],
        ['GET a', unserved],
        ['CLUSTER SLOTS', '*0\r\n'],
      ])
      const lines = info(await run('CLUSTER INFO'))
      assert.strictEqual(lines.cluster_state, 'fail')
      assert.strictEqual(lines.cluster_slots_assigned, '0')
      assert.strictEqual(lines.cluster_slots_ok, '0')
      assert.strictEqual(lines.cluster_size, '0')
      assert.match(await run('CLUSTER NODES'), / 1 connected\n/)
      if (!is62) {
        assert.match(await run('CLUSTER SHARDS'), /^\*1\r\n.*slots\r\n\*0\r\n/s)
      }
    })

    test('cluster-require-full-coverage no', async t => {
      const run = open(t, profile).connect()
      const get = 'CONFIG GET cluster-require-full-coverage'
      const name = '$29\r\ncluster-require-full-coverage\r\n'
      await check(run, [
        [get, `*2\r\n${name}$3\r\nyes\r\n`],
        ['CONFIG SET cluster-require-full-coverage no', OK],
        [get, `*2\r\n${name}$2\r\nno\r\n`],
        ['CLUSTER DELSLOTS 3300', OK],
        ['SET a 1', OK],
        ['GET b', unserved],
      ])
      const lines = info(await run('CLUSTER INFO'))
      assert.strictEqual(lines.cluster_state, 'ok')
      assert.strictEqual(lines.cluster_slots_assigned, '16383')
    })

    test('every node sees a change', async t => {
      const { nodes, connect } = open(t, profile, {
        masters: 2,
        replicasPerMaster: 1,
      })
      const [a, b] = nodes
      const views = async () => {
        const seen = []
        for (const node of nodes) {
          const run = connect(node)
          const { cluster_state, cluster_slots_assigned } = info(
            await run('CLUSTER INFO'),
          )
          const slots = await run('CLUSTER SLOTS')
          seen.push({
            state: cluster_state,
            assigned: cluster_slots_assigned,
            nodes: slotsByMaster(await run('CLUSTER NODES')),
            entries: slots.slice(0, slots.indexOf('\r')),
            shards:
              is62 ||
              [
                ...(await run('CLUSTER SHARDS')).matchAll(
                  /slots\r\n\*(\d+)\r\n/g,
                ),
              ].map(match => match[1]),
          })
        }
        for (const view of seen) assert.deepStrictEqual(view, seen[0])
        return seen[0]
      }

      await check(connect(a), [
        ['SET b 1', OK],
        ['CLUSTER DELSLOTS 3300', OK],
      ])
      await settle()
      assert.deepStrictEqual(await views(), {
        state: 'fail',
        assigned: '16383',
        nodes: ['0-3299 3301-8191', '8192-16383'],
        entries: '*3',
        shards: is62 || ['4', '2'],
      })
      for (const node of nodes) {
        await check(connect(node), [
          ['GET b', unserved],
          ['GET a', down],
        ])
      }

      // Any master takes it.
      await check(connect(b), [['CLUSTER ADDSLOTS 3300', OK]])
      await settle()
      assert.deepStrictEqual(await views(), {
        state: 'ok',
        assigned: '16384',
        nodes: ['0-3299 3301-8191', '3300 8192-16383'],
        entries: '*4',
        shards: is62 || ['4', '4'],
      })
      await check(connect(b), [['GET b', '$-1\r\n']])
      await check(connect(a), [
        ['GET b', '-MOVED 3300 127.0.0.1:7001\r\n'],
        ['CLUSTER ADDSLOTS 3300', '-ERR Slot 3300 is already busy\r\n'],
        // DELSLOTS takes a slot from whoever has it.
        ['CLUSTER DELSLOTS 3300', OK],
      ])
      await check(connect(b), [['GET b', unserved]])
    })

    test('SETSLOT NODE assigns a slot without an owner', async t => {
      const { nodes, connect } = open(t, profile, { masters: 2 })
      const run = connect(nodes[1])
      await check(run, [
        ['CLUSTER DELSLOTS 3300', OK],
        ['GET a', down],
        [`CLUSTER SETSLOT 3300 NODE ${masterIds[1]}`, OK],
        ['GET a', '$-1\r\n'],
        ['GET b', '$-1\r\n'],
      ])
    })

    test('a slot assigned or unassigned is IMPORTING no more', async t => {
      const { nodes, connect } = open(t, profile, { masters: 2 })
      const run = connect(nodes[1])
      const importing = `CLUSTER SETSLOT 3300 IMPORTING ${masterIds[0]}`
      const mark = `[3300-<-${masterIds[0]}]`
      await run(importing)
      assert.ok((await run('CLUSTER NODES')).includes(mark))
      assert.strictEqual(await run('CLUSTER DELSLOTS 3300'), OK)
      assert.ok(!(await run('CLUSTER NODES')).includes(mark))
      await run(importing)
      assert.ok((await run('CLUSTER NODES')).includes(mark))
      assert.strictEqual(await run('CLUSTER ADDSLOTS 3300'), OK)
      assert.ok(!(await run('CLUSTER NODES')).includes(mark))
    })

    test('blocked clients hear that the cluster is down', async t => {
      const { nodes, connect } = open(t, profile, { masters: 2 })
      const [a, b] = nodes.map(node => connect(node))
      const waiting = [
        connect(nodes[0])('BLPOP b 0'),
        connect(nodes[1])('BLPOP a 0'),
      ]
      await settle()
      await check(a, [['CLUSTER DELSLOTS 3300', OK]])
      assert.deepStrictEqual(await Promise.all(waiting), [down, down])

      // Without full coverage only those of the slot do.
      await check(a, [
        ['CLUSTER ADDSLOTS 3300', OK],
        ['CONFIG SET cluster-require-full-coverage no', OK],
      ])
      await check(b, [['CONFIG SET cluster-require-full-coverage no', OK]])
      const lost = connect(nodes[0])('BLPOP b 0')
      const kept = connect(nodes[1])('BLPOP a 0')
      await settle()
      await check(a, [['CLUSTER DELSLOTS 3300', OK]])
      assert.strictEqual(await lost, unserved)
      await check(b, [['RPUSH a v', ':1\r\n']])
      assert.strictEqual(await kept, '*2\r\n$1\r\na\r\n$1\r\nv\r\n')
    })

    test('INFO counts the error of a blocked client', async t => {
      for (const [coverage, reply] of [
        ['yes', down],
        ['no', unserved],
      ] as const) {
        const { nodes, connect } = open(t, profile)
        const [{ state }] = nodes
        const client = connect()
        await client(`CONFIG SET cluster-require-full-coverage ${coverage}`)
        const blocked = connect()('BLPOP b 0')
        await settle()
        await client('CLUSTER DELSLOTS 3300')
        assert.strictEqual(await blocked, reply)
        assert.deepStrictEqual(state.stats.errorLines(), [
          'errorstat_CLUSTERDOWN:count=1',
        ])
        const { calls, rejectedCalls, failedCalls } =
          state.stats.command('blpop')
        // No failure before 7.2, a rejected call on Valkey 8.1+.
        assert.deepStrictEqual(
          [calls, rejectedCalls, failedCalls],
          is62 || profile === 'redis-7.0'
            ? [1, 0, 0]
            : profile === 'valkey-9.0'
              ? [1, 1, 0]
              : [1, 0, 1],
        )
      }
    })

    if (!is62) {
      test('the shard subscribers of a dropped slot are unsubscribed', async t => {
        const { nodes, connect } = open(t, profile)
        const subscriber = connect(nodes[0])
        await subscriber('SSUBSCRIBE b')
        subscriber.pushes()
        await check(connect(nodes[0]), [['CLUSTER DELSLOTS 3300', OK]])
        await settle()
        assert.strictEqual(
          subscriber.pushes(),
          '*3\r\n$12\r\nsunsubscribe\r\n$1\r\nb\r\n:0\r\n',
        )
      })
    }

    test('on a replica', async t => {
      const { nodes, connect } = open(t, profile, {
        masters: 1,
        replicasPerMaster: 1,
      })
      const [master, replica] = nodes.map(node => connect(node))
      await check(replica, [
        ['CLUSTER SAVECONFIG', OK],
        ['CLUSTER ADDSLOTS 1', '-ERR Slot 1 is already busy\r\n'],
        // It has no slots of its own.
        ['CLUSTER FLUSHSLOTS', OK],
      ])
      await check(master, [['SET b 1', OK]])
      await settle()
      await check(replica, [
        [
          'CLUSTER FLUSHSLOTS',
          '-ERR DB must be empty to perform CLUSTER FLUSHSLOTS.\r\n',
        ],
        ['CLUSTER DELSLOTS 3300', OK],
        // Nobody else would hear that a replica took it.
        ['CLUSTER ADDSLOTS 3300', OK],
      ])
      await check(master, [
        ['GET b', unserved],
        ['CLUSTER ADDSLOTS 3300', OK],
        ['GET b', '$1\r\n1\r\n'],
      ])
    })
  })
}

test('valkey-9.0 FLUSHSLOTS looks into every database', async t => {
  const run = open(t, 'valkey-9.0', { databasesPerNode: 2 }).connect()
  await check(run, [
    ['SELECT 1', OK],
    ['SET a 1', OK],
    ['SELECT 0', OK],
    [
      'CLUSTER FLUSHSLOTS',
      '-ERR DB must be empty to perform CLUSTER FLUSHSLOTS.\r\n',
    ],
  ])
})

test('valkey-9.0 a replica keeps its epoch as a master', async t => {
  const { nodes, connect } = open(t, 'valkey-9.0', {
    masters: 1,
    replicasPerMaster: 1,
  })
  const run = connect(nodes[1])
  await check(run, [
    ['CLUSTER BUMPEPOCH', '+BUMPED 2\r\n'],
    ['CLUSTER REPLICATE NO ONE', OK],
    ['CLUSTER BUMPEPOCH', '+STILL 2\r\n'],
  ])
  assert.strictEqual(info(await run('CLUSTER INFO')).cluster_my_epoch, '2')
})
