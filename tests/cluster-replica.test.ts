import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { ClientSession, type RedisValue } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

// #696: what a replica refuses, serves and redirects. Every reply was captured
// from real clusters of a master with every slot and its replica: redis 6.2.14,
// 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. `k` hashes to slot 7629,
// `ch` to 13271.

const READONLY = "-READONLY You can't write against a read only replica."
const EXECABORT = '-EXECABORT Transaction discarded because of previous errors.'
const NOSUB = "-NOSUB 'sunsubscribe' command executed not in subscribed mode"
const LIBRARY = `#!lua name=lib
redis.register_function('wf', function() return 1 end)
redis.register_function{
  function_name='rf',
  callback=function(keys) return redis.call('get', keys[1]) end,
  flags={'no-writes'}
}`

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
const FROM_7_0 = PROFILES.slice(1)

function show(value: RedisValue): string {
  switch (value.kind) {
    case 'error':
      return `-${value.code ? `${value.code} ` : ''}${value.message}`
    case 'simple-string':
      return `+${value.value}`
    case 'bulk-string':
      return value.value === null ? 'nil' : value.value.toString()
    case 'integer':
      return `:${value.value}`
    case 'null':
    case 'null-array':
      return 'nil'
    case 'push':
      return `[${value.name},${value.items.map(show).join(',')}]`
    case 'array':
      return `[${value.items.map(show).join(',')}]`
    default:
      return JSON.stringify(value)
  }
}

function createCluster(compatibility: Profile, replicaUpdateDelayMs = 0) {
  const { nodes, replicationLinks } = buildClusterNodes({
    masters: 1,
    replicasPerMaster: 1,
    basePort: 7000,
    compatibility,
    replicaUpdateDelayMs,
  })
  const [master, replica] = nodes
  const connect = (node: (typeof nodes)[number]) => {
    const session = new ClientSession({
      server: node.state,
      executor: node.executor,
    })
    return async (...args: string[]): Promise<string> => {
      const [name, ...rest] = args.map(arg => Buffer.from(arg))
      return show((await session.execute(name, rest)).value)
    }
  }
  return {
    master,
    replica,
    replicationLinks,
    onMaster: connect(master),
    /** A new connection to the replica. */
    onReplica: () => connect(replica),
  }
}

type Cluster = ReturnType<typeof createCluster>

/** The replies to `commands`, sent on one new connection to the replica. */
async function replies(
  cluster: Cluster,
  ...commands: string[][]
): Promise<string[]> {
  const run = cluster.onReplica()
  const result: string[] = []
  for (const command of commands) {
    result.push(await run(...command))
  }
  return result
}

async function assertReplies(
  cluster: Cluster,
  rows: readonly (readonly [command: string[], expected: string])[],
  prelude: string[][] = [],
): Promise<void> {
  for (const [command, expected] of rows) {
    const all = await replies(cluster, ...prelude, command)
    assert.strictEqual(all.at(-1), expected, command.join(' '))
  }
}

const moved = (slot: number) => `-MOVED ${slot} 127.0.0.1:7000`

for (const profile of PROFILES) {
  const legacy = profile === 'redis-6.2'

  describe(`a cluster replica (${profile})`, () => {
    test('refuses keyless writes and keeps its data', async () => {
      const cluster = createCluster(profile)
      await cluster.onMaster('SET', 'k', 'v')

      await assertReplies(cluster, [
        [['FLUSHALL'], READONLY],
        [['FLUSHDB'], READONLY],
        [['FLUSHALL', 'bad'], READONLY],
        [['SET', 'k', 'x'], moved(7629)],
        [['GET', 'k'], moved(7629)],
      ])
      assert.deepStrictEqual(
        await replies(cluster, ['MULTI'], ['FLUSHALL'], ['EXEC']),
        ['+OK', READONLY, EXECABORT],
      )
      assert.deepStrictEqual(
        await replies(cluster, ['READONLY'], ['FLUSHALL'], ['GET', 'k']),
        ['+OK', READONLY, 'v'],
      )
    })

    test('refuses the writes of a script', async () => {
      const cluster = createCluster(profile)
      const pcall = legacy ? `-@user_script: 1: ${READONLY}` : READONLY
      const flushSha = 'd530a22111e074618d24a380340dd3d8bc48af4a'

      await assertReplies(cluster, [
        [['EVAL', 'return 1', '0'], ':1'],
        [['EVAL', "return redis.pcall('flushall')", '0'], pcall],
        [['EVAL', "return redis.pcall('flushall', 'bad')", '0'], pcall],
        // On 6.2 the error a script reads still has the line end.
        [
          ['EVAL', "return redis.pcall('flushall').err", '0'],
          legacy ? `@user_script: 1: ${READONLY}\r\n` : READONLY.slice(1),
        ],
        [['EVAL', "redis.pcall('flushall') return 1", '0'], ':1'],
        // Before its key is found to be on another node, unlike a read's.
        [['EVAL', "return redis.pcall('set', 'k', 'v')", '0'], pcall],
        [
          ['EVAL', "return redis.pcall('get', 'k')", '0'],
          legacy
            ? '-@user_script: 1: Lua script attempted to access a non local key in a cluster node'
            : '-ERR Script attempted to access a non local key in a cluster node',
        ],
        [
          ['EVAL', "return redis.call('flushall')", '0'],
          legacy
            ? `-ERR Error running script (call to f_${flushSha}): @user_script:1: @user_script: 1: ${READONLY}`
            : `${READONLY} script: ${flushSha}, on @user_script:1.`,
        ],
      ])
      assert.deepStrictEqual(
        await replies(
          cluster,
          ['MULTI'],
          ['EVAL', "return redis.pcall('flushall')", '0'],
          ['EXEC'],
        ),
        ['+OK', '+QUEUED', `[${pcall}]`],
      )
    })

    test('serves the reads of a READONLY client', async () => {
      const cluster = createCluster(profile)
      const sha = await cluster.onMaster('SCRIPT', 'LOAD', 'return 1')
      await replies(cluster, ['SCRIPT', 'LOAD', 'return 1'])
      await cluster.onMaster('SET', 'k', 'v')

      const rows: [string[], string][] = [
        [['EVAL', 'return 1', '1', 'k'], ':1'],
        [['EVALSHA', sha, '1', 'k'], ':1'],
        [['EVAL', "return redis.call('get', KEYS[1])", '1', 'k'], 'v'],
        [['WATCH', 'k'], '+OK'],
      ]
      await assertReplies(cluster, rows, [['READONLY']])
      await assertReplies(
        cluster,
        rows.map(([command]) => [command, moved(7629)] as const),
      )
      // Writes by the command table, whatever their arguments.
      await assertReplies(
        cluster,
        [
          [['SORT', 'k'], moved(7629)],
          [['BITFIELD', 'k', 'GET', 'u8', '0'], moved(7629)],
          [['XGROUP', 'CREATE', 'k', 'g', '$'], moved(7629)],
        ],
        [['READONLY']],
      )
      assert.deepStrictEqual(
        await replies(
          cluster,
          ['READONLY'],
          ['MULTI'],
          ['EVAL', 'return 1', '1', 'k'],
          ['GET', 'k'],
          ['EXEC'],
        ),
        ['+OK', '+OK', '+QUEUED', '+QUEUED', '[:1,v]'],
      )
    })
  })
}

for (const profile of FROM_7_0) {
  // The queue of an EXEC counts from redis 7.4 / valkey 8.0; SUNSUBSCRIBE is
  // a shard pub/sub command to every server but redis 7.4+.
  const execRoutedAlone = profile === 'redis-7.0' || profile === 'redis-7.2'
  const unsubscribeIsKeyed = profile === 'redis-7.4' || profile === 'redis-8.0'
  const refusesUnsubscribe = profile === 'valkey-8.0'

  describe(`a cluster replica from Redis 7.0 (${profile})`, () => {
    test('refuses scripts by the flags they declare', async () => {
      const cluster = createCluster(profile)
      const write = '#!lua\nreturn 1'
      const read = '#!lua flags=no-writes\nreturn 1'
      const load = ['SCRIPT', 'LOAD', write]
      const [sha] = await replies(cluster, load)
      const unknownSha = 'f'.repeat(40)

      await assertReplies(cluster, [
        [['EVAL', write, '0'], READONLY],
        [['EVAL', write, 'abc'], READONLY],
        [['EVAL', read, '0'], ':1'],
        [['EVAL_RO', write, '0'], READONLY],
        [['EVALSHA', sha, '0'], READONLY],
        [['EVALSHA', sha.toUpperCase(), '0'], READONLY],
        [
          ['EVALSHA', unknownSha, '0'],
          profile.startsWith('valkey')
            ? '-NOSCRIPT No matching script.'
            : '-NOSCRIPT No matching script. Please use EVAL.',
        ],
        // Valkey reads the flags before it looks the engine up from 8.1.
        [
          ['EVAL', '#!bad\nreturn 1', '0'],
          profile === 'valkey-9.0'
            ? READONLY
            : '-ERR Unexpected engine in script shebang: #!bad',
        ],
        [
          ['EVAL', '#!lua flags=zz\nreturn 1', '0'],
          '-ERR Unexpected flag in script shebang: zz',
        ],
        [
          ['EVAL_RO', "return redis.pcall('flushall')", '0'],
          '-ERR Write commands are not allowed from read-only scripts.',
        ],
      ])
      await assertReplies(
        cluster,
        [
          [['EVAL', write, '1', 'k'], moved(7629)],
          [['EVAL', read, '1', 'k'], ':1'],
          [['EVAL_RO', 'return 1', '1', 'k'], ':1'],
        ],
        [['READONLY']],
      )
    })

    test("runs its master's functions", async () => {
      const cluster = createCluster(profile)
      const { onMaster } = cluster
      await onMaster('SET', 'k', 'v')
      assert.strictEqual(await onMaster('FUNCTION', 'LOAD', LIBRARY), 'lib')

      const other =
        "#!lua name=x\nredis.register_function('y', function() return 1 end)"
      await assertReplies(cluster, [
        [['FUNCTION', 'FLUSH'], READONLY],
        [['FUNCTION', 'LOAD', other], READONLY],
        [['FUNCTION', 'DELETE', 'lib'], READONLY],
        [['FUNCTION', 'RESTORE', 'junk'], READONLY],
        [
          ['FUNCTION', 'DELETE'],
          "-ERR wrong number of arguments for 'function|delete' command",
        ],
        [['FUNCTION', 'LIST', 'LIBRARYNAME', 'none'], '[]'],
        [['FCALL', 'wf', '0'], READONLY],
        [['FCALL', 'WF', 'abc'], READONLY],
        [['FCALL_RO', 'wf', '0'], READONLY],
        [['FCALL', 'nofn', '0'], '-ERR Function not found'],
        [['FCALL', 'rf', '1', 'k'], moved(7629)],
      ])
      await assertReplies(
        cluster,
        [
          [['FCALL', 'wf', '1', 'k'], moved(7629)],
          [['FCALL', 'rf', '1', 'k'], 'v'],
          [['FCALL_RO', 'rf', '1', 'k'], 'v'],
        ],
        [['READONLY']],
      )
      assert.deepStrictEqual(
        await replies(cluster, ['MULTI'], ['FCALL', 'wf', '0'], ['EXEC']),
        ['+OK', READONLY, EXECABORT],
      )

      assert.strictEqual(await onMaster('FUNCTION', 'DELETE', 'lib'), '+OK')
      await assertReplies(cluster, [
        [['FUNCTION', 'LIST'], '[]'],
        [['FCALL', 'wf', '0'], '-ERR Function not found'],
      ])
    })

    test('serves shard pub/sub without READONLY', async () => {
      const cluster = createCluster(profile)
      const unsubscribed = '[sunsubscribe,ch,:0]'
      const movedUnlessShard = refusesUnsubscribe
        ? NOSUB
        : unsubscribeIsKeyed
          ? moved(13271)
          : unsubscribed

      await assertReplies(cluster, [
        [['SPUBLISH', 'ch', 'm'], ':0'],
        [['EVAL', "return redis.call('spublish', 'ch', 'm')", '0'], ':0'],
        [
          ['SSUBSCRIBE', 'a', 'b'],
          "-CROSSSLOT Keys in request don't hash to the same slot",
        ],
        [['SUNSUBSCRIBE', 'ch'], movedUnlessShard],
      ])
      await assertReplies(
        cluster,
        [[['SUNSUBSCRIBE', 'ch'], refusesUnsubscribe ? NOSUB : unsubscribed]],
        [['READONLY']],
      )

      const multi = async (...command: string[]) =>
        (await replies(cluster, ['MULTI'], command, ['EXEC'])).slice(1)
      const served = (reply: string) => [
        '+QUEUED',
        execRoutedAlone ? moved(13271) : `[${reply}]`,
      ]
      assert.deepStrictEqual(await multi('SPUBLISH', 'ch', 'm'), served(':0'))
      assert.deepStrictEqual(
        await multi('SSUBSCRIBE', 'ch'),
        served("-ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client"),
      )
      assert.deepStrictEqual(
        await multi('SUNSUBSCRIBE', 'ch'),
        unsubscribeIsKeyed || refusesUnsubscribe
          ? [movedUnlessShard, EXECABORT]
          : served(unsubscribed),
      )
      assert.deepStrictEqual(
        await replies(
          cluster,
          ['READONLY'],
          ['MULTI'],
          ['SPUBLISH', 'ch', 'm'],
          ['EXEC'],
        ),
        ['+OK', '+OK', '+QUEUED', '[:0]'],
      )
    })
  })

  test(`shard pub/sub on a migrating slot (${profile})`, async () => {
    const { nodes } = buildClusterNodes({
      masters: 2,
      basePort: 7000,
      compatibility: profile,
    })
    // `b` is slot 3300, on the first master.
    const run = async (...commands: string[][]) => {
      const session = new ClientSession({
        server: nodes[0].state,
        executor: nodes[0].executor,
      })
      const result: string[] = []
      for (const [name, ...rest] of commands) {
        const args = rest.map(arg => Buffer.from(arg))
        result.push(
          show((await session.execute(Buffer.from(name), args)).value),
        )
      }
      return result
    }
    const setslot = ['CLUSTER', 'SETSLOT', '3300', 'MIGRATING', nodes[1].id]
    assert.deepStrictEqual(await run(setslot), ['+OK'])

    const ask = '-ASK 3300 127.0.0.1:7001'
    assert.deepStrictEqual(await run(['SPUBLISH', 'b', 'm']), [':0'])
    assert.deepStrictEqual(
      await run(['MULTI'], ['SPUBLISH', 'b', 'm'], ['EXEC']),
      ['+OK', '+QUEUED', execRoutedAlone ? ask : '[:0]'],
    )
    assert.deepStrictEqual(await run(['SUNSUBSCRIBE', 'b']), [
      refusesUnsubscribe
        ? NOSUB
        : unsubscribeIsKeyed
          ? ask
          : '[sunsubscribe,b,:0]',
    ])
  })
}

test('functions reach the replica after replicaUpdateDelayMs', async () => {
  const cluster = createCluster('redis-8.0', 20)
  const load = (name: string) => [
    'FUNCTION',
    'LOAD',
    `#!lua name=${name}\nredis.register_function('${name}', function() return 1 end)`,
  ]
  const libraries = () =>
    cluster.replica.state.functionRegistry.list().map(library => library.name)

  await cluster.onMaster(...load('one'))
  assert.deepStrictEqual(libraries(), [])
  await sleep(60)
  assert.deepStrictEqual(libraries(), ['one'])

  await cluster.onMaster(...load('two'))
  cluster.replicationLinks.forEach(link => link.close())
  await sleep(60)
  assert.deepStrictEqual(libraries(), ['one'])
})
