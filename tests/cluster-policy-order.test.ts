import { describe, test } from 'node:test'
import assert from 'node:assert'
import { ClientSession, type RedisValue } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

// #762, #765, #766: where cluster routing stands among the checks of
// processCommand, and what EXEC routes its queue by. Every reply was captured
// from real clusters of two masters (A owns 0-8191, B the rest) and a replica
// of A: redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0.
// `k` hashes to slot 7629 (A), `foo` to 12182 and `ch` to 13271 (B).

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

const READONLY = "-READONLY You can't write against a read only replica."
const EXECABORT = '-EXECABORT Transaction discarded because of previous errors.'
const CROSSSLOT = "-CROSSSLOT Keys in request don't hash to the same slot"
const TRYAGAIN = '-TRYAGAIN Multiple keys request during rehashing of slot'
const ASK = '-ASK 7629 127.0.0.1:7001'
const moved = (slot: number) =>
  `-MOVED ${slot} 127.0.0.1:${slot < 8192 ? 7000 : 7001}`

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

type NodeName = 'A' | 'B' | 'replica'

function createCluster(compatibility: Profile) {
  const { nodes } = buildClusterNodes({
    masters: 2,
    replicasPerMaster: 1,
    basePort: 7000,
    compatibility,
  })
  const byName = {
    A: nodes[0],
    B: nodes[1],
    replica: nodes.find(node => node.id === 'replica-0-master-0')!,
  }
  /** A new connection; a command is its words, split at the spaces. */
  const connect = (name: NodeName) => {
    const node = byName[name]
    const session = new ClientSession({
      server: node.state,
      executor: node.executor,
      nodeRole: node.role,
    })
    return async (command: string): Promise<string> => {
      const [first, ...rest] = command.split(' ').map(arg => Buffer.from(arg))
      return show((await session.execute(first, rest)).value)
    }
  }
  /** The replies to `commands`, sent on one new connection. */
  const replies = async (name: NodeName, ...commands: string[]) => {
    const run = connect(name)
    const result: string[] = []
    for (const command of commands) {
      result.push(await run(command))
    }
    return result
  }
  return { connect, replies }
}

function subscribedRefusal(profile: Profile, name: string): string {
  const allowed =
    profile === 'redis-6.2'
      ? '(P)SUBSCRIBE / (P)UNSUBSCRIBE'
      : '(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE'
  return `-ERR Can't execute '${name}': only ${allowed} / PING / QUIT / RESET are allowed in this context`
}

for (const profile of PROFILES) {
  const refused = (name: string) => subscribedRefusal(profile, name)
  const isValkey = profile.startsWith('valkey')

  describe(`cluster routing and the subscribed context (${profile})`, () => {
    test('a subscribed RESP2 client is routed first (#762)', async () => {
      const { replies } = createCluster(profile)
      for (const [node, command, expected] of [
        ['A', 'GET foo', moved(12182)],
        ['A', 'SET foo 1', moved(12182)],
        ['A', 'MOVE foo 1', moved(12182)],
        ['A', 'MGET k foo', CROSSSLOT],
        ['replica', 'FLUSHALL', READONLY],
        ['replica', 'SET k 1', moved(7629)],
        ['replica', 'GET k', moved(7629)],
      ] as const) {
        const [, reply] = await replies(node, 'SUBSCRIBE c', command)
        assert.strictEqual(reply, expected, `${node}: ${command}`)
      }
    })

    test("a command's own cluster refusal comes after it (#762)", async () => {
      const { replies } = createCluster(profile)
      for (const [node, command, name] of [
        ['A', 'GET k', 'get'],
        ['A', 'MOVE k 1', 'move'],
        ['A', 'MOVE k x', 'move'],
        ['A', 'SELECT 1', 'select'],
        ['A', 'PUBLISH c m', 'publish'],
        ['replica', 'PUBLISH c m', 'publish'],
      ] as const) {
        const [, reply] = await replies(node, 'SUBSCRIBE c', command)
        assert.strictEqual(reply, refused(name), `${node}: ${command}`)
      }
      assert.deepStrictEqual(
        (await replies('replica', 'READONLY', 'SUBSCRIBE c', 'GET k')).at(-1),
        refused('get'),
      )
    })

    test('a routing refusal of WATCH aborts the transaction (#765)', async () => {
      const { replies } = createCluster(profile)
      const noMulti =
        profile === 'valkey-9.0'
          ? "-ERR Command 'watch' not allowed inside a transaction"
          : '-ERR Command not allowed inside a transaction'
      for (const [node, command, reply] of [
        ['A', 'WATCH foo', moved(12182)],
        ['A', 'WATCH k foo', CROSSSLOT],
        ['A', 'WATCH foo k', CROSSSLOT],
        ['replica', 'WATCH k', moved(7629)],
      ] as const) {
        assert.deepStrictEqual(
          await replies(node, 'MULTI', command, 'EXEC'),
          ['+OK', isValkey ? noMulti : reply, EXECABORT],
          `${node}: ${command}`,
        )
      }

      // A key served here gets WATCH's own error, which aborts nothing.
      const own = isValkey
        ? [noMulti, EXECABORT]
        : ['-ERR WATCH inside MULTI is not allowed', '[]']
      assert.deepStrictEqual(await replies('A', 'MULTI', 'WATCH k', 'EXEC'), [
        '+OK',
        ...own,
      ])
      assert.deepStrictEqual(
        await replies('replica', 'READONLY', 'MULTI', 'WATCH k', 'EXEC'),
        ['+OK', '+OK', ...own],
      )
      // Nothing is left of it after DISCARD, nor outside MULTI.
      assert.deepStrictEqual(
        (await replies('A', 'MULTI', 'WATCH foo', 'DISCARD', 'GET k')).slice(2),
        ['+OK', 'nil'],
      )
      assert.deepStrictEqual(await replies('A', 'WATCH foo', 'MULTI', 'EXEC'), [
        moved(12182),
        '+OK',
        '[]',
      ])
    })
  })

  // Which queues EXEC serves on a slot that started to migrate after they
  // were queued: never before redis 7.4; on redis 7.4+ a publish or subscribe
  // command keeps the keys behind it from being looked up; on valkey any
  // pub/sub command does so for the whole queue.
  describe(`EXEC on a migrating slot (${profile})`, () => {
    const fromPlace = profile === 'redis-7.4' || profile === 'redis-8.0'
    const counts = fromPlace || isValkey

    async function execAfterMigrating(
      queue: string[],
      existing?: string,
    ): Promise<string> {
      const { connect } = createCluster(profile)
      const admin = connect('A')
      if (existing) {
        assert.strictEqual(await admin(`SET ${existing} 1`), '+OK')
      }
      const run = connect('A')
      assert.strictEqual(await run('MULTI'), '+OK')
      for (const command of queue) {
        assert.strictEqual(await run(command), '+QUEUED', command)
      }
      assert.strictEqual(
        await admin('CLUSTER SETSLOT 7629 MIGRATING master-1'),
        '+OK',
      )
      return run('EXEC')
    }

    test('a queue with a pub/sub command (#766)', async () => {
      const rows: [queue: string[], reply: string][] = [
        [['GET k'], ASK],
        [['PING', 'GET k'], ASK],
        [['PUBLISH c m', 'GET k'], counts ? '[:0,nil]' : ASK],
        [['PUBLISH c m', 'SET k 1'], counts ? '[:0,+OK]' : ASK],
        [['GET k', 'PUBLISH c m'], isValkey ? '[nil,:0]' : ASK],
        [['PUBSUB NUMPAT', 'GET k'], isValkey ? '[:0,nil]' : ASK],
        // The one PUBSUB subcommand without the `pubsub` flag.
        [['PUBSUB HELP', 'GET k'], ASK],
        [['GET k', 'PUBSUB HELP'], ASK],
        [['GET {k}x', 'PUBLISH c m', 'GET k'], isValkey ? '[nil,:0,nil]' : ASK],
        [['SUBSCRIBE c', 'GET k'], counts ? '[[subscribe,c,:1],nil]' : ASK],
        [['PSUBSCRIBE c', 'GET k'], counts ? '[[psubscribe,c,:1],nil]' : ASK],
      ]
      if (profile !== 'redis-6.2') {
        rows.push(
          [['SPUBLISH k m', 'GET k'], counts ? '[:0,nil]' : ASK],
          [['GET k', 'SPUBLISH k m'], isValkey ? '[nil,:0]' : ASK],
        )
      }
      // valkey 8.0 refuses these outside subscribed mode.
      if (profile !== 'valkey-8.0') {
        rows.push([
          ['UNSUBSCRIBE c', 'GET k'],
          isValkey ? '[[unsubscribe,c,:0],nil]' : ASK,
        ])
      }
      for (const [queue, expected] of rows) {
        assert.strictEqual(
          await execAfterMigrating(queue),
          expected,
          queue.join('; '),
        )
      }
    })

    test('present and missing keys around a PUBLISH (#766)', async () => {
      assert.strictEqual(
        await execAfterMigrating(['GET k', 'PUBLISH c m', 'GET {k}x'], 'k'),
        counts ? '[1,:0,nil]' : profile === 'redis-6.2' ? ASK : TRYAGAIN,
      )
    })

    test('queued while the slot migrates, a missing key is refused at once before valkey 9.0 (#766)', async () => {
      const { replies } = createCluster(profile)
      await replies('A', 'CLUSTER SETSLOT 7629 MIGRATING master-1')
      const deferred = profile === 'valkey-9.0'
      assert.deepStrictEqual(
        await replies('A', 'MULTI', 'PUBLISH c m', 'GET k', 'EXEC'),
        [
          '+OK',
          '+QUEUED',
          ...(deferred ? ['+QUEUED', '[:0,nil]'] : [ASK, EXECABORT]),
        ],
      )
      assert.deepStrictEqual(
        await replies('A', 'MULTI', 'GET k', 'PUBLISH c m', 'EXEC'),
        [
          '+OK',
          ...(deferred
            ? ['+QUEUED', '+QUEUED', '[nil,:0]']
            : [ASK, '+QUEUED', EXECABORT]),
        ],
      )
    })

    test('the importing target after ASKING (#766)', async () => {
      const { replies } = createCluster(profile)
      await replies('B', 'CLUSTER SETSLOT 7629 IMPORTING master-0')
      const exec = async (...queue: string[]) =>
        (await replies('B', 'ASKING', 'MULTI', ...queue, 'EXEC')).at(-1)
      assert.strictEqual(
        await exec('GET k', 'GET {k}x', 'PUBLISH c m'),
        isValkey ? '[nil,nil,:0]' : TRYAGAIN,
      )
      assert.strictEqual(
        await exec('PUBLISH c m', 'GET k', 'GET {k}x'),
        counts ? '[:0,nil,nil]' : TRYAGAIN,
      )
    })
  })

  if (profile === 'redis-6.2') {
    continue
  }

  test(`SUNSUBSCRIBE is routed before NOSUB (${profile}, #762)`, async () => {
    const { replies } = createCluster(profile)
    const nosub =
      "-NOSUB 'sunsubscribe' command executed not in subscribed mode"
    assert.deepStrictEqual(await replies('A', 'SUNSUBSCRIBE ch'), [
      moved(13271),
    ])
    assert.deepStrictEqual(await replies('A', 'SUNSUBSCRIBE ch k'), [CROSSSLOT])
    assert.deepStrictEqual(await replies('A', 'SUNSUBSCRIBE k'), [
      profile === 'valkey-8.0' ? nosub : '[sunsubscribe,k,:0]',
    ])
    assert.strictEqual(
      (await replies('A', 'SUBSCRIBE c', 'SUNSUBSCRIBE ch')).at(-1),
      moved(13271),
    )
  })
}
