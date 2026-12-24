import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { createByteCluster, type ByteClient } from './valkey-cluster'

// #887: what counts keys counts those that expired but are still stored, and
// leaves them. Every reply was captured from redis-server 6.2.14, 7.0.15,
// 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0 with active expiry off
// (`DEBUG SET-ACTIVE-EXPIRE 0`). `{06S}` hashes to slot 0.

const profiles = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const
type Profile = (typeof profiles)[number]

const open: { close(): void }[] = []

// Date and the timers stand still, so no active expiry runs on its own.
beforeEach(() =>
  mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1_000_000 }),
)
afterEach(() => {
  while (open.length > 0) open.pop()?.close()
  mock.timers.reset()
})

/** A cluster of one master, and the events its database publishes. */
function create(
  profile: Profile,
  options?: Parameters<typeof createByteCluster>[1],
) {
  const cluster = createByteCluster(profile, options)
  open.push(cluster)
  const events: string[] = []
  cluster.nodes[0].state.getDatabase(0).subscribe(event => {
    if (event.type === 'evict') events.push(event.key.toString())
  })
  return { ...cluster, events }
}

async function assertReplies(
  run: ByteClient,
  rows: readonly (readonly [command: string, reply: string])[],
) {
  for (const [command, reply] of rows) {
    assert.strictEqual(await run(command), reply, command)
  }
}

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`

for (const profile of profiles) {
  const valkey = profile.startsWith('valkey')
  const hashSuffix = (count: number) =>
    profile === 'redis-7.4' || profile === 'redis-8.0'
      ? `,subexpiry=${count}`
      : profile === 'valkey-9.0'
        ? `,keys_with_volatile_items=${count}`
        : ''

  describe(`${profile}: expired keys in counts (#887)`, () => {
    test('one is counted and left', async () => {
      const { connect, events } = create(profile)
      const run = connect()
      await run('SET {06S}e v PX 30')
      await run('HSET {06S}l f v')
      mock.timers.tick(40)

      await assertReplies(run, [
        ['DBSIZE', ':2\r\n'],
        [
          'INFO keyspace',
          bulk(
            `# Keyspace\r\ndb0:keys=2,expires=1,avg_ttl=0${hashSuffix(0)}\r\n`,
          ),
        ],
        ['CLUSTER COUNTKEYSINSLOT 0', ':2\r\n'],
        [
          'CLUSTER GETKEYSINSLOT 0 10',
          `*2\r\n${bulk('{06S}e')}${bulk('{06S}l')}`,
        ],
      ])
      if (valkey) {
        assert.strictEqual(
          await run('CLUSTER SLOT-STATS SLOTSRANGE 0 0'),
          '*1\r\n*2\r\n:0\r\n*2\r\n$9\r\nkey-count\r\n:2\r\n',
        )
      }
      if (profile === 'redis-8.0') {
        assert.strictEqual(
          await run('INFO keysizes'),
          bulk(
            '# Keysizes\r\ndb0_distrib_strings_sizes:1=1\r\n' +
              'db0_distrib_hashes_items:1=1\r\n',
          ),
        )
      }
      assert.match(await run('MEMORY STATS'), /\$10\r\nkeys\.count\r\n:2\r\n/)
      assert.strictEqual(
        await run([
          'EVAL',
          "return {redis.pcall('dbsize'),redis.pcall('dbsize')}",
          '0',
        ]),
        '*2\r\n:2\r\n:2\r\n',
      )
      assert.deepStrictEqual(events, [])
    })

    test('RANDOMKEY removes the ones it picks only', async () => {
      const { connect, events } = create(profile, { randomSeed: 1 })
      const run = connect()
      for (const key of 'abcdefgh') await run(`SET {06S}${key} v PX 30`)
      await run('SET {06S}live v')
      mock.timers.tick(40)

      assert.strictEqual(await run('RANDOMKEY'), bulk('{06S}live'))
      assert.strictEqual(await run('DBSIZE'), `:${9 - events.length}\r\n`)
      assert.ok(events.length < 8, 'the live key ended the search')

      await run('DEL {06S}live')
      assert.strictEqual(await run('RANDOMKEY'), '$-1\r\n')
      assert.strictEqual(await run('DBSIZE'), ':0\r\n')
      assert.strictEqual(events.length, 8)
    })

    // As the server answers after `REPLICAOF`, holding the same keys.
    test('RANDOMKEY of a replica may name an expired one', async () => {
      const { nodes, connect } = create(profile, { replicasPerMaster: 1 })
      await connect()('SET {06S}e v PX 30')
      const database = nodes[1].state.getDatabase(0)
      for (let i = 0; i < 100 && database.size() === 0; i++) {
        await new Promise(resolve => setImmediate(resolve))
      }
      mock.timers.tick(40)

      await assertReplies(connect(nodes[1]), [
        ['DBSIZE', ':1\r\n'],
        ['CLUSTER COUNTKEYSINSLOT 0', ':1\r\n'],
        ['RANDOMKEY', bulk('{06S}e')],
        ['DBSIZE', ':1\r\n'],
      ])
    })

    test(
      'a hash whose fields expired is counted, with its fields',
      { skip: hashSuffix(0) === '' },
      async () => {
        const { connect } = create(profile)
        const run = connect()
        await run('HSET h f v g w')
        await run('HPEXPIRE h 30 FIELDS 2 f g')
        mock.timers.tick(40)

        await assertReplies(run, [
          ['RANDOMKEY', bulk('h')],
          ['DBSIZE', ':1\r\n'],
          [
            'INFO keyspace',
            bulk(
              `# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0${hashSuffix(1)}\r\n`,
            ),
          ],
          ...(profile === 'redis-8.0'
            ? [
                [
                  'INFO keysizes',
                  bulk('# Keysizes\r\ndb0_distrib_hashes_items:2=1\r\n'),
                ] as const,
              ]
            : []),
        ])
      },
    )
  })
}
