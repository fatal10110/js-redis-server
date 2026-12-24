import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { createByteCluster, masterIds, type ByteClient } from './valkey-cluster'

// #930: a replica encodes a value by its own limits and by what the value went
// through there. Every expectation was captured from a real master and its
// replica: redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0.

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

const LIMITS = [
  ['set-max-intset-entries', '512'],
  ['set-max-listpack-entries', '128'],
  ['set-max-listpack-value', '64'],
  ['hash-max-listpack-entries', '512'],
  ['hash-max-listpack-value', '64'],
  ['zset-max-listpack-entries', '128'],
  ['zset-max-listpack-value', '64'],
  ['list-max-listpack-size', '-2'],
] as const

/** Sets every limit to 2, or back to its default. */
async function setLimits(run: ByteClient, profile: Profile, small: boolean) {
  for (const [name, value] of LIMITS) {
    // No set is a listpack before 7.2.
    const old = profile === 'redis-6.2' || profile === 'redis-7.0'
    if (old && name.startsWith('set-max-listpack')) continue
    const parameter =
      profile === 'redis-6.2' ? name.replace('listpack', 'ziplist') : name
    const reply = await run(`CONFIG SET ${parameter} ${small ? 2 : value}`)
    assert.strictEqual(reply, '+OK\r\n', parameter)
  }
}

type Small = { master?: boolean; replica?: boolean }

async function openShard(
  profile: Profile,
  small: Small,
  replicaUpdateDelayMs = 0,
) {
  const cluster = createByteCluster(profile, {
    replicasPerMaster: 1,
    replicaUpdateDelayMs,
  })
  const [master, replica] = cluster.nodes.map(node => cluster.connect(node))
  await replica('READONLY')
  await setLimits(master, profile, small.master ?? false)
  await setLimits(replica, profile, small.replica ?? false)
  return {
    ...cluster,
    master,
    replica,
    /** Runs commands on the master; `_k` stands for the key `{r}k`. */
    async run(commands: readonly string[]) {
      for (const command of commands) {
        const reply = await master(command.replace(/\b_/g, '{r}'))
        assert.doesNotMatch(reply, /^-/, command)
      }
    },
  }
}

async function encodingOf(run: ByteClient, key: string): Promise<string> {
  return (await run(`OBJECT ENCODING {r}${key}`)).split('\r\n')[1]
}

/** A key, then `master/replica`: up to 7.0, and from 7.2 on. */
type Expected = readonly [key: string, to70: string, from72: string]

async function assertEncodings(
  shard: Awaited<ReturnType<typeof openShard>>,
  profile: Profile,
  expected: readonly Expected[],
) {
  for (const [key, to70, from72] of expected) {
    const want =
      profile === 'redis-6.2'
        ? to70.replaceAll('listpack', 'ziplist')
        : profile === 'redis-7.0'
          ? to70
          : from72
    const master = await encodingOf(shard.master, key)
    const replica = await encodingOf(shard.replica, key)
    assert.strictEqual(`${master}/${replica}`, want, key)
  }
}

const LIST = 'quicklist/quicklist'
const SET = 'hashtable/hashtable'
const always = (key: string, encodings: string): Expected => [
  key,
  encodings,
  encodings,
]

type Row = readonly [
  name: string,
  commands: readonly string[],
  expected: readonly Expected[],
]

const SMALL_REPLICA: readonly Row[] = [
  [
    'SADD',
    [
      'SADD _s a b c',
      'SADD _i 3 1 2',
      'SADD _v abcde',
      'SADD _d a',
      'SADD _d b',
    ],
    [
      ['s', SET, 'listpack/hashtable'],
      always('i', 'intset/hashtable'),
      ['v', SET, 'listpack/hashtable'],
      ['d', SET, 'listpack/listpack'],
    ],
  ],
  [
    // From 7.2 the number of arguments counts, duplicates included.
    'HSET and ZADD of one name again and again',
    ['HSET _h a 1 a 2 a 3', 'ZADD _z 1 a 1 a 1 a'],
    [
      ['h', 'listpack/listpack', 'listpack/hashtable'],
      ['z', 'listpack/listpack', 'listpack/skiplist'],
    ],
  ],
  [
    'hashes',
    [
      'HSET _h a 1 b 2 c 3',
      'HSET _v a 12345',
      'HINCRBYFLOAT _f longfield 1.5',
      'HSET _d a 1 b 2 c 3',
      'HDEL _d a b',
    ],
    [
      always('h', 'listpack/hashtable'),
      always('v', 'listpack/hashtable'),
      always('f', 'listpack/hashtable'),
      always('d', 'listpack/hashtable'),
    ],
  ],
  [
    'sorted sets',
    [
      'ZADD _z 1 a 2 b 3 c',
      'ZADD _v 1 abcde',
      'ZINCRBY _i 1 abc',
      'ZPOPMIN _z 2',
    ],
    [
      always('z', 'listpack/skiplist'),
      always('v', 'listpack/skiplist'),
      always('i', 'listpack/skiplist'),
    ],
  ],
  [
    'lists',
    [
      'RPUSH _l a b c',
      'RPUSH _p a b c d',
      'LPOP _p 3',
      'RPUSH _m a b c',
      'LMOVE _m _k LEFT RIGHT',
      'RPUSH _n a b',
      'LINSERT _n BEFORE a y',
    ],
    [
      ['l', LIST, 'listpack/quicklist'],
      ['p', LIST, 'listpack/listpack'],
      ['m', LIST, 'listpack/quicklist'],
      ['k', LIST, 'listpack/listpack'],
      ['n', LIST, 'listpack/quicklist'],
    ],
  ],
  [
    'COPY and RENAME keep what the source has on the replica',
    [
      'SADD _s a b c',
      'SREM _s a b',
      'COPY _s _s2',
      'HSET _h a 1 b 2 c 3',
      'HDEL _h a b',
      'RENAME _h _h2',
      'SADD _i 1 2 3',
      'SREM _i 1 2',
      'RENAMENX _i _i2',
    ],
    [
      ['s2', SET, 'listpack/hashtable'],
      always('h2', 'listpack/hashtable'),
      always('i2', 'intset/hashtable'),
    ],
  ],
  [
    'STORE commands',
    [
      'SADD _i 5 3 4',
      'SADD _j 3 4 5 6',
      'SINTERSTORE _d1 _i _j',
      'SUNIONSTORE _d2 _i _j',
      'SDIFFSTORE _d3 _j _i',
      'ZADD _a 1 x 2 y 3 z',
      'ZUNIONSTORE _d4 1 _a',
      'ZRANGESTORE _d5 _a 0 -1',
      'ZRANGESTORE _d6 _a 0 0',
      'GEOADD _g 13 38 p 15 37 q 15 37.6 r',
      'GEOSEARCHSTORE _d7 _g FROMLONLAT 15 37 BYRADIUS 300 km ASC',
      'SORT _i STORE _d8',
    ],
    [
      always('d1', 'intset/hashtable'),
      always('d2', 'intset/hashtable'),
      always('d3', 'intset/intset'),
      always('d4', 'listpack/skiplist'),
      always('d5', 'listpack/skiplist'),
      always('d6', 'listpack/listpack'),
      always('d7', 'listpack/skiplist'),
      ['d8', LIST, 'listpack/quicklist'],
    ],
  ],
]

const SMALL_MASTER: readonly Row[] = [
  [
    'writes',
    [
      'SADD _s a b c',
      'SADD _i 3 1 2',
      'HSET _h a 1 b 2 c 3',
      'ZADD _z 1 a 2 b 3 c',
      'RPUSH _l a b c',
      'COPY _z _z2',
    ],
    [
      ['s', SET, 'hashtable/listpack'],
      always('i', 'hashtable/intset'),
      always('h', 'hashtable/listpack'),
      always('z', 'skiplist/listpack'),
      ['l', LIST, 'quicklist/listpack'],
      always('z2', 'skiplist/listpack'),
    ],
  ],
]

/** What the master does on its own, although the limits are the same. */
const SAME_LIMITS: readonly Row[] = [
  [
    'a write leaves the same encoding',
    [
      'SADD _s a b c',
      'SADD _i 3 1 2',
      'HSET _h a 1 b 2 c 3',
      'ZADD _z 1 a 2 b 3 c',
      'RPUSH _l a b c',
    ],
    [
      ['s', SET, 'listpack/listpack'],
      always('i', 'intset/intset'),
      always('h', 'listpack/listpack'),
      always('z', 'listpack/listpack'),
      ['l', LIST, 'listpack/listpack'],
    ],
  ],
  [
    'SPOP of nearly all is SREMs there, SORT without STORE nothing',
    [
      `SADD _s ${Array.from({ length: 200 }, (_, i) => `a${i}`).join(' ')}`,
      'SPOP _s 199',
      'ZADD _z 1 a 2 b',
      'SORT _z ALPHA',
      'ZADD _z 3 c',
      'ZADD _y 1 a 2 b',
      'SORT _y ALPHA STORE _d',
    ],
    [
      ['s', SET, 'listpack/hashtable'],
      always('z', 'skiplist/listpack'),
      always('y', 'skiplist/skiplist'),
    ],
  ],
]

describe('the encodings of a replica (#930)', () => {
  for (const profile of PROFILES) {
    for (const [title, small, rows] of [
      ['small limits on the replica', { replica: true }, SMALL_REPLICA],
      ['small limits on the master', { master: true }, SMALL_MASTER],
      ['the same limits', {}, SAME_LIMITS],
    ] as const) {
      for (const [name, commands, expected] of rows) {
        test(`${title}: ${name} (${profile})`, async () => {
          const shard = await openShard(profile, small)
          try {
            await shard.run(commands)
            await assertEncodings(shard, profile, expected)
          } finally {
            shard.close()
          }
        })
      }
    }

    test(`a conversion stays once the limits are back (${profile})`, async () => {
      const shard = await openShard(profile, { replica: true })
      try {
        await shard.run(['SADD _s a b c', 'HSET _h a 1 b 2 c 3'])
        await setLimits(shard.replica, profile, false)
        await shard.run(['EXPIRE _s 1000', 'SADD _s d', 'HSET _h d 4'])
        const kept: Expected[] = [
          ['s', SET, 'listpack/hashtable'],
          always('h', 'listpack/hashtable'),
        ]
        await assertEncodings(shard, profile, kept)

        await shard.run(['DEL _s', 'SADD _s a b c'])
        await assertEncodings(shard, profile, [['s', SET, 'listpack/listpack']])
      } finally {
        shard.close()
      }
    })

    test(`RESTORE and a full resync load by the replica's limits (${profile})`, async () => {
      const shard = await openShard(profile, { replica: true })
      try {
        await shard.run([
          'SADD _s a b c',
          'SADD _i 1 2 3',
          'HSET _h a 1 b 2 c 3',
          'ZADD _z 1 a 2 b 3 c',
          'RPUSH _l a b c',
          'SADD _v abcde',
        ])
        const script =
          "return redis.call('RESTORE',KEYS[2],0,redis.call('DUMP',KEYS[1]))"
        for (const key of 'sihzlv') {
          const keys = [`{r}${key}`, `{r}${key}2`]
          const reply = await shard.master(['EVAL', script, '2', ...keys])
          assert.strictEqual(reply, '+OK\r\n')
        }
        const loaded = (suffix: string): Expected[] => [
          [`s${suffix}`, SET, 'listpack/hashtable'],
          always(`i${suffix}`, 'intset/hashtable'),
          always(`h${suffix}`, 'listpack/hashtable'),
          always(`z${suffix}`, 'listpack/skiplist'),
          [`l${suffix}`, LIST, 'listpack/quicklist'],
          // Loading a listpack does not look at the length of its elements.
          [`v${suffix}`, SET, 'listpack/listpack'],
        ]
        await assertEncodings(shard, profile, loaded('2'))

        for (const link of shard.replicationLinks) link.close()
        for (const link of shard.replicationLinks) link.reopen()
        await assertEncodings(shard, profile, loaded(''))
      } finally {
        shard.close()
      }
    })

    test(`a full resync keeps the nodes of a list (${profile})`, async () => {
      const shard = await openShard(profile, {})
      try {
        const long = 'x'.repeat(5000)
        await shard.run([
          `RPUSH _l a ${long} ${long} b`,
          `LREM _l 0 ${long}`,
          'RPUSH _m a b',
        ])
        const small: Expected = ['m', LIST, 'listpack/listpack']
        // Two nodes of one element each.
        await assertEncodings(shard, profile, [always('l', LIST), small])

        for (const link of shard.replicationLinks) link.close()
        for (const link of shard.replicationLinks) link.reopen()
        await assertEncodings(shard, profile, [always('l', LIST), small])
        assert.strictEqual(
          await shard.replica('LRANGE {r}l 0 -1'),
          '*2\r\n$1\r\na\r\n$1\r\nb\r\n',
        )
      } finally {
        shard.close()
      }
    })

    test(`the STORE commands take a score from the replica's sources (${profile})`, async () => {
      const kept = '$2\r\n-0\r\n'
      const listpack = profile === 'redis-6.2' ? kept : '$1\r\n0\r\n'
      const stores = [
        'ZUNIONSTORE _u 1 _a',
        'ZINTERSTORE _i 1 _a',
        'ZDIFFSTORE _d 1 _a',
        'ZRANGESTORE _r _a 0 -1',
        'ZRANGESTORE _s _a -inf +inf BYSCORE',
        'ZRANGESTORE _l _a - + BYLEX',
      ]
      const limit =
        profile === 'redis-6.2'
          ? 'zset-max-ziplist-entries'
          : 'zset-max-listpack-entries'
      // The source is a skiplist on one node only. Every result is a skiplist,
      // which keeps the score it was given.
      for (const skiplistOn of ['master', 'replica'] as const) {
        const shard = await openShard(profile, {})
        try {
          await shard[skiplistOn](`CONFIG SET ${limit} 0`)
          await shard.run(['ZADD _a -0 m 1 n'])
          await shard.master(`CONFIG SET ${limit} 0`)
          await shard.replica(`CONFIG SET ${limit} 0`)
          await shard.run(stores)
          for (const key of 'auidrsl') {
            for (const node of ['master', 'replica'] as const) {
              assert.strictEqual(
                await shard[node](`ZSCORE {r}${key} m`),
                node === skiplistOn ? kept : listpack,
                `${key} on the ${node}, skiplist on the ${skiplistOn}`,
              )
            }
          }
        } finally {
          shard.close()
        }
      }
    })

    test(`-0 loaded into a listpack (${profile})`, async () => {
      const shard = await openShard(profile, { master: true })
      try {
        // With a limit of 2, a skiplist on the master, but a listpack on the replica.
        await shard.run(['ZADD _z 1 b 2 c -0 a'])
        for (const link of shard.replicationLinks) link.close()
        for (const link of shard.replicationLinks) link.reopen()
        assert.strictEqual(await shard.master('ZSCORE {r}z a'), '$2\r\n-0\r\n')
        assert.strictEqual(
          await shard.replica('ZSCORE {r}z a'),
          profile === 'redis-6.2' ? '$2\r\n-0\r\n' : '$1\r\n0\r\n',
        )
      } finally {
        shard.close()
      }
    })

    test(`-0 is kept as the replica's encoding keeps it (${profile})`, async () => {
      const shard = await openShard(profile, { replica: true })
      try {
        await shard.run(['ZADD _z 1 a 2 b -0 c', 'ZADD _y -0 a'])
        const listpack =
          profile === 'redis-6.2' ? '$2\r\n-0\r\n' : '$1\r\n0\r\n'
        for (const [run, key, reply] of [
          [shard.master, '{r}z c', listpack],
          [shard.replica, '{r}z c', '$2\r\n-0\r\n'],
          [shard.replica, '{r}y a', listpack],
        ] as const) {
          assert.strictEqual(await run(`ZSCORE ${key}`), reply)
        }
      } finally {
        shard.close()
      }
    })
  }

  for (const profile of ['redis-7.4', 'redis-8.0', 'valkey-9.0'] as const) {
    test(`hash field TTLs (${profile})`, async () => {
      const shard = await openShard(profile, { replica: true })
      const set = profile === 'valkey-9.0' ? 'hashtable' : 'listpackex'
      try {
        await shard.run([
          'HSET _h a 1 b 2',
          'HEXPIRE _h 1000 FIELDS 1 b',
          'HSET _h c 3',
          // Propagated as HDEL, and not at all.
          'HSET _g a 1 b 2',
          'HEXPIRE _g 0 FIELDS 1 a',
          'HSET _q a 1',
          'HEXPIRE _q 1000 FIELDS 1 nofield',
        ])
        const master = set === 'hashtable' ? 'listpack' : set
        await assertEncodings(shard, profile, [
          always('h', `${set}/hashtable`),
          always('g', `${master}/listpack`),
          always('q', `${master}/listpack`),
        ])
        if (profile === 'redis-7.4') return

        // A time already past is an HDEL there of the fields that existed.
        await shard.run([
          'HSET _o a 1 b 2',
          'HSETEX _o EXAT 1 FIELDS 1 a 12345',
          'HSET _p a 1 b 2',
          'HSETEX _p EXAT 1 FIELDS 2 a 12345 new 1',
        ])
        for (const key of 'op') {
          assert.strictEqual(await encodingOf(shard.replica, key), 'listpack')
          const left = await shard.replica(`HGETALL {r}${key}`)
          assert.strictEqual(left, '*2\r\n$1\r\nb\r\n$1\r\n2\r\n')
        }
      } finally {
        shard.close()
      }
    })
  }

  test('CLUSTER MIGRATESLOTS to a target with other limits than its replica', async () => {
    const cluster = createByteCluster('valkey-9.0', {
      masters: 2,
      replicasPerMaster: 1,
    })
    try {
      const { nodes, topology } = cluster
      const [, target] = masterIds
      const index = topology.nodes.findIndex(node => node.masterId === target)
      const [source, master, replica] = [0, 1, index].map(at =>
        cluster.connect(nodes[at]),
      )
      await setLimits(master, 'valkey-9.0', true)
      for (const command of [
        'SADD {bar}s a b c',
        'SADD {bar}i 1 2 3',
        'HSET {bar}h a 1 b 2 c 3',
        'ZADD {bar}z 1 a 2 b 3 c',
        'RPUSH {bar}l a b c',
      ]) {
        assert.doesNotMatch(await source(command), /^-/, command)
      }
      const migrate = `CLUSTER MIGRATESLOTS SLOTSRANGE 5061 5061 NODE ${target}`
      assert.strictEqual(await source(migrate), '+OK\r\n')
      await sleep(20)
      await replica('READONLY')
      const encodings = []
      for (const key of 'sihzl') {
        const command = `OBJECT ENCODING {bar}${key}`
        const [ofMaster, ofReplica] = [
          await master(command),
          await replica(command),
        ].map(reply => reply.split('\r\n')[1])
        encodings.push(`${ofMaster}/${ofReplica}`)
      }
      assert.deepStrictEqual(encodings, [
        'hashtable/listpack',
        'hashtable/intset',
        'hashtable/listpack',
        'skiplist/listpack',
        'quicklist/listpack',
      ])
    } finally {
      cluster.close()
    }
  })

  test('MOVE to another database keeps the encoding (valkey-9.0)', async () => {
    const cluster = createByteCluster('valkey-9.0', {
      replicasPerMaster: 1,
      databasesPerNode: 2,
    })
    try {
      const [master, replica] = cluster.nodes.map(node => cluster.connect(node))
      await setLimits(replica, 'valkey-9.0', true)
      await master('SADD k a b c')
      await master('SREM k a b')
      assert.strictEqual(await master('MOVE k 1'), ':1\r\n')
      for (const run of [master, replica]) await run('SELECT 1')
      await replica('READONLY')
      const command = 'OBJECT ENCODING k'
      assert.strictEqual(await master(command), '$8\r\nlistpack\r\n')
      assert.strictEqual(await replica(command), '$9\r\nhashtable\r\n')
    } finally {
      cluster.close()
    }
  })

  test('changes applied later go by the value and limits of then', async () => {
    const shard = await openShard('redis-8.0', { replica: true }, 20)
    try {
      await shard.run([
        'SADD _s a b c',
        'SREM _s a b',
        'SADD _t x _s',
        'SUNIONSTORE _d _s _t',
        'RPUSH _l a b c',
        'LSET _l 2 z',
        'LPOP _l 2',
      ])
      await sleep(60)
      await assertEncodings(shard, 'redis-8.0', [
        always('s', 'listpack/hashtable'),
        always('l', 'listpack/listpack'),
      ])
      for (const run of [shard.master, shard.replica]) {
        assert.strictEqual(await run('LRANGE {r}l 0 -1'), '*1\r\n$1\r\nz\r\n')
        assert.strictEqual(await run('SCARD {r}d'), ':3\r\n')
      }
    } finally {
      shard.close()
    }
  })

  test('a replica that lost track of a value takes the one of its master', async () => {
    const cluster = createByteCluster('redis-7.2', {
      replicasPerMaster: 1,
      enableDebugCommand: 'yes',
    })
    try {
      const [master, replica] = cluster.nodes.map(node => cluster.connect(node))
      await replica('READONLY')
      await master('RPUSH k a')
      assert.strictEqual(await replica('SAVE'), '+OK\r\n')
      await master('RPUSH k b c')
      assert.strictEqual(await replica('DEBUG RELOAD NOSAVE'), '+OK\r\n')
      assert.strictEqual(await replica('LLEN k'), ':1\r\n')
      assert.strictEqual(await master('LSET k 2 z'), '+OK\r\n')
      assert.strictEqual(await replica('LINDEX k 2'), '$1\r\nz\r\n')
    } finally {
      cluster.close()
    }
  })
})
