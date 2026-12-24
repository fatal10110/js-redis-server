import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import {
  createInMemoryClient,
  createIoredisMock,
  createNodeRedisMock,
  createRedisCluster,
  createRedisMock,
  createRedisServer,
} from '../src'
import {
  RedisResult,
  RedisValue,
  encodeRedisResult,
  type CompatibilitySpec,
} from '../src/internal'
import { RandomSource } from '../src/core/random-source'
import { connectLineClient } from './tcp-line-client'

// The `randomSeed` option (#724): mock-only, as a real server has no such
// setting. The `math.random` values without it are a real server's: probed on
// redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0.

type Options = { randomSeed?: number; compatibility?: CompatibilitySpec }

const MEMBERS = Array.from({ length: 200 }, (_, i) => `m${i}`)
const ROLL = 'return {math.random(1000),math.random(1000),math.random(1000)}'

const cleanups: (() => unknown)[] = []

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

/** The replies of a new server to `commands`, in order. */
async function replies(
  options: Options,
  commands: readonly string[][],
): Promise<unknown[]> {
  const client = await createInMemoryClient(options)
  try {
    const all: unknown[] = []
    for (const [name, ...args] of commands) {
      all.push(await client.command(name, ...args))
    }
    return all
  } finally {
    client.close()
  }
}

const SETUP = [
  ['SADD', 's', ...MEMBERS],
  ['HSET', 'h', ...MEMBERS.flatMap(member => [member, `v-${member}`])],
  ['ZADD', 'z', ...MEMBERS.flatMap((member, i) => [`${i}`, member])],
  ['MSET', ...MEMBERS.flatMap(member => [`key-${member}`, member])],
]

/** Every form of the seeded commands: each with too many answers to repeat. */
const DRAWS: Record<string, string[][]> = {
  SRANDMEMBER: [
    ['SRANDMEMBER', 's', '20'],
    ['SRANDMEMBER', 's', '-20'],
    ...Array<string[]>(10).fill(['SRANDMEMBER', 's']),
  ],
  SPOP: [
    ['SPOP', 's', '20'],
    ...Array<string[]>(10).fill(['SPOP', 's']),
    ['SMEMBERS', 's'],
  ],
  HRANDFIELD: [
    ['HRANDFIELD', 'h', '20'],
    ['HRANDFIELD', 'h', '-20'],
    ['HRANDFIELD', 'h', '20', 'WITHVALUES'],
    ['HRANDFIELD', 'h', '-20', 'WITHVALUES'],
    ...Array<string[]>(10).fill(['HRANDFIELD', 'h']),
  ],
  ZRANDMEMBER: [
    ['ZRANDMEMBER', 'z', '20'],
    ['ZRANDMEMBER', 'z', '-20'],
    ['ZRANDMEMBER', 'z', '20', 'WITHSCORES'],
    ['ZRANDMEMBER', 'z', '-20', 'WITHSCORES'],
    ...Array<string[]>(10).fill(['ZRANDMEMBER', 'z']),
  ],
  RANDOMKEY: Array<string[]>(20).fill(['RANDOMKEY']),
}

describe('randomSeed option', () => {
  for (const [name, commands] of Object.entries(DRAWS)) {
    test(`decides what ${name} answers`, async () => {
      const run = async (randomSeed?: number) =>
        (await replies({ randomSeed }, [...SETUP, ...commands])).slice(
          SETUP.length,
        )

      const seeded = await run(42)
      assert.deepStrictEqual(await run(42), seeded)
      assert.notDeepStrictEqual(await run(43), seeded)
      assert.notDeepStrictEqual(await run(), await run())
    })
  }

  for (const compatibility of [
    'redis-6.2',
    'redis-7.0',
    'redis-8.0',
    'valkey-9.0',
  ] as const) {
    test(`decides what math.random answers on ${compatibility}`, async () => {
      const run = (randomSeed?: number) =>
        replies({ randomSeed, compatibility }, [
          ['EVAL', ROLL, '0'],
          ['EVAL', ROLL, '0'],
          ['EVAL', 'math.randomseed(5) return math.random(1000)', '0'],
          ['EVAL', ROLL, '0'],
        ])

      const seeded = await run(42)
      assert.deepStrictEqual(await run(42), seeded)
      assert.notDeepStrictEqual(await run(43), seeded)

      // Without it, the sequence of a real server that has just started: 6.2
      // starts it again for each script, later ones go on with it.
      const real = await run()
      const first =
        compatibility === 'redis-6.2' ? [171, 750, 97] : [397, 841, 354]
      assert.deepStrictEqual(real.slice(0, 3), [
        first,
        compatibility === 'redis-6.2' ? first : [447, 319, 887],
        525,
      ])
      assert.notDeepStrictEqual(seeded[0], first)

      // The seed changes the sequence, not when it starts again.
      const restarts = compatibility === 'redis-6.2'
      const repeats = JSON.stringify(seeded[0]) === JSON.stringify(seeded[1])
      assert.strictEqual(repeats, restarts)
      assert.strictEqual(seeded[2], 525)
      if (restarts) assert.deepStrictEqual(seeded[3], seeded[0])
    })
  }

  test('covers the other random answers: LFU counters, VRANDMEMBER, LOLWUT', async () => {
    const lookups = Array<string[]>(300).fill(['GET', 'k'])
    const run = (randomSeed?: number) =>
      replies({ randomSeed }, [
        ['CONFIG', 'SET', 'maxmemory-policy', 'allkeys-lfu'],
        ['SET', 'k', 'v'],
        ...Array.from({ length: 20 }, () => [
          ...lookups.slice(0, 20),
          ['OBJECT', 'FREQ', 'k'],
        ]).flat(),
        ...MEMBERS.map(member => ['VADD', 'vec', 'VALUES', '1', '1', member]),
        ['VRANDMEMBER', 'vec', '-20'],
        ['VRANDMEMBER', 'vec', '20'],
        ['VRANDMEMBER', 'vec'],
      ])
    assert.deepStrictEqual(await run(7), await run(7))
    assert.notDeepStrictEqual(await run(7), await run(8))

    const art = (randomSeed: number) =>
      replies({ randomSeed, compatibility: 'valkey-9.0' }, [['LOLWUT']])
    assert.deepStrictEqual(await art(7), await art(7))
    assert.notDeepStrictEqual(await art(7), await art(8))
  })

  test('picks written while other commands run do not depend on them', () => {
    const choices = MEMBERS.map(member =>
      RedisValue.bulkString(Buffer.from(member)),
    )
    const encode = (value: RedisValue) =>
      encodeRedisResult(RedisResult.create(value)).toString()

    const early = new RandomSource(1)
    const earlyPicks = encode(RedisValue.randomPicks(choices, 50, early))
    const next = early.next()

    const late = new RandomSource(1)
    const picks = RedisValue.randomPicks(choices, 50, late)
    assert.strictEqual(late.next(), next)
    assert.strictEqual(encode(picks), earlyPicks)
  })

  describe('of every factory', () => {
    /** Runs `ask` on two servers with one seed and on one with another. */
    async function assertSeeds(
      ask: (randomSeed: number) => Promise<unknown>,
    ): Promise<void> {
      const answer = await ask(42)
      assert.deepStrictEqual(await ask(42), answer)
      assert.notDeepStrictEqual(await ask(43), answer)
    }

    async function askPort(port: number): Promise<unknown[]> {
      const client = await connectLineClient(port)
      try {
        await client.send('SADD', 's', ...MEMBERS)
        const answers: string[] = []
        for (let i = 0; i < 10; i++) {
          answers.push(
            await client.send('EVAL', 'return math.random(1e6)', '0'),
          )
          answers.push(
            await client.send(
              'EVAL',
              "return table.concat(redis.call('SRANDMEMBER','s',-9),',')",
              '0',
            ),
          )
        }
        return answers
      } finally {
        client.close()
      }
    }

    test('createRedisMock', () =>
      assertSeeds(async randomSeed => {
        const mock = await createRedisMock({ randomSeed })
        cleanups.push(() => mock.close())
        return askPort(mock.port)
      }))

    test('createRedisServer', () =>
      assertSeeds(async randomSeed => {
        const server = await createRedisServer({ randomSeed })
        cleanups.push(() => server.close())
        return askPort(server.port)
      }))

    test('a cluster, on every node', async () => {
      const cluster = { masters: 2 }
      const askNodes = (nodes: readonly { port: number }[]) =>
        Promise.all(nodes.map(({ port }) => roll(port)))
      const roll = async (port: number) => {
        const client = await connectLineClient(port)
        try {
          return await client.send('EVAL', 'return math.random(1e6)', '0')
        } finally {
          client.close()
        }
      }

      await assertSeeds(async randomSeed => {
        const mock = await createRedisMock({ cluster, randomSeed })
        cleanups.push(() => mock.close())
        return askNodes(mock.nodes!)
      })
      await assertSeeds(async randomSeed => {
        const server = await createRedisServer({ cluster, randomSeed })
        cleanups.push(() => server.close())
        return askNodes(server.nodes)
      })
      await assertSeeds(async randomSeed => {
        const built = createRedisCluster({
          masters: 2,
          basePort: 0,
          randomSeed,
        })
        await built.listen()
        cleanups.push(() => built.close())
        return askNodes(built.nodes)
      })
    })

    test('createIoredisMock', async () => {
      for (const cluster of [undefined, { masters: 2 }]) {
        await assertSeeds(async randomSeed => {
          const redis = await createIoredisMock(
            cluster ? { cluster, randomSeed } : { randomSeed },
          )
          cleanups.push(() => redis.quit())
          await redis.sadd('s', ...MEMBERS)
          return redis.srandmember('s', -20)
        })
      }
    })

    test('createNodeRedisMock', async () => {
      for (const cluster of [undefined, { masters: 2 }]) {
        await assertSeeds(async randomSeed => {
          const redis = await createNodeRedisMock(
            cluster ? { cluster, randomSeed } : { randomSeed },
          )
          cleanups.push(() => redis.close())
          await redis.sAdd('s', MEMBERS)
          return redis.sRandMemberCount('s', -20)
        })
      }
    })

    test('createNodeRedisMock, which replica reads start from', async () => {
      const cluster = { masters: 1, replicas: 5, useReplicas: true }
      const startsFrom = async (randomSeed: number) => {
        const redis = await createNodeRedisMock({ cluster, randomSeed })
        cleanups.push(() => redis.close())
        return redis.getSlotRandomNode(0).id
      }
      const seeds = Array.from({ length: 20 }, (_, i) => i)
      const starts = await Promise.all(seeds.map(startsFrom))
      assert.deepStrictEqual(await Promise.all(seeds.map(startsFrom)), starts)
      assert.ok(new Set(starts).size > 1)
    })
  })

  test('refuses what is no 32-bit seed', async () => {
    for (const randomSeed of [-1, 1.5, NaN, 2 ** 32]) {
      await assert.rejects(
        createRedisMock({ randomSeed }),
        /Invalid randomSeed/,
        String(randomSeed),
      )
    }
    for (const randomSeed of [0, 2 ** 32 - 1]) {
      const [roll] = await replies({ randomSeed }, [['EVAL', ROLL, '0']])
      assert.strictEqual((roll as unknown[]).length, 3)
    }
  })
})
