import { afterEach, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { inspect } from 'node:util'
import type { RedisDatabase, RedisServerState } from '../src/state'
import type { ClientSession } from '../src/internal'
import type { RedisValue } from '../src/core/redis-value'
import type { RedisStreamData } from '../src/state/data-types'
import { createRedisSessionHarness } from './core-session-test-helpers'

const b = (text: string) => Buffer.from(text)
const numbered = (prefix: string, count: number) =>
  Array.from({ length: count }, (_, i) => `${prefix}${i}`)

type Plain = string | number | bigint | null | Plain[]

/** A RESP2 reply as plain values, scores as numbers. */
function plain(value: RedisValue): Plain {
  switch (value.kind) {
    case 'simple-string':
      return value.value
    case 'bulk-string':
      return value.value?.toString() ?? null
    case 'integer':
    case 'double':
      return value.value
    case 'array':
      return value.items.map(plain)
    case 'map-pairs':
      return value.entries.map(pair => pair.map(plain))
    case 'flat-pairs':
      return value.entries.flatMap(pair => pair.map(plain))
    case 'null':
    case 'null-array':
      return null
    default:
      assert.fail(`unexpected reply: ${inspect(value)}`)
  }
}

/** Count the steps every walk of `container` takes from here on. */
function countSteps(container: object): { steps: number } {
  const counter = { steps: 0 }
  for (const walk of ['entries', 'values', 'keys', Symbol.iterator] as const) {
    const original = Reflect.get(container, walk) as () => Iterator<unknown>
    Object.defineProperty(container, walk, {
      value: function* () {
        const iterator = original.call(container)
        for (let next = iterator.next(); !next.done; next = iterator.next()) {
          counter.steps++
          yield next.value
        }
      },
    })
  }
  return counter
}

// #690: these used to sort, filter or copy the whole value on every call.
describe('ordered and indexed access', () => {
  let server: RedisServerState
  let session: ClientSession
  let db: RedisDatabase

  beforeEach(() => {
    ;({ server, session } = createRedisSessionHarness())
    db = server.getDatabase(0)
  })
  afterEach(() => server.close())

  async function run(line: string): Promise<Plain> {
    const [name, ...args] = line.split(' ')
    return plain((await session.execute(name, args.map(b))).value)
  }

  describe('sorted sets', () => {
    test('rank, range and pop sort a set once, writes in between included', async () => {
      const pairs = numbered('m', 1000).map((member, i) => `${i} ${member}`)
      await run(`zadd z ${pairs.join(' ')}`)
      assert.strictEqual(await run('zrank z m500'), 500)
      const walked = countSteps(db.readSortedSet(b('z'))!.members)

      assert.strictEqual(await run('zrevrank z m0'), 999)
      assert.deepStrictEqual(await run('zrange z 0 1'), ['m0', 'm1'])
      assert.deepStrictEqual(await run('zrevrange z 0 0'), ['m999'])
      await run('zadd z -1 low 5000 m1')
      assert.deepStrictEqual(await run('zpopmin z 2'), ['low', -1, 'm0', 0])
      assert.deepStrictEqual(await run('zpopmax z'), ['m1', 5000])
      await run('zincrby z 0.5 m3')
      await run('zrem z m2')
      assert.strictEqual(await run('zrank z m4'), 1)
      assert.deepStrictEqual(await run('zrangebyscore z (3.5 +inf LIMIT 0 1'), [
        'm4',
      ])
      assert.deepStrictEqual(
        await run('zrevrangebyscore z 10 -inf LIMIT 1 1'),
        ['m9'],
      )
      assert.deepStrictEqual(await run('zmpop 1 z MIN'), ['z', [['m3', 3.5]]])
      assert.deepStrictEqual(await run('bzpopmax z 0'), ['z', 'm999', 999])
      assert.strictEqual(await run('zremrangebyrank z 0 1'), 2)
      assert.deepStrictEqual(await run('zrange z 0 0'), ['m6'])
      assert.strictEqual(walked.steps, 0)
    })

    test('the kept order is the one a full sort gives', async () => {
      // A small deterministic generator, so that a failure can be replayed.
      let seed = 7
      const random = (below: number) => {
        seed = (seed * 48271) % 2147483647
        return seed % below
      }
      // Ties everywhere, both zeroes, infinities, and names that differ in
      // length and outside ASCII.
      const scores = ['-inf', '-2', '-0', '0', '1', '1.5', '2', '+inf']
      const members = [...numbered('m', 40), 'M', 'mé', 'm\u{1f600}', 'z', 'я']
      const model = new Map<string, number>()
      const toNumber = (score: string) =>
        Number(score.replace('inf', 'Infinity'))
      const sorted = () =>
        Array.from(model).sort(
          ([m1, s1], [m2, s2]) =>
            (s1 === s2 ? 0 : s1 - s2) || Buffer.compare(b(m1), b(m2)),
        )

      for (let step = 0; step < 1500; step++) {
        const member = members[random(members.length)]
        const score = scores[random(scores.length)]
        const action = random(10)
        if (action < 6) {
          await run(`zadd z ${score} ${member}`)
          model.set(member, toNumber(score))
        } else if (action < 8) {
          await run(`zrem z ${member}`)
          model.delete(member)
        } else if (model.size > 0) {
          const popped = sorted().at(action === 8 ? 0 : -1)!
          const reply = await run(action === 8 ? 'zpopmin z' : 'zpopmax z')
          assert.strictEqual((reply as Plain[])[0], popped[0], `step ${step}`)
          model.delete(popped[0])
        }

        const expected = sorted().map(([name]) => name)
        assert.deepStrictEqual(await run('zrange z 0 -1'), expected)
        assert.deepStrictEqual(
          await run('zrange z -1 -3 REV'),
          [],
          `step ${step}`,
        )
        assert.deepStrictEqual(
          await run('zrevrange z 1 3'),
          expected.toReversed().slice(1, 4),
        )
        const rank = expected.indexOf(member)
        assert.strictEqual(
          await run(`zrank z ${member}`),
          rank === -1 ? null : rank,
        )
        assert.deepStrictEqual(
          await run('zrangebyscore z (-2 1.5'),
          sorted()
            .filter(([, s]) => s > -2 && s <= 1.5)
            .map(([name]) => name),
        )
      }
    })

    test('a bulk load after a ranked read keeps the order', async () => {
      await run('zadd z 1 first')
      assert.strictEqual(await run('zrank z first'), 0)
      const pairs = numbered('m', 3000).map((m, i) => `${3000 - i} ${m}`)
      await run(`zadd z ${pairs.join(' ')}`)
      assert.strictEqual(await run('zrank z m0'), 3000)
      assert.deepStrictEqual(await run('zrange z 0 1'), ['first', 'm2999'])
    })

    test('a copy handed out by /core has an order of its own', async () => {
      await run('zadd z 1 a 2 b')
      assert.strictEqual(await run('zrank z b'), 1)
      const copy = db.getSortedSet(b('z'))!
      copy.members.set(b('c').toString('hex'), { member: b('c'), score: 0 })
      assert.deepStrictEqual(await run('zrange z 0 -1'), ['a', 'b'])
      db.set(b('z'), copy)
      assert.deepStrictEqual(await run('zrange z 0 -1'), ['c', 'a', 'b'])
    })
  })

  describe('streams', () => {
    /** Count the entries read by position from here on. */
    function countReads(key: string): { reads: number } {
      const counter = { reads: 0 }
      const stream = db.readStream(b(key)) as unknown as RedisStreamData
      stream.entries = new Proxy(stream.entries, {
        get(target, property, receiver) {
          if (typeof property === 'string' && /^\d+$/.test(property)) {
            counter.reads++
          }
          return Reflect.get(target, property, receiver)
        },
      })
      return counter
    }

    test('a lookup by id reads a few entries, not the stream', async () => {
      for (let i = 1; i <= 2000; i++) await run(`xadd x ${i}-1 f ${i}`)
      await run('xgroup create x grp 1500-1')
      const entry = (i: number): Plain => [`${i}-1`, ['f', `${i}`]]
      const lookups: [line: string, reply: Plain][] = [
        ['xrange x - + COUNT 1', [entry(1)]],
        ['xrevrange x + - COUNT 1', [entry(2000)]],
        ['xrange x 1000 1000', [entry(1000)]],
        ['xrange x (999-1 (1001-1', [entry(1000)]],
        ['xrevrange x 1000 999', [entry(1000), entry(999)]],
        ['xrange x 1000-2 1000-9', []],
        ['xread COUNT 1 STREAMS x 1700-1', [['x', [entry(1701)]]]],
        ['xreadgroup GROUP grp c COUNT 1 STREAMS x >', [['x', [entry(1501)]]]],
        ['xreadgroup GROUP grp c STREAMS x 0', [['x', [entry(1501)]]]],
        ['xclaim x grp c 0 1501-1', [entry(1501)]],
      ]
      const counter = countReads('x')
      for (const [line, reply] of lookups) {
        counter.reads = 0
        assert.deepStrictEqual(await run(line), reply, line)
        assert.ok(counter.reads <= 40, `${line} read ${counter.reads} entries`)
      }
    })

    test('deleted, missing and out of range ids', async () => {
      for (const id of ['1-1', '1-2', '2-1', '5-0'])
        await run(`xadd x ${id} f v`)
      assert.strictEqual(await run('xdel x 1-2 1-2 3-0 9-9 0-1'), 1)
      const ids = async (line: string) =>
        ((await run(line)) as Plain[][]).map(([id]) => id)
      assert.deepStrictEqual(await ids('xrange x - +'), ['1-1', '2-1', '5-0'])
      assert.deepStrictEqual(await ids('xrange x 1-2 4'), ['2-1'])
      assert.deepStrictEqual(await ids('xrange x 6 +'), [])
      assert.deepStrictEqual(await ids('xrange x 5 1'), [])
      assert.deepStrictEqual(await ids('xrevrange x 1 5 COUNT 2'), [])
      assert.deepStrictEqual(await ids('xrevrange x 4 - COUNT 9'), [
        '2-1',
        '1-1',
      ])
      assert.strictEqual(await run('xtrim x MINID 2-1'), 1)
      assert.deepStrictEqual(await ids('xrange x - +'), ['2-1', '5-0'])
    })
  })

  test('SINTERCARD stops at its LIMIT and walks the smallest set only', async () => {
    await run(`sadd big ${numbered('m', 500).join(' ')}`)
    await run(`sadd small ${numbered('m', 100).join(' ')}`)
    const big = countSteps(db.readSet(b('big'))!.members)
    const small = countSteps(db.readSet(b('small'))!.members)

    assert.strictEqual(await run('sintercard 2 big small LIMIT 3'), 3)
    assert.strictEqual(small.steps, 3)
    assert.strictEqual(await run('sintercard 2 big small LIMIT 200'), 100)
    assert.strictEqual(await run('sintercard 2 big small LIMIT 0'), 100)
    assert.strictEqual(await run('sintercard 3 big small none LIMIT 1'), 0)
    assert.strictEqual(big.steps, 0)
  })

  test('one random element is picked without copying the collection', async t => {
    const names = numbered('m', 100)
    await run(`sadd s ${names.join(' ')}`)
    await run(`hset h ${names.map(name => `${name} v`).join(' ')}`)
    await run(`zadd z ${names.map((name, i) => `${i} ${name}`).join(' ')}`)
    const containers = {
      'srandmember s': db.readSet(b('s'))!.members,
      'hrandfield h': db.readHash(b('h'))!.fields,
      'zrandmember z': db.readSortedSet(b('z'))!.members,
    }
    for (const [line, container] of Object.entries(containers)) {
      const walked = countSteps(container)
      for (const [random, picked] of [
        [0, 'm0'],
        [0.05, 'm5'],
        [0.9999, 'm99'],
      ] as const) {
        const mocked = t.mock.method(Math, 'random', () => random)
        walked.steps = 0
        assert.strictEqual(await run(line), picked, line)
        assert.strictEqual(walked.steps, Number(picked.slice(1)) + 1, line)
        mocked.mock.restore()
      }
    }
  })
})
