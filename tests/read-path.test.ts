import { afterEach, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { inspect } from 'node:util'
import { RedisDatabase, type RedisServerState } from '../src/state'
import type { ClientSession } from '../src/internal'
import { createRedisSessionHarness } from './core-session-test-helpers'

const b = (text: string) => Buffer.from(text)

/** Make any walk of `container` throw, so only O(1) lookups get through. */
function forbidWalking(container: object): void {
  const walks = [
    Symbol.iterator,
    'entries',
    'values',
    'keys',
    'forEach',
    'map',
    'filter',
    'slice',
  ]
  for (const walk of walks) {
    if (!(walk in container)) continue
    Object.defineProperty(container, walk, {
      value: () => {
        throw new Error(`walked the whole collection (${String(walk)})`)
      },
    })
  }
}

// #690: a read-only command used to clone the whole value it looked at.
describe('clone-free reads', () => {
  let server: RedisServerState
  let session: ClientSession
  let db: RedisDatabase

  beforeEach(() => {
    ;({ server, session } = createRedisSessionHarness({ databaseCount: 2 }))
    db = server.getDatabase(0)
  })
  afterEach(() => server.close())

  async function run(line: string): Promise<unknown> {
    const [name, ...args] = line.split(' ')
    const { value } = await session.execute(name, args.map(b))
    assert.ok(value.kind !== 'error', `${line}: ${inspect(value)}`)
    if (value.kind === 'bulk-string') return value.value?.toString() ?? null
    return 'value' in value ? value.value : value
  }

  test('a lookup in a collection does not walk it', async () => {
    await run('hset h f1 v1 f2 v2')
    await run('hpexpire h 100000 FIELDS 1 f2')
    await run('sadd s a b')
    await run('zadd z 1 a 2 b')
    await run('rpush l a b')
    forbidWalking(db.readHash(b('h'))!.fields)
    forbidWalking(db.readSet(b('s'))!.members)
    forbidWalking(db.readSortedSet(b('z'))!.members)
    forbidWalking(db.readList(b('l'))!.values)

    assert.strictEqual(await run('hget h f1'), 'v1')
    assert.strictEqual(await run('hlen h'), 2)
    assert.strictEqual(await run('hexists h f2'), 1)
    assert.strictEqual(await run('hstrlen h f2'), 2)
    assert.strictEqual(await run('sismember s a'), 1)
    assert.strictEqual(await run('scard s'), 2)
    assert.strictEqual(await run('zscore z b'), 2)
    assert.strictEqual(await run('zcard z'), 2)
    assert.strictEqual(await run('llen l'), 2)
    assert.strictEqual(await run('lindex l 1'), 'b')
  })

  test('commands never take the copying accessors', async t => {
    const copying = [
      'get',
      'getString',
      'getHash',
      'getList',
      'getSet',
      'getSortedSet',
      'getStream',
      'entriesSnapshot',
    ] as const
    for (const name of copying) {
      t.mock.method(RedisDatabase.prototype, name, () => {
        throw new Error(`${name}() copies the value`)
      })
    }

    const lines = [
      'set str abc',
      'hset h f v',
      'sadd s a b',
      'zadd z 1 a 2 b',
      'geoadd g 1 1 a 2 2 b',
      'rpush l a b',
      'xadd x 1-1 f v',
      'xgroup create x grp 0',
      'get str',
      'strlen str',
      'getrange str 0 1',
      'bitcount str',
      'hgetall h',
      'hrandfield h',
      'smembers s',
      'srandmember s',
      'sinter s s',
      'zrange z 0 -1',
      'zrank z a',
      'geopos g a',
      'lrange l 0 -1',
      'lpos l a',
      'sort l ALPHA',
      'xlen x',
      'xrange x - +',
      'xread STREAMS x 0',
      'xinfo STREAM x',
      'xreadgroup GROUP grp c STREAMS x >',
      'xpending x grp',
      'keys *',
      'randomkey',
      'dbsize',
      'scan 0',
      'hscan h 0',
      'sscan s 0',
      'zscan z 0',
      'dump z',
      'copy h h2',
      'rename h2 h3',
      'lpop l',
      'setrange str 0 x',
    ]
    for (const line of lines) await run(line)
  })

  test('a writer never changes a value handed out before', async () => {
    const writes = ['setbit k 0 1', 'setrange k 0 zz', 'bitfield k SET u8 0 1']
    for (const write of writes) {
      await run('set k abcd')
      const before = db.readString(b('k'))!
      await run(write)
      assert.strictEqual(before.toString(), 'abcd', write)
      assert.notDeepStrictEqual(db.readString(b('k')), before, write)
    }

    // Sparse, then dense: the two encodings are edited by different code.
    for (const maxBytes of ['3000', '0']) {
      await run(`config set hll-sparse-max-bytes ${maxBytes}`)
      for (const write of ['pfadd k y', 'pfcount k', 'pfmerge k k2']) {
        await run('del k k2')
        await run('pfadd k x')
        await run('pfadd k2 y')
        const before = db.readString(b('k'))!
        const bytes = Buffer.from(before)
        await run(write)
        const label = `${write}, hll-sparse-max-bytes ${maxBytes}`
        assert.ok(before.equals(bytes), label)
        assert.ok(!db.readString(b('k'))!.equals(bytes), label)
      }
    }
  })

  test('COPY, RENAME and MOVE leave no value shared by two keys', async () => {
    await run('hset src f v')
    await run('copy src dst')
    await run('hset src f changed')
    assert.strictEqual(await run('hget dst f'), 'v')

    const source = db.readHash(b('src'))
    await run('rename src renamed')
    assert.notStrictEqual(db.readHash(b('renamed')), source)
    assert.strictEqual(await run('hget renamed f'), 'changed')
    await run('move renamed 1')
    const moved = server.getDatabase(1).readHash(b('renamed'))
    assert.strictEqual(
      moved?.fields.get(b('f').toString('hex'))?.value.toString(),
      'changed',
    )
  })

  test('get() and its typed forms still return a private copy', () => {
    db.setString(b('k'), b('abc'))
    db.getString(b('k'))!.fill(0)
    db.updateList(b('l'), list => list.pushRight([b('a')]))
    db.getList(b('l'))!.values.push(b('b'))
    assert.strictEqual(db.getString(b('k'))?.toString(), 'abc')
    assert.strictEqual(db.readList(b('l'))?.values.length, 1)
  })

  test('HLEN drops a field past its deadline', async t => {
    t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 })
    db.updateHash(b('h'), hash => {
      hash.setField(b('a'), b('1'))
      hash.setField(b('b'), b('2'))
      hash.setFieldExpiration(b('b'), 1_000_100)
    })
    db.updateHash(b('h'), hash => {
      assert.strictEqual(hash.size, 2)
      // Expires while the command holds the hash.
      t.mock.timers.setTime(1_000_100)
      assert.strictEqual(hash.size, 1)
    })
  })
})

describe('active expiry sweep (#690)', () => {
  function setup() {
    const db = new RedisDatabase(0)
    const evicted: string[] = []
    db.subscribe(event => {
      if (event.type === 'evict') evicted.push(event.key.toString())
    })
    return { db, evicted }
  }

  test('evicts what is due, in insertion order, whoever set the deadline', () => {
    const { db, evicted } = setup()
    const now = Date.now()
    const value = b('v')
    db.setString(b('late'), value, { expiresAt: now + 9000 })
    db.setString(b('b'), value, { expiresAt: now + 2000 })
    db.setString(b('none'), value)
    db.setString(b('a'), value)
    db.withOrigin('expire').expire(b('a'), now + 1000)

    assert.strictEqual(db.sweepExpired(now), 0)
    assert.strictEqual(db.sweepExpired(now + 2000), 2)
    assert.deepStrictEqual(evicted, ['b', 'a'])
    assert.strictEqual(db.sweepExpired(now + 2000), 0)
    assert.strictEqual(db.sweepExpired(now + 9000), 1)
    assert.strictEqual(db.sweepExpired(now + 9000), 0)

    // The bound was dropped with the last deadline: a new one restores it.
    db.setString(b('again'), value, { expiresAt: now + 500 })
    assert.strictEqual(db.sweepExpired(now + 500), 1)
    assert.deepStrictEqual(db.keys(), [b('none')])
  })

  test('a persisted, extended or overwritten deadline does not evict', () => {
    const { db, evicted } = setup()
    const now = Date.now()
    for (const key of ['p', 'e', 'o', 'k']) {
      db.setString(b(key), b('v'), { expiresAt: now + 1000 })
    }
    db.persist(b('p'))
    db.expire(b('e'), now + 5000)
    db.setString(b('o'), b('v'))
    db.setString(b('k'), b('v'), { keepTtl: true })

    db.sweepExpired(now + 1000)
    assert.deepStrictEqual(evicted, ['k'])
    db.sweepExpired(now + 5000)
    assert.deepStrictEqual(evicted, ['k', 'e'])
  })

  test('a listener that throws hides no key from the next sweep', () => {
    const db = new RedisDatabase(0)
    const now = Date.now()
    db.setString(b('a'), b('v'), { expiresAt: now + 1000 })
    db.setString(b('b'), b('v'), { expiresAt: now + 1000 })
    const unsubscribe = db.subscribe(event => {
      if (event.type === 'evict') throw new Error('listener')
    })
    assert.throws(() => db.sweepExpired(now + 1000), /listener/)
    unsubscribe()
    assert.strictEqual(db.sweepExpired(now + 1000), 1)
  })
})
