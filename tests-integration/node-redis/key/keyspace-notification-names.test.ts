import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { RedisClientType } from 'redis'
import { TestRunner, duplicateNodeRedisClient } from '../../test-config'
import { randomKey } from '../../utils'

// node-redis twin of ioredis/key/keyspace-notification-names.test.ts: the
// keyspace-event names real Redis publishes for commands whose event is named
// after the underlying operation — blocking / multi-key / move-style pops
// (#446), XGROUP subcommands (#381), the 8.x hash-field commands, lazily
// purged hash fields, STORE targets (#486 review), TTLs set by a write (#380),
// and MOVE / COPY ... DB (#445).

const testRunner = new TestRunner()

describe(`Keyspace notification names (node-redis, ${testRunner.getBackendName()})`, () => {
  // Every client is a duplicate() of one standalone client: a new connection to
  // the same server (mock/real), or to the same in-memory keyspace (socketless).
  let base: RedisClientType
  const clients: RedisClientType[] = []

  before(async () => {
    base = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    for (const client of clients) client.destroy()
    clients.length = 0
    await testRunner.cleanup()
  })

  test('BLPOP / BRPOP publish lpop / rpop (#446)', async () => {
    const l1 = randomKey()
    const l2 = randomKey()
    const events = await capture({ l1, l2 }, async actor => {
      await actor.rPush(l1, 'a')
      assert.deepStrictEqual(await actor.blPop(l1, 1), {
        key: l1,
        element: 'a',
      })
      await actor.rPush(l2, ['a', 'b'])
      assert.deepStrictEqual(await actor.brPop(l2, 1), {
        key: l2,
        element: 'b',
      })
    })
    assert.deepStrictEqual(events, [
      'l1:rpush',
      'l1:lpop',
      'l1:del',
      'l2:rpush',
      'l2:rpop',
    ])
  })

  test('a blocked pop served by a push publishes the push, then the pop (#446)', async () => {
    const list = randomKey()
    const zset = randomKey()
    const events = await capture({ list, zset }, async actor => {
      const listBlocker = await connect()
      const listServed = listBlocker.brPop(list, 0)
      await settle()
      await actor.lPush(list, 'a')
      assert.deepStrictEqual(await listServed, { key: list, element: 'a' })

      const zsetBlocker = await connect()
      const zsetServed = zsetBlocker.bzPopMin(zset, 0)
      await settle()
      await actor.zAdd(zset, { score: 1, value: 'm' })
      assert.deepStrictEqual(await zsetServed, {
        key: zset,
        value: 'm',
        score: 1,
      })
    })
    assert.deepStrictEqual(events, [
      'list:lpush',
      'list:rpop',
      'list:del',
      'zset:zadd',
      'zset:zpopmin',
      'zset:del',
    ])
  })

  test('LMOVE / BLMOVE / RPOPLPUSH publish the destination push, then the source pop (#446)', async () => {
    const src = randomKey()
    const dst = randomKey()
    const same = randomKey()
    const events = await capture({ src, dst, same }, async actor => {
      await actor.rPush(src, ['a', 'b', 'c'])
      await actor.rPush(dst, 'x')
      assert.strictEqual(await actor.lMove(src, dst, 'LEFT', 'RIGHT'), 'a')
      assert.strictEqual(await actor.rPopLPush(src, dst), 'c')
      assert.strictEqual(await actor.blMove(src, dst, 'RIGHT', 'LEFT', 1), 'b')
      await actor.rPush(src, 'd')
      assert.strictEqual(await actor.brPopLPush(src, dst, 1), 'd')
      // Same key: a rotation — never emptied, so never deleted.
      await actor.rPush(same, 'a')
      assert.strictEqual(await actor.lMove(same, same, 'LEFT', 'RIGHT'), 'a')
    })
    assert.deepStrictEqual(events, [
      'src:rpush',
      'dst:rpush',
      'dst:rpush',
      'src:lpop',
      'dst:lpush',
      'src:rpop',
      'dst:lpush',
      'src:rpop',
      'src:del',
      'src:rpush',
      'dst:lpush',
      'src:rpop',
      'src:del',
      'same:rpush',
      'same:rpush',
      'same:lpop',
    ])
  })

  test('LMPOP / BLMPOP publish lpop / rpop by direction (#446)', async () => {
    const l1 = randomKey()
    const l2 = randomKey()
    const events = await capture({ l1, l2 }, async actor => {
      await actor.rPush(l1, 'a')
      assert.deepStrictEqual(await actor.lmPop(l1, 'LEFT'), [l1, ['a']])
      await actor.rPush(l2, ['a', 'b'])
      assert.deepStrictEqual(await actor.blmPop(1, l2, 'RIGHT'), [l2, ['b']])
    })
    assert.deepStrictEqual(events, [
      'l1:rpush',
      'l1:lpop',
      'l1:del',
      'l2:rpush',
      'l2:rpop',
    ])
  })

  test('ZMPOP / BZMPOP / BZPOPMIN / BZPOPMAX publish zpopmin / zpopmax (#446)', async () => {
    const z1 = randomKey()
    const z2 = randomKey()
    const z3 = randomKey()
    const z4 = randomKey()
    const events = await capture({ z1, z2, z3, z4 }, async actor => {
      await actor.zAdd(z1, { score: 1, value: 'a' })
      assert.deepStrictEqual(await actor.zmPop(z1, 'MIN'), {
        key: z1,
        members: [{ value: 'a', score: 1 }],
      })
      await actor.zAdd(z2, [
        { score: 1, value: 'a' },
        { score: 2, value: 'b' },
      ])
      assert.deepStrictEqual(await actor.bzmPop(1, z2, 'MAX'), {
        key: z2,
        members: [{ value: 'b', score: 2 }],
      })
      await actor.zAdd(z3, { score: 1, value: 'a' })
      assert.deepStrictEqual(await actor.bzPopMin(z3, 1), {
        key: z3,
        value: 'a',
        score: 1,
      })
      await actor.zAdd(z4, [
        { score: 1, value: 'a' },
        { score: 2, value: 'b' },
      ])
      assert.deepStrictEqual(await actor.bzPopMax(z4, 1), {
        key: z4,
        value: 'b',
        score: 2,
      })
    })
    assert.deepStrictEqual(events, [
      'z1:zadd',
      'z1:zpopmin',
      'z1:del',
      'z2:zadd',
      'z2:zpopmax',
      'z3:zadd',
      'z3:zpopmin',
      'z3:del',
      'z4:zadd',
      'z4:zpopmax',
    ])
  })

  test('SMOVE publishes srem on the source and sadd on the destination (#446)', async () => {
    const src = randomKey()
    const dst = randomKey()
    const same = randomKey()
    const events = await capture({ src, dst, same }, async actor => {
      await actor.sAdd(src, 'a')
      assert.strictEqual(await actor.sMove(src, dst, 'a'), 1)
      // Same key: membership check only, nothing published.
      await actor.sAdd(same, 'a')
      assert.strictEqual(await actor.sMove(same, same, 'a'), 1)
    })
    assert.deepStrictEqual(events, [
      'src:sadd',
      'src:srem',
      'src:del',
      'dst:sadd',
      'same:sadd',
    ])
  })

  test('BITOP, BITFIELD, PFMERGE and ZADD INCR publish set, setbit, pfadd and zincr (#705)', async () => {
    const src = randomKey()
    const bitop = `{${src}}bitop`
    const bitfield = randomKey()
    const hll = randomKey()
    const zset = randomKey()
    const events = await capture(
      { src, bitop, bitfield, hll, zset },
      async actor => {
        await actor.set(src, 'a')
        assert.strictEqual(await actor.bitOp('NOT', bitop, src), 1)
        assert.deepStrictEqual(
          await actor.bitField(bitfield, [
            { operation: 'SET', encoding: 'u8', offset: 0, value: 1 },
          ]),
          [0],
        )
        assert.strictEqual(await actor.pfMerge(hll, []), 'OK')
        const member = { score: 1, value: 'm' }
        assert.strictEqual(await actor.zAddIncr(zset, member), 1)
        assert.strictEqual(await actor.zAdd(zset, { score: 5, value: 'm' }), 0)
      },
    )
    assert.deepStrictEqual(events, [
      'src:set',
      'bitop:set',
      'bitfield:setbit',
      'hll:pfadd',
      'zset:zincr',
      'zset:zadd',
    ])
  })

  test('SET EX|PX|EXAT / SETEX / PSETEX publish set, then expire (#380)', async () => {
    const ex = randomKey()
    const pxGet = randomKey()
    const exat = randomKey()
    const keepttl = randomKey()
    const nx = randomKey()
    const setex = randomKey()
    const psetex = randomKey()
    const events = await capture(
      { ex, pxGet, exat, keepttl, nx, setex, psetex },
      async actor => {
        await actor.set(ex, 'v', { expiration: { type: 'EX', value: 100 } })
        assert.strictEqual(
          await actor.set(pxGet, 'v', {
            expiration: { type: 'PX', value: 100000 },
            GET: true,
          }),
          null,
        )
        const at = Math.floor(Date.now() / 1000) + 100
        await actor.set(exat, 'v', { expiration: { type: 'EXAT', value: at } })
        await actor.set(keepttl, 'v', {
          expiration: { type: 'EX', value: 100 },
        })
        // KEEPTTL keeps the TTL rather than setting one: no expire.
        await actor.set(keepttl, 'w', { expiration: 'KEEPTTL' })
        const nxOptions = {
          expiration: { type: 'EX', value: 100 },
          condition: 'NX',
        } as const
        assert.strictEqual(await actor.set(nx, 'v', nxOptions), 'OK')
        // NX refused: nothing is written, so nothing is published.
        assert.strictEqual(await actor.set(nx, 'w', nxOptions), null)
        await actor.setEx(setex, 100, 'v')
        await actor.pSetEx(psetex, 100000, 'v')
      },
    )
    assert.deepStrictEqual(events, [
      'ex:set',
      'ex:expire',
      'pxGet:set',
      'pxGet:expire',
      'exat:set',
      'exat:expire',
      'keepttl:set',
      'keepttl:expire',
      'keepttl:set',
      'nx:set',
      'nx:expire',
      'setex:set',
      'setex:expire',
      'psetex:set',
      'psetex:expire',
    ])
  })

  test('GETEX publishes expire / persist / del, never getex (#380)', async () => {
    const key = randomKey()
    const past = randomKey()
    const events = await capture({ key, past }, async actor => {
      await actor.set(key, 'v')
      assert.strictEqual(
        await actor.getEx(key, { type: 'EX', value: 100 }),
        'v',
      )
      assert.strictEqual(
        await actor.getEx(key, { type: 'PXAT', value: Date.now() + 100000 }),
        'v',
      )
      assert.strictEqual(await actor.getEx(key, { type: 'PERSIST' }), 'v')
      // No TTL left to remove: nothing changes.
      assert.strictEqual(await actor.getEx(key, { type: 'PERSIST' }), 'v')
      // A time already past deletes the key there and then.
      await actor.set(past, 'v')
      assert.strictEqual(
        await actor.getEx(past, { type: 'EXAT', value: 1 }),
        'v',
      )
      assert.strictEqual(await actor.exists(past), 0)
    })
    assert.deepStrictEqual(events, [
      'key:set',
      'key:expire',
      'key:expire',
      'key:persist',
      'past:set',
      'past:del',
    ])
  })

  test('SET PX / GETEX PX queued in MULTI count the TTL from EXEC (#380)', async () => {
    const getex = randomKey()
    const set = randomKey()
    const events = await capture({ getex, set }, async actor => {
      await actor.set(getex, 'v')
      // Raw MULTI so each command is queued on the server right away.
      assert.strictEqual(await actor.sendCommand(['MULTI']), 'OK')
      assert.strictEqual(
        await actor.sendCommand(['GETEX', getex, 'PX', '150']),
        'QUEUED',
      )
      assert.strictEqual(
        await actor.sendCommand(['SET', set, 'v', 'PX', '150']),
        'QUEUED',
      )
      // Longer than the TTL: counted from queueing, both would be past.
      await new Promise(resolve => setTimeout(resolve, 300))
      assert.deepStrictEqual(await actor.sendCommand(['EXEC']), ['v', 'OK'])
      assert.strictEqual(await actor.exists([getex, set]), 2)
      for (const key of [getex, set]) {
        const pttl = await actor.pTTL(key)
        assert.ok(pttl > 0 && pttl <= 150, `PTTL ${key} = ${pttl}`)
      }
    })
    assert.deepStrictEqual(events, [
      'getex:set',
      'getex:expire',
      'set:set',
      'set:expire',
    ])
  })

  test('MOVE publishes move_from on the source database, then move_to on the target (#445)', async () => {
    const moved = randomKey()
    const hash = randomKey()
    const taken = randomKey()
    const events = await capture({ moved, hash, taken }, async actor => {
      await actor.set(taken, 'v')
      await actor.select(1)
      await actor.set(moved, 'v')
      assert.strictEqual(await actor.move(moved, 0), 1)
      // Any type, and a TTL carried over: still move_from / move_to only.
      await actor.hSet(hash, 'f', 'v')
      await actor.expire(hash, 100)
      assert.strictEqual(await actor.move(hash, 0), 1)
      // The target already holds the key: nothing moves or is published.
      await actor.set(taken, 'v')
      assert.strictEqual(await actor.move(taken, 0), 0)
      await actor.del(taken)
    })
    assert.deepStrictEqual(events, [
      'taken:set',
      'moved@1:set',
      'moved@1:move_from',
      'moved:move_to',
      'hash@1:hset',
      'hash@1:expire',
      'hash@1:move_from',
      'hash:move_to',
      'taken@1:set',
      'taken@1:del',
    ])
  })

  test('COPY ... DB publishes copy_to on the target database (#445)', async () => {
    // node-redis drops a falsy `DB` option, so COPY here targets database 1.
    const src = randomKey()
    const copied = randomKey()
    const here = randomKey()
    const hereCopy = randomKey()
    const events = await capture(
      { src, copied, here, hereCopy },
      async actor => {
        await actor.set(src, 'v', { expiration: { type: 'EX', value: 100 } })
        assert.strictEqual(await actor.copy(src, copied, { DB: 1 }), 1)
        // The destination exists: refused without REPLACE, and REPLACE
        // overwrites it with no del of its own.
        assert.strictEqual(await actor.copy(src, copied, { DB: 1 }), 0)
        assert.strictEqual(
          await actor.copy(src, copied, { DB: 1, REPLACE: true }),
          1,
        )
        // DB naming the selected database is the same as no DB at all.
        await actor.select(1)
        await actor.set(here, 'v')
        assert.strictEqual(await actor.copy(here, hereCopy, { DB: 1 }), 1)
        await actor.del([copied, here, hereCopy])
      },
    )
    assert.deepStrictEqual(events, [
      'src:set',
      'src:expire',
      'copied@1:copy_to',
      'copied@1:copy_to',
      'here@1:set',
      'hereCopy@1:copy_to',
      'copied@1:del',
      'here@1:del',
      'hereCopy@1:del',
    ])
  })

  test('8.x hash-field commands publish hdel / hexpire / hpersist', async () => {
    const getdel = randomKey()
    const getexPast = randomKey()
    const getexEx = randomKey()
    const getexPersist = randomKey()
    const pexpire = randomKey()
    const pexpireatPast = randomKey()
    const expireZero = randomKey()
    const setexPx = randomKey()
    const setexPast = randomKey()
    const events = await capture(
      {
        getdel,
        getexPast,
        getexEx,
        getexPersist,
        pexpire,
        pexpireatPast,
        expireZero,
        setexPx,
        setexPast,
      },
      async actor => {
        await actor.hSet(getdel, 'f', 'v')
        await actor.hGetDel(getdel, 'f')
        await actor.hSet(getexPast, 'f', 'v')
        await actor.hGetEx(getexPast, 'f', {
          expiration: { type: 'PXAT', value: 1 },
        })
        await actor.hSet(getexEx, 'f', 'v')
        await actor.hGetEx(getexEx, 'f', {
          expiration: { type: 'EX', value: 100 },
        })
        await actor.hSet(getexPersist, 'f', 'v')
        await actor.hExpire(getexPersist, 'f', 100)
        await actor.hGetEx(getexPersist, 'f', { expiration: 'PERSIST' })
        await actor.hSet(pexpire, 'f', 'v')
        await actor.hpExpire(pexpire, 'f', 100000)
        await actor.hSet(pexpireatPast, { f: 'v', g: 'w' })
        await actor.hpExpireAt(pexpireatPast, 'f', 1)
        await actor.hSet(expireZero, 'f', 'v')
        await actor.hExpire(expireZero, 'f', 0)
        await actor.hSetEx(
          setexPx,
          { f: 'v' },
          { expiration: { type: 'PX', value: 100000 } },
        )
        await actor.hSet(setexPast, 'g', 'w')
        await actor.hSetEx(
          setexPast,
          { f: 'v' },
          { expiration: { type: 'PXAT', value: 1 } },
        )
      },
    )
    assert.deepStrictEqual(events, [
      'getdel:hset',
      'getdel:hdel',
      'getdel:del',
      'getexPast:hset',
      'getexPast:hdel',
      'getexPast:del',
      'getexEx:hset',
      'getexEx:hexpire',
      'getexPersist:hset',
      'getexPersist:hexpire',
      'getexPersist:hpersist',
      'pexpire:hset',
      'pexpire:hexpire',
      'pexpireatPast:hset',
      'pexpireatPast:hdel',
      'expireZero:hset',
      'expireZero:hdel',
      'expireZero:del',
      'setexPx:hset',
      'setexPx:hexpire',
      'setexPast:hset',
      'setexPast:hset',
      'setexPast:hdel',
    ])
  })

  test('expired hash fields are published as hexpired, never as the reading command', async () => {
    // Real Redis drops expired fields by active expiry (`hexpired`, then `del`
    // once the hash is empty); a read afterwards publishes nothing. The mock
    // drops them on the next access — the read must still not publish its
    // own name (hgetall, hlen, hscan, httl).
    const whole = randomKey()
    const partial = randomKey()
    const events = await capture({ whole, partial }, async actor => {
      await actor.hSet(whole, 'f', 'v')
      await actor.hpExpire(whole, 'f', 50)
      await actor.hSet(partial, { f: 'v', g: 'w' })
      await actor.hpExpire(partial, 'f', 50)
      await new Promise(resolve => setTimeout(resolve, 500))

      assert.deepStrictEqual({ ...(await actor.hGetAll(whole)) }, {})
      assert.strictEqual(await actor.hLen(whole), 0)
      assert.deepStrictEqual({ ...(await actor.hGetAll(partial)) }, { g: 'w' })
      assert.strictEqual(await actor.hLen(partial), 1)
      assert.deepStrictEqual(await actor.hScan(partial, '0'), {
        cursor: '0',
        entries: [{ field: 'g', value: 'w' }],
      })
      assert.deepStrictEqual(await actor.hTTL(partial, 'f'), [-2])
    })
    // Per key: real Redis' active expiry does not order keys deterministically.
    assert.deepStrictEqual(
      events.filter(event => event.startsWith('whole:')),
      ['whole:hset', 'whole:hexpire', 'whole:hexpired', 'whole:del'],
    )
    assert.deepStrictEqual(
      events.filter(event => event.startsWith('partial:')),
      ['partial:hset', 'partial:hexpire', 'partial:hexpired'],
    )
  })

  test('expired hash fields are removed by active expiry, with no access to the key', async () => {
    // Real Redis' active expiry drops expired fields on its own timer: a
    // subscriber gets `hexpired` (and `del` once the hash is empty) without
    // anyone touching the key, and EXISTS then reports it gone.
    const actor = await connect()
    const subscriber = await connect()
    await actor.configSet('notify-keyspace-events', 'KEA')

    const whole = randomKey()
    const partial = randomKey()
    const events: string[] = []
    let settled!: () => void
    const bothExpired = new Promise<void>(resolve => {
      settled = resolve
    })
    await subscriber.pSubscribe('__keyevent@0__:*', (key, channel) => {
      const name = key === whole ? 'whole' : key === partial ? 'partial' : null
      if (!name) return
      events.push(`${name}:${channel.slice('__keyevent@0__:'.length)}`)
      if (events.includes('whole:del') && events.includes('partial:hexpired')) {
        settled()
      }
    })
    await settle()

    await actor.hSet(whole, { f: 'v', g: 'w' })
    await actor.hpExpire(whole, ['f', 'g'], 50)
    await actor.hSet(partial, { f: 'v', g: 'w' })
    await actor.hpExpire(partial, 'f', 50)
    await withTimeout(bothExpired, 3000, `no active field expiry: ${events}`)

    assert.deepStrictEqual(
      events.filter(event => event.startsWith('whole:')),
      ['whole:hset', 'whole:hexpire', 'whole:hexpired', 'whole:del'],
    )
    assert.deepStrictEqual(
      events.filter(event => event.startsWith('partial:')),
      ['partial:hset', 'partial:hexpire', 'partial:hexpired'],
    )
    assert.strictEqual(await actor.exists(whole), 0)
    assert.deepStrictEqual({ ...(await actor.hGetAll(partial)) }, { g: 'w' })
    await actor.del(partial)
  })

  test('XGROUP subcommands publish xgroup-<subcommand> (#381)', async () => {
    const stream = randomKey()
    const created = randomKey()
    const events = await capture({ stream, created }, async actor => {
      await actor.xAdd(stream, '1-1', { f: 'v' })
      await actor.xGroupCreate(stream, 'g', '0')
      assert.strictEqual(await actor.xGroupCreateConsumer(stream, 'g', 'c'), 1)
      assert.strictEqual(await actor.xGroupCreateConsumer(stream, 'g', 'c'), 0)
      await actor.xGroupSetId(stream, 'g', '0')
      assert.strictEqual(await actor.xGroupDelConsumer(stream, 'g', 'c'), 0)
      assert.strictEqual(
        await actor.xGroupDelConsumer(stream, 'g', 'missing'),
        0,
      )
      assert.strictEqual(await actor.xGroupDestroy(stream, 'g'), 1)
      assert.strictEqual(await actor.xGroupDestroy(stream, 'g'), 0)
      await actor.xGroupCreate(created, 'g', '$', { MKSTREAM: true })
    })
    assert.deepStrictEqual(events, [
      'stream:xadd',
      'stream:xgroup-create',
      'stream:xgroup-createconsumer',
      'stream:xgroup-setid',
      'stream:xgroup-delconsumer',
      'stream:xgroup-destroy',
      'created:xgroup-create',
    ])
  })

  test('XREADGROUP / XCLAIM / XAUTOCLAIM publish xgroup-createconsumer for a new consumer', async () => {
    const stream = randomKey()
    const events = await capture({ stream }, async actor => {
      await actor.xAdd(stream, '1-1', { f: 'v' })
      await actor.xGroupCreate(stream, 'g', '0')
      await actor.xReadGroup('g', 'reader', { key: stream, id: '>' })
      // An existing consumer publishes nothing.
      await actor.xReadGroup('g', 'reader', { key: stream, id: '>' })
      await actor.xClaim(stream, 'g', 'claimer', 0, '1-1')
      await actor.xAutoClaim(stream, 'g', 'autoclaimer', 0, '0')
      await actor.xAutoClaim(stream, 'g', 'autoclaimer', 0, '0')
    })
    assert.deepStrictEqual(events, [
      'stream:xadd',
      'stream:xgroup-create',
      'stream:xgroup-createconsumer',
      'stream:xgroup-createconsumer',
      'stream:xgroup-createconsumer',
    ])
  })

  test('a STORE over an existing destination publishes one event', async () => {
    const sortSrc = randomKey()
    const sortDst = randomKey()
    const zSrc = randomKey()
    const zDst = randomKey()
    const events = await capture(
      { sortSrc, sortDst, zSrc, zDst },
      async actor => {
        await actor.rPush(sortSrc, ['3', '1'])
        await actor.rPush(sortDst, 'x')
        assert.strictEqual(await actor.sortStore(sortSrc, sortDst), 2)
        assert.deepStrictEqual(await actor.lRange(sortDst, 0, -1), ['1', '3'])
        await actor.zAdd(zSrc, { score: 1, value: 'p' })
        await actor.zAdd(zDst, { score: 1, value: 'x' })
        assert.strictEqual(await actor.zRangeStore(zDst, zSrc, 0, -1), 1)
        assert.deepStrictEqual(await actor.zRange(zDst, 0, -1), ['p'])
      },
    )
    assert.deepStrictEqual(events, [
      'sortSrc:rpush',
      'sortDst:rpush',
      'sortDst:sortstore',
      'zSrc:zadd',
      'zDst:zadd',
      'zDst:zrangestore',
    ])
  })

  test('a STORE over a destination of another type publishes only the STORE event (#524)', async () => {
    const set = randomKey()
    const zset = randomKey()
    const geo = randomKey()
    const dst = randomKey()
    const palermo = { longitude: 13.361389, latitude: 38.115556 }
    const events = await capture({ set, zset, geo, dst }, async actor => {
      await actor.sAdd(set, ['1', '2'])
      await actor.zAdd(zset, { score: 1, value: 'x' })
      await actor.geoAdd(geo, { ...palermo, member: 'Palermo' })
      const stores: (() => Promise<unknown>)[] = [
        () => actor.sUnionStore(dst, set),
        () => actor.sInterStore(dst, set),
        () => actor.sDiffStore(dst, set),
        () => actor.zUnionStore(dst, zset),
        () => actor.zInterStore(dst, zset),
        () => actor.zDiffStore(dst, zset),
        () =>
          actor.geoSearchStore(dst, geo, 'Palermo', {
            radius: 10,
            unit: 'km',
          }),
        () => actor.geoRadiusStore(geo, palermo, 10, 'km', dst),
        () =>
          actor.geoRadiusByMemberStore(geo, 'Palermo', 10, 'km', dst, {
            STOREDIST: true,
          }),
      ]
      for (const store of stores) {
        await actor.set(dst, 'v')
        assert.ok(Number(await store()) > 0)
      }
    })
    assert.deepStrictEqual(events, [
      'set:sadd',
      'zset:zadd',
      'geo:zadd',
      ...[
        'sunionstore',
        'sinterstore',
        'sdiffstore',
        'zunionstore',
        'zinterstore',
        'zdiffstore',
        'geosearchstore',
        'georadiusstore',
        'georadiusstore',
      ].flatMap(event => ['dst:set', `dst:${event}`]),
    ])
  })

  /**
   * Run `steps` with keyevent notifications on, then return the events
   * published for the named keys, in order, as `<name>:<event>` — or
   * `<name>@<db>:<event>` for a database other than 0. `steps` may SELECT;
   * the named keys are deleted from database 0 afterwards.
   */
  async function capture(
    keys: Record<string, string>,
    steps: (actor: RedisClientType) => Promise<void>,
  ): Promise<string[]> {
    const actor = await connect()
    const subscriber = await connect()
    await actor.configSet('notify-keyspace-events', 'KEA')

    const names = new Map(
      Object.entries(keys).map(([name, key]) => [key, name]),
    )
    const events: string[] = []
    const sentinel = randomKey()
    let sentinelSeen!: () => void
    const seen = new Promise<void>(resolve => {
      sentinelSeen = resolve
    })
    await subscriber.pSubscribe('__keyevent@*__:*', (key, channel) => {
      const match = /^__keyevent@(\d+)__:(.*)$/.exec(channel)
      if (!match) return
      const [, db, event] = match
      if (db === '0' && event === 'set' && key === sentinel) sentinelSeen()
      const name = names.get(key)
      if (!name) return
      events.push(db === '0' ? `${name}:${event}` : `${name}@${db}:${event}`)
    })
    await settle()

    await steps(actor)
    await actor.select(0)

    // Delivery to one subscriber is ordered: once this sentinel arrives,
    // everything published before it has too.
    await actor.set(sentinel, 'v')
    await seen
    const published = events.slice()
    await actor.del([sentinel, ...Object.values(keys)])
    return published
  }

  async function connect(): Promise<RedisClientType> {
    const client = await duplicateNodeRedisClient(base)
    clients.push(client)
    return client
  }
})

function settle(): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, 50))
}

async function withTimeout(
  promise: Promise<void>,
  ms: number,
  message: string,
): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), ms)
      }),
    ])
  } finally {
    clearTimeout(timer)
  }
}
