import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { TrackingClient, bulk, invalidateMessage } from './tracking-client'

/**
 * The invalidation of a key another client changed vs the keyspace events of
 * the change, for a client that tracks the key and is subscribed to them
 * (#927). An invalidation for another client is sent where the command calls
 * `signalModifiedKey`: mostly ahead of its events, but the pops and trims, and
 * a key that expired, do so after theirs. LREM, XADD and the pops of a sorted
 * set changed between Redis 7.2 and 7.4, and Valkey 9.0 has an order of its own
 * for the hash field TTL commands. What a client's own write sends it comes
 * after all the events: see ../compatibility/keyspace-push-order.test.ts too.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const valkey9 = profile === 'valkey-9.0'
const fieldTtl = ['redis-7.4', 'redis-8.0', 'valkey-9.0'].includes(profile)
const fieldEx = ['redis-8.0', 'valkey-9.0'].includes(profile)
const eventsFirst = !['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(profile)
/** The profiles where a client's own pushes follow the command's reply. */
const replyFirst = !['redis-6.2', 'redis-7.0'].includes(profile)

// A database no other suite selects.
const DB = '8'

/**
 * `a` and `b` stand for the keys, `>a` for the invalidation of `a` and `set a`
 * for its `set` event.
 */
type Row = {
  setup?: string[]
  command: string
  expected: string
  own?: string
}

const STRINGS = ['SET a 1', 'SET b 1']
const LIST = ['RPUSH a 1 2 3']
const ONE_ITEM = ['RPUSH a 1']
const SET = ['SADD a 1 2 3']
const ONE_MEMBER = ['SADD a 1']
const ZSET = ['ZADD a 1 x 2 y']
const ONE_SCORE = ['ZADD a 1 x']
const STREAM = ['XADD a 1-1 f v', 'XADD a 1-2 f v']
const HASH = ['HSET a f 1 g 2']
const ONE_FIELD = ['HSET a f 1']

const strings: Row[] = [
  { command: 'SET a 2', expected: '>a, set a' },
  { command: 'SET a 2 EX 100', expected: '>a, set a, expire a' },
  { command: 'MSET a 1 b 2', expected: '>a, set a, >b, set b' },
  { command: 'APPEND a x', expected: '>a, append a' },
  { command: 'DEL a b', expected: '>a, del a, >b, del b' },
  { command: 'EXPIRE a 100', expected: '>a, expire a' },
  { command: 'EXPIRE a -1', expected: `>a, ${valkey9 ? 'expired' : 'del'} a` },
  { command: 'COPY a b REPLACE', expected: '>b, copy_to b' },
  { command: 'RENAME a b', expected: '>a, >b, rename_from a, rename_to b' },
  { command: 'RENAMENX a c', expected: '>a, >c, rename_from a, rename_to c' },
].map(row => ({ setup: STRINGS, ...row }))

const lists: Row[] = [
  { setup: LIST, command: 'LPUSH a 0', expected: '>a, lpush a' },
  { setup: LIST, command: 'LPOP a', expected: 'lpop a, >a' },
  { setup: ONE_ITEM, command: 'RPOP a', expected: 'rpop a, del a, >a' },
  { setup: ONE_ITEM, command: 'BLPOP a 1', expected: 'lpop a, del a, >a' },
  { setup: LIST, command: 'LTRIM a 1 1', expected: 'ltrim a, >a' },
  { setup: LIST, command: 'LTRIM a 5 6', expected: 'ltrim a, del a, >a' },
  {
    setup: LIST,
    command: 'LREM a 0 1',
    expected: eventsFirst ? 'lrem a, >a' : '>a, lrem a',
  },
  {
    setup: ONE_ITEM,
    command: 'LREM a 0 1',
    expected: eventsFirst ? 'lrem a, del a, >a' : '>a, lrem a, del a',
  },
  {
    setup: ONE_ITEM,
    command: 'LMOVE a b LEFT RIGHT',
    expected: '>b, rpush b, lpop a, del a, >a',
  },
  { setup: LIST, command: 'RPOPLPUSH a a', expected: '>a, lpush a, rpop a' },
]

const setsAndZsets: Row[] = [
  { setup: SET, command: 'SADD a 9', expected: '>a, sadd a' },
  { setup: ONE_MEMBER, command: 'SREM a 1', expected: '>a, srem a, del a' },
  { setup: SET, command: 'SPOP a', expected: 'spop a, >a' },
  { setup: ONE_MEMBER, command: 'SPOP a', expected: 'spop a, del a, >a' },
  { setup: SET, command: 'SMOVE a b 1', expected: 'srem a, >a, >b, sadd b' },
  {
    setup: ONE_MEMBER,
    command: 'SMOVE a b 1',
    expected: 'srem a, del a, >a, >b, sadd b',
  },
  { setup: SET, command: 'SINTERSTORE a c', expected: '>a, del a' },
  { setup: ZSET, command: 'ZADD a 9 z', expected: '>a, zadd a' },
  { setup: ZSET, command: 'ZREM a x', expected: 'zrem a, >a' },
  { setup: ONE_SCORE, command: 'ZREM a x', expected: 'zrem a, del a, >a' },
  {
    setup: ONE_SCORE,
    command: 'ZREMRANGEBYRANK a 0 -1',
    expected: '>a, zremrangebyrank a, del a',
  },
  { setup: ZSET, command: 'ZPOPMIN a', expected: 'zpopmin a, >a' },
  ...['ZPOPMAX a', 'BZPOPMAX a 1'].map(command => ({
    setup: ONE_SCORE,
    command,
    expected: eventsFirst ? 'zpopmax a, del a, >a' : 'zpopmax a, >a, del a',
  })),
]

/** With the `n` class on. SMOVE adds its destination, then signals the source. */
const newKeys: Row[] = [
  {
    setup: SET,
    command: 'SMOVE a b 1',
    expected: 'srem a, new b, >a, >b, sadd b',
  },
  {
    setup: ONE_MEMBER,
    command: 'SMOVE a b 1',
    expected: 'srem a, del a, new b, >a, >b, sadd b',
  },
  {
    setup: [...ONE_MEMBER, 'SADD b 2'],
    command: 'SMOVE a b 1',
    expected: 'srem a, del a, >a, >b, sadd b',
  },
  {
    setup: [...ONE_MEMBER, 'SADD b 1'],
    command: 'SMOVE a b 1',
    expected: 'srem a, del a, >a',
  },
  {
    setup: SET,
    command: 'EVAL return(redis.call("SMOVE",KEYS[1],KEYS[2],1)) 2 a b',
    expected: 'srem a, new b, >a, >b, sadd b',
  },
]

const streams: Row[] = [
  {
    command: 'XADD a 2-1 f v',
    expected: eventsFirst ? 'xadd a, >a' : '>a, xadd a',
  },
  {
    command: 'XADD a MAXLEN 1 2-1 f v',
    expected: eventsFirst ? 'xadd a, xtrim a, >a' : '>a, xadd a, xtrim a',
  },
  {
    command: 'XADD a MAXLEN 9 2-1 f v',
    expected: eventsFirst ? 'xadd a, >a' : '>a, xadd a',
  },
  { command: 'XTRIM a MAXLEN 1', expected: 'xtrim a, >a' },
  { command: 'XDEL a 1-1', expected: '>a, xdel a' },
  { command: 'XGROUP CREATE a g $', expected: 'xgroup-create a' },
  {
    command: 'XGROUP CREATE c g $ MKSTREAM',
    expected: '>c, xgroup-create c',
  },
].map(row => ({ setup: STREAM, ...row }))

const hashes: Row[] = [
  { setup: HASH, command: 'HSET a f 2', expected: '>a, hset a' },
  { setup: ONE_FIELD, command: 'HDEL a f', expected: '>a, hdel a, del a' },
]

const fieldTtls: Row[] = [
  {
    setup: HASH,
    command: 'HEXPIRE a 100 FIELDS 1 f',
    expected: valkey9 ? 'hexpire a, >a' : '>a, hexpire a',
  },
  {
    setup: ONE_FIELD,
    command: 'HEXPIRE a 0 FIELDS 1 f',
    expected: valkey9 ? 'hexpired a, >a, del a' : '>a, hdel a, del a',
  },
  {
    setup: ['HSET a f 1 g 2', 'HEXPIRE a 100 FIELDS 1 f'],
    command: 'HPERSIST a FIELDS 1 f',
    expected: 'hpersist a, >a',
  },
]

const fieldExs: Row[] = [
  {
    setup: HASH,
    command: 'HSETEX a FIELDS 1 f 9',
    expected: valkey9 ? 'hset a, >a' : '>a, hset a',
  },
  {
    setup: HASH,
    command: 'HSETEX a EX 100 FIELDS 1 f 9',
    expected: valkey9 ? 'hset a, hexpire a, >a' : '>a, hset a, hexpire a',
  },
  {
    setup: HASH,
    command: 'HGETEX a EX 100 FIELDS 1 f',
    expected: valkey9 ? 'hexpire a, >a' : '>a, hexpire a',
  },
  {
    setup: ['HSET a f 1 g 2', 'HEXPIRE a 100 FIELDS 1 f'],
    command: 'HGETEX a PERSIST FIELDS 1 f',
    expected: valkey9 ? 'hpersist a, >a' : '>a, hpersist a',
  },
]

describe(`invalidation vs keyspace events (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  let writer: TrackingClient
  const opened: TrackingClient[] = []
  const run = randomKey()
  const channelPrefix = `__keyspace@${DB}__:`
  let rows = 0

  async function open(resp3: boolean): Promise<TrackingClient> {
    const client = await TrackingClient.open(port, resp3, DB)
    opened.push(client)
    return client
  }

  /** A command line with `a`, `b` and `c` as the keys of `prefix`. */
  const argsOf = (line: string, prefix: string) =>
    line.split(' ').map(arg => (/^[abc]$/.test(arg) ? `${prefix}:${arg}` : arg))

  /** The push bytes `expected` stands for (see {@link Row}). */
  function framesOf(expected: string, prefix: string): string[] {
    const pattern = `${channelPrefix}${prefix}:*`
    return expected.split(', ').map(item => {
      if (item.startsWith('>')) {
        const key = `${prefix}:${item.slice(1)}`
        return `>2\r\n${bulk('invalidate')}*1\r\n${bulk(key)}`
      }
      const [event, key] = item.split(' ')
      const channel = `${channelPrefix}${prefix}:${key}`
      return `>4\r\n${bulk('pmessage')}${bulk(pattern)}${bulk(channel)}${bulk(event)}`
    })
  }

  /** A client that tracks `a`, `b` and `c` and hears of their events. */
  async function tracker(prefix: string, setup: readonly string[] = []) {
    for (const line of setup) {
      const reply = await writer.call(...argsOf(line, prefix))
      assert.ok(!reply.startsWith('-'), `${line}: ${reply}`)
    }
    const client = await open(true)
    await client.call('CLIENT', 'TRACKING', 'ON')
    await client.call('PSUBSCRIBE', `${channelPrefix}${prefix}:*`)
    await client.call(...argsOf('EXISTS a b c', prefix))
    return client
  }

  async function assertRows(table: readonly Row[]): Promise<void> {
    for (const { setup, command, expected } of table) {
      const prefix = `${run}:${rows++}`
      const client = await tracker(prefix, setup)
      const reply = await writer.call(...argsOf(command, prefix))
      assert.ok(!reply.startsWith('-'), `${command}: ${reply}`)
      assert.deepStrictEqual(
        await client.pending(),
        framesOf(expected, prefix),
        command,
      )
      client.close()
    }
  }

  before(async () => {
    port = await testRunner.setupRawStandalone()
    writer = await open(false)
    assert.strictEqual(
      await writer.call('CONFIG', 'SET', 'notify-keyspace-events', 'KEA'),
      '+OK\r\n',
    )
  })

  after(async () => {
    try {
      await writer.call('CONFIG', 'SET', 'notify-keyspace-events', '')
    } finally {
      for (const client of opened) client.close()
      await testRunner.cleanup()
    }
  })

  test('strings and whole keys', () => assertRows(strings))
  test('lists', () => assertRows(lists))
  test('sets and sorted sets', () => assertRows(setsAndZsets))
  test('streams', () => assertRows(streams))
  test('hashes', () => assertRows(hashes))
  test('hash field TTLs', { skip: !fieldTtl }, () => assertRows(fieldTtls))
  test('HSETEX and HGETEX', { skip: !fieldEx }, () => assertRows(fieldExs))

  test('LMPOP and ZMPOP', { skip: profile === 'redis-6.2' }, () =>
    assertRows([
      {
        setup: ONE_ITEM,
        command: 'LMPOP 1 a LEFT',
        expected: 'lpop a, del a, >a',
      },
      {
        setup: ONE_SCORE,
        command: 'ZMPOP 1 a MIN',
        expected: eventsFirst ? 'zpopmin a, del a, >a' : 'zpopmin a, >a, del a',
      },
    ]),
  )

  // The `new` class came with Redis 7.0.
  test('new keys', { skip: profile === 'redis-6.2' }, async () => {
    const notify = (classes: string) =>
      writer.call('CONFIG', 'SET', 'notify-keyspace-events', classes)
    assert.strictEqual(await notify('KEAn'), '+OK\r\n')
    try {
      await assertRows(newKeys)
    } finally {
      await notify('KEA')
    }
  })

  test('a key that expired: the event first', async () => {
    const prefix = `${run}:expiry`
    const client = await tracker(prefix, ['SET a 1 PX 100'])
    const frames = [await client.next(), await client.next()]
    assert.deepStrictEqual(frames, framesOf('expired a, >a', prefix))
  })

  test(
    'a hash field that expired: the events first',
    { skip: !fieldTtl },
    async () => {
      const prefix = `${run}:field-expiry`
      const client = await tracker(prefix, [
        'HSET a f 1',
        'HPEXPIRE a 100 FIELDS 1 f',
      ])
      const frames = [await client.next(), await client.next()]
      frames.push(await client.next())
      assert.deepStrictEqual(frames, framesOf('hexpired a, del a, >a', prefix))
    },
  )

  test('a push that serves a blocked client: the push alone invalidates', async () => {
    const prefix = `${run}:blocked`
    const client = await tracker(prefix)
    const popper = await open(false)
    const id = await popper.id()
    popper.write(...argsOf('BLPOP a 0', prefix))
    let blocked = false
    for (let attempt = 0; attempt < 50 && !blocked; attempt++) {
      const list = await writer.call('CLIENT', 'LIST', 'ID', id)
      blocked = / flags=b /.test(list)
      if (!blocked) await delay(20)
    }
    assert.ok(blocked)
    await writer.call(...argsOf('LPUSH a 1', prefix))
    await popper.next()
    assert.deepStrictEqual(
      await client.pending(),
      framesOf('>a, lpush a, lpop a, del a', prefix),
    )
  })

  test('EXEC and EVAL of another client', async () => {
    const inExec = `${run}:exec`
    const client = await tracker(inExec, STRINGS)
    await writer.call('MULTI')
    await writer.call(...argsOf('SET a 2', inExec))
    await writer.call(...argsOf('SET b 2', inExec))
    await writer.call('EXEC')
    assert.deepStrictEqual(
      await client.pending(),
      framesOf('>a, set a, >b, set b', inExec),
    )

    const inEval = `${run}:eval`
    const scripted = await tracker(inEval, ['SET a 1', 'RPUSH b 1'])
    const script = "redis.call('set', KEYS[1], '2') redis.call('lpop', KEYS[2])"
    await writer.call('EVAL', script, ...argsOf('2 a b', inEval))
    assert.deepStrictEqual(
      await scripted.pending(),
      framesOf('>a, set a, lpop b, del b, >b', inEval),
    )
  })

  test(
    'an own write: the events first, whatever the command',
    { skip: !replyFirst },
    async () => {
      const cases = [
        ['SET a 2', 'set a, >a'],
        ['RENAME a b', 'rename_from a, rename_to b, >a, >b'],
        ['DEL a b', 'del a, del b, >a, >b'],
      ]
      for (const [command, expected] of cases) {
        const prefix = `${run}:own-${command.split(' ')[0]}`
        const client = await tracker(prefix, STRINGS)
        await client.call(...argsOf(command, prefix))
        assert.deepStrictEqual(
          await client.pending(),
          framesOf(expected, prefix),
          command,
        )
      }
    },
  )

  test('a RESP2 REDIRECT target: the invalidation message first', async () => {
    const prefix = `${run}:redirect`
    const key = `${prefix}:a`
    const channel = `${channelPrefix}${key}`
    const target = await open(false)
    const id = await target.id()
    await target.callFrames(2, 'SUBSCRIBE', '__redis__:invalidate', channel)
    const client = await open(false)
    await client.call('CLIENT', 'TRACKING', 'ON', 'REDIRECT', id)
    await client.call('GET', key)
    await writer.call('SET', key, '2')
    assert.deepStrictEqual(await target.asSubscriber().pending(), [
      invalidateMessage(key),
      `*3\r\n${bulk('message')}${bulk(channel)}${bulk('set')}`,
    ])
  })

  test('tracking-redir-broken: ahead of the event too', async () => {
    const prefix = `${run}:broken`
    const key = `${prefix}:a`
    const channel = `${channelPrefix}${key}`
    const target = await open(false)
    const id = await target.id()
    const client = await open(true)
    await client.call('CLIENT', 'TRACKING', 'ON', 'REDIRECT', id)
    await client.call('SUBSCRIBE', channel)
    await client.call('GET', key)
    assert.strictEqual(await writer.call('CLIENT', 'KILL', 'ID', id), ':1\r\n')
    await writer.call('SET', key, '2')
    assert.deepStrictEqual(await client.pending(), [
      `>2\r\n${bulk('tracking-redir-broken')}:${id}\r\n`,
      `>3\r\n${bulk('message')}${bulk(channel)}${bulk('set')}`,
    ])
  })
})
