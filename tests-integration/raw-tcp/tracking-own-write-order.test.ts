import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { TrackingClient, bulk, invalidate } from './tracking-client'

/**
 * A client's own write that serves blocked clients: the invalidations of the
 * write go out once it is done, after its reply and its keyspace events and
 * before what serving the blocked clients makes (#973). BCAST ones wait for the
 * end of the event loop turn, so they come after the serving.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
/** The profiles where a client's own pushes follow the command's reply. */
const replyFirst = !['redis-6.2', 'redis-7.0'].includes(profile)

// A database no other suite selects.
const DB = '8'

/**
 * `a`, `b` and `c` stand for the keys, `>a` for the invalidation of `a` and
 * `lpush a` for its `lpush` event.
 */
type Row = {
  setup?: string
  blocked: string[]
  command: string
  expected: string
}

const rows: Row[] = [
  {
    blocked: ['BLPOP a 0'],
    command: 'LPUSH a 1',
    expected: 'lpush a, >a, lpop a, del a',
  },
  {
    blocked: ['BLPOP a 0', 'BLPOP a 0'],
    command: 'LPUSH a 1 2',
    expected: 'lpush a, >a, lpop a, lpop a, del a',
  },
  {
    blocked: ['BZPOPMIN a 0'],
    command: 'ZADD a 1 x',
    expected: 'zadd a, >a, zpopmin a, del a',
  },
  {
    blocked: ['BLMOVE a b LEFT RIGHT 0'],
    command: 'LPUSH a 1',
    expected: 'lpush a, >a, >b, rpush b, lpop a, del a',
  },
  {
    blocked: ['BLMOVE a b LEFT RIGHT 0', 'BLPOP b 0'],
    command: 'LPUSH a 1',
    expected: 'lpush a, >a, >b, rpush b, lpop a, del a, lpop b, del b',
  },
  {
    setup: 'RPUSH c 1',
    blocked: ['BLPOP a 0'],
    command: 'RENAME c a',
    expected: 'rename_from c, rename_to a, >c, >a, lpop a, del a',
  },
  {
    blocked: ['BLPOP a 0'],
    command: 'EVAL return(redis.call("LPUSH",KEYS[1],1)) 1 a',
    expected: 'lpush a, >a, lpop a, del a',
  },
  {
    setup: 'XGROUP CREATE a g $ MKSTREAM',
    blocked: ['XREADGROUP GROUP g me BLOCK 0 STREAMS a >'],
    command: 'XADD a 1-1 f v',
    // 7.0 creates the consumer when it serves the client, not when it blocks.
    expected:
      profile === 'redis-7.0'
        ? 'xadd a, >a, xgroup-createconsumer a'
        : 'xadd a, >a',
  },
]

describe(`invalidations of an own write that serves blocked clients (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  let admin: TrackingClient
  const opened: TrackingClient[] = []
  const run = randomKey()
  const channelPrefix = `__keyspace@${DB}__:`
  let prefixes = 0

  const nextPrefix = () => `${run}:${prefixes++}`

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
      if (item.startsWith('>')) return invalidate(`${prefix}:${item.slice(1)}`)
      const [event, key] = item.split(' ')
      const channel = `${channelPrefix}${prefix}:${key}`
      return `>4\r\n${bulk('pmessage')}${bulk(pattern)}${bulk(channel)}${bulk(event)}`
    })
  }

  /** Send `line` on a connection of its own and wait until it blocks. */
  async function block(line: string, prefix: string): Promise<void> {
    const client = await open(false)
    const id = await client.id()
    client.write(...argsOf(line, prefix))
    for (let attempt = 0; attempt < 50; attempt++) {
      const list = await admin.call('CLIENT', 'LIST', 'ID', id)
      if (/ flags=b /.test(list)) return
      await delay(20)
    }
    assert.fail(`${line} did not block`)
  }

  /** A client that tracks `a`, `b` and `c` and hears of their events. */
  async function tracker(
    prefix: string,
    ...options: string[]
  ): Promise<TrackingClient> {
    const client = await open(true)
    await client.call('CLIENT', 'TRACKING', 'ON', ...options)
    await client.call('PSUBSCRIBE', `${channelPrefix}${prefix}:*`)
    await client.call(...argsOf('EXISTS a b c', prefix))
    return client
  }

  before(async () => {
    port = await testRunner.setupRawStandalone()
    admin = await open(false)
    assert.strictEqual(
      await admin.call('CONFIG', 'SET', 'notify-keyspace-events', 'KEA'),
      '+OK\r\n',
    )
  })

  after(async () => {
    try {
      await admin.call('CONFIG', 'SET', 'notify-keyspace-events', '')
    } finally {
      for (const client of opened) client.close()
      await testRunner.cleanup()
    }
  })

  for (const { setup, blocked, command, expected } of rows) {
    test(`${command} with ${blocked.join(' and ')}`, async () => {
      const prefix = nextPrefix()
      if (setup) await admin.call(...argsOf(setup, prefix))
      for (const line of blocked) await block(line, prefix)
      const client = await tracker(prefix)
      client.write(...argsOf(command, prefix))
      const frames = await client.pending()
      assert.deepStrictEqual(
        frames.filter(frame => frame.startsWith('>')),
        framesOf(expected, prefix),
      )
      const reply = frames.findIndex(frame => !frame.startsWith('>'))
      assert.ok(!frames[reply].startsWith('-'), frames[reply])
      const invalidation = frames.findIndex(frame =>
        frame.includes('invalidate'),
      )
      assert.ok(replyFirst ? reply === 0 : reply < invalidation)
    })
  }

  test('EXEC: its events, its invalidations, then the serving', async () => {
    const prefix = nextPrefix()
    await block('BLPOP a 0', prefix)
    const client = await tracker(prefix)
    await client.call('MULTI')
    await client.call(...argsOf('LPUSH a 1', prefix))
    await client.call(...argsOf('SET b 1', prefix))
    client.write('EXEC')
    const frames = await client.pending()
    const served = framesOf('>a, >b, lpop a, del a', prefix)
    if (replyFirst) {
      assert.deepStrictEqual(frames, [
        '*2\r\n:1\r\n+OK\r\n',
        ...framesOf('lpush a, set b', prefix),
        ...served,
      ])
    } else {
      // Older servers write the events inside the EXEC reply.
      assert.deepStrictEqual(frames.slice(-served.length), served)
    }
  })

  test('a REDIRECT target gets the invalidation before the serving too', async () => {
    const prefix = nextPrefix()
    await block('BLPOP a 0', prefix)
    const target = await open(true)
    const id = await target.id()
    await target.call('PSUBSCRIBE', `${channelPrefix}${prefix}:*`)
    const client = await open(true)
    await client.call('CLIENT', 'TRACKING', 'ON', 'REDIRECT', id)
    await client.call(...argsOf('EXISTS a', prefix))
    await client.call(...argsOf('LPUSH a 1', prefix))
    assert.deepStrictEqual(
      await target.pending(),
      framesOf('lpush a, >a, lpop a, del a', prefix),
    )
  })

  test('BCAST: the invalidation after the serving', async () => {
    const prefix = nextPrefix()
    await block('BLPOP a 0', prefix)
    const client = await tracker(prefix, 'BCAST', 'PREFIX', prefix)
    client.write(...argsOf('LPUSH a 1', prefix))
    const pushes: string[] = []
    while (pushes.length < 4) {
      const frame = await client.next()
      if (frame.startsWith('>')) pushes.push(frame)
    }
    assert.deepStrictEqual(
      pushes,
      framesOf('lpush a, lpop a, del a, >a', prefix),
    )
  })
})
