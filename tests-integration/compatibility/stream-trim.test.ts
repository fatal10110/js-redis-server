import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * XADD / XTRIM trimming (#700): the option parser (`streamParseAddOrTrimArgs`),
 * `~` removing whole stream nodes only (`streamTrim`), LIMIT, the `xtrim` event
 * of a trimming XADD, and max-deleted-entry-id.
 *
 * Runs against a real server of any profile too (`TEST_BACKEND=real
 * REDIS_COMPAT=<profile> REDIS_STANDALONE_PORT=<port>`), with the default
 * stream-node-max-entries (100) and stream-node-max-bytes (4096).
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

const NIL = '$-1\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const INVALID_ID =
  '-ERR Invalid stream ID specified as stream command argument\r\n'
const ZERO_ID = '-ERR The ID specified in XADD must be greater than 0-0\r\n'
const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const TWO_STRATEGIES =
  '-ERR syntax error, MAXLEN and MINID options at the same time are not compatible\r\n'
const NO_STRATEGY =
  '-ERR syntax error, LIMIT cannot be used without specifying a trimming strategy\r\n'
const XTRIM_NO_STRATEGY =
  '-ERR syntax error, XTRIM must be called with a trimming strategy\r\n'
const LIMIT_NEEDS_APPROX =
  '-ERR syntax error, LIMIT cannot be used without the special ~ option\r\n'
const NEGATIVE_MAXLEN = '-ERR The MAXLEN argument must be >= 0.\r\n'
const NEGATIVE_LIMIT = '-ERR The LIMIT argument must be >= 0.\r\n'
const EXHAUSTED =
  '-ERR The stream has exhausted the last possible ID, unable to add more items\r\n'
const XADD_ARITY = legacy
  ? '-ERR wrong number of arguments for XADD\r\n'
  : "-ERR wrong number of arguments for 'xadd' command\r\n"

/** DUMP by redis 6.2.14 of 1-1 .. 4-1 (`f v`) after `XDEL 4-1`. */
const DELETED_TAIL = Buffer.from(
  '0f011000000000000000010000000000000001c32f3e073e000000190003014000078166' +
    '02000102010020010381760204200a0001e0010a4017601500032001800a0101ff030401' +
    '0009004ba665cb2f29bee4',
  'hex',
)

function bulk(value: string): string {
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`
}

function int(value: number): string {
  return `:${value}\r\n`
}

describe(`stream trimming (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let port: number
  const RUN = randomKey()
  let counter = 0
  const used: string[] = []

  function key(label: string): string {
    const name = `streamtrim:{${RUN}}:${label}:${counter++}`
    used.push(name)
    return name
  }

  /** A stream with entries `first`-1 .. `last`-1, each `f <value>`. */
  async function fill(
    k: string,
    first: number,
    last: number,
    value = 'v',
  ): Promise<void> {
    for (let ms = first; ms <= last; ms++) {
      conn.write(commandFrame('XADD', k, `${ms}-1`, 'f', value))
    }
    for (let ms = first; ms <= last; ms++) {
      assert.strictEqual(
        (await conn.readRawFrame()).toString(),
        bulk(`${ms}-1`),
      )
    }
  }

  async function streamOf(count: number, value?: string): Promise<string> {
    const k = key('s')
    await fill(k, 1, count, value)
    return k
  }

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    if (conn && used.length > 0) await send(conn, ['DEL', ...used])
    conn?.close()
    await testRunner.cleanup()
  })

  describe('options', () => {
    test('XTRIM takes = as the exact modifier', async () => {
      const k = await streamOf(5)
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '=', '4'], int(1))
      await expectReply(conn, ['XTRIM', k, 'minid', '=', '4'], int(2))
      await expectReply(conn, ['XLEN', k], int(2))
      await expectReply(conn, ['XTRIM', key('no'), 'MAXLEN', '=', '1'], int(0))
    })

    test('XADD takes = as the exact modifier', async () => {
      const k = await streamOf(3)
      await expectReply(
        conn,
        ['XADD', k, 'MAXLEN', '=', '2', '4-4', 'f', 'v'],
        bulk('4-4'),
      )
      await expectReply(conn, ['XLEN', k], int(2))
      await expectReply(
        conn,
        ['XADD', k, 'MINID', '=', '5', '5-5', 'f', 'v'],
        bulk('5-5'),
      )
      await expectReply(conn, ['XLEN', k], int(1))
    })

    test('XADD options come in any order and may repeat', async () => {
      const k = await streamOf(1)
      const forms = [
        ['MAXLEN', '5', 'NOMKSTREAM'],
        ['NOMKSTREAM', 'nomkstream'],
        ['LIMIT', '5', 'MAXLEN', '~', '1'],
        ['NOMKSTREAM', 'LIMIT', '0', 'MINID', '~', '1', 'LIMIT', '3'],
      ]
      for (const [index, options] of forms.entries()) {
        const id = `${10 + index}-1`
        await expectReply(conn, ['XADD', k, ...options, id, 'f', 'v'], bulk(id))
      }
      await expectReply(conn, ['XLEN', k], int(5))
      await expectReply(
        conn,
        ['XADD', key('no'), 'MAXLEN', '5', 'NOMKSTREAM', '2-2', 'f', 'v'],
        NIL,
      )
    })

    test('XADD option errors', async () => {
      const k = await streamOf(3)
      const cases: Array<[string[], string]> = [
        [['MAXLEN', '5', 'MAXLEN', '3', '7-7', 'f', 'v'], TWO_STRATEGIES],
        [['MAXLEN', '~', '3', 'MINID', '1', '7-7', 'f', 'v'], TWO_STRATEGIES],
        [['LIMIT', '0', '8-8', 'f', 'v'], LIMIT_NEEDS_APPROX],
        [['LIMIT', '0', '*', 'f', 'v'], LIMIT_NEEDS_APPROX],
        [['LIMIT', '1', '9-9', 'f', 'v'], NO_STRATEGY],
        [['LIMIT', '1', '9-9', 'f', 'v', 'x'], NO_STRATEGY],
        [['LIMIT', '-1', '9-9', 'f', 'v'], NEGATIVE_LIMIT],
        [['LIMIT', 'x', '9-9', 'f', 'v'], NOT_INTEGER],
        [['MAXLEN', '-1', '9-9', 'f', 'v'], NEGATIVE_MAXLEN],
        [['MAXLEN', '=', '=', 'f', 'v'], NOT_INTEGER],
        [['MINID', '~', 'x', '9-9', 'f', 'v'], INVALID_ID],
        [['NOMKSTREAM', 'NOMKSTREAM', 'LIMIT'], INVALID_ID],
        [['NOMKSTREAM', 'NOMKSTREAM', 'NOMKSTREAM'], XADD_ARITY],
        [['MAXLEN', '9', '0-0', 'f'], XADD_ARITY],
      ]
      for (const [args, expected] of cases) {
        await expectReply(conn, ['XADD', k, ...args], expected)
      }
      await expectReply(conn, ['XLEN', k], int(3))
    })

    test('XTRIM option errors', async () => {
      const k = await streamOf(3)
      const cases: Array<[string[], string]> = [
        [['LIMIT', '0'], XTRIM_NO_STRATEGY],
        [['LIMIT', '5'], NO_STRATEGY],
        [['LIMIT', '5', 'MAXLEN', '1'], LIMIT_NEEDS_APPROX],
        [['MAXLEN', '1', 'LIMIT', '0'], LIMIT_NEEDS_APPROX],
        [['MAXLEN', '1', 'MINID', '2'], TWO_STRATEGIES],
        [['MAXLEN', '~', '1', 'LIMIT', '0', 'MAXLEN', '2'], TWO_STRATEGIES],
        [['MAXLEN', '=', '-1'], NEGATIVE_MAXLEN],
        [['MAXLEN', 'abc'], NOT_INTEGER],
        [['MAXLEN', '01'], NOT_INTEGER],
        [['MAXLEN', '9223372036854775808'], NOT_INTEGER],
        [['MAXLEN', '~'], NOT_INTEGER],
        [['MAXLEN', '='], NOT_INTEGER],
        [['MINID', '='], INVALID_ID],
        [['MAXLEN', '1', 'foo'], SYNTAX],
        [['MAXLEN', '1', 'LIMIT'], SYNTAX],
        [['NOMKSTREAM', 'MAXLEN', '1'], SYNTAX],
      ]
      for (const [args, expected] of cases) {
        await expectReply(conn, ['XTRIM', k, ...args], expected)
      }
      await expectReply(conn, ['XLEN', k], int(3))
    })

    test('argument errors come before the key lookup', async () => {
      const str = key('str')
      const missing = key('no')
      await expectReply(conn, ['SET', str, 'x'], '+OK\r\n')
      await expectReply(conn, ['XTRIM', str, 'MAXLEN', 'x'], NOT_INTEGER)
      await expectReply(conn, ['XTRIM', str, 'MAXLEN', '=', '1'], WRONG_TYPE)
      await expectReply(conn, ['XADD', str, 'abc', 'f', 'v'], INVALID_ID)
      await expectReply(conn, ['XADD', str, '0-0', 'f', 'v'], ZERO_ID)
      await expectReply(
        conn,
        ['XADD', str, 'MAXLEN', '=', '1', '*', 'f', 'v'],
        WRONG_TYPE,
      )
      await expectReply(
        conn,
        ['XADD', missing, 'NOMKSTREAM', '0-0', 'f', 'v'],
        ZERO_ID,
      )
      await expectReply(
        conn,
        ['XADD', missing, 'NOMKSTREAM', 'abc', 'f', 'v'],
        INVALID_ID,
      )
      await expectReply(conn, ['EXISTS', missing], int(0))
    })

    test('a stream at the last possible ID takes no entry at all', async () => {
      const k = key('exhausted')
      const max = '18446744073709551615-18446744073709551615'
      await expectReply(conn, ['XADD', k, max, 'f', 'v'], bulk(max))
      for (const id of [max, '1-1', '*']) {
        await expectReply(conn, ['XADD', k, id, 'f', 'v'], EXHAUSTED)
      }
    })

    test('MULTI queues every form and answers its error at EXEC', async () => {
      const k = await streamOf(3)
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '1', 'foo'], '+QUEUED\r\n')
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '=', '1'], '+QUEUED\r\n')
      await expectReply(
        conn,
        ['XADD', k, 'MAXLEN', '5', 'NOMKSTREAM', '9-9', 'f', 'v'],
        '+QUEUED\r\n',
      )
      await expectReply(
        conn,
        ['EXEC'],
        `*3\r\n${SYNTAX}${int(2)}${bulk('9-9')}`,
      )
    })
  })

  describe('approximate trimming removes whole nodes', () => {
    test('a stream of a single node is never cut short', async () => {
      const k = await streamOf(51)
      await expectReply(
        conn,
        ['XADD', k, 'MAXLEN', '~', '10', '100-1', 'f', 'v'],
        bulk('100-1'),
      )
      await expectReply(conn, ['XLEN', k], int(52))
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '100-1'], int(0))
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '0'], int(52))
      await expectReply(conn, ['XLEN', k], int(0))
    })

    test('LIMIT stops before the node that would exceed it', async () => {
      const k = await streamOf(250)
      const trim = ['XTRIM', k]
      await expectReply(
        conn,
        [...trim, 'MAXLEN', '~', '0', 'LIMIT', '99'],
        int(0),
      )
      await expectReply(
        conn,
        [...trim, 'MAXLEN', '~', '10', 'LIMIT', '150'],
        int(100),
      )
      await expectReply(conn, [...trim, 'MINID', '~', '150'], int(0))
      await expectReply(
        conn,
        [...trim, 'MAXLEN', '~', '0', 'LIMIT', '0'],
        int(150),
      )
    })

    test('the last LIMIT wins', async () => {
      const k = await streamOf(150)
      const trim = ['XTRIM', k, 'MAXLEN', '~', '0', 'LIMIT', '100', 'LIMIT']
      await expectReply(conn, [...trim, '99'], int(0))
      await expectReply(conn, [...trim, '0'], int(150))
    })

    test('without LIMIT at most 100 nodes go', async () => {
      const k = await streamOf(10_100)
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '0'], int(10_000))
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '0'], int(100))
    })

    test('MINID compares the last ID of each node', async () => {
      const k = await streamOf(250)
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '100-1'], int(0))
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '100-2'], int(100))
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '251'], int(150))
    })

    test('an exact trim leaves the node it cut in place', async () => {
      const k = await streamOf(250)
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '=', '120'], int(130))
      const copy = key('copy')
      await expectReply(conn, ['COPY', k, copy], int(1))
      for (const name of [k, copy]) {
        const trim = ['XTRIM', name, 'MAXLEN', '~', '0']
        await expectReply(conn, [...trim, 'LIMIT', '69'], int(0))
        await expectReply(conn, [...trim, 'LIMIT', '80'], int(70))
        await expectReply(conn, trim, int(50))
      }
    })

    test('deleted entries keep their place in the node', async () => {
      const k = await streamOf(150)
      const ids = Array.from({ length: 99 }, (_, i) => `${i + 1}-1`)
      await expectReply(conn, ['XDEL', k, ...ids], int(99))
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '50'], int(1))

      // 60 live and 40 deleted entries fill a node; the next XADD opens one.
      const full = await streamOf(100)
      await expectReply(conn, ['XDEL', full, ...ids.slice(0, 40)], int(40))
      await fill(full, 101, 101)
      await expectReply(conn, ['XTRIM', full, 'MAXLEN', '~', '1'], int(60))
    })

    test('a deleted last entry still bounds its node for MINID', async () => {
      const k = await streamOf(4)
      await expectReply(conn, ['XDEL', k, '4-1'], int(1))
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '4'], int(0))
      await expectReply(conn, ['XTRIM', k, 'MINID', '=', '4'], int(3))
      await fill(k, 5, 6)
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '1'], int(0))
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '0'], int(2))
    })

    test('RESTORE keeps the nodes of the payload', async () => {
      const k = key('restored')
      await expectReply(conn, ['RESTORE', k, '0', DELETED_TAIL], '+OK\r\n')
      await expectReply(conn, ['XLEN', k], int(3))
      // The deleted 4-1 is still the last entry of the only node.
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '4'], int(0))
      await expectReply(conn, ['XTRIM', k, 'MINID', '~', '4-2'], int(3))
    })

    test('a node emptied by XDEL is gone', async () => {
      const k = await streamOf(101)
      await expectReply(conn, ['XDEL', k, '101-1'], int(1))
      // The full first node is the tail again, so 102-1 opens a new one.
      await fill(k, 102, 102)
      await expectReply(conn, ['XTRIM', k, 'MAXLEN', '~', '1'], int(100))
      await expectReply(conn, ['XLEN', k], int(1))
    })

    test('nodes also split on stream-node-max-bytes', async () => {
      const k = await streamOf(30, 'x'.repeat(1000))
      const trim = ['XTRIM', k, 'MAXLEN', '~', '0']
      await expectReply(conn, [...trim, 'LIMIT', '5'], int(4))
      await expectReply(conn, trim, int(26))
    })

    test('entries with other fields than the first take more bytes', async () => {
      const k = key('fields')
      const value = 'x'.repeat(30)
      for (let ms = 1; ms <= 100; ms++) {
        const field = ms % 2 === 1 ? 'first-field' : 'another-field'
        await send(conn, ['XADD', k, `${ms}-1`, field, value])
      }
      // Bytes, not the entry count, close the first node.
      await expectReply(
        conn,
        ['XTRIM', k, 'MAXLEN', '~', '1', 'LIMIT', '99'],
        int(84),
      )
    })
  })

  test('trimming leaves max-deleted-entry-id alone, XDEL sets it', async () => {
    const k = await streamOf(5)
    const maxDeleted = async (): Promise<string | undefined> => {
      conn.write(commandFrame('XINFO', 'STREAM', k))
      const reply = await conn.readFrame()
      assert.ok(Array.isArray(reply))
      const at = reply.findIndex(
        (item, i) => i % 2 === 0 && respText(item) === 'max-deleted-entry-id',
      )
      return at === -1 ? undefined : respText(reply[at + 1])
    }

    await expectReply(conn, ['XTRIM', k, 'MAXLEN', '4'], int(1))
    await send(conn, ['XADD', k, 'MAXLEN', '3', '6-1', 'f', 'v'])
    await send(conn, ['XTRIM', k, 'MINID', '5'])
    await expectReply(conn, ['XLEN', k], int(2))
    assert.strictEqual(await maxDeleted(), legacy ? undefined : '0-0')
    await expectReply(conn, ['XDEL', k, '5-1'], int(1))
    assert.strictEqual(await maxDeleted(), legacy ? undefined : '5-1')
  })

  test('a trimming XADD publishes xadd, then xtrim', async () => {
    const k = key('events')
    conn.write(commandFrame('CONFIG', 'GET', 'notify-keyspace-events'))
    const saved = await conn.readFrame()
    assert.ok(Array.isArray(saved))
    await expectReply(
      conn,
      ['CONFIG', 'SET', 'notify-keyspace-events', 'KA'],
      '+OK\r\n',
    )
    const sub = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      sub.write(commandFrame('SUBSCRIBE', `__keyspace@0__:${k}`))
      await sub.readFrame()

      await fill(k, 1, 2)
      await send(conn, ['XADD', k, 'MAXLEN', '2', '3-1', 'f', 'v'])
      await send(conn, ['XADD', k, 'MAXLEN', '9', '4-1', 'f', 'v'])
      await send(conn, ['XADD', k, 'MAXLEN', '~', '1', '5-1', 'f', 'v'])
      await send(conn, ['XTRIM', k, 'MAXLEN', '~', '1'])
      await send(conn, ['XTRIM', k, 'MAXLEN', '=', '1'])
      await send(conn, ['DEL', k])

      const seen: string[] = []
      while (seen[seen.length - 1] !== 'del') {
        const message = await sub.readFrame()
        assert.ok(Array.isArray(message))
        seen.push(respText(message[2]))
      }
      assert.deepStrictEqual(seen, [
        'xadd',
        'xadd',
        'xadd',
        'xtrim',
        'xadd',
        'xadd',
        'xtrim',
        'del',
      ])
    } finally {
      sub.close()
      await send(conn, [
        'CONFIG',
        'SET',
        'notify-keyspace-events',
        respText(saved[1]),
      ])
    }
  })
})
