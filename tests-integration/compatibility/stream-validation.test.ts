import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * Stream ids and arguments are validated in real Redis' order, with its errors
 * (#701). Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const pre72 = legacy || profile === 'redis-7.0'

const MAX = '18446744073709551615'
const MAX_ID = `${MAX}-${MAX}`

const INVALID =
  '-ERR Invalid stream ID specified as stream command argument\r\n'
const BAD_START = '-ERR invalid start ID for the interval\r\n'
const BAD_END = '-ERR invalid end ID for the interval\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const NO_KEY = '-ERR no such key\r\n'
const OK = '+OK\r\n'
const EMPTY = '*0\r\n'
const NULL_ARRAY = '*-1\r\n'

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`
const entries = (...ids: string[]) =>
  `*${ids.length}\r\n${ids
    .map(id => `*2\r\n${bulk(id)}*2\r\n${bulk('a')}${bulk('1')}`)
    .join('')}`
const read = (key: string, ...ids: string[]) =>
  `*1\r\n*2\r\n${bulk(key)}${entries(...ids)}`
const noGroup = (key: string, tail = '') =>
  `-NOGROUP No such key '${key}' or consumer group 'g'${tail}\r\n`

describe(`stream validation (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** A stream with one `a 1` entry per id. */
  async function addEntries(
    conn: RawRedisConnection,
    key: string,
    ...ids: string[]
  ): Promise<void> {
    for (const id of ids) {
      await expectReply(conn, ['XADD', key, id, 'a', '1'], bulk(id))
    }
  }

  describe('XRANGE and XREVRANGE', () => {
    test('a bad argument beats a missing key and a wrong type', async () => {
      const conn = await connect()
      const missing = randomKey()
      const str = randomKey()
      await send(conn, ['SET', str, 'x'])

      for (const key of [missing, str]) {
        await expectReply(conn, ['XRANGE', key, 'bad', '+'], INVALID)
        await expectReply(conn, ['XRANGE', key, '-', 'bad'], INVALID)
        await expectReply(conn, ['XREVRANGE', key, 'bad', '-'], INVALID)
        await expectReply(conn, ['XRANGE', key, '-', '(0-0'], BAD_END)
        await expectReply(conn, ['XRANGE', key, '-', '+', 'FOO'], SYNTAX)
        await expectReply(conn, ['XRANGE', key, '-', '+', 'COUNT'], SYNTAX)
        await expectReply(
          conn,
          ['XRANGE', key, '-', '+', 'COUNT', 'x'],
          NOT_INTEGER,
        )
      }
      await expectReply(conn, ['XRANGE', missing, '-', '+'], EMPTY)
      await expectReply(conn, ['XRANGE', str, '-', '+'], WRONGTYPE)

      await expectReply(conn, ['MULTI'], OK)
      await expectReply(conn, ['XRANGE', missing, 'bad', '+'], '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*1\r\n${INVALID}`)
    })

    test('an exclusive bound moves one id inwards', async () => {
      const conn = await connect()
      const key = randomKey()
      await addEntries(conn, key, '1-1', '1-2', '2-0')

      await expectReply(conn, ['XRANGE', key, '(1-1', '(2-0'], entries('1-2'))
      await expectReply(
        conn,
        ['XRANGE', key, '(1', '(2'],
        entries('1-1', '1-2', '2-0'),
      )
      await expectReply(conn, ['XREVRANGE', key, '(2-0', '1-2'], entries('1-2'))
      await expectReply(conn, ['XRANGE', key, '-', '(0'], EMPTY)

      for (const args of [
        ['XRANGE', key, '(-', '+'],
        ['XRANGE', key, '-', '(+'],
        ['XRANGE', key, '(', '+'],
        ['XREVRANGE', key, '(+', '-'],
        ['XREVRANGE', key, '+', '(-'],
      ]) {
        await expectReply(conn, args, INVALID)
      }
      await expectReply(conn, ['XRANGE', key, `(${MAX_ID}`, '+'], BAD_START)
      await expectReply(conn, ['XRANGE', key, '-', '(0-0'], BAD_END)
      // XREVRANGE reads its start, the second id, first as well.
      await expectReply(
        conn,
        ['XREVRANGE', key, '(0-0', `(${MAX_ID}`],
        BAD_START,
      )
    })

    test('the last COUNT wins', async () => {
      const conn = await connect()
      const key = randomKey()
      await addEntries(conn, key, '1-1', '2-2', '3-3')
      const range = ['XRANGE', key, '-', '+']

      await expectReply(
        conn,
        [...range, 'COUNT', '1', 'count', '2'],
        entries('1-1', '2-2'),
      )
      await expectReply(
        conn,
        ['XREVRANGE', key, '+', '-', 'COUNT', '3', 'COUNT', '1'],
        entries('3-3'),
      )
      await expectReply(
        conn,
        [...range, 'COUNT', '1', 'COUNT', '0'],
        NULL_ARRAY,
      )
      await expectReply(
        conn,
        [...range, 'COUNT', '1', 'COUNT', 'x'],
        NOT_INTEGER,
      )
      await expectReply(conn, [...range, 'COUNT', '1', 'x'], SYNTAX)
      await expectReply(conn, [...range, 'COUNT', '1', 'COUNT'], SYNTAX)
    })
  })

  test('id numbers are read like strtoull', async () => {
    const conn = await connect()
    const key = randomKey()
    await addEntries(conn, key, '1-1', '2-2')

    for (const id of ['+2', ' 2', '\t2', '002-002', '2-+2', '2--0']) {
      await expectReply(conn, ['XRANGE', key, id, '+'], entries('2-2'))
    }
    // `-01` wraps around to 2^64 - 1.
    await expectReply(conn, ['XRANGE', key, '2--01', '+'], EMPTY)
    for (const id of [
      '',
      '2 ',
      '2-',
      '2--1',
      '2-+-2',
      '2-2-2',
      '18446744073709551616',
      '2'.padStart(128, '0'),
    ]) {
      await expectReply(conn, ['XRANGE', key, id, '+'], INVALID)
    }
    await expectReply(
      conn,
      ['XRANGE', key, '2'.padStart(127, '0'), '+'],
      entries('2-2'),
    )

    await expectReply(conn, ['XADD', key, '+9-1', 'a', '1'], bulk('9-1'))
    await expectReply(conn, ['XADD', key, '-05-*', 'a', '1'], INVALID)
    await expectReply(conn, ['XREAD', 'STREAMS', key, '+2-2'], read(key, '9-1'))
    await expectReply(conn, ['XDEL', key, '+1-1'], ':1\r\n')
  })

  test('XPENDING reads its count, then the ids, then the key', async () => {
    const conn = await connect()
    const key = randomKey()
    const str = randomKey()
    await send(conn, ['SET', str, 'x'])
    await addEntries(conn, key, '1-1', '2-2')
    await expectReply(conn, ['XGROUP', 'CREATE', key, 'g', '0'], OK)

    for (const tail of [
      ['-'],
      ['-', '+'],
      ['IDLE', '1', '-', '+'],
      ['IDLE', '1', '-', '+', '1', 'c', 'extra'],
    ]) {
      const args = ['XPENDING', key, 'g', ...tail]
      await expectReply(conn, args, SYNTAX)
    }
    await expectReply(
      conn,
      ['XPENDING', key, 'g', 'IDLE', 'x', '-', '+'],
      NOT_INTEGER,
    )
    for (const target of [key, str, randomKey()]) {
      const pending = ['XPENDING', target, 'g']
      await expectReply(conn, [...pending, 'bad', '+', 'x'], NOT_INTEGER)
      await expectReply(conn, [...pending, 'bad', '+', '1'], INVALID)
      await expectReply(conn, [...pending, '(-', '+', '1'], INVALID)
      await expectReply(conn, [...pending, '-', '(0-0', '1'], BAD_END)
      await expectReply(conn, [...pending, `(${MAX_ID}`, '+', '1'], BAD_START)
    }
    await expectReply(conn, ['XPENDING', key, 'nog', '(-', '+', '1'], INVALID)

    // Tokens after the consumer are ignored.
    await expectReply(
      conn,
      ['XPENDING', key, 'g', '-', '+', '1', 'c', 'extra'],
      EMPTY,
    )
    await expectReply(
      conn,
      ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', key, '>'],
      read(key, '1-1', '2-2'),
    )
    conn.write(commandFrame('XPENDING', key, 'g', '(1-1', '(3', '9', 'c'))
    const reply = (await conn.readRawFrame()).toString()
    const expected = new RegExp(
      `^\\*1\\r\\n\\*4\\r\\n\\$3\\r\\n2-2\\r\\n\\$1\\r\\nc\\r\\n:\\d+\\r\\n:1\\r\\n$`,
    )
    if (!expected.test(reply)) throw new Error(JSON.stringify(reply))
  })

  test('XAUTOCLAIM refuses the same start ids', async () => {
    const conn = await connect()
    const claim = ['XAUTOCLAIM', randomKey(), 'g', 'c', '0']
    await expectReply(conn, [...claim, '(-'], INVALID)
    await expectReply(conn, [...claim, '(+'], INVALID)
    await expectReply(conn, [...claim, `(${MAX_ID}`], BAD_START)
  })

  test('XDEL looks the key up before it reads the ids', async () => {
    const conn = await connect()
    const str = randomKey()
    const key = randomKey()
    await send(conn, ['SET', str, 'x'])
    await addEntries(conn, key, '1-1')

    await expectReply(conn, ['XDEL', randomKey(), 'bad'], ':0\r\n')
    await expectReply(conn, ['XDEL', str, 'bad'], WRONGTYPE)
    await expectReply(conn, ['XDEL', key, '1-1', 'bad'], INVALID)
    await expectReply(conn, ['XRANGE', key, '-', '+'], entries('1-1'))
  })

  describe('XSETID', () => {
    const ARITY = "-ERR wrong number of arguments for 'xsetid' command\r\n"
    const TOP =
      '-ERR The ID specified in XSETID is smaller than the target stream top item\r\n'
    const LENGTH =
      '-ERR The entries_added specified in XSETID is smaller than the target stream length\r\n'
    const BELOW_GIVEN =
      '-ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id\r\n'
    const BELOW_CURRENT =
      '-ERR The ID specified in XSETID is smaller than current max_deleted_entry_id\r\n'
    const modern = (reply: string) => (legacy ? ARITY : reply)

    test('reads its arguments before the key from 7.0', async () => {
      const conn = await connect()
      const missing = randomKey()
      const str = randomKey()
      await send(conn, ['SET', str, 'x'])

      await expectReply(
        conn,
        ['XSETID', missing, 'bad'],
        legacy ? NO_KEY : INVALID,
      )
      await expectReply(
        conn,
        ['XSETID', str, 'bad'],
        legacy ? WRONGTYPE : INVALID,
      )
      await expectReply(conn, ['XSETID', missing, '1-1'], NO_KEY)
      await expectReply(conn, ['XSETID', str, '1-1'], WRONGTYPE)

      for (const key of [missing, str]) {
        for (const [args, reply] of [
          [['bad', 'BOGUS'], INVALID],
          [['1-1', 'BOGUS'], SYNTAX],
          [['1-1', 'ENTRIESADDED'], SYNTAX],
          [['1-1', 'ENTRIESADDED', 'x'], NOT_INTEGER],
          [['1-1', 'MAXDELETEDID', 'bad'], INVALID],
          [['1-1', 'MAXDELETEDID', '9-9'], BELOW_GIVEN],
          [['1-1', 'MAXDELETEDID', '9-9', 'BOGUS'], BELOW_GIVEN],
        ] as const) {
          await expectReply(conn, ['XSETID', key, ...args], modern(reply))
        }
      }
    })

    test('compares with the last entry and the length', async () => {
      const conn = await connect()
      const key = randomKey()
      await addEntries(conn, key, '1-1', '2-2')

      await expectReply(conn, ['XSETID', key, '2-1'], TOP)
      await expectReply(
        conn,
        ['XSETID', key, '5-5', 'ENTRIESADDED', '1'],
        modern(LENGTH),
      )
      await expectReply(
        conn,
        ['XSETID', key, '2-1', 'ENTRIESADDED', '1'],
        modern(TOP),
      )
      await expectReply(conn, ['XSETID', key, '9-9'], OK)
      // Below the last generated id, but not below the last entry.
      await expectReply(conn, ['XSETID', key, '4-4'], OK)
      await expectReply(
        conn,
        ['XSETID', key, '5-5', 'ENTRIESADDED', '2'],
        modern(OK),
      )
    })

    test('compares with the max deleted id from 7.2', async () => {
      const conn = await connect()
      const key = randomKey()
      await addEntries(conn, key, '1-1', '2-2', '3-3')
      await expectReply(conn, ['XDEL', key, '3-3'], ':1\r\n')

      await expectReply(
        conn,
        ['XSETID', key, '2-1'],
        pre72 ? TOP : BELOW_CURRENT,
      )
      await expectReply(
        conn,
        ['XSETID', key, '2-2'],
        pre72 ? OK : BELOW_CURRENT,
      )
      await expectReply(conn, ['XSETID', key, '3-3'], OK)

      await expectReply(conn, ['XDEL', key, '1-1', '2-2'], ':2\r\n')
      await expectReply(
        conn,
        ['XSETID', key, '0-0'],
        pre72 ? OK : BELOW_CURRENT,
      )
      // 0-0 leaves the max deleted id as it is.
      await expectReply(
        conn,
        ['XSETID', key, '3-3', 'MAXDELETEDID', '0-0', 'ENTRIESADDED', '0'],
        modern(OK),
      )
      await expectReply(
        conn,
        ['XSETID', key, '1-1'],
        pre72 ? OK : BELOW_CURRENT,
      )
    })
  })

  describe('blocked clients', () => {
    const REEXECUTED = ' in XREADGROUP with GROUP option'
    const UNBLOCKED = '-UNBLOCKED the stream key no longer exists\r\n'
    const GROUP_GONE =
      '-NOGROUP the consumer group this client was blocked on no longer exists\r\n'

    /** Send `args` on a new connection and wait until it is blocked. */
    async function block(
      conn: RawRedisConnection,
      args: string[],
      resp3 = false,
    ): Promise<RawRedisConnection> {
      const reader = await connect()
      if (resp3) await send(reader, ['HELLO', '3'])
      reader.write(commandFrame('CLIENT', 'ID'))
      const id = (await reader.readRawFrame()).toString().slice(1).trim()
      reader.write(commandFrame(...args))

      const deadline = Date.now() + 5000
      while (Date.now() < deadline) {
        conn.write(commandFrame('CLIENT', 'LIST'))
        const list = (await conn.readRawFrame()).toString().split('\n')
        const info = list.find(line => line.startsWith(`id=${id} `))
        if (info && / flags=\w*b/.test(info)) return reader
      }
      throw new Error(`${args.join(' ')} did not block`)
    }

    async function expectNext(
      reader: RawRedisConnection,
      expected: string,
    ): Promise<void> {
      const reply = (await reader.readRawFrame()).toString()
      if (reply !== expected) {
        throw new Error(
          `expected ${JSON.stringify(expected)}, got ${JSON.stringify(reply)}`,
        )
      }
    }

    async function transaction(
      conn: RawRedisConnection,
      ...commands: string[][]
    ): Promise<void> {
      await send(conn, ['MULTI'])
      for (const command of commands) await send(conn, command)
      await send(conn, ['EXEC'])
    }

    const readGroup = (...keys: string[]) => [
      ...['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0', 'STREAMS'],
      ...keys,
      ...keys.map(() => '>'),
    ]

    type LossCase = {
      name: string
      act: (key: string) => string[][]
      // The 7.0 and the 7.2+ reply; 6.2 stays blocked unless `legacy` is set.
      v70: string
      v72: (key: string) => string
      legacy?: string
    }
    const reexecuted = (key: string) => noGroup(key, REEXECUTED)

    const losses: LossCase[] = [
      {
        name: 'DEL',
        act: key => [['DEL', key]],
        v70: UNBLOCKED,
        v72: reexecuted,
      },
      {
        name: 'RENAME away',
        act: key => [['RENAME', key, `${key}:2`]],
        v70: UNBLOCKED,
        v72: reexecuted,
      },
      {
        name: 'expiry',
        act: key => [['PEXPIRE', key, '20']],
        v70: UNBLOCKED,
        v72: reexecuted,
      },
      {
        name: 'SET',
        act: key => [['SET', key, 'v']],
        v70: UNBLOCKED,
        v72: () => WRONGTYPE,
      },
      {
        name: 'DEL and LPUSH in one transaction',
        act: key => [['MULTI'], ['DEL', key], ['LPUSH', key, 'v'], ['EXEC']],
        v70: UNBLOCKED,
        v72: () => WRONGTYPE,
      },
      {
        name: 'RENAME of a stream without the group over it',
        act: key => [
          ['XADD', `${key}:2`, '1-1', 'a', '1'],
          ['RENAME', `${key}:2`, key],
        ],
        v70: GROUP_GONE,
        v72: reexecuted,
        legacy: GROUP_GONE,
      },
      {
        name: 'XGROUP DESTROY',
        act: key => [['XGROUP', 'DESTROY', key, 'g']],
        v70: GROUP_GONE,
        v72: reexecuted,
        legacy: GROUP_GONE,
      },
      {
        name: 'DEL and XADD in one transaction',
        act: key => [
          ['MULTI'],
          ['DEL', key],
          ['XADD', key, '5-5', 'a', '1'],
          ['EXEC'],
        ],
        v70: GROUP_GONE,
        v72: reexecuted,
        legacy: GROUP_GONE,
      },
    ]

    for (const loss of losses) {
      test(`XREADGROUP after ${loss.name}`, async () => {
        const conn = await connect()
        const key = `{${randomKey()}}`
        await addEntries(conn, key, '1-1')
        await send(conn, ['XGROUP', 'CREATE', key, 'g', '$'])
        const reader = await block(conn, readGroup(key))
        for (const command of loss.act(key)) await send(conn, command)

        if (!legacy) {
          await expectNext(reader, pre72 ? loss.v70 : loss.v72(key))
          return
        }
        if (loss.legacy) {
          await expectNext(reader, loss.legacy)
          return
        }
        // 6.2 keeps waiting, and serves once the stream and group are back.
        await transaction(
          conn,
          ['DEL', key],
          ['XGROUP', 'CREATE', key, 'g', '0', 'MKSTREAM'],
          ['XADD', key, '9-9', 'a', '1'],
        )
        await expectNext(reader, read(key, '9-9'))
      })
    }

    test('XREADGROUP after the loss of its second key', async () => {
      const conn = await connect()
      const key = `{${randomKey()}}`
      const other = `${key}:2`
      for (const k of [key, other]) {
        await send(conn, ['XGROUP', 'CREATE', k, 'g', '$', 'MKSTREAM'])
      }
      const reader = await block(conn, readGroup(key, other))
      await send(conn, ['DEL', other])
      if (legacy) {
        await send(conn, ['XADD', key, '9-9', 'a', '1'])
        await expectNext(reader, read(key, '9-9'))
        return
      }
      await expectNext(reader, pre72 ? UNBLOCKED : reexecuted(other))
    })

    test('a group recreated in the same transaction keeps it blocked', async () => {
      const conn = await connect()
      const key = randomKey()
      await send(conn, ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'])
      const reader = await block(conn, readGroup(key))
      await transaction(
        conn,
        ['DEL', key],
        ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
      )
      await send(conn, ['XADD', key, '9-9', 'a', '1'])
      await expectNext(reader, read(key, '9-9'))
    })

    for (const command of ['XREAD', 'XREADGROUP'] as const) {
      for (const resp3 of [false, true]) {
        test(`${command} woken with nothing left to deliver (RESP${resp3 ? 3 : 2})`, async () => {
          const conn = await connect()
          for (const act of [
            (key: string) =>
              transaction(
                conn,
                ['XADD', key, '2-2', 'a', '1'],
                ['XDEL', key, '2-2'],
              ),
            (key: string) =>
              send(conn, ['XADD', key, 'MAXLEN', '0', '2-2', 'a', '1']),
            (key: string) =>
              send(conn, ['XADD', key, 'MINID', '3', '2-2', 'a', '1']),
          ]) {
            const key = randomKey()
            await addEntries(conn, key, '1-1')
            await send(conn, ['XGROUP', 'CREATE', key, 'g', '$'])
            const reader = await block(
              conn,
              command === 'XREAD'
                ? ['XREAD', 'BLOCK', '0', 'STREAMS', key, '$']
                : readGroup(key),
              resp3,
            )
            await act(key)
            // 7.2+ re-executes the command, finds nothing and blocks again.
            if (!pre72) await send(conn, ['XADD', key, '9-9', 'a', '1'])
            const body = `${bulk(key)}${pre72 ? EMPTY : entries('9-9')}`
            await expectNext(
              reader,
              resp3 ? `%1\r\n${body}` : `*1\r\n*2\r\n${body}`,
            )
          }
        })
      }

      test(`${command} is not woken by XSETID, XDEL, XTRIM or a TTL`, async () => {
        const conn = await connect()
        const key = randomKey()
        await addEntries(conn, key, '1-1', '2-2', '3-3')
        await send(conn, ['XGROUP', 'CREATE', key, 'g', '$'])
        const reader = await block(
          conn,
          command === 'XREAD'
            ? ['XREAD', 'BLOCK', '0', 'STREAMS', key, '$']
            : readGroup(key),
        )
        await expectReply(conn, ['XSETID', key, '8-8'], OK)
        await expectReply(conn, ['XDEL', key, '1-1'], ':1\r\n')
        await expectReply(conn, ['XTRIM', key, 'MAXLEN', '1'], ':1\r\n')
        await expectReply(conn, ['EXPIRE', key, '1000'], ':1\r\n')
        await expectReply(conn, ['PERSIST', key], ':1\r\n')
        await send(conn, ['XADD', key, '9-9', 'a', '1'])
        await expectNext(reader, read(key, '9-9'))
      })

      test(`${command} on two streams written by one transaction`, async () => {
        const conn = await connect()
        const key = `{${randomKey()}}`
        const other = `${key}:2`
        for (const k of [key, other]) {
          await send(conn, ['XGROUP', 'CREATE', k, 'g', '$', 'MKSTREAM'])
        }
        const reader = await block(
          conn,
          command === 'XREAD'
            ? ['XREAD', 'BLOCK', '0', 'STREAMS', key, other, '$', '$']
            : readGroup(key, other),
        )
        await transaction(
          conn,
          ['XADD', other, '2-2', 'a', '1'],
          ['XADD', key, '1-1', 'a', '1'],
        )
        // Before 7.2 the key that was ready first is the whole reply.
        await expectNext(
          reader,
          pre72
            ? read(other, '2-2')
            : `*2\r\n*2\r\n${bulk(key)}${entries('1-1')}*2\r\n${bulk(other)}${entries('2-2')}`,
        )
      })
    }

    test('XREADGROUP with the highest id reads new entries', async () => {
      const conn = await connect()
      const key = randomKey()
      await addEntries(conn, key, '1-1')
      await send(conn, ['XGROUP', 'CREATE', key, 'g', '0'])
      const group = ['XREADGROUP', 'GROUP', 'g', 'c']

      await expectReply(
        conn,
        [...group, 'STREAMS', key, MAX_ID],
        read(key, '1-1'),
      )
      conn.write(commandFrame('XPENDING', key, 'g'))
      const pending = (await conn.readRawFrame()).toString()
      if (!pending.startsWith('*4\r\n:1\r\n')) throw new Error(pending)
      await expectReply(conn, [...group, 'STREAMS', key, MAX_ID], NULL_ARRAY)

      const reader = await block(conn, [
        ...group,
        'BLOCK',
        '0',
        'STREAMS',
        key,
        MAX_ID,
      ])
      await send(conn, ['XADD', key, '2-2', 'a', '1'])
      await expectNext(reader, read(key, '2-2'))
    })
  })
})
