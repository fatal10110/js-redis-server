import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// #961: Valkey 8.1's `import-mode`, in which the server expires nothing itself
// and a CLIENT IMPORT-SOURCE client sees expired keys. Probed on redis-server
// 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0.
// The mode is the whole server's: it is `no` again after each suite.

const testRunner = new TestRunner()
const hasImportMode = activeProfile === 'valkey-9.0'

const OK = '+OK\r\n'
const NIL = '$-1\r\n'
const NOT_IMPORTING = '-ERR Server is not in import mode\r\n'
const int = (value: number) => `:${value}\r\n`
const bulk = (value: string) => `$${value.length}\r\n${value}\r\n`
const list = (...items: string[]) => `*${items.length}\r\n${items.join('')}`

/** A command, whose words starting with `_` are keys, and its reply. */
type Row = readonly [command: string, reply: string]

describe(`import-mode (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  /** The CLIENT IMPORT-SOURCE connection. */
  let source: RawRedisConnection
  let other: RawRedisConnection
  let subscriber: RawRedisConnection
  let port = 0
  let prefix = ''

  before(async () => {
    port = await testRunner.setupRawStandalone()
    source = await RawRedisConnection.connect('127.0.0.1', port)
    other = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    source.close()
    other.close()
    subscriber.close()
    await testRunner.cleanup()
  })

  beforeEach(() => {
    prefix = randomKey()
  })

  async function send(
    connection: RawRedisConnection,
    command: string,
  ): Promise<string> {
    const args = command
      .split(' ')
      .map(word => (word.startsWith('_') ? prefix + word.slice(1) : word))
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  async function assertRows(
    connection: RawRedisConnection,
    rows: readonly Row[],
  ): Promise<void> {
    for (const [command, reply] of rows) {
      assert.strictEqual(await send(connection, command), reply, command)
    }
  }

  if (!hasImportMode) {
    test('is an unknown parameter', async () => {
      assert.strictEqual(await send(other, 'CONFIG GET import-mode'), '*0\r\n')
      assert.strictEqual(
        await send(other, 'CONFIG SET import-mode yes'),
        activeProfile === 'redis-6.2'
          ? '-ERR Unsupported CONFIG parameter: import-mode\r\n'
          : "-ERR Unknown option or number of arguments for CONFIG SET - 'import-mode'\r\n",
      )
    })
    return
  }

  async function flagsOf(connection: RawRedisConnection): Promise<string> {
    const info = await send(connection, 'CLIENT INFO')
    return / flags=(\S*) /.exec(info)![1]
  }

  describe('the config and CLIENT IMPORT-SOURCE', () => {
    after(async () => {
      await send(other, 'CONFIG SET import-mode no')
      await send(source, 'CLIENT IMPORT-SOURCE OFF')
    })

    test('CONFIG GET and SET', async () => {
      const refused =
        "-ERR CONFIG SET failed (possibly related to argument 'import-mode') - argument must be 'yes' or 'no'\r\n"
      const is = (value: string) => list(bulk('import-mode'), bulk(value))
      await assertRows(other, [
        ['CONFIG GET import-mode', is('no')],
        ['CONFIG SET import-mode maybe', refused],
        ['CONFIG SET import-mode 1', refused],
        ['CONFIG SET import-mode YES', OK],
        ['CONFIG GET import-*', is('yes')],
        ['CONFIG SET import-mode no', OK],
        ['CONFIG GET import-mode', is('no')],
      ])
    })

    test('the client is an import source until it says OFF', async () => {
      await send(other, 'CONFIG SET import-mode yes')
      await assertRows(source, [
        ['CLIENT IMPORT-SOURCE maybe', '-ERR syntax error\r\n'],
        ['CLIENT IMPORT-SOURCE on', OK],
      ])
      assert.strictEqual(await flagsOf(source), 'I')
      assert.strictEqual(await flagsOf(other), 'N')

      assert.strictEqual(await send(source, 'RESET'), '+RESET\r\n')
      assert.strictEqual(await flagsOf(source), 'I')

      await send(other, 'CONFIG SET import-mode no')
      assert.strictEqual(await flagsOf(source), 'I')
      await assertRows(source, [
        ['CLIENT IMPORT-SOURCE maybe', NOT_IMPORTING],
        ['CLIENT IMPORT-SOURCE ON', NOT_IMPORTING],
        ['CLIENT IMPORT-SOURCE off', OK],
      ])
      assert.strictEqual(await flagsOf(source), 'N')
    })

    test('runs in MULTI', async () => {
      await send(other, 'CONFIG SET import-mode yes')
      await assertRows(source, [
        ['MULTI', OK],
        ['CLIENT IMPORT-SOURCE OFF', '+QUEUED\r\n'],
        ['CLIENT IMPORT-SOURCE ON', '+QUEUED\r\n'],
        ['EXEC', list(OK, OK)],
      ])
      assert.strictEqual(await flagsOf(source), 'I')
    })
  })

  describe('expired keys', () => {
    before(async () => {
      await assertRows(other, [
        ['CONFIG SET import-mode yes', OK],
        ['CONFIG SET notify-keyspace-events EA', OK],
      ])
      assert.strictEqual(await send(source, 'CLIENT IMPORT-SOURCE ON'), OK)
      subscriber.write(commandFrame('PSUBSCRIBE', '__keyevent@0__:*'))
      await subscriber.readFrame()
    })

    after(async () => {
      other.write(commandFrame('CONFIG', 'SET', 'notify-keyspace-events', ''))
      await other.readRawFrame()
      await send(other, 'CONFIG SET import-mode no')
    })

    /** The events of this test's keys published since the last call. */
    async function events(): Promise<string[]> {
      const sentinel = randomKey()
      other.write(commandFrame('PUBLISH', '__keyevent@0__:done', sentinel))
      await other.readRawFrame()
      const seen: string[] = []
      for (;;) {
        const frame = (await subscriber.readFrame()) as RespWireValue[]
        const key = respText(frame[3])
        if (key === sentinel) return seen
        const name = respText(frame[2]).replace('__keyevent@0__:', '')
        if (key.startsWith(prefix)) {
          seen.push(`${name} ${key.slice(prefix.length)}`)
        }
      }
    }

    /** Runs the commands, then forgets their events. */
    async function setUp(...commands: string[]): Promise<void> {
      for (const command of commands) {
        assert.doesNotMatch(await send(other, command), /^-/, command)
      }
      await events()
    }

    test('stay, and only the import source sees them', async () => {
      await setUp(
        'SET _k v PXAT 1',
        'SADD _s a',
        'PEXPIREAT _s 1',
        'SET _ttl v PX 20',
      )
      await eventually(async () => {
        assert.strictEqual(await send(other, 'GET _ttl'), NIL)
      })

      const script = 'return(redis.call("get",KEYS[1]))'
      await assertRows(other, [
        ['GET _k', NIL],
        ['EXISTS _k _s', int(0)],
        ['PTTL _k', int(-2)],
        ['PEXPIRETIME _k', int(-2)],
        ['TYPE _k', '+none\r\n'],
        ['OBJECT ENCODING _k', NIL],
        ['SMEMBERS _s', list()],
        ['TOUCH _k', int(0)],
        [`KEYS ${prefix}*`, list()],
        [`EVAL ${script} 1 _k`, NIL],
      ])
      await assertRows(source, [
        ['GET _k', bulk('v')],
        ['GET _ttl', bulk('v')],
        ['EXISTS _k _s', int(2)],
        ['TTL _k', int(0)],
        ['PTTL _k', int(0)],
        ['PEXPIRETIME _k', int(1)],
        ['TYPE _k', '+string\r\n'],
        ['OBJECT ENCODING _k', bulk('embstr')],
        ['SMEMBERS _s', list(bulk('a'))],
        ['TOUCH _k', int(1)],
        [`EVAL ${script} 1 _k`, bulk('v')],
        ['CLIENT IMPORT-SOURCE OFF', OK],
        ['GET _k', NIL],
        ['CLIENT IMPORT-SOURCE ON', OK],
        ['GET _k', bulk('v')],
      ])
      assert.deepStrictEqual(await events(), [])
    })

    test('another client removes one that it writes to', async () => {
      await setUp(
        ...['set', 'n', 'x', 'y', 'z', 'del', 'getdel'].map(
          key => `SET _${key} 1 PXAT 1`,
        ),
        'RPUSH _l a',
        'PEXPIREAT _l 1',
      )
      await assertRows(other, [
        ['SET _set 2 NX', OK],
        ['PTTL _set', int(-1)],
        ['INCRBY _n 5', int(5)],
        ['EXPIRE _x 100', int(0)],
        ['RENAME _y _y2', '-ERR no such key\r\n'],
        ['PERSIST _z', int(0)],
        ['LPUSH _l b', int(1)],
        // Neither looks the key up for writing.
        ['DEL _del', int(1)],
        ['GETDEL _getdel', NIL],
      ])
      assert.deepStrictEqual(await events(), [
        'expired set',
        'set set',
        'expired n',
        'incrby n',
        'expired x',
        'expired y',
        'expired z',
        'expired l',
        'lpush l',
        'del del',
        'del getdel',
      ])
    })

    test('another client keeps the ones it only reads to write', async () => {
      await setUp(
        'SET _k v PXAT 1',
        'SADD _s a',
        'PEXPIREAT _s 1',
        'SET _old v PXAT 1',
      )
      await assertRows(other, [
        ['GETEX _k PERSIST', NIL],
        ['COPY _k _copy', int(0)],
        ['SUNIONSTORE _store _s', int(0)],
        ['BITOP NOT _bits _k', int(0)],
        // The key a write replaces is looked up for writing.
        ['GETSET _old w', NIL],
      ])
      await assertRows(source, [
        ['EXISTS _k _s', int(2)],
        ['EXISTS _copy _store _bits', int(0)],
      ])
      assert.deepStrictEqual(await events(), ['expired old', 'set old'])
    })

    test('the import source writes to them as they are', async () => {
      await setUp(
        'SET _k v PXAT 1',
        'SET _n 1 PXAT 1',
        'SADD _s a',
        'PEXPIREAT _s 1',
        'SET _x v PXAT 1',
        'SET _d v PXAT 1',
      )
      await assertRows(source, [
        ['APPEND _k x', int(2)],
        ['PTTL _k', int(0)],
        ['PERSIST _k', int(1)],
        ['INCR _n', int(2)],
        ['SADD _s b', int(1)],
        ['SCARD _s', int(2)],
        ['EXPIRE _x 100', int(1)],
        ['SET _d w NX', NIL],
        ['DEL _d', int(1)],
      ])
      await assertRows(other, [
        ['GET _k', bulk('vx')],
        ['GET _n', NIL],
        ['GET _x', bulk('v')],
      ])
      assert.deepStrictEqual(await events(), [
        'append k',
        'persist k',
        'incrby n',
        'sadd s',
        'expire x',
        'del d',
      ])
    })

    test('a deadline already past is stored', async () => {
      await setUp('SET _a v', 'SET _b v', 'SET _c v', 'SET _dump v')
      other.write(commandFrame('DUMP', `${prefix}dump`))
      const dump = await other.readRawFrame()
      const payload = dump.subarray(dump.indexOf('\r\n') + 2, -2)

      await assertRows(other, [
        ['EXPIRE _a -1', int(1)],
        ['PEXPIREAT _b 1', int(1)],
        ['GETEX _c PXAT 1', bulk('v')],
        ['SET _d v EXAT 1', OK],
      ])
      other.write(commandFrame('RESTORE', `${prefix}e`, '1', payload, 'ABSTTL'))
      assert.strictEqual((await other.readRawFrame()).toString(), OK)

      assert.strictEqual(await send(other, 'EXISTS _a _b _c _d _e'), int(0))
      assert.strictEqual(await send(source, 'EXISTS _a _b _c _d _e'), int(5))
      assert.deepStrictEqual(await events(), [
        'expire a',
        'expire b',
        'expire c',
        'set d',
        'expire d',
        'restore e',
      ])
    })

    // HINCRBY by another client on an expired field is in
    // tests/import-mode.test.ts: valkey-server 9.0.0 then crashes once the mode
    // is off (`hashTypeHasVolatileFields(o)` at expire.c:168).
    test('hash fields', async () => {
      await setUp('HSET _h f 1 g 2', 'HSET _n f 1')
      await assertRows(other, [
        ['HPEXPIREAT _h 1 FIELDS 1 f', list(int(1))],
        ['HGETEX _n PXAT 1 FIELDS 1 f', list(bulk('1'))],
        ['HSETEX _new PXAT 1 FIELDS 1 f v', int(1)],

        ['HGET _h f', NIL],
        ['HEXISTS _h f', int(0)],
        ['HPTTL _h FIELDS 1 f', list(int(-2))],
        ['HGETALL _h', list(bulk('g'), bulk('2'))],
        ['HLEN _h', int(2)],
        ['HGET _new f', NIL],
        ['HLEN _new', int(1)],
        ['HRANDFIELD _n 5', list()],
        ['HDEL _h f', int(0)],
        ['COPY _h _copy', int(1)],
        ['HLEN _copy', int(1)],
      ])
      await assertRows(source, [
        ['HGET _h f', bulk('1')],
        ['HEXISTS _h f', int(1)],
        ['HPTTL _h FIELDS 1 f', list(int(0))],
        ['HGETALL _n', list(bulk('f'), bulk('1'))],
        ['HGET _new f', bulk('v')],
        ['HSETNX _h f 9', int(0)],
        // A random draw never picks it.
        ['HRANDFIELD _n 5', list(bulk('f'))],
        ['HRANDFIELD _n 1', list()],
        ['HINCRBY _h f 4', int(5)],
        ['HPTTL _h FIELDS 1 f', list(int(0))],
        // Set anew, whoever does it.
        ['HSET _h f 7', int(1)],
        ['HPTTL _h FIELDS 1 f', list(int(-1))],
      ])
      assert.deepStrictEqual(await events(), [
        'hexpire h',
        'hexpire n',
        'hset new',
        'hexpire new',
        'copy_to copy',
        'hincrby h',
        'hset h',
      ])
    })

    test('WATCH finds a key expired, but not for the import source', async () => {
      for (const [connection, reply] of [
        [other, '*-1\r\n'],
        [source, list('+PONG\r\n')],
      ] as const) {
        await send(connection, 'SET _w v PX 20')
        await send(connection, 'WATCH _w')
        await eventually(async () => {
          assert.strictEqual(await send(other, 'GET _w'), NIL)
        })
        await assertRows(connection, [
          ['MULTI', OK],
          ['PING', '+QUEUED\r\n'],
          ['EXEC', reply],
        ])
      }
    })

    describe('a blocked client', () => {
      /** Another import source. */
      let sender: RawRedisConnection
      let id = ''

      before(async () => {
        sender = await RawRedisConnection.connect('127.0.0.1', port)
        assert.strictEqual(await send(sender, 'CLIENT IMPORT-SOURCE ON'), OK)
        id = (await send(source, 'CLIENT ID')).slice(1, -2)
      })

      after(() => sender.close())

      /** Waits until the import source is blocked. */
      async function blocked(): Promise<void> {
        await eventually(async () => {
          assert.match(await send(other, `CLIENT LIST ID ${id}`), / flags=\w*b/)
        })
      }

      /** Stores `_k` by `command`, past its deadline for whoever it wakes. */
      async function storeExpired(
        connection: RawRedisConnection,
        command: string,
      ): Promise<void> {
        await blocked()
        await assertRows(connection, [
          ['MULTI', OK],
          [command, '+QUEUED\r\n'],
          ['PEXPIREAT _k 1', '+QUEUED\r\n'],
        ])
        assert.match(await send(connection, 'EXEC'), /^\*2\r\n(?!-).*:1\r\n$/s)
      }

      // The ready key is looked up for the client that stored it, not for the
      // one it would be served to.
      for (const [command, store, storeNew] of [
        ['BLPOP _k 5', 'RPUSH _k old', 'RPUSH _k new'],
        ['BLMOVE _k _to LEFT LEFT 5', 'RPUSH _k old', 'RPUSH _k new'],
        ['BZPOPMIN _k 5', 'ZADD _k 1 old', 'ZADD _k 1 new'],
        [
          'XREAD BLOCK 5000 STREAMS _k 0',
          'XADD _k 1-1 old v',
          'XADD _k 1-1 new v',
        ],
      ] as const) {
        const name = command.split(' ')[0]

        test(`${name} is not served an expired key of another client`, async () => {
          const reply = send(source, command)
          await storeExpired(other, store)
          assert.strictEqual(await send(sender, 'EXISTS _k'), int(1))
          // Removes the expired key, so this one is alone in the new key.
          assert.doesNotMatch(await send(other, storeNew), /^-/)
          assert.match(await reply, /^(?!.*old).*new/s)
        })

        test(`${name} is served an expired key of an import source`, async () => {
          const reply = send(source, command)
          await storeExpired(sender, store)
          assert.match(await reply, /old/)
        })
      }

      test('SWAPDB counts as the client that sent it', async () => {
        for (const [connection, isServed] of [
          [other, false],
          [sender, true],
        ] as const) {
          await assertRows(sender, [
            ['RPUSH _s old', int(1)],
            ['PEXPIREAT _s 1', int(1)],
            ['COPY _s _k DB 9', int(1)],
            ['DEL _s', int(1)],
          ])
          const reply = send(source, 'BLPOP _k 5')
          await blocked()
          await assertRows(connection, [['SWAPDB 0 9', OK]])
          await assertRows(sender, [['EXISTS _k', int(isServed ? 0 : 1)]])
          if (!isServed) await send(other, 'RPUSH _k new')
          assert.match(await reply, isServed ? /old/ : /new/)
          await assertRows(other, [['SWAPDB 0 9', OK]])
        }
      })
    })

    test('go once the mode is off', async () => {
      await setUp('SET _k v PXAT 1', 'HSETEX _h PXAT 1 FIELDS 1 f v')
      await send(other, 'CONFIG SET import-mode no')
      try {
        const seen: string[] = []
        await eventually(async () => {
          seen.push(...(await events()))
          assert.deepStrictEqual([...seen].sort(), [
            'del h',
            'expired k',
            'hexpired h',
          ])
        })
        assert.strictEqual(await send(source, 'EXISTS _k _h'), int(0))
      } finally {
        await send(other, 'CONFIG SET import-mode yes')
      }
    })
  })
})
