import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * XADD's `<ms>-*` id (#735, #741), the ids XREAD refuses only when it reaches
 * their stream (#782), and the changes that do not wake a blocked XREADGROUP
 * (#741). Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

const INVALID =
  '-ERR Invalid stream ID specified as stream command argument\r\n'
const GROUP_ONLY =
  '-ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const OK = '+OK\r\n'

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`
const read = (key: string, ...ids: string[]) =>
  `*1\r\n*2\r\n${bulk(key)}*${ids.length}\r\n${ids
    .map(id => `*2\r\n${bulk(id)}*2\r\n${bulk('a')}${bulk('1')}`)
    .join('')}`

describe(`stream ids and wakeups (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  let conn: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  const xadd = (key: string, ...args: string[]) => [
    'XADD',
    key,
    ...args,
    'a',
    '1',
  ]

  test('XADD takes <ms>-* from 7.0', async () => {
    const key = randomKey()
    const added = (id: string) => (legacy ? INVALID : bulk(id))
    await expectReply(conn, xadd(randomKey(), '0-*'), added('0-1'))
    await expectReply(conn, xadd(key, '5-*'), added('5-0'))
    await expectReply(conn, xadd(key, '5-*'), added('5-1'))
    await expectReply(conn, xadd(key, '+6-*'), added('6-0'))
    await expectReply(conn, xadd(key, 'x-*'), INVALID)

    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, xadd(key, '7-*'), '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${added('7-0')}`)
    await expectReply(
      conn,
      [
        'EVAL',
        "return redis.pcall('XADD', KEYS[1], '8-*', 'a', '1')",
        '1',
        key,
      ],
      added('8-0'),
    )
  })

  test('XADD refuses <ms>-* on 6.2 before it looks the key up', async () => {
    const str = randomKey()
    await expectReply(conn, ['SET', str, 'x'], OK)
    await expectReply(conn, xadd(str, '5-*'), legacy ? INVALID : WRONGTYPE)
    await expectReply(
      conn,
      xadd(randomKey(), 'NOMKSTREAM', '5-*'),
      legacy ? INVALID : '$-1\r\n',
    )
  })

  test('XADD <ms>-* obeys the 127-byte limit of an id', async () => {
    const key = randomKey()
    await expectReply(conn, xadd(key, `${'2'.padStart(126, '0')}-*`), INVALID)
    await expectReply(
      conn,
      xadd(key, `${'2'.padStart(125, '0')}-*`),
      legacy ? INVALID : bulk('2-0'),
    )
  })

  test('XREAD checks each stream before its id', async () => {
    const stream = randomKey()
    const missing = randomKey()
    const str = randomKey()
    await expectReply(conn, xadd(stream, '1-1'), bulk('1-1'))
    await expectReply(conn, ['SET', str, 'x'], OK)

    const cases: [keys: string[], ids: string[], reply: string][] = [
      [[stream], ['bad'], INVALID],
      [[stream], ['>'], GROUP_ONLY],
      [[str, missing], ['bad', '0'], WRONGTYPE],
      [[str], ['>'], WRONGTYPE],
      [[missing, str], ['0', 'bad'], WRONGTYPE],
      [[stream, str], ['bad', '0'], INVALID],
      [[stream, str], ['>', '0'], GROUP_ONLY],
      [[stream, missing], ['>', 'bad'], GROUP_ONLY],
    ]
    for (const [keys, ids, reply] of cases) {
      await expectReply(conn, ['XREAD', 'STREAMS', ...keys, ...ids], reply)
    }

    await expectReply(conn, ['MULTI'], OK)
    for (const id of ['bad', '>']) {
      await expectReply(conn, ['XREAD', 'STREAMS', stream, id], '+QUEUED\r\n')
    }
    await expectReply(conn, ['EXEC'], `*2\r\n${INVALID}${GROUP_ONLY}`)
  })

  describe('a blocked XREADGROUP with entries past its group', () => {
    /**
     * Block a reader of group `g`, then move the group back to 0 (which wakes
     * nobody), so that any wake would serve 1-1, 2-2 and 3-3.
     */
    async function blockBehind(key: string): Promise<RawRedisConnection> {
      for (const id of ['1-1', '2-2', '3-3']) {
        await expectReply(conn, xadd(key, id), bulk(id))
      }
      await expectReply(conn, ['XGROUP', 'CREATE', key, 'g', '$'], OK)

      const reader = await RawRedisConnection.connect('127.0.0.1', port)
      reader.write(commandFrame('CLIENT', 'ID'))
      const id = (await reader.readRawFrame()).toString().slice(1).trim()
      reader.write(
        commandFrame(
          ...['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0'],
          ...['STREAMS', key, '>'],
        ),
      )
      const deadline = Date.now() + 5000
      for (;;) {
        conn.write(commandFrame('CLIENT', 'LIST'))
        const list = (await conn.readRawFrame()).toString().split('\n')
        const info = list.find(line => line.startsWith(`id=${id} `))
        if (info && / flags=\w*b/.test(info)) break
        assert.ok(Date.now() < deadline, 'XREADGROUP did not block')
      }
      await expectReply(conn, ['XGROUP', 'SETID', key, 'g', '0'], OK)
      return reader
    }

    const quiet: {
      name: string
      act: (key: string) => string[][]
      left: string[]
    }[] = [
      {
        name: 'XDEL',
        act: key => [['XDEL', key, '1-1']],
        left: ['2-2', '3-3'],
      },
      {
        name: 'XTRIM',
        act: key => [['XTRIM', key, 'MAXLEN', '2']],
        left: ['2-2', '3-3'],
      },
      {
        name: 'EXPIRE and PERSIST',
        act: key => [
          ['EXPIRE', key, '1000'],
          ['PERSIST', key],
        ],
        left: ['1-1', '2-2', '3-3'],
      },
      {
        name: 'XDEL in a transaction and a script',
        act: key => [
          ['MULTI'],
          ['XDEL', key, '1-1'],
          ['EXEC'],
          ['EVAL', "return redis.call('XDEL', KEYS[1], '2-2')", '1', key],
        ],
        left: ['3-3'],
      },
    ]
    for (const { name, act, left } of quiet) {
      test(`is not woken by ${name}`, async () => {
        const key = randomKey()
        const reader = await blockBehind(key)
        try {
          for (const command of act(key)) await send(conn, command)
          // A reader woken before this would not have 9-9 in its reply.
          await expectReply(conn, xadd(key, '9-9'), bulk('9-9'))
          assert.strictEqual(
            (await reader.readRawFrame()).toString(),
            read(key, ...left, '9-9'),
          )
        } finally {
          reader.close()
        }
      })
    }

    test('is woken by XGROUP DESTROY of another group', async () => {
      const key = randomKey()
      const reader = await blockBehind(key)
      try {
        await expectReply(conn, ['XGROUP', 'CREATE', key, 'other', '0'], OK)
        await expectReply(conn, ['XGROUP', 'DESTROY', key, 'other'], ':1\r\n')
        assert.strictEqual(
          (await reader.readRawFrame()).toString(),
          read(key, '1-1', '2-2', '3-3'),
        )
      } finally {
        reader.close()
      }
    })
  })
})
