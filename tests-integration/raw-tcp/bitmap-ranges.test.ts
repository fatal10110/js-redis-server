import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * BITPOS and BITCOUNT ranges, BITPOS and BITFIELD argument parsing, and
 * BITFIELD's unsigned `OVERFLOW SAT` (#703). Every row answers the same on
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0, but for the BYTE|BIT unit, which 6.2 does not have.
 */
const testRunner = new TestRunner()
const hasUnit = activeProfile !== 'redis-6.2'

const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_A_BIT = '-ERR The bit argument must be 1 or 0.\r\n'
const FIELD_TYPE =
  '-ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.\r\n'

type Row = [args: string[], reply: string]

describe(`Raw TCP bitmap ranges (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection
  const run = randomKey()
  const key = (name: string) => `bitmap-ranges:${run}:${name}`

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function expectRows(rows: Row[]): Promise<void> {
    for (const [args, reply] of rows) {
      await expectReply(conn, args, reply)
    }
  }

  test('BITPOS finds neither bit in an existing empty string', async () => {
    const empty = key('empty')
    const missing = key('missing')
    await expectRows([
      [['SET', empty, ''], '+OK\r\n'],
      [['BITPOS', empty, '0'], ':-1\r\n'],
      [['BITPOS', empty, '0', '0'], ':-1\r\n'],
      [['BITPOS', empty, '0', '0', '-1'], ':-1\r\n'],
      [['BITPOS', empty, '0', '0', '5'], ':-1\r\n'],
      [['BITPOS', empty, '0', '0', '-1', 'BIT'], hasUnit ? ':-1\r\n' : SYNTAX],
      [['BITPOS', empty, '1'], ':-1\r\n'],
      // The range is still read.
      [['BITPOS', empty, '1', 'a'], NOT_INTEGER],
      [['BITCOUNT', empty], ':0\r\n'],
      [['BITCOUNT', empty, '0', '-1'], ':0\r\n'],
      [['BITCOUNT', empty, 'a', 'b'], NOT_INTEGER],
      // A missing key is endless zero bits.
      [['BITPOS', missing, '0'], ':0\r\n'],
      [['BITPOS', missing, '0', '3'], ':0\r\n'],
      [['BITPOS', missing, '1'], ':-1\r\n'],
    ])
  })

  test('BITPOS clamps a reversed negative range, BITCOUNT refuses it', async () => {
    const s = key('negative')
    conn.write(commandFrame('SET', s, Buffer.from([0xff, 0x00, 0xff])))
    assert.strictEqual((await conn.readRawFrame()).toString(), '+OK\r\n')
    await expectRows([
      // Both indexes clamp to 0: the range is the first byte.
      [['BITPOS', s, '1', '-4', '-9'], ':0\r\n'],
      [['BITPOS', s, '0', '-4', '-9'], ':-1\r\n'],
      [['BITCOUNT', s, '-4', '-9'], ':0\r\n'],
      [['BITPOS', s, '1', '-1', '-2'], ':-1\r\n'],
    ])
  })

  test('BITPOS reads the bit as an integer, then the unit before the end', async () => {
    const s = key('order')
    await expectRows([
      [['SET', s, 'abc'], '+OK\r\n'],
      [['BITPOS', s, 'a'], NOT_INTEGER],
      [['BITPOS', s, '01'], NOT_INTEGER],
      [['BITPOS', key('missing'), 'a'], NOT_INTEGER],
      [['BITPOS', s, '2'], NOT_A_BIT],
      [['BITPOS', s, '-1'], NOT_A_BIT],
      [['BITPOS', s, 'a', '0', '1', '2', '3', '4'], NOT_INTEGER],
      [['BITPOS', s, '1', '0', 'a'], NOT_INTEGER],
      [['BITPOS', s, '1', '0', 'a', 'FOO'], SYNTAX],
      [['BITPOS', s, '1', '0', 'a', 'BIT'], hasUnit ? NOT_INTEGER : SYNTAX],
      // 6.2 refuses the unit before it reads the start.
      [['BITPOS', s, '1', 'a', '0', 'FOO'], hasUnit ? NOT_INTEGER : SYNTAX],
      [['BITPOS', s, '1', '0', '1', 'BIT', '3'], SYNTAX],
    ])
  })

  test('counts and positions match a bit-by-bit scan', async () => {
    const units = hasUnit ? ['', 'BYTE', 'BIT'] : ['']
    // Long runs of equal bytes, with edges inside, before and after them.
    const values = [
      [0x00, 0x00, 0x00, 0x10, 0x00],
      [0xff, 0xff, 0xef, 0xff, 0xff],
      [0xff, 0xff, 0xff],
      [0x00, 0x00],
      [0xa5, 0x3c, 0x00, 0xff, 0x81],
      [0x01],
    ]
    for (const [n, bytes] of values.entries()) {
      const s = key(`scan${n}`)
      const bits = bytes.map(byte => byte.toString(2).padStart(8, '0')).join('')
      conn.write(commandFrame('SET', s, Buffer.from(bytes)))
      await conn.readRawFrame()

      for (const unit of units) {
        const width = unit === 'BIT' ? 1 : 8
        const size = bits.length / width
        const step = unit === 'BIT' ? 3 : 1
        for (let start = 0; start < size; start += step) {
          for (let end = start; end <= size; end += step) {
            const last = Math.min(end, size - 1)
            const slice = bits.slice(start * width, (last + 1) * width)
            const tail = [`${start}`, `${end}`, ...(unit ? [unit] : [])]
            await expectReply(
              conn,
              ['BITCOUNT', s, ...tail],
              `:${slice.replaceAll('0', '').length}\r\n`,
            )
            for (const bit of ['0', '1']) {
              const at = slice.indexOf(bit)
              await expectReply(
                conn,
                ['BITPOS', s, bit, ...tail],
                `:${at === -1 ? -1 : start * width + at}\r\n`,
              )
            }
          }
        }
      }

      for (let start = 0; start < bytes.length; start++) {
        const clear = bits.indexOf('0', start * 8)
        // Without an end the string is zero-padded on the right.
        await expectReply(
          conn,
          ['BITPOS', s, '0', `${start}`],
          `:${clear === -1 ? bits.length : clear}\r\n`,
        )
      }
    }
  })

  test('OVERFLOW SAT stores the maximum for a negative SET on an unsigned field', async () => {
    const field = (name: string, ...ops: string[]) => [
      'BITFIELD',
      key(name),
      'OVERFLOW',
      ...ops,
    ]
    await expectRows([
      [field('u8', 'SAT', 'SET', 'u8', '0', '-1'), '*1\r\n:0\r\n'],
      [['GETRANGE', key('u8'), '0', '-1'], '$1\r\n\ufffd\r\n'],
      [
        field('u16', 'SAT', 'SET', 'u16', '0', '-300', 'GET', 'u16', '0'),
        '*2\r\n:0\r\n:65535\r\n',
      ],
      [
        field('u63', 'SAT', 'SET', 'u63', '0', '-1', 'GET', 'u63', '0'),
        '*2\r\n:0\r\n:9223372036854775807\r\n',
      ],
      // A decrement below zero saturates to 0.
      [
        field('dec', 'SAT', 'SET', 'u8', '0', '5', 'INCRBY', 'u8', '0', '-9'),
        '*2\r\n:0\r\n:0\r\n',
      ],
      [
        field('wrap', 'WRAP', 'SET', 'u8', '0', '-2', 'GET', 'u8', '0'),
        '*2\r\n:0\r\n:254\r\n',
      ],
      [
        field('fail', 'FAIL', 'SET', 'u8', '0', '-1', 'GET', 'u8', '0'),
        '*2\r\n$-1\r\n:0\r\n',
      ],
      [
        field('i8', 'SAT', 'SET', 'i8', '0', '-300', 'GET', 'i8', '0'),
        '*2\r\n:0\r\n:-128\r\n',
      ],
    ])
  })

  test('BITFIELD refuses a type width with a leading zero', async () => {
    await expectRows([
      [['BITFIELD', key('type'), 'GET', 'u08', '0'], FIELD_TYPE],
      [['BITFIELD', key('type'), 'GET', 'i0', '0'], FIELD_TYPE],
      [['BITFIELD', key('type'), 'GET', 'u8', '0'], '*1\r\n:0\r\n'],
    ])
  })
})
