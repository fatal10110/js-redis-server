import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { commandFrame } from '../utils'
import { legacy } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'

/**
 * The status, big number and verbatim replies a script builds carry the bytes
 * it gave them: no UTF-8 round trip, no number validation (#717). Redis 6.2
 * has no big number / verbatim conversion: both tables are an empty array
 * (`script.big-number-verbatim-returns`).
 */
const testRunner = new TestRunner()

const OK = 'return {ok=ARGV[1]}'
const STATUS = 'return redis.status_reply(ARGV[1])'
const BIG = 'return {big_number=ARGV[1]}'
const FORMAT = "return {verbatim_string={format=ARGV[1],string='hi'}}"
const STRING = "return {verbatim_string={format='txt',string=ARGV[1]}}"

/** Script, its argument, the RESP2 and the RESP3 reply, in latin1. */
const CASES: [string, string, string, string][] = [
  [OK, 'x\xe9\xffy', '+x\xe9\xffy\r\n', '+x\xe9\xffy\r\n'],
  [OK, 'a\r\nb', '+a  b\r\n', '+a  b\r\n'],
  [OK, 'a\0b\xe9', '+a\r\n', '+a\r\n'],
  [OK, 'plain', '+plain\r\n', '+plain\r\n'],
  [STATUS, 'x\xe9', '+x\xe9\r\n', '+x\xe9\r\n'],
  [BIG, '-123', big2('-123'), big3('-123')],
  [BIG, '12abc', big2('12abc'), big3('12abc')],
  [BIG, '', big2(''), big3('')],
  [BIG, '007', big2('007'), big3('007')],
  [BIG, '+5', big2('+5'), big3('+5')],
  [BIG, '1\x002', big2('1\x002'), big3('1\x002')],
  [BIG, 'a\r\nb\xe9', big2('a  b\xe9'), big3('a  b\xe9')],
  [FORMAT, '\xe9\xe9\xe9', big2('hi'), verbatim('\xe9\xe9\xe9:hi')],
  [FORMAT, '\xc3\xa9', big2('hi'), verbatim('\xc3\xa9 :hi')],
  [FORMAT, 'ab', big2('hi'), verbatim('ab :hi')],
  [STRING, 'a\xe9b', big2('a\xe9b'), verbatim('txt:a\xe9b')],
]

function big2(text: string): string {
  return legacy ? '*0\r\n' : `$${text.length}\r\n${text}\r\n`
}

function big3(text: string): string {
  return legacy ? '*0\r\n' : `(${text}\r\n`
}

function verbatim(payload: string): string {
  return legacy ? '*0\r\n' : `=${payload.length}\r\n${payload}\r\n`
}

describe(`Lua reply bytes (${testRunner.getBackendName()})`, () => {
  let port: number

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  for (const version of [2, 3] as const) {
    describe(`RESP${version}`, () => {
      let connection: RawRedisConnection

      before(async () => {
        connection = await RawRedisConnection.connect('127.0.0.1', port)
        await send('HELLO', String(version))
      })

      after(() => connection.close())

      async function send(...args: (string | Buffer)[]): Promise<string> {
        connection.write(commandFrame(...args))
        return (await connection.readRawFrame()).toString('latin1')
      }

      for (const [script, arg, resp2, resp3] of CASES) {
        const expected = version === 2 ? resp2 : resp3
        const argument = Buffer.from(arg, 'latin1')

        test(`${script} with ${JSON.stringify(arg)}`, async () => {
          assert.strictEqual(
            await send('EVAL', script, '0', argument),
            expected,
          )
        })

        test(`${script} with ${JSON.stringify(arg)} in EXEC`, async () => {
          assert.strictEqual(await send('MULTI'), '+OK\r\n')
          assert.strictEqual(
            await send('EVAL', script, '0', argument),
            '+QUEUED\r\n',
          )
          assert.strictEqual(await send('EXEC'), `*1\r\n${expected}`)
        })
      }

      test('nested in an array, after redis.setresp(3)', async () => {
        const big = version === 2 ? big2('-5x') : big3('-5x')
        assert.strictEqual(
          await send(
            'EVAL',
            "redis.setresp(3); return {1,{big_number='-5x'},{ok=ARGV[1]}}",
            '0',
            Buffer.from([0xff]),
          ),
          `*3\r\n:1\r\n${big}+\xff\r\n`,
        )
      })
    })
  }
})
