import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  decodeRedisValue,
  type DecodeRedisValueOptions,
} from '../src/core/decode-redis-value'
import {
  luaReplyToRedisValue,
  redisValueToLuaReply,
} from '../src/core/lua-runtime'
import { RedisValue } from '../src/core/redis-value'

/** Reply text that is not UTF-8, or not a number, keeps its bytes (#717). */
describe('reply bytes', () => {
  const raw = Buffer.from('x\xe9', 'latin1')
  const rawFormat = Buffer.from('\xe9\xe9\xe9', 'latin1')

  test('text that survives as a string is a plain string value', () => {
    assert.deepStrictEqual(
      luaReplyToRedisValue({ ok: Buffer.from('OK é') }),
      RedisValue.simpleString('OK é'),
    )
    assert.deepStrictEqual(
      luaReplyToRedisValue({ big_number: Buffer.from('-12') }),
      RedisValue.bigNumber(-12n),
    )
    assert.deepStrictEqual(
      RedisValue.verbatim(Buffer.from('txt'), raw),
      RedisValue.verbatim('txt', raw),
    )
  })

  test('raw bytes make the round trip through a script', () => {
    for (const reply of [
      { ok: raw },
      { big_number: raw },
      { big_number: Buffer.from('007') },
      { verbatim_string: { format: rawFormat, string: raw } },
    ]) {
      assert.deepStrictEqual(
        redisValueToLuaReply(luaReplyToRedisValue(reply), 3),
        reply,
      )
    }
    assert.deepStrictEqual(
      redisValueToLuaReply(RedisValue.bigNumber(Buffer.from('007')), 2),
      Buffer.from('007'),
    )
  })

  test('a big number that is not one decodes as node-redis reads it', () => {
    const client: Omit<DecodeRedisValueOptions, 'version'> = {
      narrowBigInt: 'always',
      pushShape: 'items',
      error: text => new Error(text),
    }
    // Captured from node-redis at RESP3 against Redis 8.0.
    for (const [text, resp3] of [
      ['12abc', 17451n],
      ['', 0n],
      ['007', 7n],
      ['+5', 5n],
      ['-5x', -122n],
      ['-', 0n],
      ['a b', 4790n],
      ['é', 1591n],
    ] as const) {
      const value = RedisValue.bigNumber(Buffer.from(text))
      assert.strictEqual(
        decodeRedisValue(value, { ...client, version: 3 }),
        resp3,
      )
      assert.strictEqual(
        decodeRedisValue(value, { ...client, version: 2 }),
        text,
      )
    }
  })
})
