import { describe, test } from 'node:test'
import assert from 'node:assert'
import { parseCommandArgs, t } from '../../src/core/command-schema'
import {
  INT64_MAX,
  INT64_MIN,
  addInt64,
  clampInt64,
  exactInt64,
  parseInt64,
} from '../../src/core/int64'
import {
  clampRandomCount,
  keyTtlSeconds,
  parseRandomCount,
  repeatedPicks,
  roundToSeconds,
  ttlMilliseconds,
} from '../../src/commands/helpers'

const PAST_SAFE = 9007199254740993n

describe('int64 arguments (#704)', () => {
  test('parseInt64 follows string2ll', () => {
    assert.strictEqual(parseInt64('0'), 0n)
    assert.strictEqual(parseInt64('9007199254740993'), PAST_SAFE)
    assert.strictEqual(parseInt64('9223372036854775807'), INT64_MAX)
    assert.strictEqual(parseInt64('-9223372036854775808'), INT64_MIN)
    for (const raw of [
      '9223372036854775808',
      '-9223372036854775809',
      '-0',
      '+1',
      '01',
      ' 1',
      '1\n',
      '1.0',
      '1e2',
      '0x1',
      '',
    ]) {
      assert.strictEqual(parseInt64(raw), undefined, JSON.stringify(raw))
    }
  })

  test('clampInt64 stops at the safe integer range', () => {
    assert.strictEqual(clampInt64(-5n), -5)
    assert.strictEqual(clampInt64(INT64_MAX), Number.MAX_SAFE_INTEGER)
    assert.strictEqual(clampInt64(INT64_MIN), Number.MIN_SAFE_INTEGER)
  })

  test('exactInt64 is a number while that is exact', () => {
    assert.strictEqual(exactInt64(9007199254740991n), 9007199254740991)
    assert.strictEqual(exactInt64(-9007199254740991n), -9007199254740991)
    assert.strictEqual(exactInt64(PAST_SAFE), PAST_SAFE)
  })

  test('addInt64 crosses the safe range exactly and wraps past an int64', () => {
    assert.strictEqual(addInt64(1, 1), 2)
    assert.strictEqual(addInt64(9007199254740991, 1), 9007199254740992n)
    assert.strictEqual(addInt64(9007199254740992n, -1), 9007199254740991)
    assert.strictEqual(addInt64(INT64_MAX, 1), INT64_MIN)
  })

  test('t.clampedInteger takes any int64, t.bigInteger keeps it exact', () => {
    const parse = <T>(schema: Parameters<typeof parseCommandArgs<T>>[0]) =>
      parseCommandArgs(schema, [Buffer.from('9223372036854775807')], 'x')
    assert.strictEqual(parse(t.clampedInteger()), Number.MAX_SAFE_INTEGER)
    assert.strictEqual(parse(t.bigInteger()), INT64_MAX)
    for (const schema of [t.clampedInteger(), t.bigInteger()]) {
      assert.throws(
        () =>
          parseCommandArgs<number | bigint>(
            schema,
            [Buffer.from('9223372036854775808')],
            'x',
          ),
        { message: 'value is not an integer or out of range' },
      )
    }
  })

  test('TTL arithmetic stays exact past the safe range', () => {
    const now = 1_700_000_000_000
    const deadline = exactInt64(99999999999999000n + BigInt(now))
    assert.strictEqual(ttlMilliseconds(deadline, now), 99999999999999000n)
    assert.strictEqual(keyTtlSeconds(deadline, now), 99999999999999)
    assert.strictEqual(keyTtlSeconds(now - 1, now), 0)
    assert.strictEqual(roundToSeconds(INT64_MAX), 9223372036854776n)
  })

  test('random counts refuse what a reply cannot hold', () => {
    const count = (raw: string, pairs = false) =>
      clampRandomCount(parseRandomCount(Buffer.from(raw)), pairs)
    const outOfRange = { message: 'value is out of range' }

    assert.strictEqual(count('-3'), -3)
    assert.strictEqual(count('4611686018427387903', true), 2 ** 53 - 1)
    assert.throws(() => count('4611686018427387904', true), outOfRange)
    assert.throws(() => count('-9223372036854775808'), {
      message:
        'value is out of range, value must between -9223372036854775807 and 9223372036854775807',
    })

    assert.strictEqual(repeatedPicks(-3), 3)
    // Real Redis streams this many members; the mock refuses to hang on it.
    assert.throws(
      () => repeatedPicks(count('-9223372036854775807')),
      outOfRange,
    )
  })
})
