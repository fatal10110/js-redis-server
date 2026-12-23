import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from '../src/core/compatibility'
import { redisGlobMatch } from '../src/core/glob'

describe('redisGlobMatch', () => {
  test('matches Redis glob wildcards and character classes', () => {
    assert.strictEqual(matches('news.*', 'news.world'), true)
    assert.strictEqual(matches('news.?', 'news.a'), true)
    assert.strictEqual(matches('news.?', 'news.ab'), false)
    assert.strictEqual(matches('h[ae]llo', 'hello'), true)
    assert.strictEqual(matches('h[ae]llo', 'hillo'), false)
    assert.strictEqual(matches('h[^i]llo', 'hello'), true)
    assert.strictEqual(matches('h[^i]llo', 'hillo'), false)
    assert.strictEqual(matches('item[3-1]', 'item2'), true)
  })

  test('handles escaped glob tokens literally', () => {
    assert.strictEqual(matches('literal\\*', 'literal*'), true)
    assert.strictEqual(matches('literal\\*', 'literal-value'), false)
    assert.strictEqual(matches('file\\?', 'file?'), true)
    assert.strictEqual(matches('file\\?', 'file1'), false)
  })

  test('nocase folds ASCII letters on both sides, ranges included', () => {
    const nocase = (pattern: string, value: string) =>
      redisGlobMatch(
        Buffer.from(pattern),
        Buffer.from(value),
        resolveCompatibilityProfile(),
        { nocase: true },
      )
    assert.strictEqual(nocase('MY*', 'mylib'), true)
    assert.strictEqual(nocase('my?IB', 'MYLIB'), true)
    assert.strictEqual(nocase('[A-Z]ylib', 'mylib'), true)
    assert.strictEqual(nocase('[a-z]ylib', 'Mylib'), true)
    assert.strictEqual(nocase('[M]ylib', 'mylib'), true)
    // An escaped class member is compared as sent (#749).
    assert.strictEqual(nocase('[\\M]ylib', 'mylib'), false)
    assert.strictEqual(nocase('[\\m]ylib', 'mylib'), true)
    assert.strictEqual(nocase('[^\\M]ylib', 'mylib'), true)
    assert.strictEqual(nocase('[^M]ylib', 'mylib'), false)
    assert.strictEqual(nocase('\\Mylib', 'mylib'), true)
    assert.strictEqual(nocase('lib', 'mylib'), false)
    // Without nocase the match stays exact.
    assert.strictEqual(matches('MY*', 'mylib'), false)
    assert.strictEqual(matches('[A-Z]ylib', 'mylib'), false)
  })

  test('class ranges compare signed bytes', () => {
    const matching = (pattern: string, nocase: boolean) =>
      ['\x80', '\xfe', '\xff', 'B', 'a', 'b', 't']
        .filter(value =>
          redisGlobMatch(
            Buffer.from(pattern, 'latin1'),
            Buffer.from(value, 'latin1'),
            resolveCompatibilityProfile(),
            { nocase },
          ),
        )
        .join('')

    // 0xff is -1, so the ends are swapped: -1..97.
    assert.strictEqual(matching('[a-\xff]', false), '\xffBa')
    assert.strictEqual(matching('[^a-\xff]', false), '\x80\xfebt')
    assert.strictEqual(matching('[\x80-\xff]', false), '\x80\xfe\xff')
    assert.strictEqual(matching('[\x80-t]', false), '\x80\xfe\xffBabt')

    // tolower() keeps -1 and turns -128..-2 into 128..254, after the swap.
    assert.strictEqual(matching('[\xff-a]', true), '\xffa')
    assert.strictEqual(matching('[\xff-t]', true), '\xffBabt')
    assert.strictEqual(matching('[\x80-t]', true), '')
    assert.strictEqual(matching('[\xfe-t]', true), '')
    assert.strictEqual(matching('[\x80-\xfe]', true), '\x80\xfe')
  })

  test('retries only as far as the last star has to grow', () => {
    assert.strictEqual(matches('*ab', 'aab'), true)
    assert.strictEqual(matches('a*b*c', 'abxbbc'), true)
    assert.strictEqual(matches('a*b*c', 'abxbbcd'), false)
    assert.strictEqual(matches('*a?c*', 'xaabcx'), true)
    assert.strictEqual(matches('*[ab]b', 'abab'), true)
    assert.strictEqual(matches('a**', 'a'), true)
    assert.strictEqual(matches('*a', 'ab'), false)
    assert.strictEqual(matches('', 'a'), false)
  })

  test('the empty string matches only the empty pattern', () => {
    assert.strictEqual(matches('', ''), true)
    for (const pattern of ['*', '**', '?', '[^a]', 'a']) {
      assert.strictEqual(matches(pattern, ''), false, pattern)
    }
  })

  test('takes patterns with many stars', () => {
    assert.strictEqual(matches(`${'a*'.repeat(60)}b`, 'a'.repeat(200)), false)
    const value = 'a'.repeat(15000)
    assert.strictEqual(matches('*a'.repeat(15000), value, 'redis-7.0'), true)
    assert.strictEqual(matches('*a'.repeat(15001), value, 'redis-7.0'), false)
  })

  test('more than 1000 star groups match nothing from the limiting patch on', () => {
    const value = 'a'.repeat(1001)
    const over = '*a'.repeat(1001)
    for (const [flavor, without, limited] of [
      ['redis', '6.2.15', '6.2.16'],
      ['redis', '7.2.5', '7.2.6'],
      ['redis', '7.4.0', '7.4.1'],
      ['redis', '7.0.15', '8.0.0'],
      ['valkey', '7.2.6', '7.2.7'],
      ['valkey', '8.0.0', '8.0.1'],
      ['valkey', '8.0.0', '8.1.0'],
    ] as const) {
      const before = { flavor, version: without }
      const after = { flavor, version: limited }
      assert.strictEqual(matches(over, value, before), true, without)
      assert.strictEqual(matches(over, value, after), false, limited)
      assert.strictEqual(matches('*a'.repeat(1000), value, after), true)
      assert.strictEqual(matches(`${'*a'.repeat(1000)}*`, value, after), true)
    }
  })
})

function matches(
  pattern: string,
  value: string,
  compatibility?: CompatibilitySpec,
): boolean {
  return redisGlobMatch(
    Buffer.from(pattern),
    Buffer.from(value),
    resolveCompatibilityProfile(compatibility),
  )
}
