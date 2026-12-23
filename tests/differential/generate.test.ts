import { describe, test } from 'node:test'
import assert from 'node:assert'

import { createRedisCommandRegistry } from '../../src/commands'
import { resolveCompatibilityProfile } from '../../src/core/compatibility'
import { COMPATIBILITY_PRESET_NAMES } from '../../src/core/compatibility/profile'
import { exclusionFor } from '../../scripts/differential/exclusions'
import {
  generateCase,
  SEED_COMMANDS,
  templates,
} from '../../scripts/differential/generate'
import { KEYSPACE_EVENT_TABLE } from '../../scripts/differential/keyspace-events'
import { KNOWN_DIFFERENCES } from '../../scripts/differential/known-differences'
import { commandName, effectiveArgs } from '../../scripts/differential/masks'

const redis80 = resolveCompatibilityProfile('redis-8.0')

describe('differential run: generated cases', () => {
  test('a seed always gives the same cases, another seed others', () => {
    const [once, again, other] = [726, 726, 1].map(seed =>
      [0, 1, 2].map(index => generateCase(redis80, seed, index)),
    )
    assert.deepStrictEqual(once, again)
    assert.notDeepStrictEqual(once, other)
  })

  test('the cases CI runs send every command, in every form', () => {
    for (const preset of COMPATIBILITY_PRESET_NAMES) {
      const profile = resolveCompatibilityProfile(preset)
      const all = templates(profile)
      const names = new Set<string>()
      const forms = new Set<string>()
      for (let index = 0; index < 1000; index++) {
        const { name, resp, steps } = generateCase(profile, 726, index, all)
        forms.add(`${/\((.*)\)/.exec(name)?.[1]} ${resp}`)
        for (const { args } of steps.slice(SEED_COMMANDS.length)) {
          assert.strictEqual(
            exclusionFor(args, profile),
            undefined,
            args.join(' '),
          )
          names.add(commandName(effectiveArgs(args)))
        }
      }
      const missing = all.filter(({ name }) => !names.has(name))
      assert.deepStrictEqual(missing, [], preset)
      assert.deepStrictEqual([...forms].sort(), [
        'multi 2',
        'multi 3',
        'plain 2',
        'plain 3',
        'script 2',
        'script 3',
      ])
    }
  })
})

describe('differential run: tables', () => {
  test('every write command has a row in the keyspace-event table', () => {
    for (const preset of COMPATIBILITY_PRESET_NAMES) {
      const profile = resolveCompatibilityProfile(preset)
      const registry = createRedisCommandRegistry([], profile)
      const missing = templates(profile, true)
        .map(({ name }) => name)
        .filter(name =>
          registry.get(name.split(' ')[0])?.flags.includes('write'),
        )
        // Needs a second server.
        .filter(name => name !== 'MIGRATE' && !(name in KEYSPACE_EVENT_TABLE))
      assert.deepStrictEqual(missing, [], preset)
    }
  })

  test('known differences name presets', () => {
    for (const { profiles = [] } of KNOWN_DIFFERENCES) {
      for (const profile of profiles) {
        assert.ok((COMPATIBILITY_PRESET_NAMES as string[]).includes(profile))
      }
    }
  })
})

describe('differential run: exclusions', () => {
  const pcall = ['EVAL', 'return redis.pcall(unpack(ARGV))', '0']

  test('inputs that hang or crash a real server are unsafe', () => {
    for (const args of [
      ['ZRANDMEMBER', 'z', '-9223372036854775807'],
      ['zrandmember', 'z', '-9223372036854775807', 'WITHSCORES'],
      ['HRANDFIELD', 'h', '-4294967296'],
      ['SRANDMEMBER', 's', '-9223372036854775807'],
      [...pcall, 'ZRANDMEMBER', 'z', '-9223372036854775807'],
      ['EVAL', 'error({1,2})', '0'],
      ['EVAL', 'return {unpack({1},0,2147483647)}', '0'],
    ]) {
      assert.strictEqual(
        exclusionFor(args, redis80)?.unsafe,
        true,
        args.join(' '),
      )
    }
  })

  test('their harmless neighbours are sent', () => {
    for (const args of [
      ['ZRANDMEMBER', 'z', '-3'],
      ['ZRANDMEMBER', 'z', '9223372036854775807'],
      ['ZRANDMEMBER', 'z', 'abc'],
      [...pcall, 'ZRANDMEMBER', 'z', '-3'],
      ['EVAL', 'error({err = "MY error"})', '0'],
      ['EVAL', 'return {unpack({1, 2, 3}, 2)}', '0'],
      ['XADD', 'x', '1-1', 'a', '1'],
    ]) {
      assert.strictEqual(exclusionFor(args, redis80), undefined, args.join(' '))
    }
  })
  test('a timeout Redis 6.2 rounds down to 0 is not sent there', () => {
    const redis62 = resolveCompatibilityProfile('redis-6.2')
    for (const [line, excluded] of [
      ['BRPOPLPUSH none2 list 0.001', true],
      ['BZPOPMIN zset none 0.001', true],
      ['BLMOVE none list LEFT LEFT 0.01', false],
      ['BLPOP none abc', false],
      ['LPUSH none 0.001', false],
    ] as const) {
      const args = line.split(' ')
      assert.strictEqual(!!exclusionFor(args, redis62), excluded, line)
      assert.strictEqual(exclusionFor(args, redis80), undefined, line)
    }
  })

  test('a scan from -1 is not sent where it is a cursor', () => {
    const redis72 = resolveCompatibilityProfile('redis-7.2')
    for (const [line, excluded] of [
      ['SCAN -1 COUNT 1000', true],
      ['SSCAN set -1 COUNT 1000', true],
      ['HSCAN hash -1', false],
      ['SSCAN set abc COUNT 1000', false],
    ] as const) {
      const args = line.split(' ')
      assert.strictEqual(!!exclusionFor(args, redis72), excluded, line)
      assert.strictEqual(exclusionFor(args, redis80), undefined, line)
    }
    // An empty cursor is 0.
    const empty = ['SSCAN', 'set', '', 'COUNT', '1000']
    assert.strictEqual(exclusionFor(empty, redis72), undefined)
  })
})
