import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from '../../src/core/compatibility'
import { createRedisServer } from '../../src/mock'
import type { Case } from '../../scripts/differential/case'
import {
  knownDifference,
  type Difference,
} from '../../scripts/differential/known-differences'
import { maskNoise } from '../../scripts/differential/masks'
import { parseReply, renderReply } from '../../scripts/differential/reply'
import { allCases } from '../../scripts/differential/run'
import { DifferentialRunner } from '../../scripts/differential/runner'

const parse = (wire: string) => parseReply(Buffer.from(wire, 'latin1'))!.reply

const masked = (args: string, wire: string) =>
  renderReply(maskNoise(args.split(' '), parse(wire)))

function testCase(...lines: string[]): Case {
  return {
    name: 'test',
    resp: 2,
    events: true,
    steps: lines.map(line => ({ args: line.split(' ') })),
  }
}

/** Runs `body` between two mocks, `real` playing the real server. */
async function between(
  real: CompatibilitySpec & string,
  mock: CompatibilitySpec & string,
  body: (runner: DifferentialRunner) => Promise<void>,
): Promise<void> {
  const servers = [
    await createRedisServer({ compatibility: real }),
    await createRedisServer({ compatibility: mock }),
  ]
  const runner = await DifferentialRunner.create(
    resolveCompatibilityProfile(real),
    { real: servers[0].port, mock: servers[1].port },
  )
  try {
    await body(runner)
  } finally {
    runner.close()
    for (const server of servers) await server.close()
  }
}

describe('differential run: replies', () => {
  test('renders what the wire said, type and digits', () => {
    for (const [wire, line] of [
      ['*2\r\n$1\r\na\r\n:-0\r\n', '*2[$"a" :-0]'],
      ['%1\r\n+k\r\n,1.0\r\n', '%1[+k ,1.0]'],
      ['*-1\r\n', '*-1'],
      ['$-1\r\n', '$-1'],
      ['_\r\n', '_'],
      ['=5\r\ntxt:a\r\n', '="txt:a"'],
      ['-ERR no\r\n', '-ERR no'],
    ]) {
      assert.strictEqual(renderReply(parse(wire)), line)
    }
    assert.strictEqual(parseReply(Buffer.from('*2\r\n:1\r\n')), undefined)
  })

  test('masks hide the noise and keep the rest', () => {
    const now = Date.now()
    assert.strictEqual(
      masked('SMEMBERS s', '*2\r\n$1\r\nb\r\n$1\r\na\r\n'),
      '*2[$"a" $"b"]',
    )
    assert.strictEqual(
      masked('LRANGE l 0 -1', '*2\r\n$1\r\nb\r\n$1\r\na\r\n'),
      '*2[$"b" $"a"]',
    )
    assert.strictEqual(masked('PTTL k', ':99990\r\n'), '!"<100s>"')
    assert.strictEqual(masked('PTTL k', ':-1\r\n'), ':-1')
    assert.strictEqual(
      masked('XADD x * a 1', `$15\r\n${now}-0\r\n`),
      '!"<now-ms>-0"',
    )
    assert.strictEqual(
      masked('PEXPIRETIME k', ':4102444800000\r\n'),
      ':4102444800000',
    )
    assert.strictEqual(
      masked('ZRANDMEMBER z 1', '*1\r\n$1\r\na\r\n'),
      '*1[!"<random>"]',
    )
    assert.strictEqual(masked('ZRANDMEMBER z 1', '*0\r\n'), '*0[]')
  })
})

describe('differential run: runner', () => {
  test('finds nothing between two servers of one profile', async () => {
    await between('valkey-9.0', 'valkey-9.0', async runner => {
      const profile = resolveCompatibilityProfile('valkey-9.0')
      const cases = allCases(profile, 1, 40)
      for (const one of cases.filter((_, index) => index % 7 === 0)) {
        const { differences, known } = await runner.run(one)
        assert.deepStrictEqual(
          [one.name, differences, known],
          [one.name, [], []],
        )
      }
    })
  })

  test('reports a reply, an element of EXEC and an event that differ', async () => {
    await between('redis-7.0', 'redis-6.2', async runner => {
      const only = async (...lines: string[]) => {
        const { differences } = await runner.run(testCase(...lines))
        return differences.map(({ step, args, events, real, mock }) => ({
          step,
          args: args.join(' '),
          events,
          real,
          mock,
        }))
      }
      const expected = {
        args: 'EXPIRETIME k',
        events: false,
        real: ':-2',
        mock: '-ERR unknown command `EXPIRETIME`, with args beginning with: `k`, ',
      }
      assert.deepStrictEqual(await only('PING', 'EXPIRETIME k'), [
        { step: 1, ...expected },
      ])
      assert.deepStrictEqual(
        await only('MULTI', 'PING', 'SET k 1 NX GET', 'EXEC'),
        [
          {
            step: 3,
            args: 'SET k 1 NX GET',
            events: false,
            real: '$-1',
            mock: '-ERR syntax error',
          },
        ],
      )
      const [found] = await only('SET k 1')
      assert.deepStrictEqual([found.step, found.events], [0, true])
      assert.match(found.real, /:new" \$"k"/)
      assert.doesNotMatch(found.mock, /:new"/)
    })
  })

  test('refuses to send an unsafe input', async () => {
    await between('redis-7.0', 'redis-7.0', async runner => {
      await assert.rejects(
        runner.run(testCase('PING', 'ZRANDMEMBER z -9223372036854775807')),
        /is excluded: a huge negative count/,
      )
    })
  })
})

describe('differential run: known differences', () => {
  const difference: Difference = {
    testCase: 'test',
    resp: 2,
    step: 0,
    args: ['ZRANK', 'z', 'a', 'WITHSCORE'],
    commands: [['ZRANK', 'z', 'a', 'WITHSCORE']],
    events: false,
    reply: '*-1',
    real: '*-1',
    mock: '$-1',
  }
  const issue = (preset: CompatibilitySpec, changes: Partial<Difference>) =>
    knownDifference(resolveCompatibilityProfile(preset), {
      ...difference,
      ...changes,
    })?.issue

  test('matches the difference of its issue, and no other', () => {
    assert.strictEqual(issue('redis-7.2', {}), 870)
    assert.strictEqual(issue('redis-7.0', {}), undefined)
    assert.strictEqual(issue('redis-7.2', { mock: ':1' }), undefined)
  })

  test('keymiss is known only when the command was refused', () => {
    const keymiss =
      '*4[$"pmessage" $"__key*__:*" $"__keyevent@0__:keymiss" $"z"]'
    const events = { events: true, real: '', mock: keymiss }
    assert.strictEqual(
      issue('redis-7.2', { ...events, reply: '-ERR syntax error' }),
      860,
    )
    assert.strictEqual(
      issue('redis-7.2', { ...events, reply: ':0' }),
      undefined,
    )
  })
})
