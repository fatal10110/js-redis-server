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
  timeoutMs?: number,
): Promise<void> {
  const servers = [
    await createRedisServer({ compatibility: real }),
    await createRedisServer({ compatibility: mock }),
  ]
  const runner = await DifferentialRunner.create(
    resolveCompatibilityProfile(real),
    { real: servers[0].port, mock: servers[1].port },
    timeoutMs,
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

  test('fails when neither server answers, and stops there', async () => {
    const body = async (runner: DifferentialRunner) => {
      const blocked = { conn: 1, args: ['BLPOP', 'none', '0'] }
      const next = { conn: 1, args: ['PING'] }
      const found = async (...steps: Case['steps']) => {
        const { differences, known } = await runner.run({
          ...testCase('PING'),
          steps,
        })
        assert.deepStrictEqual(known, [])
        return differences.map(({ step, args, real, mock }) => ({
          step,
          args: args.join(' '),
          real,
          mock,
        }))
      }
      const timeout = { real: '(timeout)', mock: '(timeout)' }
      assert.deepStrictEqual(await found(blocked, next, next), [
        { step: 0, args: 'BLPOP none 0', ...timeout },
      ])
      // Expected to block, and never served.
      assert.deepStrictEqual(await found({ ...blocked, blocks: true }), [
        { step: 0, args: '(rest) 1', ...timeout },
      ])
    }
    await between('redis-7.0', 'redis-7.0', body, 300)
  })

  test('compares the final keys of every database', async () => {
    // A small set of strings is a listpack from 7.2, a hash table before.
    await between('redis-7.2', 'redis-7.0', async runner => {
      for (const [select, database] of [
        ['SELECT 3', 3],
        ['SELECT 0', undefined],
      ] as const) {
        const { differences } = await runner.run(testCase(select, 'SADD s a'))
        assert.deepStrictEqual(
          differences
            .filter(({ events }) => !events)
            .map(it => [it.args.join(' '), it.database, it.real, it.mock]),
          [['OBJECT ENCODING s', database, '$"listpack"', '$"hashtable"']],
        )
      }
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
    replies: ['*-1'],
    real: '*-1',
    mock: '$-1',
  }
  const issue = (preset: CompatibilitySpec, changes: Partial<Difference>) =>
    knownDifference(resolveCompatibilityProfile(preset), {
      ...difference,
      ...changes,
    })?.issue

  test('matches the difference of its issue, and no other', () => {
    const changes = {
      real: '-ERR @err_handler_def:9: attempt to concatenate',
      mock: '-ERR @user_script:1: nil',
    }
    assert.strictEqual(issue('redis-6.2', changes), 540)
    assert.strictEqual(issue('redis-7.0', changes), undefined)
    assert.strictEqual(
      issue('redis-6.2', { ...changes, mock: ':1' }),
      undefined,
    )
    assert.strictEqual(issue('redis-7.2', {}), undefined)
  })

  test('keymiss is known only when the command was refused', () => {
    const keymiss =
      '*4[$"pmessage" $"__key*__:*" $"__keyevent@0__:keymiss" $"z"]'
    const events = { events: true, real: '', mock: keymiss }
    assert.strictEqual(
      issue('redis-7.2', { ...events, replies: ['-ERR syntax error'] }),
      860,
    )
    assert.strictEqual(
      issue('redis-7.2', { ...events, replies: [':0'] }),
      undefined,
    )
  })
  const published = (...events: string[]) =>
    events
      .map(event => {
        const [name, key] = event.split(' ')
        return `*4[$"pmessage" $"__key*__:*" $"__keyevent@0__:${name}" $"${key}"]`
      })
      .join(' ')

  /** The issue of events that differ after `ran`: `[command, real reply]`. */
  const eventsIssue = (
    preset: CompatibilitySpec,
    ran: ReadonlyArray<readonly [string, string]>,
    real: string[],
    mock: string[],
  ) =>
    issue(preset, {
      events: true,
      commands: ran.map(([command]) => command.split(' ')),
      replies: ran.map(([, reply]) => reply),
      real: published(...real),
      mock: published(...mock),
    })

  test('keymiss is known only for the keys of the refused command', () => {
    const refused = ['ZRANGE none a b', '-ERR value is not an integer'] as const
    const ran = [refused, ['GET none2', '$-1']] as const
    const at = (real: string[], mock: string[]) =>
      eventsIssue('redis-7.2', ran, real, mock)
    const both = ['keymiss none', 'keymiss none2']
    assert.strictEqual(at(['keymiss none2'], both), 860)
    assert.strictEqual(at(['keymiss none2'], ['keymiss none']), undefined)
  })

  test('XGROUP DELCONSUMER: only the event of a missing consumer', () => {
    const at = (reply: string, real: string[], mock: string[]) =>
      eventsIssue(
        'redis-6.2',
        [['XGROUP DELCONSUMER stream g c1', reply]],
        real,
        mock,
      )
    const event = ['xgroup-delconsumer stream']
    assert.strictEqual(at(':0', event, []), 813)
    // An existing consumer, with pending entries.
    assert.strictEqual(at(':2', event, []), undefined)
    assert.strictEqual(at(':0', [], event), undefined)
    assert.strictEqual(at(':0', event, ['del stream']), undefined)
    assert.strictEqual(at(':0', [...event, ...event], []), undefined)
    assert.strictEqual(at(':0', ['xgroup-delconsumer other'], []), undefined)
  })

  test('SET XX GET: only the keymiss 6.2 does not publish', () => {
    const at = (
      command: string,
      reply: string,
      real: string[],
      mock: string[],
    ) => eventsIssue('redis-6.2', [[command, reply]], real, mock)
    const event = ['keymiss k']
    assert.strictEqual(at('SET k v XX GET', '$-1', [], event), 813)
    assert.strictEqual(at('SET k v XX GET', '_', [], event), 813)
    assert.strictEqual(at('SET k v XX', '$-1', [], event), undefined)
    assert.strictEqual(at('SET k v GET', '$-1', [], event), undefined)
    assert.strictEqual(at('SET k v XX GET', '$-1', event, []), undefined)
    assert.strictEqual(at('SET k v XX GET', '$"a"', [], event), undefined)
    assert.strictEqual(at('SET k v XX GET', '$-1', [], ['set k']), undefined)
  })

  test('HSETEX: only a time that is over', () => {
    const at = (options: string, real: string[], mock: string[]) =>
      eventsIssue(
        'valkey-9.0',
        [[`HSETEX hash ${options} FIELDS 1 a 1`, ':1']],
        real,
        mock,
      )
    const mock = ['hset hash', 'hdel hash']
    assert.strictEqual(at('EXAT 1', ['hexpired hash'], mock), 808)
    assert.strictEqual(at('EX 0', [], mock), 808)
    assert.strictEqual(at('PXAT 1', ['new hash'], ['new hash', ...mock]), 808)
    assert.strictEqual(
      at('PXAT 1', ['hexpired hash', 'del hash'], [...mock, 'del hash']),
      808,
    )
    assert.strictEqual(
      at('EX 100', ['hset hash', 'hexpire hash'], mock),
      undefined,
    )
    assert.strictEqual(at('EX 100', [], mock), undefined)
    assert.strictEqual(
      at('EXAT 1', ['hset hash', 'hexpire hash'], mock),
      undefined,
    )
    assert.strictEqual(
      at('EXAT 1', ['hexpired hash'], ['hset hash']),
      undefined,
    )
    assert.strictEqual(at('EXAT 1', ['del hash'], mock), undefined)
  })

  test('OBJECT REFCOUNT: only inside a transaction', () => {
    const args = ['OBJECT', 'REFCOUNT', 'k']
    const at = (changes: Partial<Difference>) =>
      issue('redis-7.2', { args, commands: [args], real: ':2', ...changes })
    assert.strictEqual(at({ queued: true, mock: ':1' }), 875)
    assert.strictEqual(at({ mock: ':1' }), undefined)
    assert.strictEqual(at({ queued: true, mock: '$-1' }), undefined)
  })

  test('error() with a table: only another error text', () => {
    const at = (mock: string) =>
      issue('redis-6.2', {
        args: ['EVAL', 'error({err = "MY error"})', '0'],
        commands: [['EVAL', 'error({err = "MY error"})', '0']],
        real: "-ERR Error running script (call to f_1): @err_handler_def:9: err_handler_def:9: attempt to concatenate local 'err' (a table value)",
        mock,
      })
    assert.strictEqual(
      at('-ERR Error running script (call to f_1): @user_script:1: nil'),
      540,
    )
    for (const mock of ['(closed)', '(timeout)', '$-1', '-ERR unknown']) {
      assert.strictEqual(at(mock), undefined, mock)
    }
  })
})
