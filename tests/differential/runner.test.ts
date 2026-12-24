import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from '../../src/core/compatibility'
import { createRedisMock, type RedisMock } from '../../src/mock'
import type { Case } from '../../scripts/differential/case'
import {
  knownDifference,
  type Difference,
} from '../../scripts/differential/known-differences'
import { alignNoise, maskNoise } from '../../scripts/differential/masks'
import { keyspaceEventCases } from '../../scripts/differential/keyspace-events'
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
  body: (runner: DifferentialRunner, mock: RedisMock) => Promise<void>,
  timeoutMs?: number,
): Promise<void> {
  const servers = [
    await createRedisMock({ compatibility: real }),
    await createRedisMock({ compatibility: mock }),
  ]
  const runner = await DifferentialRunner.create(
    resolveCompatibilityProfile(real),
    { real: servers[0].port, mock: servers[1].port },
    timeoutMs,
  )
  try {
    await body(runner, servers[1])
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

  test('milliseconds left: the time between the two asks is no difference', () => {
    // What the mock's reply is compared as, next to the real one.
    const aligned = (args: string, real: string, mock: string) =>
      renderReply(alignNoise(args.split(' '), parse(real), parse(mock)))
    for (const [real, mock, compared] of [
      // Either side of where whole seconds would round apart.
      [':2304381597500', ':2304381597499', ':2304381597500'],
      [':100000', ':99001', ':100000'],
      [':1', ':0', ':1'],
      // Further apart, or not a time left.
      [':100000', ':99000', ':99000'],
      [':99000', ':100000', ':100000'],
      [':-1', ':-2', ':-2'],
      [':-1', ':5', ':5'],
      [':5', ':-2', ':-2'],
    ]) {
      assert.strictEqual(
        aligned('PTTL k', `${real}\r\n`, `${mock}\r\n`),
        compared,
        `${real} ${mock}`,
      )
    }
    assert.strictEqual(
      aligned(
        'HPTTL h FIELDS 3 a b c',
        '*3\r\n:5000\r\n:9000\r\n:-2\r\n',
        '*3\r\n:4999\r\n:2000\r\n:-1\r\n',
      ),
      '*3[:5000 :2000 :-1]',
    )
    assert.strictEqual(aligned('TTL k', ':100\r\n', ':99\r\n'), ':99')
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

describe('differential run: time', () => {
  test('PTTL replies are reported only when further apart than two asks', async () => {
    for (const [ahead, reported] of [
      [500, 0],
      [5_000, 1],
    ]) {
      await between('redis-8.0', 'redis-8.0', async (runner, mock) => {
        await mock.advanceTime(ahead)
        const { differences } = await runner.run(
          testCase(
            'SET k v',
            'PEXPIREAT k 4102444800000',
            'MULTI',
            'PTTL k',
            'EXEC',
          ),
        )
        // Asked inside a transaction, as in the run that failed.
        assert.strictEqual(differences.length > 0, reported > 0, `${ahead}`)
      })
    }
  })

  // The server expires such a key when it next looks: at a read, or in its own
  // time. The read makes that the same on both sides.
  test('the key of SET PXAT in the past is read before events are compared', async () => {
    const found = keyspaceEventCases(
      resolveCompatibilityProfile('redis-8.0'),
    ).find(({ name }) => name.includes('PXAT 1'))
    assert.ok(found)
    const queued = testCase('MULTI', 'SET k v PXAT 1', 'EXEC')
    await between('redis-8.0', 'redis-8.0', async runner => {
      for (const given of [found, queued]) {
        assert.deepStrictEqual((await runner.run(given)).differences, [])
      }
    })
    // Valkey never writes such a key: its events differ, and show the real ones.
    await between('redis-8.0', 'valkey-8.0', async runner => {
      for (const given of [found, queued]) {
        const [first] = (await runner.run(given)).differences
        assert.strictEqual(first.events, true)
        assert.match(first.real, /:set".*:expire".*:expired"/)
      }
    })
  })
})
