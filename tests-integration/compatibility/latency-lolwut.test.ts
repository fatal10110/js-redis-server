import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, escapeRegExp } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * LATENCY without samples (#337) and LOLWUT (#338). The art of LOLWUT 5 and 6
 * is random on a real server and blank here, so only its layout is checked;
 * everything else is exact.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0, so the
 * file runs unchanged against a real server of every profile.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const redis62 = profile === 'redis-6.2'
const valkey = profile.startsWith('valkey')
const valkey9 = profile === 'valkey-9.0'

const NOT_AN_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_A_FLOAT = '-ERR value is not a valid float\r\n'
const LOLWUT_9_SYNTAX =
  '-ERR Syntax error. Use: LOLWUT [columns rows] [real imaginary]\r\n'

function wrongArity(typed: string): string {
  return redis62
    ? unknownSubcommand(typed)
    : `-ERR wrong number of arguments for 'latency|${typed.toLowerCase()}' command\r\n`
}

function unknownSubcommand(typed: string): string {
  return redis62
    ? `-ERR Unknown subcommand or wrong number of arguments for '${typed}'. Try LATENCY HELP.\r\n`
    : `-ERR unknown subcommand '${typed}'. Try LATENCY HELP.\r\n`
}

const DOCTOR =
  "I'm sorry, Dave, I can't do that. Latency monitoring is disabled in this " +
  `${valkey ? 'Valkey' : 'Redis'} instance. You may use "CONFIG SET latency-monitor-threshold <milliseconds>." in order to enable it.` +
  (valkey
    ? ''
    : " If we weren't in a deep space mission I'd suggest to take a look at " +
      (profile === 'redis-8.0'
        ? 'https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency-monitor.'
        : 'https://redis.io/topics/latency-monitor.')) +
  '\n'

describe(`LATENCY and LOLWUT (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let resp3: RawRedisConnection
  /** The server's own version, which LOLWUT prints. */
  let version: string
  /** Redis has art 8 from 8.0.2 on, a later patch than the preset's. */
  let redis8Art: boolean

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    resp3 = await RawRedisConnection.connect('127.0.0.1', port)
    await sendTo(resp3, 'HELLO', '3')
    const info = await send('INFO', 'server')
    const field = valkey ? 'valkey_version' : 'redis_version'
    version = new RegExp(`\\b${field}:([\\d.]+)`).exec(info)![1]
    redis8Art = profile === 'redis-8.0' && !/^8\.0\.[01]$/.test(version)
  })

  after(async () => {
    conn.close()
    resp3.close()
    await testRunner.cleanup()
  })

  async function sendTo(
    target: RawRedisConnection,
    ...args: (string | Buffer)[]
  ): Promise<string> {
    target.write(commandFrame(...args))
    return (await target.readRawFrame()).toString()
  }

  const send = (...args: (string | Buffer)[]) => sendTo(conn, ...args)

  /** The text of a reply that is a bulk string on RESP2, verbatim on RESP3. */
  async function text(...args: string[]): Promise<string> {
    const [, length, body] =
      /^\$(\d+)\r\n([^]*)\r\n$/.exec(await send(...args)) ?? []
    assert.ok(body !== undefined, args.join(' '))
    assert.strictEqual(Buffer.byteLength(body), Number(length))
    return body
  }

  async function assertVerbatim(args: string[], body: string): Promise<void> {
    assert.strictEqual(await text(...args), body, args.join(' '))
    assert.strictEqual(
      await sendTo(resp3, ...args),
      `=${Buffer.byteLength(body) + 4}\r\ntxt:${body}\r\n`,
      args.join(' '),
    )
  }

  describe('LATENCY', () => {
    test('there are no samples', async () => {
      for (const target of [conn, resp3]) {
        assert.strictEqual(await sendTo(target, 'LATENCY', 'LATEST'), '*0\r\n')
        assert.strictEqual(
          await sendTo(target, 'latency', 'history', 'command'),
          '*0\r\n',
        )
        assert.strictEqual(await sendTo(target, 'LATENCY', 'RESET'), ':0\r\n')
        assert.strictEqual(
          await sendTo(target, 'LATENCY', 'RESET', 'command', 'fork'),
          ':0\r\n',
        )
      }
      assert.strictEqual(
        await send('LATENCY', 'GRAPH', 'Command'),
        "-ERR No samples available for event 'Command'\r\n",
      )
      // The event is printed as a C string.
      assert.strictEqual(
        await send('LATENCY', 'GRAPH', 'a\0b'),
        "-ERR No samples available for event 'a'\r\n",
      )
    })

    test('DOCTOR says that monitoring is disabled', async () => {
      await assertVerbatim(['LATENCY', 'DOCTOR'], DOCTOR)
    })

    // A command that never ran: a real server has counts for the others.
    test('HISTOGRAM is a map, from 7.0', async () => {
      const args = ['LATENCY', 'HISTOGRAM', 'no-such-command']
      assert.strictEqual(
        await send(...args),
        redis62 ? unknownSubcommand('HISTOGRAM') : '*0\r\n',
      )
      assert.strictEqual(
        await sendTo(resp3, ...args),
        redis62 ? unknownSubcommand('HISTOGRAM') : '%0\r\n',
      )
    })

    test('an unknown subcommand and a wrong number of arguments', async () => {
      assert.strictEqual(
        await send('LATENCY'),
        "-ERR wrong number of arguments for 'latency' command\r\n",
      )
      assert.strictEqual(await send('LATENCY', 'FOO'), unknownSubcommand('FOO'))
      for (const [subcommand, ...args] of [
        ['HISTORY'],
        ['HiStOrY', 'a', 'b'],
        ['GRAPH'],
        ['GRAPH', 'a', 'b'],
        ['LATEST', 'x'],
        ['DOCTOR', 'x'],
        ['HELP', 'x'],
      ]) {
        assert.strictEqual(
          await send('LATENCY', subcommand, ...args),
          wrongArity(subcommand),
          subcommand,
        )
      }
    })

    test('a transaction runs it', async () => {
      assert.strictEqual(await send('MULTI'), '+OK\r\n')
      assert.strictEqual(await send('LATENCY', 'RESET'), '+QUEUED\r\n')
      assert.strictEqual(await send('EXEC'), '*1\r\n:0\r\n')
    })

    test('a script may not call it', async () => {
      const script = "return redis.pcall('LATENCY', 'LATEST')"
      const reply = await send('EVAL', script, '0')
      assert.match(reply, /^-.*command is not allowed from script/)
      // From 7.0 only the subcommands are `noscript`, and HELP is not.
      const help = "return #redis.pcall('LATENCY', 'HELP')"
      if (!redis62) {
        assert.strictEqual(await send('EVAL', help, '0'), ':17\r\n')
      }
    })

    test('COMMAND INFO', async () => {
      assert.match(
        await send('COMMAND', 'INFO', 'latency'),
        redis62
          ? /^\*1\r\n\*7\r\n\$7\r\nlatency\r\n:-2\r\n\*4\r\n\+admin\r\n\+noscript\r\n\+loading\r\n\+stale\r\n:0\r\n:0\r\n:0\r\n/
          : /^\*1\r\n\*10\r\n\$7\r\nlatency\r\n:-2\r\n\*0\r\n:0\r\n:0\r\n:0\r\n/,
      )
      assert.match(
        await send('COMMAND', 'INFO', 'latency|histogram'),
        redis62
          ? /^\*1\r\n(\$-1|\*-1)\r\n$/
          : /^\*1\r\n\*10\r\n\$17\r\nlatency\|histogram\r\n:-2\r\n\*4\r\n\+admin\r\n\+noscript\r\n\+loading\r\n\+stale\r\n:0\r\n:0\r\n:0\r\n/,
      )
    })
  })

  describe('LOLWUT', () => {
    const versionLine = () =>
      valkey9 ? `Valkey ver.${version}\n` : `Redis ver. ${version}\n`
    const serverLine = () => `${valkey9 ? 'Valkey' : 'Redis'} ver. ${version}\n`

    test('a VERSION without art is the server version', async () => {
      for (const args of [
        ...(redis8Art ? [] : [['VERSION', '8']]),
        ['version', '4'],
        ['VERSION', '-1'],
        ['VERSION', '7', 'ignored', 'too'],
        ...(valkey9 ? [] : [['VERSION', '9', 'ignored']]),
        // Without VERSION it is the server's own: 6.2 and Valkey 9 have art.
        ...(redis62 || valkey9 || redis8Art
          ? []
          : [[], ['ignored'], ['VERSION']]),
      ]) {
        await assertVerbatim(['LOLWUT', ...args], versionLine())
      }
    })

    test('numbers that are none', async () => {
      for (const args of [
        ['VERSION', 'x'],
        ['VERSION', '9223372036854775808'],
        ['VERSION', '5', 'a'],
        ['VERSION', '5', '1', 'a'],
        ['VERSION', '5', '1', '1', 'a'],
        ['VERSION', '6', 'a'],
        ['VERSION', '6', '1', 'a'],
        ...(redis62 ? [['VERSION'], ['a'], ['1', 'a']] : []),
        ...(valkey9
          ? [
              ['a', '1'],
              ['VERSION', '9', '1', 'a'],
            ]
          : []),
      ]) {
        assert.strictEqual(
          await send('LOLWUT', ...args),
          NOT_AN_INTEGER,
          args.join(' '),
        )
      }
    })

    test('VERSION 5: braille art of the size asked for', async () => {
      for (const [args, columns, rows, blankLine = '\\n'] of [
        [[], 66, 49],
        [['4', '1', '2'], 4, 3],
        [['4', '1', '2', 'ignored'], 4, 3],
        [['0', '0', '0'], 1, 1],
        [['1001', '201', '201'], 1000, 500],
        // One dot row in the last line of the canvas: no blank line after it.
        [['1', '2', '1'], 1, 1, ''],
        [['3', '7', '5'], 3, 2, ''],
      ] as const) {
        assert.match(
          await text('LOLWUT', 'VERSION', '5', ...args),
          new RegExp(
            `^([\u2800-\u28ff]{${columns}}\\n){${rows}}${blankLine}` +
              `Georg Nees - schotter, plotter on paper, 1968\\. ${escapeRegExp(serverLine())}$`,
          ),
          args.join(' '),
        )
      }
    })

    test('VERSION 6, the default of 6.2: a skyline of the size asked for', async () => {
      for (const [args, columns, rows] of [
        [['VERSION', '6'], 80, 20],
        [['VERSION', '6', '8', '3'], 8, 3],
        [['VERSION', '6', '0', '0', 'ignored'], 1, 1],
        ...(redis62
          ? ([
              [[], 80, 20],
              [['8', '3'], 8, 3],
            ] as const)
          : []),
      ] as const) {
        assert.match(
          await text('LOLWUT', ...args),
          new RegExp(
            `^((\\x1b\\[0;(30;40|90;100|37;47|97;107)m \\x1b\\[0m){${columns}}\\n){${rows}}` +
              'Dedicated to the 8 bit game developers of past and present\\.\\n' +
              `Original 8 bit image from Plaguemon by hikikomori\\. ${escapeRegExp(serverLine())}$`,
          ),
          args.join(' '),
        )
      }
    })

    test('VERSION 8, the default of Redis 8.0.2+: a poem', async t => {
      if (!redis8Art) return t.skip('Redis 8.0.2+')
      for (const [args, verse] of [
        [[], / [A-Z -]+ /],
        [['VERSION', '8', 'IT'], / [A-Z ]+ /],
      ] as const) {
        assert.match(
          await text('LOLWUT', ...args),
          new RegExp(
            `^(${verse.source}\\n){1,10}\\nIn 1961, Nanni Balestrini [^\\n]+ 1962\\.\\n\\n` +
              'https://en\\.wikipedia\\.org/wiki/Digital_poetry\\n' +
              'https://www\\.youtube\\.com/watch\\?v=8i7uFCK7G0o \\(English subs\\)\\n\\n' +
              'Use: LOLWUT IT for the original Italian output\\.\\n\\n$',
          ),
        )
      }
    })

    test(
      'VERSION 9, the default of Valkey 9: a Julia set',
      { skip: !valkey9 && 'Valkey 9.0+' },
      async () => {
        const julia = (rows: string[], constant: string) =>
          rows.map(row => `${row}\n`).join('') +
          `Ascii representation of Julia set with constant ${constant}i\n` +
          `Don't forget to have fun! ${serverLine()}`
        for (const [args, rows, constant] of [
          [
            ['VERSION', '9', '8', '4', '0.1', '0.2'],
            ['        ', ' .@@@+  ', '  +@@@. ', '        '],
            '0.10 + 0.20',
          ],
          [
            ['16', '6', '-0.7', '0.27'],
            [
              '                ',
              '    ......      ',
              '  -@@@@@@++@:.  ',
              '  .:@++@@@@@@-  ',
              '      ......    ',
              '                ',
            ],
            '-0.70 + 0.27',
          ],
          [
            ['8', '4', '0.125', '-0.375'],
            ['        ', '  :@@@. ', ' .@@@:  ', '        '],
            '0.12 + -0.38',
          ],
          [['VERSION', '90', '0', '0', '0', '0'], ['@'], '0.00 + 0.00'],
          [['1', '1', '-0.125', 'inf'], [' '], '-0.12 + inf'],
          [['1', '1', '-0', '0'], ['@'], '-0.00 + 0.00'],
          // Past the `double` range, within the `long double` one.
          [
            ['8', '4', '1e400', '0'],
            ['        ', '        ', '        ', '        '],
            'inf + 0.00',
          ],
          [['1', '1', '0', '-1e4000'], [' '], '0.00 + -inf'],
          [['1', '1', '0x1p1030', '0'], [' '], 'inf + 0.00'],
        ] as const) {
          await assertVerbatim(['LOLWUT', ...args], julia([...rows], constant))
        }

        assert.match(
          await text('LOLWUT'),
          new RegExp(
            '^([ .:\\-=+*%#&@]{80}\\n){40}' +
              'Ascii representation of Julia set with constant -?[01]\\.\\d\\d \\+ -?[01]\\.\\d\\di\\n' +
              `Don't forget to have fun! ${escapeRegExp(serverLine())}$`,
          ),
        )

        for (const args of [
          ['VERSION'],
          ['1'],
          ['a', '1', '1'],
          ['1', '1', '1', '1', '1'],
          ['VERSION', '9', '1'],
        ]) {
          assert.strictEqual(
            await send('LOLWUT', ...args),
            LOLWUT_9_SYNTAX,
            args.join(' '),
          )
        }
        assert.strictEqual(
          await send('LOLWUT', '1', '1', 'nan', '1'),
          NOT_A_FLOAT,
        )
        assert.strictEqual(
          await send('LOLWUT', '1', '1', '1', 'x'),
          NOT_A_FLOAT,
        )
        assert.strictEqual(
          await send('LOLWUT', '1', '1', '1e5000', '0'),
          NOT_A_FLOAT,
        )
      },
    )

    test('in a transaction and in a script', async () => {
      const line = versionLine()
      const reply = `$${line.length}\r\n${line}\r\n`
      assert.strictEqual(await send('MULTI'), '+OK\r\n')
      assert.strictEqual(await send('LOLWUT', 'VERSION', '7'), '+QUEUED\r\n')
      assert.strictEqual(await send('EXEC'), `*1\r\n${reply}`)
      assert.strictEqual(
        await send('EVAL', "return redis.call('LOLWUT', 'VERSION', '7')", '0'),
        reply,
      )
    })

    test('COMMAND INFO', async () => {
      assert.match(
        await send('COMMAND', 'INFO', 'lolwut'),
        /^\*1\r\n\*(7|10)\r\n\$6\r\nlolwut\r\n:-1\r\n\*2\r\n\+readonly\r\n\+fast\r\n:0\r\n:0\r\n:0\r\n\*2\r\n\+@read\r\n\+@fast\r\n/,
      )
    })
  })
})
