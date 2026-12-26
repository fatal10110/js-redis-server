import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { isValkey } from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * A library function gets the `redis` table without the members Redis adds for
 * `EVAL` only: `replicate_commands`, `breakpoint` and `debug` (#943). Probed on
 * redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * Function names are server-wide, so they carry this run's tag.
 */
const testRunner = new TestRunner()
const LIB = `lib_${randomKey().replace(/[^A-Za-z0-9]/g, '')}`

const EVAL_ONLY = ['breakpoint', 'debug', 'replicate_commands']
const MEMBERS = [
  ...['LOG_DEBUG', 'LOG_NOTICE', 'LOG_VERBOSE', 'LOG_WARNING'],
  ...['REDIS_VERSION', 'REDIS_VERSION_NUM'],
  ...['REPL_ALL', 'REPL_AOF', 'REPL_NONE', 'REPL_REPLICA', 'REPL_SLAVE'],
  ...(isValkey ? ['SERVER_NAME', 'VALKEY_VERSION', 'VALKEY_VERSION_NUM'] : []),
  ...['acl_check_cmd', 'call', 'error_reply', 'log', 'pcall', 'set_repl'],
  ...['setresp', 'sha1hex', 'status_reply'],
]

const LIST_MEMBERS =
  'local names = {} for name in pairs(redis) do names[#names + 1] = name end ' +
  "table.sort(names) return table.concat(names, ' ')"

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`

describe(
  `redis.* members in functions (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile === 'redis-6.2' && 'functions are 7.0+' },
  () => {
    let connection: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      connection = await RawRedisConnection.connect('127.0.0.1', port)
    })

    after(async () => {
      connection?.close()
      await testRunner.cleanup()
    })

    async function send(...args: string[]): Promise<string> {
      connection.write(commandFrame(...args))
      return (await connection.readRawFrame()).toString()
    }

    /** Runs `check` with a function whose body, on line 2, is `body`. */
    async function withFunction(
      body: string,
      check: (name: string) => Promise<void>,
    ): Promise<void> {
      const name = `fn_${LIB}`
      const library = `#!lua name=${LIB}\nredis.register_function('${name}', function() ${body} end)`
      assert.strictEqual(await send('FUNCTION', 'LOAD', library), bulk(LIB))
      try {
        await check(name)
      } finally {
        await send('FUNCTION', 'DELETE', LIB)
      }
    }

    const expectFunction = (body: string, reply: string) =>
      withFunction(body, async name =>
        assert.strictEqual(await send('FCALL', name, '0'), reply),
      )

    test('a function has all but three, EVAL has them all', async () => {
      await expectFunction(LIST_MEMBERS, bulk(MEMBERS.join(' ')))
      assert.strictEqual(
        await send('EVAL', LIST_MEMBERS, '0'),
        bulk([...MEMBERS, ...EVAL_ONLY].sort().join(' ')),
      )
    })

    for (const member of EVAL_ONLY) {
      test(`redis.${member} is nil in a function`, async () => {
        const failure = (name: string) =>
          `-ERR user_function:2: attempt to call field '${member}' (a nil value) script: ${name}, on @user_function:2.\r\n`

        await withFunction(`return redis.${member}(1)`, async name => {
          assert.strictEqual(await send('FCALL', name, '0'), failure(name))
          await send('MULTI')
          await send('FCALL', name, '0')
          assert.strictEqual(await send('EXEC'), `*1\r\n${failure(name)}`)
        })
        await expectFunction(
          `local ok, err = pcall(redis.${member}) return {tostring(ok), err}`,
          `*2\r\n${bulk('false')}${bulk('attempt to call a nil value')}`,
        )
        await expectFunction(
          `return {type(_G.redis.${member}), type(loadstring('return redis.${member}')())}`,
          `*2\r\n${bulk('nil')}${bulk('nil')}`,
        )
        if (isValkey) {
          await expectFunction(`return type(server.${member})`, bulk('nil'))
        }
      })
    }

    for (const write of [
      'redis.call = 1',
      'redis.debug = 1',
      "rawset(redis, 'debug', 1)",
    ]) {
      test(`the table stays read-only: ${write}`, () =>
        withFunction(write, async name => {
          const place = write.startsWith('rawset') ? '' : 'user_function:2: '
          assert.strictEqual(
            await send('FCALL', name, '0'),
            `-ERR ${place}Attempt to modify a readonly table script: ${name}, on @user_function:2.\r\n`,
          )
        }))
    }

    test('functions and scripts draw from one math.random sequence', () =>
      withFunction('return math.random(1000000)', async name => {
        const draw = 'return math.random(1000000)'
        // In a MULTI, so that no other client draws in between.
        const run = async (...commands: string[][]): Promise<string> => {
          await send('MULTI')
          await send('EVAL', 'math.randomseed(5)', '0')
          for (const command of commands) await send(...command)
          return send('EXEC')
        }
        const script = ['EVAL', draw, '0']
        const fn = ['FCALL', name, '0']
        const expected = await run(script, script, script, script)
        assert.strictEqual(await run(script, fn, fn, script), expected)
        assert.strictEqual(await run(fn, script, fn, fn), expected)
      }))
  },
)
