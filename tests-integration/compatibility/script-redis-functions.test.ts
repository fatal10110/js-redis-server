import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  commandCallAbort,
  isValkey,
  legacy,
  scriptSha,
} from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * What lua-redis-wasm 2.2 lets the mock answer as the server does (#894): the
 * argument checks of `redis.set_repl`, `redis.replicate_commands` after a
 * write, number arguments, 6.2's failing error handler and an error inside an
 * array `redis.pcall` returns. Probed on redis-server 6.2.14, 7.0.15, 7.2.4,
 * 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const NIL = '$-1\r\n'
const WRONGTYPE =
  'WRONGTYPE Operation against a key holding the wrong kind of value'

const SET_REPL_ARITY = isValkey
  ? 'server.set_repl() requires one argument.'
  : legacy || activeProfile === 'redis-7.0'
    ? 'redis.set_repl() requires two arguments.'
    : 'redis.set_repl() requires one argument.'
const SET_REPL_FLAGS =
  'Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.'

const bulk = (text: string): string =>
  `$${Buffer.byteLength(text)}\r\n${text}\r\n`

/** The reply to a one-line script that `message`, an `ERR` error, aborted. */
const aborted = (script: string, message: string): string =>
  `-${commandCallAbort(script, legacy ? message : `ERR ${message}`)}\r\n`

describe(`redis.* functions in scripts (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let connection: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  const expectEval = (script: string, reply: string, ...keys: string[]) =>
    expectReply(
      connection,
      ['EVAL', script, String(keys.length), ...keys],
      reply,
    )

  /** The raw reply to a command. */
  async function read(...args: string[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  describe('redis.set_repl', () => {
    for (const args of ['', '1, 2', 'nil, nil']) {
      test(`takes one argument, not (${args})`, async () => {
        const script = `return redis.set_repl(${args})`
        await expectEval(script, aborted(script, SET_REPL_ARITY))
      })
    }

    for (const flags of [
      ...['4', '-1', '1e300', '4294967296', '0/0', '1/0'],
      ...["'4'", "' 0x4 '", "'inf'", "'nan'"],
    ]) {
      test(`refuses ${flags}`, async () => {
        const script = `return redis.set_repl(${flags})`
        await expectEval(script, aborted(script, SET_REPL_FLAGS))
      })
    }

    // Anything that is no number counts as 0, and a fraction is cut off.
    for (const flags of [
      ...['0', '3', '1.5', '-0.5', "'2'", "'x'", "'7 x'", "'0b100'", "''"],
      ...['nil', 'true', '{}', 'redis.REPL_ALL'],
    ]) {
      test(`takes ${flags} and returns nothing`, async () => {
        await expectEval(`return {redis.set_repl(${flags})}`, '*0\r\n')
      })
    }

    test('its error is a string to pcall', async () => {
      const code = legacy ? '' : 'ERR '
      await expectEval(
        'local ok, e = pcall(redis.set_repl) return {tostring(ok), e}',
        `*2\r\n${bulk('false')}${bulk(code + SET_REPL_ARITY)}`,
      )
    })

    test('checks them in a function too', { skip: legacy }, async () => {
      const name = `f${randomKey().replace(/\W/g, '')}`
      const library = `#!lua name=${name}\nredis.register_function('${name}', function(keys, args)\nreturn redis.set_repl(unpack(args))\nend)`
      const suffix = ` script: ${name}, on @user_function:3.\r\n`
      await expectReply(connection, ['FUNCTION', 'LOAD', library], bulk(name))
      try {
        await expectReply(connection, ['FCALL', name, '0', '3'], NIL)
        await expectReply(
          connection,
          ['FCALL', name, '0'],
          `-ERR ${SET_REPL_ARITY}${suffix}`,
        )
        await expectReply(
          connection,
          ['FCALL', name, '0', '4'],
          `-ERR ${SET_REPL_FLAGS}${suffix}`,
        )
      } finally {
        await send(connection, ['FUNCTION', 'DELETE', name])
      }
    })

    // 6.2 replicates a script in a MULTI from its first call after a write,
    // but not while `set_repl(REPL_NONE)` holds.
    test(
      'REPL_NONE holds back the MULTI that ACL LOG tells of',
      { skip: !legacy && '6.2 only' },
      async () => {
        const user = `user-${randomKey()}`
        const key = randomKey()
        const denied = await RawRedisConnection.connect('127.0.0.1', port)
        const context = async (script: string): Promise<string> => {
          await expectReply(
            denied,
            ['EVAL', `${script} redis.pcall('incr', KEYS[1])`, '1', key],
            NIL,
          )
          const log = await read('ACL', 'LOG', '128')
          const entry = log
            .split('$5\r\ncount\r\n')
            .find(text => text.includes(bulk(user)))
          return /context\r\n\$\d+\r\n(\w+)/.exec(entry ?? '')?.[1] ?? 'none'
        }
        try {
          await expectReply(
            connection,
            ['ACL', 'SETUSER', user, 'on', 'nopass', '~*', '+@all', '-incr'],
            OK,
          )
          await expectReply(denied, ['AUTH', user, 'any'], OK)
          const set = "redis.call('set', KEYS[1], 'v')"
          assert.strictEqual(await context(`redis.set_repl(0) ${set}`), 'lua')
          assert.strictEqual(
            await context(`redis.set_repl(0) ${set} redis.set_repl(3)`),
            'lua',
          )
          assert.strictEqual(await context(`${set} redis.set_repl(0)`), 'multi')
        } finally {
          denied.close()
          await send(connection, ['ACL', 'DELUSER', user])
        }
      },
    )
  })

  describe('redis.replicate_commands', () => {
    const afterWrite = legacy ? NIL : ':1\r\n'
    const cases: [before: string, reply: string][] = [
      ['', ':1\r\n'],
      ["redis.call('get', KEYS[1])", ':1\r\n'],
      ["redis.call('publish', KEYS[1], 'x')", ':1\r\n'],
      ["redis.pcall('incr', KEYS[1], 'x')", ':1\r\n'],
      ["redis.call('set', KEYS[1], 'v')", afterWrite],
      ["redis.call('del', KEYS[2])", afterWrite],
      // A write that fails counts.
      ["redis.pcall('lpush', KEYS[1], 1)", afterWrite],
      ["redis.set_repl(0) redis.call('set', KEYS[1], 'v')", afterWrite],
    ]

    for (const [first, reply] of cases) {
      test(`after ${first || 'nothing'}`, async () => {
        const key = randomKey()
        const script = `${first} return redis.replicate_commands()`
        const args = ['EVAL', script, '2', key, `${key}-missing`]
        await expectReply(connection, ['SET', key, 'v'], OK)
        await expectReply(connection, args, reply)
        await expectReply(connection, ['MULTI'], OK)
        await expectReply(connection, args, '+QUEUED\r\n')
        await expectReply(connection, ['EXEC'], `*1\r\n${reply}`)
      })
    }
  })

  describe('a number argument', () => {
    // `%.17g`, then the shortest form, which writes an integer out from 7.2.5.
    const g17 = legacy || activeProfile === 'redis-7.0'
    const noInteger = activeProfile === 'redis-7.2'
    const cases: [number: string, sent: string][] = [
      ['0.1', g17 ? '0.10000000000000001' : '0.1'],
      ['1234567', '1234567'],
      ['1e15', noInteger ? '1e+15' : '1000000000000000'],
      ['1e17', g17 || noInteger ? '1e+17' : '100000000000000000'],
      ['1e19', '1e+19'],
      ['-0.0', g17 || noInteger ? '-0' : '0'],
    ]

    for (const [number, sent] of cases) {
      test(`${number} is sent as ${sent}`, async () => {
        await expectEval(
          `redis.call('set', KEYS[1], ${number}) return redis.call('get', KEYS[1])`,
          bulk(sent),
          randomKey(),
        )
      })

      test(
        `redis.acl_check_cmd reads ${number} as ${sent}`,
        { skip: legacy },
        async () => {
          const user = `user-${randomKey()}`
          const reader = await RawRedisConnection.connect('127.0.0.1', port)
          try {
            await expectReply(
              connection,
              ['ACL', 'SETUSER', user, 'on', 'nopass', `~${sent}`, '+@all'],
              OK,
            )
            await expectReply(reader, ['AUTH', user, 'any'], OK)
            await expectReply(
              reader,
              ['EVAL', `return redis.acl_check_cmd('get', ${number})`, '0'],
              ':1\r\n',
            )
          } finally {
            reader.close()
            await send(connection, ['ACL', 'DELUSER', user])
          }
        },
      )
    }
  })

  // 6.2's error handler adds the value to a string, and fails on these itself.
  describe('error() on 6.2', { skip: !legacy && '6.2 only' }, () => {
    for (const [script, type] of [
      ['error()', 'nil'],
      ['error(nil)', 'nil'],
      ["error({err='WRONGTYPE x'})", 'table'],
      ['error({})', 'table'],
      ['error(true)', 'boolean'],
    ]) {
      test(script, () =>
        expectEval(
          script,
          `-ERR Error running script (call to f_${scriptSha(script)}): @err_handler_def:9: err_handler_def:9: attempt to concatenate local 'err' (a ${type} value)\r\n`,
        ),
      )
    }

    test('error(5)', () =>
      expectEval('error(5)', aborted('error(5)', 'user_script:1: 5')))
  })

  // HPERSIST answers a wrong type with an error inside an array there.
  describe(
    'an error inside an array from redis.pcall',
    { skip: activeProfile !== 'valkey-9.0' && 'valkey 9.0 only' },
    () => {
      const pcall =
        "local r = redis.pcall('HPERSIST', KEYS[1], 'FIELDS', 1, 'a')"
      const cases: [rest: string, reply: string][] = [
        ['return r', `*1\r\n-${WRONGTYPE}\r\n`],
        [
          'return {type(r), #r, r[1].err}',
          `*3\r\n${bulk('table')}:1\r\n${bulk(WRONGTYPE)}`,
        ],
        ['return r[1]', `-${WRONGTYPE}\r\n`],
      ]

      for (const [rest, reply] of cases) {
        for (const resp of [2, 3]) {
          test(`${rest} after redis.setresp(${resp})`, async () => {
            const key = randomKey()
            await expectReply(connection, ['SET', key, 'v'], OK)
            await expectEval(
              `redis.setresp(${resp}) ${pcall} ${rest}`,
              reply,
              key,
            )
          })
        }
      }

      test('INFO counts it once', async () => {
        const key = randomKey()
        await expectReply(connection, ['SET', key, 'v'], OK)
        const count = async (): Promise<number> => {
          const info = await read('INFO', 'errorstats')
          return Number(/WRONGTYPE:count=(\d+)/.exec(info)?.[1] ?? 0)
        }
        const start = await count()
        await expectEval(`${pcall} return r`, `*1\r\n-${WRONGTYPE}\r\n`, key)
        assert.strictEqual((await count()) - start, 1)
      })
    },
  )
})
