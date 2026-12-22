import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * FUNCTION LOAD runs the library and takes what `redis.register_function`
 * registered (#693), and FCALL runs it as Redis does (#694). Byte for byte
 * against redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 *
 * Function names are server-wide and the real backend is never flushed, so
 * every name carries this run's tag, and every library is deleted again.
 */
const testRunner = new TestRunner()
const RUN = randomKey().replace(/[^A-Za-z0-9]/g, '')
const LIB = `lib_${RUN}`
const FN = `fn_${RUN}`

const valkey = activeProfile.startsWith('valkey-')
/** The name Valkey 8.0+ gives `redis.register_function` in its errors. */
const REGISTER = `${valkey ? 'server' : 'redis'}.register_function`
const REGISTERING = 'Error registering functions: ERR '
const NAME_RULE =
  'names can only contain letters, numbers, or underscores(_) and must be at least one character long'

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`
const error = (text: string) => `-ERR ${text}\r\n`

describe(
  `FUNCTION LOAD and FCALL (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile === 'redis-6.2' && 'functions are 7.0+' },
  () => {
    let connection: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      connection = await RawRedisConnection.connect('127.0.0.1', port)
    })

    after(async () => {
      connection.close()
      await testRunner.cleanup()
    })

    async function send(...args: string[]): Promise<string> {
      connection.write(commandFrame(...args))
      return (await connection.readRawFrame()).toString('binary')
    }

    const load = (body: string, library = LIB) =>
      send('FUNCTION', 'LOAD', `#!lua name=${library}\n${body}`)

    /** Loads a library, runs `check` and deletes it. */
    async function withLibrary(
      body: string,
      check: () => Promise<void>,
      library = LIB,
    ): Promise<void> {
      assert.strictEqual(await load(body, library), bulk(library), body)
      try {
        await check()
      } finally {
        await send('FUNCTION', 'DELETE', library)
      }
    }

    test('loads every way of registering a function', async () => {
      const bodies = [
        `local function f(keys, args) return args[1] end\nredis.register_function('${FN}', f)`,
        `local function f(keys, args) return args[1] end\nredis.register_function{function_name='${FN}', callback=f, flags={'no-writes'}}`,
        `redis.register_function('${FN}', function(keys, args) if args[1] == 'a' then return 1 elseif args[1] == 'x' then return args[1] else return 3 end end)`,
        `local reg = redis.register_function; reg('${FN}', function(keys, args) return args[1] end)`,
        `local r = redis r.register_function([[${FN}]], function(keys, args) return args[1] end)`,
        `local function add(name, f) redis.register_function(name, f) end\nlocal name = '${FN}'\nadd(name, function(keys, args) return args[1] end)\nreturn 1`,
        `redis.log(redis.LOG_DEBUG, ('loading'):upper())\nredis.register_function{FUNCTION_NAME='${FN}', Callback=function(keys, args) return args[1] end}`,
      ]
      for (const body of bodies) {
        await withLibrary(body, async () => {
          assert.strictEqual(await send('FCALL', FN, '0', 'x'), bulk('x'), body)
        })
      }
    })

    test('a number is a function name', async () => {
      // Too long to meet another run's: a number has 14 digits in Lua 5.1.
      const name = String(10_000_000_000 + Math.floor(Math.random() * 8e10))
      await withLibrary(
        `redis.register_function(${name}, function() return 1 end)`,
        async () => {
          assert.strictEqual(await send('FCALL', name, '0'), ':1\r\n')
        },
      )
    })

    test('a library must register a function', async () => {
      for (const body of ['', 'local x = 1', 'return 1']) {
        assert.strictEqual(await load(body), error('No functions registered'))
      }
    })

    test('a library sees only the library API while it loads', async () => {
      const missing = ['KEYS', 'error', 'string', 'tostring', 'math', '_G']
      for (const name of missing) {
        assert.strictEqual(
          await load(`local a = ${name}`),
          error(
            `${REGISTERING}user_function:2: Script attempted to access nonexistent global variable '${name}'`,
          ),
        )
      }
      for (const name of ['call', 'pcall', 'sha1hex', 'setresp', 'nope']) {
        assert.strictEqual(
          await load(`\nredis.${name}('PING')`),
          error(
            `${REGISTERING}user_function:3: Script attempted to access nonexistent global variable '${name}'`,
          ),
        )
      }
      for (const body of ['x = 1', 'redis.x = 1']) {
        assert.strictEqual(
          await load(body),
          error(
            `${REGISTERING}user_function:2: Attempt to modify a readonly table`,
          ),
        )
      }
    })

    test('names it hides may still be locals and fields', async () => {
      await withLibrary(
        `local type, KEYS = 7, {KEYS=5}
        --[==[ KEYS ]] ]==] local text = "KEYS\\"type"
        local o = {type=type, KEYS=KEYS.KEYS}
        function o:string() return self.type end
        redis.register_function('${FN}', function(keys, ARGV)
          return {o:string(), o.KEYS, text, ARGV[1], string.len('ab')}
        end)`,
        async () => {
          assert.strictEqual(
            await send('FCALL', FN, '0', 'x'),
            `*5\r\n:7\r\n:5\r\n${bulk('KEYS"type')}${bulk('x')}:2\r\n`,
          )
        },
      )
    })

    test('a library that fails after registering is not loaded', async () => {
      assert.strictEqual(
        await load(
          `redis.register_function('${FN}', function() return 1 end)\nlocal z = nil z.f()`,
        ),
        error(
          `${REGISTERING}user_function:3: attempt to index local 'z' (a nil value)`,
        ),
      )
      assert.strictEqual(
        await send('FCALL', FN, '0'),
        error('Function not found'),
      )
    })

    test('register_function refuses bad arguments', async () => {
      const f = 'function() end'
      const cases: Array<[string, string]> = [
        ['()', `wrong number of arguments to ${REGISTER}`],
        [`('a', ${f}, 3)`, `wrong number of arguments to ${REGISTER}`],
        [
          "('a')",
          `calling ${REGISTER} with a single argument is only applicable to Lua table (representing named arguments).`,
        ],
        [`({}, ${f})`, `first argument to ${REGISTER} must be a string`],
        ["('a', 'str')", `second argument to ${REGISTER} must be a function`],
        [`{callback=${f}}`, `${REGISTER} must get a function name argument`],
        ["{function_name='a'}", `${REGISTER} must get a callback argument`],
        [
          '{[true]=1}',
          `named argument key given to ${REGISTER} is not a string`,
        ],
        ['{foo=1}', `unknown argument given to ${REGISTER}`],
        [`{'a', ${f}}`, `unknown argument given to ${REGISTER}`],
        [
          '{function_name={}}',
          `function_name argument given to ${REGISTER} must be a string`,
        ],
        [
          '{description={}}',
          `description argument given to ${REGISTER} must be a string`,
        ],
        [
          "{callback='x'}",
          `callback argument given to ${REGISTER} must be a function`,
        ],
        [
          "{flags='no-writes'}",
          `flags argument to ${REGISTER} must be a table representing function flags`,
        ],
        ["{flags={'bad'}}", 'unknown flag given'],
        ['{flags={1}}', 'unknown flag given'],
      ]
      for (const [args, message] of cases) {
        assert.strictEqual(
          await load(`redis.register_function${args}`),
          error(REGISTERING + message),
          args,
        )
      }
    })

    // Valkey 8.1 moved these checks out of register_function.
    test('a bad or repeated name in a library is refused', async () => {
      const late = activeProfile === 'valkey-9.0'
      for (const name of ['bad name', '']) {
        assert.strictEqual(
          await load(`redis.register_function('${name}', function() end)`),
          error(
            late
              ? `Function ${NAME_RULE}`
              : `${REGISTERING}Library ${NAME_RULE}`,
          ),
        )
      }
      const register = `redis.register_function('${FN}', function() end)\n`
      assert.strictEqual(
        await load(register + register),
        error(
          `${late ? '' : REGISTERING}Function already exists in the library`,
        ),
      )
    })

    test('a function name is taken server-wide, in any case', async () => {
      const upper = FN.toUpperCase()
      const other = `other_${RUN}`
      const register = (name: string, value: number) =>
        `redis.register_function('${name}', function() return ${value} end)`
      await withLibrary(register(FN, 1), async () => {
        for (const name of [FN, upper]) {
          assert.strictEqual(
            await load(register(name, 2), other),
            error(`Function ${name} already exists`),
          )
        }
        assert.strictEqual(await send('FCALL', upper, '0'), ':1\r\n')

        await withLibrary(
          register(`second_${RUN}`, 2),
          async () => {
            // REPLACE only frees the names of the library it replaces.
            assert.strictEqual(
              await send(
                'FUNCTION',
                'LOAD',
                'REPLACE',
                `#!lua name=${other}\n${register(upper, 3)}`,
              ),
              error(`Function ${upper} already exists`),
            )
            assert.strictEqual(
              await send('FCALL', `second_${RUN}`, '0'),
              ':2\r\n',
            )
          },
          other,
        )
        assert.strictEqual(
          await send(
            'FUNCTION',
            'LOAD',
            'REPLACE',
            `#!lua name=${LIB}\n${register(upper, 4)}`,
          ),
          bulk(LIB),
        )
        assert.strictEqual(await send('FCALL', FN, '0'), ':4\r\n')
      })
    })

    test('FUNCTION LIST reports the description and the flags', async () => {
      await withLibrary(
        `redis.register_function{function_name='${FN}', callback=function() end, description='My desc', flags={'allow-stale', 'NO-WRITES', 'no-writes'}}`,
        async () => {
          assert.strictEqual(
            await send('FUNCTION', 'LIST', 'LIBRARYNAME', LIB),
            '*1\r\n*6\r\n' +
              bulk('library_name') +
              bulk(LIB) +
              bulk('engine') +
              bulk('LUA') +
              bulk('functions') +
              '*1\r\n*6\r\n' +
              bulk('name') +
              bulk(FN) +
              bulk('description') +
              bulk('My desc') +
              bulk('flags') +
              '*2\r\n+no-writes\r\n+allow-stale\r\n',
          )
        },
      )
    })

    test("a function's error names the function and its line", async () => {
      const nonexistent = (name: string) =>
        `user_function:4: Script attempted to access nonexistent global variable '${name}'`
      const wrongType =
        'Operation against a key holding the wrong kind of value'
      const cases: Array<[string, string]> = [
        ["error('boom')", 'ERR user_function:4: boom'],
        ["error('boom', 2)", 'ERR boom'],
        ["error({err='MY error'})", 'MY error'],
        ['g3 = 1', 'ERR user_function:4: Attempt to modify a readonly table'],
        // EVAL's KEYS and ARGV are not there: a function gets arguments.
        ['return KEYS', `ERR ${nonexistent('KEYS')}`],
        ['return ARGV[1]', `ERR ${nonexistent('ARGV')}`],
        ['return nope', `ERR ${nonexistent('nope')}`],
        [
          `redis.call('SET', keys[1], 'v') return redis.call('LPUSH', keys[1], 'v')`,
          `WRONGTYPE ${wrongType}`,
        ],
        // A `redis` captured at load is still the library API.
        ["return captured.call('PING')", `ERR ${nonexistent('call')}`],
        [
          "captured.register_function('g', function() end)",
          `ERR ${REGISTER} can only be called on FUNCTION LOAD command`,
        ],
      ]
      const key = randomKey()
      for (const [body, message] of cases) {
        await withLibrary(
          `local captured = redis\nredis.register_function('${FN}', function(keys, args)\n${body} end)`,
          async () => {
            assert.strictEqual(
              await send('FCALL', FN.toUpperCase(), '1', key),
              `-${message} script: ${FN}, on @user_function:4.\r\n`,
            )
          },
        )
      }
      await send('DEL', key)
    })

    test('a no-writes function cannot write', async () => {
      await withLibrary(
        `redis.register_function{function_name='${FN}', flags={'no-writes'}, callback=function(keys)\nreturn redis.call('SET', keys[1], 'v') end}`,
        async () => {
          assert.strictEqual(
            await send('FCALL', FN, '1', randomKey()),
            error(
              `Write commands are not allowed from read-only scripts. script: ${FN}, on @user_function:3.`,
            ),
          )
        },
      )
    })

    test('a called function has the whole script API', async () => {
      await withLibrary(
        `redis.register_function('${FN}', function(keys, args) return {type(redis.call), type(redis.register_function), type(string), #keys, #args} end)`,
        async () => {
          assert.strictEqual(
            await send('FCALL', FN, '1', 'k', 'a', 'b'),
            `*5\r\n${bulk('function')}${bulk('nil')}${bulk('table')}:1\r\n:2\r\n`,
          )
        },
      )
    })
  },
)
