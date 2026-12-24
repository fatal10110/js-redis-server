import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { commandCallAbort, isValkey, legacy } from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * `CONFIG acl-pubsub-default`, INFO's `acl_access_denied_*` counters and
 * `redis.acl_check_cmd`, per profile (#866). Probed on redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * The setting and the counters are the server's, which other suites use too:
 * the setting is changed and put back inside one transaction, and so is what
 * can be counted in one.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const PUBSUB_DEFAULT = legacy ? 'allchannels' : 'resetchannels'
const hasCounters = !legacy && activeProfile !== 'redis-7.0'

const bulk = (text: string): string =>
  `$${Buffer.byteLength(text)}\r\n${text}\r\n`

describe(`ACL leftovers (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let admin: RawRedisConnection
  const connections: RawRedisConnection[] = []
  const users: string[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    admin = await RawRedisConnection.connect('127.0.0.1', port)
  })

  afterEach(async () => {
    for (const connection of connections.splice(0)) connection.close()
    if (users.length > 0) {
      await send(admin, ['ACL', 'DELUSER', ...users.splice(0)])
    }
  })

  after(async () => {
    admin?.close()
    await testRunner.cleanup()
  })

  function userName(): string {
    const name = `user-${randomKey()}`
    users.push(name)
    return name
  }

  /** A new user with these rules on top of `on nopass`, logged in. */
  async function login(...rules: string[]): Promise<RawRedisConnection> {
    const user = userName()
    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'on', 'nopass', ...rules],
      OK,
    )
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    await expectReply(connection, ['AUTH', user, 'any'], OK)
    return connection
  }

  /** What EXEC replies for these commands, decoded. */
  async function transaction(
    connection: RawRedisConnection,
    commands: readonly string[][],
  ): Promise<unknown[]> {
    await expectReply(connection, ['MULTI'], OK)
    for (const command of commands) {
      await expectReply(connection, command, '+QUEUED\r\n')
    }
    connection.write(commandFrame('EXEC'))
    return (await connection.readFrame()) as unknown[]
  }

  describe('acl-pubsub-default', () => {
    test('CONFIG GET and SET', async () => {
      await expectReply(
        admin,
        ['CONFIG', 'GET', 'acl-pubsub-default'],
        `*2\r\n${bulk('acl-pubsub-default')}${bulk(PUBSUB_DEFAULT)}`,
      )
      for (const value of ['bogus', '']) {
        await expectReply(
          admin,
          ['CONFIG', 'SET', 'acl-pubsub-default', value],
          legacy
            ? `-ERR Invalid argument '${value}' for CONFIG SET 'acl-pubsub-default' - argument must be one of the following: allchannels, resetchannels\r\n`
            : "-ERR CONFIG SET failed (possibly related to argument 'acl-pubsub-default') - argument(s) must be one of the following: allchannels, resetchannels\r\n",
        )
      }
      const replies = await transaction(admin, [
        ['CONFIG', 'SET', 'acl-pubsub-default', 'AllChannels'],
        ['CONFIG', 'GET', 'acl-pubsub-default'],
        ['CONFIG', 'SET', 'acl-pubsub-default', 'RESETCHANNELS'],
        ['CONFIG', 'GET', 'acl-pubsub-default'],
        ['CONFIG', 'SET', 'acl-pubsub-default', PUBSUB_DEFAULT],
      ])
      assert.deepStrictEqual(
        [replies[1], replies[3]].map(reply => (reply as Buffer[]).map(String)),
        [
          ['acl-pubsub-default', 'allchannels'],
          ['acl-pubsub-default', 'resetchannels'],
        ],
      )
    })

    test('new and reset users follow it, the others keep their channels', async () => {
      const [open, closed, reopened] = [userName(), userName(), userName()]
      const replies = await transaction(admin, [
        ['CONFIG', 'SET', 'acl-pubsub-default', 'resetchannels'],
        ['ACL', 'SETUSER', closed],
        ['ACL', 'SETUSER', reopened],
        ['ACL', 'GETUSER', reopened],
        ['CONFIG', 'SET', 'acl-pubsub-default', 'allchannels'],
        ['ACL', 'SETUSER', open],
        ['ACL', 'SETUSER', reopened, 'reset'],
        ['ACL', 'GETUSER', open],
        ['ACL', 'GETUSER', closed],
        ['ACL', 'GETUSER', reopened],
        ['CONFIG', 'SET', 'acl-pubsub-default', PUBSUB_DEFAULT],
      ])
      // A list on 6.2, one string from 7.0.
      const channels = (reply: unknown) => String((reply as unknown[])[9])
      const all = legacy ? '*' : '&*'
      assert.deepStrictEqual(
        [replies[3], replies[7], replies[8], replies[9]].map(channels),
        ['', all, '', all],
      )
    })

    test('selectors follow it', { skip: legacy }, async () => {
      const [open, closed] = [userName(), userName()]
      const replies = await transaction(admin, [
        ['CONFIG', 'SET', 'acl-pubsub-default', 'allchannels'],
        ['ACL', 'SETUSER', open, '(+get)'],
        ['CONFIG', 'SET', 'acl-pubsub-default', 'resetchannels'],
        ['ACL', 'SETUSER', closed, '(+get)'],
        ['ACL', 'GETUSER', open],
        ['ACL', 'GETUSER', closed],
        ['CONFIG', 'SET', 'acl-pubsub-default', PUBSUB_DEFAULT],
      ])
      const channels = (reply: unknown) => {
        const [selector] = (reply as unknown[])[11] as unknown[][]
        return String(selector[5])
      }
      assert.deepStrictEqual([replies[4], replies[5]].map(channels), ['&*', ''])
    })
  })

  describe('INFO acl_access_denied_*', () => {
    const NAMES = ['auth', 'cmd', 'key', 'channel']

    /** The counters in `# Stats`, in {@link NAMES}' order. */
    function counters(info: unknown): number[] {
      const text = String(info)
      return NAMES.map(name => {
        const match = new RegExp(
          `^acl_access_denied_${name}:(\\d+)\r$`,
          'm',
        ).exec(text)
        assert.ok(match, `no acl_access_denied_${name} in ${text}`)
        return Number(match[1])
      })
    }

    const grown = (before: unknown, now: unknown): number[] => {
      const start = counters(before)
      return counters(now).map((count, i) => count - start[i])
    }

    async function info(): Promise<unknown> {
      admin.write(commandFrame('INFO', 'stats'))
      return admin.readFrame()
    }

    test('are the last lines of # Stats from 7.2', async () => {
      const text = String(await info())
      if (!hasCounters) {
        assert.doesNotMatch(text, /acl_access_denied/)
        return
      }
      const names = [
        ...NAMES,
        ...(activeProfile === 'valkey-9.0' ? ['tls_cert'] : []),
      ]
      assert.match(
        text,
        new RegExp(
          `\r\n${names.map(name => `acl_access_denied_${name}:\\d+\r\n`).join('')}$`,
        ),
      )
      assert.strictEqual(
        text.match(/acl_access_denied_/g)?.length,
        names.length,
      )
    })

    test(
      'count what a script is refused, and survive RESETSTAT',
      { skip: !hasCounters },
      async () => {
        const connection = await login(
          ...['resetchannels', '~k*', '&c*', '+get', '+publish', '+eval'],
          ...['+multi', '+exec', '+info', '+config|resetstat'],
          '+acl|dryrun',
        )
        const pcall = (args: string): string[] => [
          'EVAL',
          `return redis.pcall(${args})`,
          '0',
        ]
        const replies = await transaction(connection, [
          ['INFO', 'stats'],
          pcall("'set','k','v'"),
          pcall("'del','k'"),
          pcall("'get','zz'"),
          pcall("'publish','zz','m'"),
          ['CONFIG', 'RESETSTAT'],
          ['INFO', 'stats'],
          // Neither of these is a refusal.
          ['ACL', 'DRYRUN', users[0], 'SET', 'k', 'v'],
          ['EVAL', "return redis.acl_check_cmd('set','k','v')", '0'],
          ['INFO', 'stats'],
        ])
        assert.deepStrictEqual(grown(replies[0], replies[6]), [0, 2, 1, 1])
        assert.deepStrictEqual(grown(replies[6], replies[9]), [0, 0, 0, 0])
      },
    )

    test(
      'count logins, and commands refused when sent, queued and at EXEC',
      { skip: !hasCounters },
      async () => {
        const run = async (): Promise<number[]> => {
          const connection = await login(
            ...['resetchannels', '~k*', '&c*', '+get', '+subscribe'],
            ...['+multi', '+exec', '+acl|setuser'],
          )
          const user = users[users.length - 1]
          const start = await info()
          await send(connection, ['SET', 'k', 'v'])
          await send(connection, ['GET', 'zz'])
          await send(connection, ['SUBSCRIBE', 'zz'])
          await send(connection, ['AUTH', randomKey(), 'x'])
          await send(connection, ['HELLO', '2', 'AUTH', randomKey(), 'x'])
          await send(connection, ['MULTI'])
          await send(connection, ['SET', 'k', 'v'])
          await send(connection, ['EXEC'])
          await transaction(connection, [
            ['ACL', 'SETUSER', user, 'resetkeys'],
            ['GET', 'k'],
          ])
          return grown(start, await info())
        }
        // Another suite can be refused something meanwhile: try again.
        let counts = await run()
        for (let i = 0; i < 4 && counts.join() !== '2,2,2,1'; i++) {
          counts = await run()
        }
        assert.deepStrictEqual(counts, [2, 2, 2, 1])
      },
    )
  })

  describe('redis.acl_check_cmd', () => {
    const RULES = [
      ...['resetchannels', '~k*', '&c*', '+get', '+publish'],
      ...['+eval', '+config|get'],
    ]

    test('is missing on 6.2', { skip: !legacy }, async () => {
      await expectReply(
        admin,
        ['EVAL', 'return type(redis.acl_check_cmd)', '0'],
        bulk('nil'),
      )
    })

    test('says what the caller may run', { skip: legacy }, async () => {
      const connection = await login(...RULES)
      const cases: [string, boolean][] = [
        ["'get','k1'", true],
        ["'GET','k1'", true],
        // Neither the number of arguments nor `noscript` matters.
        ["'get'", true],
        ["'get','k1','zz'", true],
        ["'auth','x'", true],
        ["'publish','c1','m'", true],
        ["'config','get'", true],
        ["'CONFIG','GET','x'", true],
        ["'get','zz'", false],
        ["'get',1", false],
        ["'set','k1','v'", false],
        ["'set'", false],
        ["'publish','zz','m'", false],
        ["'config'", false],
        ["'config','set','x','y'", false],
        ["'multi'", false],
      ]
      for (const [args, allowed] of cases) {
        await expectReply(
          connection,
          ['EVAL', `return redis.acl_check_cmd(${args})`, '0'],
          allowed ? ':1\r\n' : '$-1\r\n',
        )
      }
      await expectReply(
        admin,
        ['EVAL', "return redis.acl_check_cmd('flushall')", '0'],
        ':1\r\n',
      )
    })

    test('formats a number as redis.call does', { skip: legacy }, async () => {
      const text = activeProfile === 'redis-7.0' ? '0.10000000000000001' : '0.1'
      const connection = await login('+get', '+eval', `~${text}`, '~12')
      for (const number of ['0.1', '12']) {
        await expectReply(
          connection,
          ['EVAL', `return redis.acl_check_cmd('get',${number})`, '0'],
          ':1\r\n',
        )
      }
    })

    test('answers a boolean in RESP3 too', { skip: legacy }, async () => {
      const connection = await login(...RULES)
      const script = (args: string) =>
        `redis.setresp(3) return redis.acl_check_cmd(${args})`
      await expectReply(connection, ['EVAL', script("'get'"), '0'], ':1\r\n')
      await expectReply(connection, ['EVAL', script("'set'"), '0'], ':0\r\n')
      await expectReply(
        connection,
        [
          'EVAL',
          "return {type(redis.acl_check_cmd('set')), type(redis.acl_check_cmd('get'))}",
          '0',
        ],
        `*2\r\n${bulk('boolean')}${bulk('boolean')}`,
      )
    })

    test('refuses what is no command', { skip: legacy }, async () => {
      const unknown = `Invalid command passed to ${isValkey ? 'server' : 'redis'}.acl_check_cmd()`
      const noArgument = `Please specify at least one argument for this ${isValkey ? '' : 'redis lib '}call`
      const badArgument = isValkey
        ? 'Command arguments must be strings or integers'
        : 'Lua redis lib command arguments must be strings or integers'
      const cases = [
        ["'nosuch'", unknown],
        ["''", unknown],
        ['1', unknown],
        ["'config','nosuch'", unknown],
        ["'config|get'", unknown],
        ['', noArgument],
        ['{}', badArgument],
        ["'get',{}", badArgument],
        ["'get',nil", badArgument],
        ["'get',true", badArgument],
        ["'nosuch',{}", badArgument],
      ]
      for (const [args, message] of cases) {
        const script = `return redis.acl_check_cmd(${args})`
        await expectReply(
          admin,
          ['EVAL', script, '0'],
          `-${commandCallAbort(script, `ERR ${message}`)}\r\n`,
        )
        await expectReply(
          admin,
          [
            'EVAL',
            `local ok, e = pcall(function() return redis.acl_check_cmd(${args}) end) return {type(e), e}`,
            '0',
          ],
          `*2\r\n${bulk('string')}${bulk(`ERR ${message}`)}`,
        )
      }
    })

    test('has a server alias on Valkey only', { skip: !isValkey }, async () => {
      await expectReply(
        admin,
        ['EVAL', "return server.acl_check_cmd('get')", '0'],
        ':1\r\n',
      )
    })

    test(
      'works in a function, not while it loads',
      { skip: legacy },
      async () => {
        const library = `lib${randomKey().replace(/\W/g, '')}`
        const load = (body: string): string[] => [
          ...['FUNCTION', 'LOAD', `#!lua name=${library}\n${body}`],
        ]
        await expectReply(
          admin,
          load("redis.acl_check_cmd('get')"),
          "-ERR Error registering functions: ERR user_function:2: Script attempted to access nonexistent global variable 'acl_check_cmd'\r\n",
        )
        await expectReply(
          admin,
          load(
            `redis.register_function('${library}', function() return redis.acl_check_cmd('get') end)`,
          ),
          bulk(library),
        )
        try {
          await expectReply(admin, ['FCALL', library, '0'], ':1\r\n')
        } finally {
          await send(admin, ['FUNCTION', 'DELETE', library])
        }
      },
    )
  })
})
