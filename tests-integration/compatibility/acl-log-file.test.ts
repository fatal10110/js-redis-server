import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { isValkey, legacy, subcommandArity } from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * ACL CAT, GENPASS, LOG, SAVE and LOAD, per profile (#343, #344). The server
 * is shared and its log is too, so every test looks for the entries of its own
 * users; tests/mock-acl-log.test.ts covers LOG RESET and `acllog-max-len`.
 */
const testRunner = new TestRunner()

// 7.2 added the id and the timestamps of a log entry, and re-executes a woken
// command.
const before72 = legacy || activeProfile === 'redis-7.0'
const OK = '+OK\r\n'
const NOT_AN_INTEGER = '-ERR value is not an integer or out of range\r\n'

// prettier-ignore
const CATEGORIES = [
  'keyspace', 'read', 'write', 'set', 'sortedset', 'list', 'hash', 'string',
  'bitmap', 'hyperloglog', 'geo', 'stream', 'pubsub', 'admin', 'fast', 'slow',
  'blocking', 'dangerous', 'connection', 'transaction', 'scripting',
]

type LogEntry = Record<string, string>

describe(`ACL CAT, GENPASS, LOG, SAVE, LOAD (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** A new user with these rules on top of `on nopass`, logged in. */
  async function login(...rules: string[]) {
    const user = `user-${randomKey()}`
    users.push(user)
    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'on', 'nopass', ...rules],
      OK,
    )
    const connection = await connect()
    await expectReply(connection, ['AUTH', user, 'any'], OK)
    return { user, connection }
  }

  async function strings(...args: string[]): Promise<string[]> {
    admin.write(commandFrame(...args))
    return ((await admin.readFrame()) as unknown[]).map(String)
  }

  /** The user's log entries, newest first. */
  async function logOf(user: string): Promise<LogEntry[]> {
    admin.write(commandFrame('ACL', 'LOG', '1000'))
    const entries = (await admin.readFrame()) as unknown[][]
    return entries
      .map(fields => {
        const entry: LogEntry = {}
        for (let i = 0; i < fields.length; i += 2) {
          entry[String(fields[i])] = String(fields[i + 1])
        }
        return entry
      })
      .filter(entry => entry.username === user)
  }

  /** What the tests compare of an entry. */
  function summary(entry: LogEntry): string {
    const { count, reason, context, object } = entry
    return `${count} ${reason} ${context} ${object}`
  }

  /** The error of a count of arguments the command itself refuses. */
  function syntaxError(sub: string): string {
    return `-ERR ${legacy ? 'U' : 'u'}nknown subcommand or wrong number of arguments for '${sub}'. Try ACL HELP.\r\n`
  }

  test('ACL CAT lists the categories', async () => {
    const listed = await strings('ACL', 'CAT')
    // The real Redis 8.0 image adds those of its bundled modules.
    assert.deepStrictEqual(listed.slice(0, CATEGORIES.length), CATEGORIES)
    if (activeProfile !== 'redis-8.0') {
      assert.strictEqual(listed.length, CATEGORIES.length)
    }
  })

  test('ACL CAT lists the commands of a category', async () => {
    // Real servers answer in a random order.
    const inCategory = async (name: string) =>
      (await strings('ACL', 'CAT', name)).sort()

    const transaction = ['discard', 'exec', 'multi', 'unwatch', 'watch']
    assert.deepStrictEqual(await inCategory('transaction'), transaction)
    assert.deepStrictEqual(await inCategory('TransAction'), transaction)
    assert.deepStrictEqual(await inCategory('hyperloglog'), [
      'pfadd',
      'pfcount',
      'pfdebug',
      'pfmerge',
      'pfselftest',
    ])

    const stream = await inCategory('stream')
    assert.ok(stream.includes('xadd'))
    assert.strictEqual(stream.includes('xgroup'), legacy)
    assert.strictEqual(stream.includes('xgroup|create'), !legacy)
    assert.strictEqual(stream.length, legacy ? 15 : 23)
  })

  test('ACL CAT refuses an unknown category', async () => {
    const refused = (name: string) => `-ERR Unknown category '${name}'\r\n`
    await expectReply(admin, ['ACL', 'CAT', 'Nope'], refused('Nope'))
    await expectReply(admin, ['ACL', 'CAT', '@string'], refused('@string'))
    await expectReply(admin, ['ACL', 'CAT', ''], refused(''))
    await expectReply(
      admin,
      ['ACL', 'CAT', 'x'.repeat(140)],
      refused('x'.repeat(legacy ? 140 : 128)),
    )
    await expectReply(admin, ['ACL', 'CAT', 'a\r\nb\0c'], refused('a  b'))
  })

  test('ACL GENPASS answers a hex digit for every four bits', async () => {
    const digits: [bits: string[], length: number][] = [
      [[], 64],
      [['1'], 1],
      [['4'], 1],
      [['5'], 2],
      [['128'], 32],
      [['4096'], 1024],
    ]
    for (const [bits, length] of digits) {
      admin.write(commandFrame('ACL', 'GENPASS', ...bits))
      assert.match(
        (await admin.readRawFrame()).toString(),
        new RegExp(`^\\$${length}\r\n[0-9a-f]{${length}}\r\n$`),
      )
    }
    admin.write(commandFrame('ACL', 'GENPASS'))
    const first = String(await admin.readFrame())
    admin.write(commandFrame('ACL', 'GENPASS'))
    assert.notStrictEqual(String(await admin.readFrame()), first)
  })

  test('ACL GENPASS refuses other bit counts', async () => {
    for (const bits of ['0', '-1', '4097']) {
      await expectReply(
        admin,
        ['ACL', 'GENPASS', bits],
        '-ERR ACL GENPASS argument must be the number of bits for the output password, a positive number up to 4096\r\n',
      )
    }
    for (const bits of ['abc', '', '1.5', '9223372036854775808']) {
      await expectReply(admin, ['ACL', 'GENPASS', bits], NOT_AN_INTEGER)
    }
  })

  test('too many arguments', async () => {
    await expectReply(admin, ['ACL', 'cat', 'set', 'x'], syntaxError('cat'))
    await expectReply(
      admin,
      ['ACL', 'GENPASS', '1', '2'],
      syntaxError('GENPASS'),
    )
    await expectReply(admin, ['ACL', 'LOG', '1', '2'], syntaxError('LOG'))
    await expectReply(admin, ['ACL', 'LOG', 'reset', 'x'], syntaxError('LOG'))
  })

  test('ACL LOG records what a user is refused', async () => {
    const { user, connection } = await login(
      '+@all',
      '-get',
      '~mine:*',
      'resetchannels',
      '&news',
    )
    const startedAt = Date.now()
    await send(connection, ['gEt', 'mine:1'])
    await send(connection, ['MSET', 'mine:1', '1', 'other', '2'])
    await send(connection, ['PUBLISH', 'private', 'x'])

    const entries = await logOf(user)
    assert.deepStrictEqual(entries.map(summary), [
      '1 channel toplevel private',
      '1 key toplevel other',
      '1 command toplevel get',
    ])
    const [newest, middle] = entries
    assert.deepStrictEqual(Object.keys(newest), [
      'count',
      'reason',
      'context',
      'object',
      'username',
      'age-seconds',
      'client-info',
      ...(before72
        ? []
        : ['entry-id', 'timestamp-created', 'timestamp-last-updated']),
    ])
    assert.match(newest['age-seconds'], /^\d+(\.\d+)?$/)
    assert.match(
      newest['client-info'],
      new RegExp(`^id=\\d+ addr=.* cmd=publish user=${user} .*[^\n]$`),
    )
    if (!before72) {
      assert.ok(Number(newest['entry-id']) > Number(middle['entry-id']))
      // The clocks of a container and its host may differ a little.
      const created = Number(newest['timestamp-created'])
      assert.ok(Math.abs(created - startedAt) < 60_000)
      assert.strictEqual(newest['timestamp-last-updated'], String(created))
    }
  })

  test('ACL LOG names a refused subcommand in full from 7.0', async () => {
    const { user, connection } = await login('+@all', '-config')
    await send(connection, ['CONFIG', 'GET', 'maxmemory'])
    assert.deepStrictEqual((await logOf(user)).map(summary), [
      `1 command toplevel ${legacy ? 'config' : 'config|get'}`,
    ])
  })

  test('ACL LOG records a failed AUTH and HELLO under the name it gave', async () => {
    const user = `user-${randomKey()}`
    const connection = await connect()
    await send(connection, ['aUTH', user, 'bad'])
    await send(connection, ['HELLO', '2', 'AUTH', user, 'bad'])
    await send(connection, ['aUTH', user, 'bad'])

    const entries = await logOf(user)
    assert.deepStrictEqual(entries.map(summary), [
      '2 auth toplevel aUTH',
      '1 auth toplevel HELLO',
    ])
    assert.match(entries[0]['client-info'], / cmd=auth user=default /)
    if (!before72) {
      const [first, second] = entries.map(entry => Number(entry['entry-id']))
      assert.ok(first < second)
      const {
        'timestamp-created': created,
        'timestamp-last-updated': updated,
      } = entries[0]
      assert.ok(Number(created) <= Number(updated))
    }
  })

  test('ACL LOG tells transactions and scripts apart', async () => {
    const { user, connection } = await login('+@all', '~*', '-get')
    const script = ['EVAL', "return redis.pcall('get', KEYS[1])", '1', 'k']

    await send(connection, script)
    assert.deepStrictEqual((await logOf(user)).map(summary), [
      '1 command lua get',
    ])

    // Refused as it is queued.
    await send(connection, ['MULTI'])
    await send(connection, ['GET', 'k'])
    await send(connection, ['DISCARD'])
    assert.deepStrictEqual((await logOf(user)).map(summary), [
      '1 command multi get',
      '1 command lua get',
    ])

    await send(connection, ['MULTI'])
    await send(connection, script)
    await send(connection, ['EXEC'])
    assert.deepStrictEqual(
      (await logOf(user)).map(summary),
      legacy
        ? ['2 command multi get', '1 command lua get']
        : ['2 command lua get', '1 command multi get'],
    )

    // Refused by EXEC, the rules having changed.
    await send(connection, ['MULTI'])
    await expectReply(connection, ['STRLEN', 'k'], '+QUEUED\r\n')
    await expectReply(admin, ['ACL', 'SETUSER', user, '-strlen'], OK)
    await send(connection, ['EXEC'])
    assert.strictEqual(
      summary((await logOf(user))[0]),
      '1 command multi strlen',
    )
  })

  test('ACL LOG says multi on 6.2 once a script has written', async () => {
    const contextsAfter = async (before: string) => {
      const { user, connection } = await login(
        '+@all',
        '~*',
        '&*',
        '-get',
        '-append',
      )
      const key = `script:${randomKey()}`
      await expectReply(
        connection,
        [
          'EVAL',
          `redis.pcall('get', KEYS[1]) ${before} redis.pcall('get', KEYS[1]) return 1`,
          '1',
          key,
        ],
        ':1\r\n',
      )
      await send(admin, ['DEL', key])
      return (await logOf(user))
        .filter(entry => entry.object === 'get')
        .map(summary)
    }
    const written = legacy
      ? ['1 command multi get', '1 command lua get']
      : ['2 command lua get']
    const unwritten = ['2 command lua get']

    for (const [call, expected] of [
      ["redis.call('set', KEYS[1], '1')", written],
      // It changes nothing, or fails, but it is a write.
      ["redis.call('del', KEYS[1])", written],
      ["redis.pcall('incrby', KEYS[1], 'x')", written],
      ["redis.pcall('append', KEYS[1], 'x')", unwritten],
      ["redis.call('strlen', KEYS[1])", unwritten],
      ["redis.call('publish', KEYS[1], 'x')", unwritten],
    ] as const) {
      assert.deepStrictEqual(await contextsAfter(call), expected, call)
    }
  })

  test('ACL LOG records once a woken command the rules refuse', async () => {
    const key = `list:${randomKey()}`
    const { user, connection } = await login('+@all', '~*')
    connection.write(commandFrame('CLIENT', 'ID'))
    const id = String(await connection.readFrame())
    connection.write(commandFrame('BLPOP', key, '0'))
    const deadline = Date.now() + 5000
    for (;;) {
      admin.write(commandFrame('CLIENT', 'LIST', 'ID', id))
      if (/ flags=b /.test((await admin.readRawFrame()).toString())) break
      assert.ok(Date.now() < deadline, 'BLPOP never blocked')
      await delay(10)
    }

    await expectReply(admin, ['ACL', 'SETUSER', user, 'resetkeys'], OK)
    await send(admin, ['RPUSH', key, 'x'])
    await connection.readRawFrame()
    await send(admin, ['DEL', key])
    // Before 7.2 the client is served without another check.
    const entries = await logOf(user)
    assert.deepStrictEqual(
      entries.map(summary),
      before72 ? [] : [`1 key toplevel ${key}`],
    )
    // No longer blocked when it is refused.
    for (const entry of entries) {
      assert.match(entry['client-info'], / flags=N .* cmd=blpop /)
    }
  })

  test('ACL LOG takes how many entries to list', async () => {
    const { connection } = await login('+@all', '-get', '-set')
    await send(connection, ['GET', 'k'])
    await send(connection, ['SET', 'k', 'v'])
    const length = async (count: string): Promise<number> => {
      admin.write(commandFrame('ACL', 'LOG', count))
      return ((await admin.readFrame()) as unknown[]).length
    }
    assert.strictEqual(await length('2'), 2)
    assert.strictEqual(await length('1'), 1)
    await expectReply(admin, ['ACL', 'LOG', '0'], '*0\r\n')
    await expectReply(admin, ['ACL', 'LOG', '-1'], '*0\r\n')
    await expectReply(admin, ['ACL', 'LOG', 'abc'], NOT_AN_INTEGER)
  })

  test('ACL LOG entries are maps on RESP3', async () => {
    const { user, connection } = await login('+@all', '-get')
    await send(connection, ['GET', 'k'])
    const resp3 = await connect()
    await send(resp3, ['HELLO', '3'])
    resp3.write(commandFrame('ACL', 'LOG', '1000'))
    const reply = (await resp3.readRawFrame()).toString()
    const entry = reply
      .split(/(?=%\d+\r\n\$5\r\ncount\r\n)/)
      .find(text => text.includes(`\r\n${user}\r\n$11\r\nage-seconds`))
    assert.match(
      entry ?? '',
      new RegExp(
        `^%${before72 ? 7 : 10}\r\n\\$5\r\ncount\r\n:1\r\n.*\\$11\r\nage-seconds\r\n,\\d[0-9.e-]*\r\n\\$11\r\nclient-info\r\n`,
        's',
      ),
    )
  })

  test('ACL SAVE and LOAD need an ACL file', async () => {
    const noFile = isValkey
      ? '-ERR This instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a configuration file set) in order to store users in the configuration.\r\n'
      : '-ERR This Redis instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis configuration file set) in order to store users in the Redis configuration.\r\n'
    for (const sub of ['SAVE', 'load']) {
      await expectReply(admin, ['ACL', sub], noFile)
      // 6.2 looks for the file first.
      await expectReply(
        admin,
        ['ACL', sub, 'x'],
        legacy ? noFile : `-${subcommandArity('acl', sub)}\r\n`,
      )
    }
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'aclfile'],
      '*2\r\n$7\r\naclfile\r\n$0\r\n\r\n',
    )
    await expectReply(
      admin,
      ['CONFIG', 'SET', 'aclfile', 'users.acl'],
      legacy
        ? '-ERR Unsupported CONFIG parameter: aclfile\r\n'
        : "-ERR CONFIG SET failed (possibly related to argument 'aclfile') - can't set immutable config\r\n",
    )
  })

  test('COMMAND INFO knows the subcommands from 7.0', async () => {
    const admins = ['acl|log', 'acl|save', 'acl|load']
    for (const [name, arity] of [
      ['acl|cat', -2],
      ['acl|genpass', -2],
      ['acl|log', -2],
      ['acl|save', 2],
      ['acl|load', 2],
    ] as const) {
      admin.write(commandFrame('COMMAND', 'INFO', name))
      const [info] = (await admin.readFrame()) as [unknown[] | null]
      if (legacy) {
        assert.strictEqual(info, null)
        continue
      }
      assert.ok(info)
      assert.strictEqual(String(info[0]), name)
      assert.strictEqual(Number(info[1]), arity)
      assert.strictEqual(
        (info[6] as unknown[]).map(String).includes('@admin'),
        admins.includes(name),
      )
    }
  })
})
