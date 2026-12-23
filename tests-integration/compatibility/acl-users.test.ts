import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createHash } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { commandCallAbort, legacy, unknownSubcommand } from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectBulk, expectReply, send } from '../raw-tcp/helpers'

/**
 * ACL users, per profile (#342): SETUSER / GETUSER / LIST / USERS / DELUSER,
 * logging in as a user, and what a user is refused. The server is shared, so
 * every user has a name of its own and is deleted, and `default` is left
 * alone (tests/mock-acl-users.test.ts changes it).
 */
const testRunner = new TestRunner()

// 7.2 records the command rules, flags new users `sanitize-payload` and names
// the user in a refusal.
const before72 = legacy || activeProfile === 'redis-7.0'
const SANITIZE = before72 ? '' : ' sanitize-payload'
const OK = '+OK\r\n'
const WRONGPASS =
  '-WRONGPASS invalid username-password pair or user is disabled.\r\n'

const sha256 = (text: string): string =>
  createHash('sha256').update(text).digest('hex')

const bulk = (text: string): string =>
  `$${Buffer.byteLength(text)}\r\n${text}\r\n`

const bulks = (texts: readonly string[]): string =>
  `*${texts.length}\r\n${texts.map(bulk).join('')}`

describe(`ACL users (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  function userName(): string {
    const name = `user-${randomKey()}`
    users.push(name)
    return name
  }

  /** A new user with these rules on top of `on nopass`, logged in. */
  async function login(...rules: string[]) {
    const user = userName()
    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'on', 'nopass', ...rules],
      OK,
    )
    const connection = await connect()
    await expectReply(connection, ['AUTH', user, 'any'], OK)
    return { user, connection }
  }

  async function listLine(user: string): Promise<string | undefined> {
    admin.write(commandFrame('ACL', 'LIST'))
    const lines = (await admin.readFrame()) as Buffer[]
    return lines
      .map(line => line.toString())
      .find(line => line.startsWith(`user ${user} `))
  }

  /** Send a command that blocks, and wait until it does. */
  async function block(connection: RawRedisConnection, ...args: string[]) {
    connection.write(commandFrame('CLIENT', 'ID'))
    const id = String(await connection.readFrame())
    connection.write(commandFrame(...args))
    const deadline = Date.now() + 5000
    for (;;) {
      admin.write(commandFrame('CLIENT', 'LIST', 'ID', id))
      if (/ flags=b /.test((await admin.readRawFrame()).toString())) return
      assert.ok(Date.now() < deadline, `${args[0]} never blocked`)
      await delay(10)
    }
  }

  /** The `commands` field of ACL GETUSER. */
  async function commandRules(user: string): Promise<string> {
    admin.write(commandFrame('ACL', 'GETUSER', user))
    return String(((await admin.readFrame()) as Buffer[])[5])
  }

  /** `-NOPERM` for a command, by its full name. */
  function deniedCommand(user: string, command: string): string {
    if (!before72) {
      return `NOPERM User ${user} has no permissions to run the '${command}' command`
    }
    return legacy
      ? `NOPERM this user has no permissions to run the '${command.split('|')[0]}' command or its subcommand`
      : `NOPERM this user has no permissions to run the '${command}' command`
  }

  const DENIED_KEY = before72
    ? '-NOPERM this user has no permissions to access one of the keys used as arguments\r\n'
    : '-NOPERM No permissions to access a key\r\n'
  const DENIED_CHANNEL = before72
    ? '-NOPERM this user has no permissions to access one of the channels used as arguments\r\n'
    : '-NOPERM No permissions to access a channel\r\n'

  test('a new user is off and may do nothing', async () => {
    const user = userName()
    await expectReply(admin, ['ACL', 'GETUSER', user], '$-1\r\n')
    await expectReply(admin, ['ACL', 'SETUSER', user], OK)

    await expectReply(
      admin,
      ['ACL', 'GETUSER', user],
      legacy
        ? '*10\r\n' +
            bulk('flags') +
            bulks(['off', 'allchannels']) +
            bulk('passwords') +
            '*0\r\n' +
            bulk('commands') +
            bulk('-@all') +
            bulk('keys') +
            '*0\r\n' +
            bulk('channels') +
            bulks(['*'])
        : '*12\r\n' +
            bulk('flags') +
            bulks(['off', ...(before72 ? [] : ['sanitize-payload'])]) +
            bulk('passwords') +
            '*0\r\n' +
            bulk('commands') +
            bulk('-@all') +
            bulk('keys') +
            bulk('') +
            bulk('channels') +
            bulk('') +
            bulk('selectors') +
            '*0\r\n',
    )
    assert.strictEqual(
      await listLine(user),
      legacy
        ? `user ${user} off &* -@all`
        : `user ${user} off${SANITIZE} resetchannels -@all`,
    )
  })

  test('GETUSER and LIST show passwords, keys, channels and commands', async () => {
    const user = userName()
    await expectReply(
      admin,
      // prettier-ignore
      ['ACL', 'SETUSER', user, 'ON', '>one', '>two', '>one', '<two', `#${sha256('three')}`, 'resetchannels', '&news.*', '~a:*', '~b', '+GET'],
      OK,
    )
    const hashes = [sha256('one'), sha256('three')]

    await expectReply(
      admin,
      ['ACL', 'GETUSER', user],
      `*${legacy ? 10 : 12}\r\n` +
        bulk('flags') +
        bulks(['on', ...(before72 ? [] : ['sanitize-payload'])]) +
        bulk('passwords') +
        bulks(hashes) +
        bulk('commands') +
        bulk('-@all +get') +
        bulk('keys') +
        (legacy ? bulks(['a:*', 'b']) : bulk('~a:* ~b')) +
        bulk('channels') +
        (legacy ? bulks(['news.*']) : bulk('&news.*')) +
        (legacy ? '' : bulk('selectors') + '*0\r\n'),
    )
    assert.strictEqual(
      await listLine(user),
      `user ${user} on${SANITIZE} #${hashes[0]} #${hashes[1]} ~a:* ~b resetchannels &news.* -@all +get`,
    )
  })

  test('GETUSER is a map with a set of flags on RESP3', async () => {
    const user = userName()
    await send(admin, ['ACL', 'SETUSER', user, 'reset', 'allkeys'])
    const connection = await connect()
    await send(connection, ['HELLO', '3'])

    connection.write(commandFrame('ACL', 'GETUSER', user))
    const reply = (await connection.readRawFrame()).toString()
    const flags = legacy ? ['allkeys', 'allchannels'] : []
    // `reset` leaves the flag behind, on every version.
    const all = ['off', ...flags, 'sanitize-payload']
    assert.ok(
      reply.startsWith(
        `%${legacy ? 5 : 6}\r\n${bulk('flags')}~${all.length}\r\n${all.map(bulk).join('')}`,
      ),
      reply,
    )
    await expectReply(connection, ['ACL', 'GETUSER', `none-${user}`], '_\r\n')
  })

  test('the command rules GETUSER reports', async () => {
    const user = userName()
    // Each with what 6.2, 7.0 and 7.2+ report. The first two work the rules
    // out from the commands allowed.
    const cases: [string[], string, string, string][] = [
      [['+@all'], '+@all', '+@all', '+@all'],
      [
        ['-@all', '+@READ', '-MGET'],
        '-@all +@read -mget',
        '-@all +@read -mget',
        '-@all +@read -mget',
      ],
      [
        ['+@all', '-@dangerous', '+acl|whoami'],
        '+@all -@dangerous +acl|whoami',
        '+@all -@dangerous',
        '+@all -@dangerous +acl|whoami',
      ],
      [
        ['-@all', '+get', '+set', '-set'],
        '-@all +get',
        '-@all +get',
        '-@all +get -set',
      ],
      [
        ['-@all', '+client|id', '+client'],
        '-@all +client',
        '-@all +client',
        '-@all +client',
      ],
      [
        ['nocommands', '+select|0', '+SELECT|1'],
        '-@all +select|0 +select|1',
        '-@all +select|0 +select|1',
        '-@all +select|0 +select|1',
      ],
    ]
    for (const [rules, on62, on70, on72] of cases) {
      await expectReply(admin, ['ACL', 'SETUSER', user, ...rules], OK)
      assert.strictEqual(
        await commandRules(user),
        legacy ? on62 : before72 ? on70 : on72,
        rules.join(' '),
      )
    }
  })

  test(
    'selectors and read or write key patterns',
    { skip: legacy },
    async () => {
      const run = randomKey()
      const [own, written, read] = [`own:${run}`, `w:${run}`, `r:${run}`]
      const { user, connection } = await login(
        ...[`~${own}`, '+get', `(+set ~${written}`, `%R~${read})`],
        `(+strlen %R~${read})`,
      )
      assert.strictEqual(
        await listLine(user),
        `user ${user} on nopass${SANITIZE} ~${own} resetchannels -@all +get (~${written} %R~${read} resetchannels -@all +set) (%R~${read} resetchannels -@all +strlen)`,
      )

      await expectReply(connection, ['GET', own], '$-1\r\n')
      await expectReply(connection, ['GET', written], DENIED_KEY)
      await expectReply(connection, ['STRLEN', read], ':0\r\n')
      await expectReply(connection, ['SET', read, '1'], DENIED_KEY)

      await expectReply(admin, ['ACL', 'SETUSER', user, 'clearselectors'], OK)
      await expectReply(
        connection,
        ['STRLEN', read],
        `-${deniedCommand(user, 'strlen')}\r\n`,
      )
      await expectReply(
        admin,
        ['ACL', 'SETUSER', user, 'on', '(+get', '~a'],
        "-ERR Unmatched parenthesis in acl selector starting at '(+get'.\r\n",
      )
    },
  )

  test('a refused rule changes nothing', async () => {
    const user = userName()
    const cases: [string[], string][] = [
      [['+nocmd'], 'Unknown command or category name in ACL'],
      [['+@nope'], 'Unknown command or category name in ACL'],
      [['-get|x'], 'Unknown command or category name in ACL'],
      [['+client|'], 'Syntax error'],
      [['bogus'], 'Syntax error'],
      [
        ['<absent'],
        'The password you are trying to remove from the user does not exist',
      ],
      [
        ['#abc'],
        'The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters',
      ],
      [
        ['~*', '~x'],
        "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns",
      ],
      [
        ['allchannels', '&x'],
        "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect. Try 'resetchannels' to start with an empty list of channels",
      ],
      ...(legacy
        ? ([[['(+get)'], 'Syntax error']] as [string[], string][])
        : ([
            [
              ['+client|id|x'],
              'Allowing first-arg of a subcommand is not supported',
            ],
            [['+config|nope'], 'Unknown command or category name in ACL'],
          ] as [string[], string][])),
    ]
    for (const [rules, why] of cases) {
      await expectReply(
        admin,
        ['ACL', 'SETUSER', user, 'on', ...rules],
        `-ERR Error in ACL SETUSER modifier '${rules.at(-1)}': ${why}\r\n`,
      )
    }
    await expectReply(admin, ['ACL', 'GETUSER', user], '$-1\r\n')
    await expectReply(
      admin,
      ['ACL', 'SETUSER', 'a b'],
      "-ERR Usernames can't contain spaces or null characters\r\n",
    )
  })

  test('USERS and DELUSER', async () => {
    const [first, second] = [`b-${userName()}`, `a-${userName()}`]
    users.push(first, second)
    await send(admin, ['ACL', 'SETUSER', first])
    await send(admin, ['ACL', 'SETUSER', second])

    admin.write(commandFrame('ACL', 'USERS'))
    const names = ((await admin.readFrame()) as Buffer[]).map(String)
    assert.ok(names.includes('default'))
    assert.ok(names.indexOf(second) !== -1)
    assert.ok(names.indexOf(second) < names.indexOf(first))

    await expectReply(
      admin,
      ['ACL', 'DELUSER', first, 'default'],
      "-ERR The 'default' user cannot be removed\r\n",
    )
    await expectReply(
      admin,
      ['ACL', 'DELUSER', first, first, `none-${first}`, second],
      ':2\r\n',
    )
    await expectReply(admin, ['ACL', 'GETUSER', first], '$-1\r\n')
  })

  test('logging in as a user', async () => {
    const user = userName()
    await send(admin, ['ACL', 'SETUSER', user, '>pw', '+@all', '~*'])
    const connection = await connect()
    await expectReply(connection, ['AUTH', user, 'pw'], WRONGPASS)

    await send(admin, ['ACL', 'SETUSER', user, 'on'])
    await expectReply(connection, ['AUTH', user, 'no'], WRONGPASS)
    await expectReply(connection, ['AUTH', `none-${user}`, 'pw'], WRONGPASS)
    await expectReply(connection, ['ACL', 'WHOAMI'], bulk('default'))

    connection.write(commandFrame('HELLO', '2', 'AUTH', user, 'pw'))
    assert.ok(Array.isArray(await connection.readFrame()))
    await expectReply(connection, ['ACL', 'WHOAMI'], bulk(user))
    connection.write(commandFrame('CLIENT', 'INFO'))
    assert.match(
      String(await connection.readFrame()),
      new RegExp(` user=${user} `),
    )

    // Turning the user off keeps its connections, and RESET leaves it.
    await send(admin, ['ACL', 'SETUSER', user, 'off'])
    await expectReply(connection, ['PING'], '+PONG\r\n')
    await expectReply(connection, ['AUTH', user, 'pw'], WRONGPASS)
    await expectReply(connection, ['RESET'], '+RESET\r\n')
    await expectReply(connection, ['ACL', 'WHOAMI'], bulk('default'))
  })

  test('CLIENT KILL USER takes the names of users', async () => {
    const { user, connection } = await login('+@all')
    await expectReply(
      admin,
      ['CLIENT', 'KILL', 'USER', `none-${user}`],
      `-ERR No such user 'none-${user}'\r\n`,
    )
    await expectReply(admin, ['CLIENT', 'KILL', 'USER', user], ':1\r\n')
    await connection.readUntilClose()
  })

  test('DELUSER closes the connections of the user', async () => {
    const { user, connection } = await login('+@all')
    const own = await connect()
    await expectReply(own, ['AUTH', user, 'x'], OK)

    own.write(commandFrame('ACL', 'DELUSER', user))
    assert.strictEqual((await own.readUntilClose()).toString(), ':1\r\n')
    await connection.readUntilClose()
  })

  test('SETUSER closes subscribers of a channel it takes away', async () => {
    const { user, connection } = await login(
      ...['resetchannels', '&a*', '&b', '+subscribe', '+psubscribe', '+ping'],
    )
    const other = await connect()
    await expectReply(other, ['AUTH', user, 'x'], OK)
    await send(other, ['SUBSCRIBE', 'b'])
    await expectReply(connection, ['SUBSCRIBE', 'c'], DENIED_CHANNEL)
    // A pattern has to be spelled as in the rule.
    await expectReply(connection, ['PSUBSCRIBE', 'ab*'], DENIED_CHANNEL)
    await send(connection, ['PSUBSCRIBE', 'a*'])

    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'resetchannels', '&b'],
      OK,
    )
    await connection.readUntilClose()
    other.write(commandFrame('PING'))
    assert.deepStrictEqual(
      ((await other.readFrame()) as Buffer[]).map(String),
      ['pong', ''],
    )
  })

  test('SETUSER closes nobody while the user has no channel rule to lose', async () => {
    const user = userName()
    await send(admin, [
      ...['ACL', 'SETUSER', user, 'on', 'nopass', 'resetchannels', '+@all'],
    ])
    // Subscribed as another user, to a channel this one never had.
    const connection = await connect()
    await send(connection, ['HELLO', '3'])
    await send(connection, ['SUBSCRIBE', 'c'])
    await expectReply(connection, ['AUTH', user, 'x'], OK)

    // 6.2 closes it when a rule goes, 7.0+ at any change once there is one.
    const harmless = legacy ? ['+get', '&zz', '+get'] : ['+get', '&zz']
    for (const rule of harmless) {
      await expectReply(admin, ['ACL', 'SETUSER', user, rule], OK)
      await expectReply(connection, ['PING'], '+PONG\r\n')
    }
    const closing = legacy ? 'resetchannels' : '+get'
    await expectReply(admin, ['ACL', 'SETUSER', user, closing], OK)
    await connection.readUntilClose()
  })

  // From 7.2 a key that is ready makes the server run the command again, the
  // ACL check included; before, the client is served straight from the key.
  test('a blocked command is checked again when a key wakes it', async () => {
    const element = (key: string) => bulks([key, 'v'])
    const cases = [
      {
        command: (key: string) => ['BLPOP', key, '0'],
        revoke: 'resetkeys',
        push: (key: string) => ['RPUSH', key, 'v'],
        served: element,
      },
      {
        command: (key: string) => ['BLPOP', key, '0'],
        revoke: '-blpop',
        push: (key: string) => ['RPUSH', key, 'v'],
        served: element,
      },
      {
        command: (key: string) => ['BZPOPMIN', key, '0'],
        revoke: 'resetkeys',
        push: (key: string) => ['ZADD', key, '1', 'v'],
        served: (key: string) => bulks([key, 'v', '1']),
      },
      {
        command: (key: string) => ['XREAD', 'BLOCK', '0', 'STREAMS', key, '$'],
        revoke: '-xread',
        push: (key: string) => ['XADD', key, '1-1', 'f', 'v'],
        served: (key: string) =>
          `*1\r\n*2\r\n${bulk(key)}*1\r\n*2\r\n${bulk('1-1')}${bulks(['f', 'v'])}`,
      },
    ]
    for (const { command, revoke, push, served } of cases) {
      const key = `acl-blocked:${randomKey()}`
      const { user, connection } = await login('+@all', '~*')
      const second = await connect()
      await block(connection, ...command(key))
      await block(second, ...command(key))

      await expectReply(admin, ['ACL', 'SETUSER', user, revoke], OK)
      await send(admin, push(key))
      const name = command(key)[0].toLowerCase()
      const denied =
        revoke === 'resetkeys'
          ? DENIED_KEY
          : `-${deniedCommand(user, name)}\r\n`
      assert.strictEqual(
        (await connection.readRawFrame()).toString(),
        before72 ? served(key) : denied,
      )
      await expectReply(connection, ['PING'], '+PONG\r\n')

      if (before72 && name !== 'xread') await send(admin, push(key))
      assert.strictEqual((await second.readRawFrame()).toString(), served(key))
      await send(admin, ['DEL', key])
    }
  })

  test('a blocked command that times out is not checked again', async () => {
    const { user, connection } = await login('+@all', '~*')
    await block(connection, 'BLPOP', `acl-blocked:${randomKey()}`, '0.3')
    await expectReply(admin, ['ACL', 'SETUSER', user, 'reset'], OK)
    assert.strictEqual((await connection.readRawFrame()).toString(), '*-1\r\n')
  })

  test('a user name is bytes in CLIENT INFO, LIST and KILL', async () => {
    const name = Buffer.from(`user-${randomKey()}-\xe9`, 'latin1')
    const noSuchUser = Buffer.concat([
      Buffer.from("-ERR No such user '"),
      name,
      Buffer.from("'\r\n"),
    ])
    await expectReply(admin, ['CLIENT', 'KILL', 'USER', name], noSuchUser)
    // `%s` ends at a NUL.
    const cut = Buffer.concat([name, Buffer.from('\0x')])
    await expectReply(admin, ['CLIENT', 'KILL', 'USER', cut], noSuchUser)
    await expectReply(
      admin,
      ['ACL', 'SETUSER', 'x', '+no\0x'],
      "-ERR Error in ACL SETUSER modifier '+no': Unknown command or category name in ACL\r\n",
    )
    if (!legacy) {
      await expectReply(
        admin,
        ['ACL', 'DRYRUN', 'default', 'no\0x'],
        "-ERR Command 'no' not found\r\n",
      )
    }

    await expectReply(
      admin,
      ['ACL', 'SETUSER', name, 'on', 'nopass', '+client'],
      OK,
    )
    const connection = await connect()
    await expectReply(connection, ['AUTH', name, 'x'], OK)
    for (const subcommand of ['INFO', 'LIST']) {
      connection.write(commandFrame('CLIENT', subcommand))
      const reply = (await connection.readRawFrame()).toString('latin1')
      assert.ok(reply.includes(` user=${name.toString('latin1')} `), reply)
    }
    await expectReply(admin, ['ACL', 'DELUSER', name], ':1\r\n')
  })

  test(
    'a key permission without a pattern is for the empty key',
    { skip: legacy },
    async () => {
      const user = userName()
      const keys = async (): Promise<string> => {
        admin.write(commandFrame('ACL', 'GETUSER', user))
        return String(((await admin.readFrame()) as Buffer[])[7])
      }
      await expectReply(admin, ['ACL', 'SETUSER', user, '%R'], OK)
      assert.strictEqual(await keys(), '%R~')
      await expectReply(admin, ['ACL', 'SETUSER', user, '%w'], OK)
      assert.strictEqual(await keys(), '~')
      await expectReply(admin, ['ACL', 'SETUSER', user, 'resetkeys', '%RW'], OK)
      assert.strictEqual(await keys(), '~')
    },
  )

  test('commands, keys and channels a user is refused', async () => {
    const { user, connection } = await login(
      ...['resetchannels', '&c', '~mine:*'],
      ...['+mset', '+get', '+publish', '+acl|whoami', '+del'],
    )
    const mine = `mine:${randomKey()}`
    await expectReply(connection, ['MSET', mine, '1'], OK)
    await expectReply(connection, ['MSET', mine, '1', 'other', '1'], DENIED_KEY)
    await expectReply(connection, ['GET', 'other'], DENIED_KEY)
    await expectReply(connection, ['DEL', mine], ':1\r\n')
    await expectReply(connection, ['PUBLISH', 'd', 'm'], DENIED_CHANNEL)
    await expectReply(connection, ['PUBLISH', 'c', 'm'], ':0\r\n')
    await expectReply(connection, ['ACL', 'WHOAMI'], bulk(user))
    for (const [args, name] of [
      [['PING'], 'ping'],
      [['SET', mine, '1'], 'set'],
      [['ACL', 'USERS'], 'acl|users'],
    ] as const) {
      await expectReply(
        connection,
        [...args],
        `-${deniedCommand(user, name)}\r\n`,
      )
    }

    // The command lookup's own errors come first; before 7.0 a subcommand is
    // no part of it.
    await expectReply(
      connection,
      ['SET'],
      "-ERR wrong number of arguments for 'set' command\r\n",
    )
    await expectReply(
      connection,
      ['ACL', 'NOPE'],
      legacy
        ? `-${deniedCommand(user, 'acl')}\r\n`
        : `-${unknownSubcommand('ACL', 'NOPE')}\r\n`,
    )
    // No rule takes these away, except RESET on 6.2.
    await expectReply(
      connection,
      ['RESET'],
      legacy ? `-${deniedCommand(user, 'reset')}\r\n` : '+RESET\r\n',
    )
    await expectReply(connection, ['AUTH', user, 'x'], OK)
  })

  test('SORT reads other keys only with every key open', async () => {
    const list = `mine:${randomKey()}`
    const { user, connection } = await login('~mine:*', '+sort', '+rpush')
    const denied = (option: string): string =>
      legacy
        ? '*0\r\n'
        : `-ERR ${option} option of SORT denied due to insufficient ACL permissions.\r\n`
    await expectReply(connection, ['SORT', list, 'BY', 'nosort'], '*0\r\n')
    await expectReply(connection, ['SORT', list, 'BY', 'w_*'], denied('BY'))
    await expectReply(connection, ['SORT', list, 'GET', '#'], denied('GET'))

    await expectReply(admin, ['ACL', 'SETUSER', user, '~*'], OK)
    await expectReply(connection, ['SORT', list, 'BY', 'w_*'], '*0\r\n')
  })

  test('a transaction checks when it queues and again at EXEC', async () => {
    const { user, connection } = await login('~*', '+multi', '+get', '+acl')
    const aborted = `-EXECABORT Transaction discarded because of: ${deniedCommand(user, 'exec')}\r\n`
    await expectReply(connection, ['MULTI'], OK)
    await expectReply(connection, ['GET', 'none'], '+QUEUED\r\n')
    await expectReply(connection, ['EXEC'], aborted)

    await send(admin, ['ACL', 'SETUSER', user, '+exec'])
    await expectReply(connection, ['MULTI'], OK)
    await expectReply(
      connection,
      ['PING'],
      `-${deniedCommand(user, 'ping')}\r\n`,
    )
    await expectReply(
      connection,
      ['EXEC'],
      '-EXECABORT Transaction discarded because of previous errors.\r\n',
    )

    await expectReply(connection, ['MULTI'], OK)
    await expectReply(
      connection,
      ['ACL', 'SETUSER', user, '-get'],
      '+QUEUED\r\n',
    )
    await expectReply(connection, ['GET', 'none'], '+QUEUED\r\n')
    await expectReply(
      connection,
      ['EXEC'],
      '*2\r\n+OK\r\n-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to execute the command or subcommand\r\n',
    )
  })

  test('a script runs with the permissions of its caller', async () => {
    const { user, connection } = await login(
      ...['~mine', 'resetchannels', '+eval', '+get', '+publish'],
    )
    const cases: [string, string, string][] = [
      [
        "'del','mine'",
        "can't run this command or subcommand",
        `User ${user} has no permissions to run the 'del' command`,
      ],
      [
        "'get','other'",
        "can't access at least one of the keys mentioned in the command arguments",
        'No permissions to access a key',
      ],
      [
        "'publish','c','m'",
        "can't publish to the channel mentioned in the command",
        'No permissions to access a channel',
      ],
    ]
    for (const [args, reason, denial] of cases) {
      const message = before72
        ? `The user executing the script ${reason}`
        : `ACL failure in script: ${denial}`
      await expectReply(
        connection,
        ['EVAL', `return redis.pcall(${args})`, '0'],
        legacy ? `-@user_script: 1: ${message}\r\n` : `-ERR ${message}\r\n`,
      )
      const script = `return redis.call(${args})`
      await expectReply(
        connection,
        ['EVAL', script, '0'],
        legacy
          ? `-${commandCallAbort(script, `@user_script: 1: ${message}`)}\r\n`
          : `-${commandCallAbort(script, `ERR ${message}`)}\r\n`,
      )
    }
  })

  test('DRYRUN answers for any user', { skip: legacy }, async () => {
    const user = userName()
    await send(admin, ['ACL', 'SETUSER', user, '~mine', '+get', '+publish'])
    const who = before72 ? 'This user' : `User ${user}`
    const dryRun = (...args: string[]): string[] => [
      ...['ACL', 'DRYRUN', user],
      ...args,
    ]
    await expectReply(admin, dryRun('GET', 'mine'), OK)
    await expectReply(admin, dryRun('HELLO'), OK)
    await expectBulk(
      admin,
      dryRun('ACL', 'WHOAMI'),
      `${who} has no permissions to run the 'acl|whoami' command`,
    )
    await expectBulk(
      admin,
      dryRun('GET', 'other'),
      `${who} has no permissions to access the 'other' key`,
    )
    await expectBulk(
      admin,
      dryRun('PUBLISH', 'c', 'm'),
      `${who} has no permissions to access the 'c' channel`,
    )
  })
})
