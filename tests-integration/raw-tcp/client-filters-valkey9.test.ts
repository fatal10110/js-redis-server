import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * The filters Valkey 9.0 added to CLIENT LIST and CLIENT KILL: NAME, IDLE,
 * FLAGS, DB, IP, LIB-NAME, LIB-VER, CAPA and the NOT-* forms (#647,
 * valkey@9.0.0:src/networking.c:4458-4925). Every earlier version answers a
 * syntax error. Probed on redis-server 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 *
 * The real server may be shared, so every filter that could match a foreign
 * connection is narrowed with an ID.
 */
const testRunner = new TestRunner()
const valkey9 = activeProfile === 'valkey-9.0'

const EMPTY = '$0\r\n\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const UNUSED_ID = '99999999'

describe(`Raw TCP Valkey 9.0 client filters (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function reply(
    connection: RawRedisConnection,
    ...args: string[]
  ): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  async function clientId(connection: RawRedisConnection): Promise<string> {
    return (await reply(connection, 'CLIENT', 'ID')).slice(1, -2)
  }

  /** Whether CLIENT LIST with `filter` still lists the client `id`. */
  async function matches(
    connection: RawRedisConnection,
    id: string,
    ...filter: string[]
  ): Promise<boolean> {
    const text = await reply(
      connection,
      ...['CLIENT', 'LIST', 'ID', id, ...filter],
    )
    if (text === EMPTY) return false
    assert.match(text, new RegExp(`^\\$\\d+\\r\\nid=${id} [^\\n]*\\n\\r\\n$`))
    return true
  }

  /** Each filter matches the client and its NOT- form does not, or reversed. */
  async function assertFilters(
    observer: RawRedisConnection,
    id: string,
    rows: Array<[string, string, boolean]>,
  ): Promise<void> {
    for (const [option, value, expected] of rows) {
      assert.strictEqual(
        await matches(observer, id, option, value),
        expected,
        `${option} ${value}`,
      )
      assert.strictEqual(
        await matches(observer, id, `NOT-${option}`, value),
        !expected,
        `NOT-${option} ${value}`,
      )
    }
  }

  async function assertCloses(connection: RawRedisConnection): Promise<void> {
    await Promise.race([
      connection.readUntilClose(),
      delay(3000).then(() => {
        throw new Error('connection did not close')
      }),
    ])
  }

  test('replies and errors', async () => {
    const connection = await connect()
    // The error, or `undefined` for a valid filter (ID matches no client).
    const rows: Array<[string[], string | undefined]> = [
      [['NAME', 'x'], undefined],
      [['not-name', 'x'], undefined],
      [['LIB-NAME', 'x', 'NOT-LIB-NAME', 'x'], undefined],
      [['LIB-VER', 'x', 'NOT-LIB-VER', 'x'], undefined],
      [['IP', '1.2.3.4', 'NOT-IP', '1.2.3.4'], undefined],
      [['NOT-ADDR', 'x', 'NOT-LADDR', 'x'], undefined],
      [['NOT-TYPE', 'normal', 'NOT-USER', 'default'], undefined],
      [['NOT-ID', '1', '2', 'SKIPME', 'yes'], undefined],
      [['NOT-ID', 'SKIPME', 'yes'], undefined],
      [['NOT-ID'], undefined],
      [['FLAGS', 'OSMPxbtRBdcuAUreTIiEN'], undefined],
      [['FLAGS', '', 'NOT-FLAGS', ''], undefined],
      [['CAPA', 'r', 'NOT-CAPA', 'rr'], undefined],
      [['CAPA', '', 'NOT-CAPA', ''], undefined],
      [['DB', '0', 'NOT-DB', '15'], undefined],
      [['IDLE', '9223372036854775807'], undefined],
      [['IDLE', '0'], 'idle should be greater than 0'],
      [['IDLE', '-1'], 'idle should be greater than 0'],
      [['IDLE', 'x'], 'idle is not an integer or out of range'],
      [
        ['IDLE', '9223372036854775808'],
        'idle is not an integer or out of range',
      ],
      [['FLAGS', 'n'], 'Unknown flags found in the provided filter: n'],
      [['FLAGS', 'NZ'], 'Unknown flags found in the provided filter: NZ'],
      [['NOT-FLAGS', 'Z'], 'Unknown flags found in the NOT-FLAGS filter: Z'],
      [
        ['CAPA', 'redirect'],
        'Unknown capa found in the provided filter: redirect',
      ],
      [['NOT-CAPA', 'z'], 'Unknown capa found in the NOT-CAPA filter: z'],
      [['DB', '-1'], 'DB number should be between 0 and 15'],
      [['DB', '16'], 'DB number should be between 0 and 15'],
      [['DB', 'x'], 'DB is not an integer or out of range'],
      [['DB', '+1'], 'DB is not an integer or out of range'],
      [['DB', '2147483647'], 'DB number should be between 0 and 15'],
      [['DB', '2147483648'], 'DB is not an integer or out of range'],
      [['NOT-DB', '16'], 'NOT-DB number should be between 0 and 15'],
      [['NOT-DB', 'x'], 'NOT-DB is not an integer or out of range'],
      [['NOT-ID', '0'], 'client-id should be greater than 0'],
      [['NOT-TYPE', 'bogus'], "Unknown client type 'bogus'"],
      [['NOT-USER', 'bob'], "No such user 'bob'"],
      // The first error wins, before an option without its value.
      [['FLAGS', 'Z', 'NAME'], 'Unknown flags found in the provided filter: Z'],
      [['NAME'], 'syntax error'],
      [['NOT-NAME'], 'syntax error'],
      [['NOT-ID', '1', 'abc'], 'syntax error'],
      [['NOT-MAXAGE', '1'], 'syntax error'],
      [['NOT-IDLE', '1'], 'syntax error'],
      [['NOT-SKIPME', 'yes'], 'syntax error'],
      [['NOT-NOT-ID', '1'], 'syntax error'],
      [['NOT-', 'x'], 'syntax error'],
    ]
    for (const [filter, error] of rows) {
      for (const subcommand of ['LIST', 'KILL']) {
        // First an option every version knows, so that none of these is the
        // one-argument form. CLIENT LIST TYPE takes nothing after its value
        // before 8.1, and ID nothing but ids.
        const args = ['CLIENT', subcommand, 'TYPE', 'master', ...filter]
        const empty = subcommand === 'LIST' ? EMPTY : ':0\r\n'
        const expected = error === undefined ? empty : `-ERR ${error}\r\n`
        assert.strictEqual(
          await reply(connection, ...args),
          valkey9 ? expected : SYNTAX,
          args.join(' '),
        )
      }
    }
    // One argument is the legacy address form of CLIENT KILL.
    assert.strictEqual(
      await reply(connection, 'CLIENT', 'KILL', 'NOT-ID'),
      '-ERR No such client\r\n',
    )
    assert.strictEqual(
      await reply(connection, 'CLIENT', 'LIST', 'NOT-ID'),
      SYNTAX,
    )
  })

  test('inside MULTI they are queued and answered by EXEC', async () => {
    const connection = await connect()
    const queued = '+QUEUED\r\n'
    await reply(connection, 'MULTI')
    assert.strictEqual(
      await reply(connection, 'CLIENT', 'LIST', 'NAME', randomKey()),
      queued,
    )
    assert.strictEqual(
      await reply(connection, 'CLIENT', 'KILL', 'ID', UNUSED_ID, 'DB', '5'),
      queued,
    )
    connection.write(commandFrame('EXEC'))
    assert.strictEqual(
      (await connection.readRawFrame()).toString(),
      valkey9 ? `*2\r\n${EMPTY}:0\r\n` : `*2\r\n${SYNTAX}${SYNTAX}`,
    )
  })

  // What the filters select. The other profiles refuse them, see above.
  const skip = valkey9 ? false : 'the filters are new in Valkey 9.0'

  test('NAME, LIB-NAME and LIB-VER are exact', { skip }, async () => {
    const observer = await connect()
    const client = await connect()
    const id = await clientId(client)
    const name = randomKey()

    // An unset attribute equals nothing, not even the empty string.
    const unset: Array<[string, string, boolean]> = [
      ['NAME', '', false],
      ['LIB-NAME', '', false],
      ['LIB-VER', '', false],
      ['NAME', name, false],
    ]
    await assertFilters(observer, id, unset)

    await reply(client, 'CLIENT', 'SETNAME', `n${name}`)
    await reply(client, 'CLIENT', 'SETINFO', 'LIB-NAME', 'lx')
    await reply(client, 'CLIENT', 'SETINFO', 'LIB-VER', '1.2')
    await assertFilters(observer, id, [
      ['NAME', `n${name}`, true],
      ['NAME', `N${name}`, false],
      ['NAME', 'n', false],
      ['NAME', '', false],
      ['LIB-NAME', 'lx', true],
      ['LIB-NAME', 'LX', false],
      ['LIB-VER', '1.2', true],
      ['LIB-VER', '1', false],
    ])

    await reply(client, 'CLIENT', 'SETNAME', '')
    await reply(client, 'CLIENT', 'SETINFO', 'LIB-NAME', '')
    await reply(client, 'CLIENT', 'SETINFO', 'LIB-VER', '')
    await assertFilters(observer, id, unset)
  })

  test('DB, CAPA, IP, ADDR, LADDR, TYPE, USER and ID', { skip }, async () => {
    const observer = await connect()
    const client = await connect()
    const id = await clientId(client)
    await reply(client, 'SELECT', '3')
    const info = await reply(client, 'CLIENT', 'INFO')
    const addr = / addr=(\S+)/.exec(info)?.[1] ?? ''
    const laddr = / laddr=(\S+)/.exec(info)?.[1] ?? ''
    const ip = addr.slice(0, addr.lastIndexOf(':'))
    assert.notStrictEqual(ip, '')

    await assertFilters(observer, id, [
      ['DB', '3', true],
      ['DB', '0', false],
      ['CAPA', '', true],
      ['CAPA', 'r', false],
      ['IP', ip, true],
      ['IP', ip.slice(0, -1), false],
      ['IP', addr, false],
      ['IP', '', false],
      ['ADDR', addr, true],
      ['ADDR', ip, false],
      ['LADDR', laddr, true],
      ['LADDR', 'x', false],
      ['TYPE', 'normal', true],
      ['TYPE', 'pubsub', false],
      ['USER', 'default', true],
    ])
    assert.strictEqual(await matches(observer, id, 'NOT-ID', id), false)
    assert.strictEqual(await matches(observer, id, 'NOT-ID', UNUSED_ID), true)
    assert.strictEqual(await matches(observer, id, 'NOT-ID', 'DB', '3'), true)
  })

  test(
    'the last of a repeated filter counts, NOT-ID adds up',
    { skip },
    async () => {
      const observer = await connect()
      const client = await connect()
      const id = await clientId(client)
      const rows: Array<[string[], boolean]> = [
        [['DB', '1', 'DB', '0'], true],
        [['DB', '0', 'DB', '1'], false],
        [['NOT-DB', '0', 'NOT-DB', '1'], true],
        [['FLAGS', 'P', 'FLAGS', 'N'], true],
        [['NOT-ID', id, 'NOT-ID', UNUSED_ID], false],
        [['DB', '0', 'NOT-DB', '0'], false],
        [['DB', '0', 'FLAGS', 'N', 'NOT-NAME', 'x'], true],
      ]
      for (const [filter, expected] of rows) {
        assert.strictEqual(
          await matches(observer, id, ...filter),
          expected,
          filter.join(' '),
        )
      }
    },
  )

  test('FLAGS needs every letter', { skip }, async () => {
    const observer = await connect()
    const key = randomKey()
    const states: Array<{
      commands: string[][]
      yes: string[]
      no: string[]
      /** The last command answers nothing. */
      blocks?: boolean
    }> = [
      { commands: [], yes: ['N', 'NN', ''], no: ['P', 'NP', 'S', 'u'] },
      { commands: [['SUBSCRIBE', key]], yes: ['P', 'PP'], no: ['N', 'Px'] },
      { commands: [['MULTI']], yes: ['x'], no: ['N', 'b'] },
      { commands: [['BLPOP', key, '0']], yes: ['b'], no: ['N'], blocks: true },
      {
        commands: [
          ['CLIENT', 'NO-EVICT', 'ON'],
          ['CLIENT', 'NO-TOUCH', 'ON'],
        ],
        yes: ['e', 'T', 'Te'],
        no: ['N', 'eTP'],
      },
      // A monitor carries the replica flag, although it is listed as `O`.
      { commands: [['MONITOR']], yes: ['O', 'S', 'OS'], no: ['N', 'M'] },
    ]
    for (const { commands, yes, no, blocks } of states) {
      const client = await connect()
      const id = await clientId(client)
      for (const command of commands) {
        if (!blocks) {
          await reply(client, ...command)
          continue
        }
        client.write(commandFrame(...command))
        const deadline = Date.now() + 2000
        while (!(await matches(observer, id, 'FLAGS', 'b'))) {
          assert.ok(Date.now() < deadline, 'the client did not block')
          await delay(10)
        }
      }
      await assertFilters(observer, id, [
        ...yes.map((flags): [string, string, boolean] => [
          'FLAGS',
          flags,
          true,
        ]),
        ...no.map((flags): [string, string, boolean] => [
          'FLAGS',
          flags,
          false,
        ]),
      ])
      client.close()
    }
  })

  test('IDLE is the least idle time in seconds', { skip }, async () => {
    const observer = await connect()
    const client = await connect()
    const id = await clientId(client)
    const observerId = await clientId(observer)
    await delay(2100)
    assert.strictEqual(await matches(observer, id, 'IDLE', '1'), true)
    assert.strictEqual(await matches(observer, id, 'IDLE', '1000'), false)
    assert.strictEqual(await matches(observer, observerId, 'IDLE', '1'), false)
  })

  test(
    'CLIENT KILL closes the clients the filters leave',
    { skip },
    async () => {
      const killer = await connect()
      const named = await connect()
      const other = await connect()
      const name = randomKey()
      await reply(named, 'CLIENT', 'SETNAME', name)
      const ids = [await clientId(named), await clientId(other)]

      const kill = (...filter: string[]) =>
        reply(killer, 'CLIENT', 'KILL', ...filter)
      assert.strictEqual(await kill('ID', ids[0], 'NOT-NAME', name), ':0\r\n')
      assert.strictEqual(await kill('ID', ...ids, 'DB', '5'), ':0\r\n')
      assert.strictEqual(await kill('ID', ...ids, 'NOT-ID', ids[0]), ':1\r\n')
      await assertCloses(other)
      assert.strictEqual(await reply(named, 'PING'), '+PONG\r\n')
      assert.strictEqual(await kill('NAME', name), ':1\r\n')
      await assertCloses(named)
    },
  )
})
