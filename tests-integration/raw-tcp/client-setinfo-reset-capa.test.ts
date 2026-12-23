import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * CLIENT SETINFO's checks (#843), what RESET keeps of a client (#810) and
 * CLIENT CAPA (#842). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
 * 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const EMPTY = '$0\r\n\r\n'
const valkey = activeProfile.startsWith('valkey-')
const hasSetinfo =
  activeProfile !== 'redis-6.2' && activeProfile !== 'redis-7.0'
const hasNoEvict = activeProfile !== 'redis-6.2'

function unknownSubcommand(name: string): string {
  return activeProfile === 'redis-6.2'
    ? `-ERR Unknown subcommand or wrong number of arguments for '${name}'. Try CLIENT HELP.\r\n`
    : `-ERR unknown subcommand '${name}'. Try CLIENT HELP.\r\n`
}

function invalidValue(option: string): string {
  return `-ERR ${option} cannot contain spaces, newlines or special characters.\r\n`
}

describe(`Raw TCP CLIENT SETINFO / CAPA and RESET (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  /** The value of a CLIENT INFO field, `undefined` when it is not printed. */
  async function infoField(
    connection: RawRedisConnection,
    name: string,
  ): Promise<string | undefined> {
    const info = await reply(connection, 'CLIENT', 'INFO')
    return new RegExp(` ${name}=([^ \\n]*)`).exec(info)?.[1]
  }

  describe('CLIENT SETINFO', { skip: !hasSetinfo }, () => {
    test('refuses an unknown option, before it looks at the value', async () => {
      const connection = await connect()
      for (const [option, echoed] of [
        ['foo', 'foo'],
        ['FoO', 'FoO'],
        ['', ''],
        ['lib-name ', 'lib-name '],
        ['f\r\no', 'f  o'],
        ['foo\0bar', 'foo'],
      ]) {
        for (const value of ['bar', 'a b']) {
          assert.strictEqual(
            await reply(connection, 'CLIENT', 'SETINFO', option, value),
            `-ERR Unrecognized option '${echoed}'\r\n`,
          )
        }
      }
    })

    test('refuses a value with a byte outside ! to ~, and keeps the old one', async () => {
      const connection = await connect()
      for (const [option, field] of [
        ['LIB-NAME', 'lib-name'],
        ['lib-Ver', 'lib-ver'],
      ]) {
        assert.strictEqual(
          await reply(connection, 'CLIENT', 'SETINFO', option, '!old~'),
          OK,
        )
        for (const value of [
          'a b',
          ' ',
          'a\n',
          'a\r\nb',
          '\x7f',
          '\x1f',
          'é',
        ]) {
          assert.strictEqual(
            await reply(connection, 'CLIENT', 'SETINFO', option, value),
            invalidValue(option),
            JSON.stringify(value),
          )
        }
        assert.strictEqual(await infoField(connection, field), '!old~')
      }
    })

    test('an empty value unsets the attribute', async () => {
      const connection = await connect()
      await reply(connection, 'CLIENT', 'SETINFO', 'LIB-NAME', 'x')
      assert.strictEqual(await infoField(connection, 'lib-name'), 'x')
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'SETINFO', 'LIB-NAME', ''),
        OK,
      )
      assert.strictEqual(await infoField(connection, 'lib-name'), '')
    })

    test('reads option and value up to a NUL byte', async () => {
      const connection = await connect()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'SETINFO', 'LIB-NAME\0x', 'a\0b c'),
        OK,
      )
      assert.strictEqual(await infoField(connection, 'lib-name'), 'a')
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'SETINFO', 'LIB-NAME\0x', 'a b'),
        invalidValue('LIB-NAME'),
      )
    })

    test('inside MULTI the errors are in the EXEC reply', async () => {
      const connection = await connect()
      await reply(connection, 'MULTI')
      for (const args of [
        ['foo', 'bar'],
        ['LIB-NAME', 'a b'],
        ['LIB-NAME', 'ab'],
      ]) {
        assert.strictEqual(
          await reply(connection, 'CLIENT', 'SETINFO', ...args),
          '+QUEUED\r\n',
        )
      }
      assert.strictEqual(
        await reply(connection, 'EXEC'),
        `*3\r\n-ERR Unrecognized option 'foo'\r\n${invalidValue('LIB-NAME')}${OK}`,
      )
    })
  })

  test(
    'CLIENT SETINFO is unknown before 7.2',
    { skip: hasSetinfo },
    async () => {
      const connection = await connect()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'SETINFO', 'foo', 'a b'),
        unknownSubcommand('SETINFO'),
      )
    },
  )

  describe('RESET', () => {
    test('keeps lib-name and lib-ver', { skip: !hasSetinfo }, async () => {
      const connection = await connect()
      await reply(connection, 'CLIENT', 'SETNAME', 'n')
      await reply(connection, 'CLIENT', 'SETINFO', 'LIB-NAME', 'x')
      await reply(connection, 'CLIENT', 'SETINFO', 'LIB-VER', '9')
      assert.strictEqual(await reply(connection, 'RESET'), '+RESET\r\n')
      assert.strictEqual(await infoField(connection, 'name'), '')
      assert.strictEqual(await infoField(connection, 'lib-name'), 'x')
      assert.strictEqual(await infoField(connection, 'lib-ver'), '9')
    })

    test('keeps NO-EVICT on 7.0 only', { skip: !hasNoEvict }, async () => {
      const connection = await connect()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'NO-EVICT', 'ON'),
        OK,
      )
      assert.strictEqual(await infoField(connection, 'flags'), 'e')
      assert.strictEqual(await reply(connection, 'RESET'), '+RESET\r\n')
      assert.strictEqual(
        await infoField(connection, 'flags'),
        activeProfile === 'redis-7.0' ? 'e' : 'N',
      )
    })

    test('clears NO-TOUCH', { skip: !hasSetinfo }, async () => {
      const connection = await connect()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'NO-TOUCH', 'ON'),
        OK,
      )
      assert.strictEqual(await infoField(connection, 'flags'), 'T')
      assert.strictEqual(await reply(connection, 'RESET'), '+RESET\r\n')
      assert.strictEqual(await infoField(connection, 'flags'), 'N')
    })
  })

  test('CLIENT CAPA is unknown to Redis', { skip: valkey }, async () => {
    const connection = await connect()
    for (const args of [[], ['redirect']]) {
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'CAPA', ...args),
        unknownSubcommand('CAPA'),
      )
    }
  })

  describe('CLIENT CAPA', { skip: !valkey }, () => {
    /** `capa=` of the connection; Valkey 8.0 does not print it. */
    async function assertCapa(
      connection: RawRedisConnection,
      expected: string,
    ): Promise<void> {
      assert.strictEqual(
        await infoField(connection, 'capa'),
        activeProfile === 'valkey-8.0' ? undefined : expected,
      )
    }

    test('takes any capability and knows redirect', async () => {
      const connection = await connect()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'CAPA'),
        "-ERR wrong number of arguments for 'client|capa' command\r\n",
      )
      for (const args of [['foo'], ['foo', 'redirects', '']]) {
        assert.strictEqual(
          await reply(connection, 'CLIENT', 'CAPA', ...args),
          OK,
        )
      }
      await assertCapa(connection, '')
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'CAPA', 'foo', 'ReDirect'),
        OK,
      )
      await assertCapa(connection, 'r')
      // There is no way to take it back.
      assert.strictEqual(await reply(connection, 'CLIENT', 'CAPA', 'foo'), OK)
      await assertCapa(connection, 'r')
    })

    test('is queued in MULTI', async () => {
      const connection = await connect()
      await reply(connection, 'MULTI')
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'CAPA', 'redirect'),
        '+QUEUED\r\n',
      )
      assert.strictEqual(await reply(connection, 'EXEC'), `*1\r\n${OK}`)
      await assertCapa(connection, 'r')
    })

    test('RESET and HELLO keep it', async () => {
      const connection = await connect()
      await reply(connection, 'CLIENT', 'CAPA', 'redirect')
      assert.strictEqual(await reply(connection, 'RESET'), '+RESET\r\n')
      await assertCapa(connection, 'r')
      await reply(connection, 'HELLO', '3')
      await assertCapa(connection, 'r')
    })

    test('a primary redirects nothing', async () => {
      const connection = await connect()
      const key = randomKey()
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'CAPA', 'redirect'),
        OK,
      )
      assert.strictEqual(await reply(connection, 'SET', key, 'v'), OK)
      assert.strictEqual(await reply(connection, 'GET', key), '$1\r\nv\r\n')
      assert.strictEqual(await reply(connection, 'DEL', key), ':1\r\n')
    })

    test(
      'the CAPA and NOT-CAPA filters follow it',
      { skip: activeProfile === 'valkey-8.0' },
      async () => {
        const observer = await connect()
        const connection = await connect()
        const id = (await reply(connection, 'CLIENT', 'ID')).slice(1, -2)

        async function listed(...filter: string[]): Promise<boolean> {
          const args = ['CLIENT', 'LIST', 'ID', id, ...filter]
          const text = await reply(observer, ...args)
          if (text === EMPTY) return false
          assert.match(
            text,
            new RegExp(`^\\$\\d+\\r\\nid=${id} [^\\n]*\\n\\r\\n$`),
          )
          return true
        }

        for (const [capability, has] of [
          ['foo', false],
          ['redirect', true],
        ] as const) {
          await reply(connection, 'CLIENT', 'CAPA', capability)
          for (const letters of ['r', 'rr']) {
            assert.strictEqual(await listed('CAPA', letters), has)
            assert.strictEqual(await listed('NOT-CAPA', letters), !has)
          }
          // No letter asks for nothing, which every client has.
          assert.strictEqual(await listed('CAPA', ''), true)
          assert.strictEqual(await listed('NOT-CAPA', ''), false)
        }
      },
    )
  })
})
