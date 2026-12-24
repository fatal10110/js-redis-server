import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * A NUL byte in a client name and in the values of Valkey 9.0's client filters
 * (#879). From 7.2 a name is checked up to its first NUL and stored whole
 * (redis@7.2.4 networking.c:2884); 6.2 and 7.0 check every byte. Probed on
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const checksEveryByte = ['redis-6.2', 'redis-7.0'].includes(activeProfile)

const OK = '+OK\r\n'
const EMPTY = '$0\r\n\r\n'
const NULL_BULK = '$-1\r\n'
const INVALID_NAME =
  '-ERR Client names cannot contain spaces, newlines or special characters.\r\n'
const UNUSED_ID = '99999999'

const bulk = (value: string) => `$${value.length}\r\n${value}\r\n`

describe(`Raw TCP NUL bytes in client names and filters (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  /** The `name=` field of the connection's own CLIENT LIST line. */
  async function listedName(connection: RawRedisConnection): Promise<string> {
    const id = (await reply(connection, 'CLIENT', 'ID')).slice(1, -2)
    const line = await reply(connection, 'CLIENT', 'LIST', 'ID', id)
    const [, name] = / name=(.*?) age=/s.exec(line) ?? []
    assert.ok(name !== undefined, line)
    return name
  }

  test('CLIENT SETNAME', async () => {
    const names: Array<[name: string, listed: string]> = [
      ['a\0b c', 'a'],
      ['\0b', ''],
      ['a\0', 'a'],
    ]
    for (const [name, listed] of names) {
      const connection = await connect()
      await expectReply(
        connection,
        ['CLIENT', 'SETNAME', name],
        checksEveryByte ? INVALID_NAME : OK,
      )
      await expectReply(
        connection,
        ['CLIENT', 'GETNAME'],
        checksEveryByte ? NULL_BULK : bulk(name),
      )
      assert.strictEqual(
        await listedName(connection),
        checksEveryByte ? '' : listed,
      )
    }

    // What comes before the NUL is checked on every version.
    const connection = await connect()
    await expectReply(connection, ['CLIENT', 'SETNAME', 'a b\0'], INVALID_NAME)
    await expectReply(connection, ['CLIENT', 'SETNAME', ''], OK)
    await expectReply(connection, ['CLIENT', 'GETNAME'], NULL_BULK)
  })

  test('HELLO SETNAME', async () => {
    for (const [version, name] of [
      ['2', 'h\0 i'],
      ['3', '\0 x'],
    ]) {
      const connection = await connect()
      const answer = await reply(connection, 'HELLO', version, 'SETNAME', name)
      if (checksEveryByte) {
        assert.strictEqual(answer, INVALID_NAME)
        await expectReply(connection, ['CLIENT', 'GETNAME'], NULL_BULK)
        continue
      }
      assert.match(answer, version === '3' ? /^%7\r\n/ : /^\*14\r\n/)
      await expectReply(connection, ['CLIENT', 'GETNAME'], bulk(name))
    }

    const connection = await connect()
    await expectReply(
      connection,
      ['HELLO', '2', 'SETNAME', 'a b\0'],
      INVALID_NAME,
    )
  })

  test('CLIENT SETNAME in a transaction', async () => {
    const connection = await connect()
    await expectReply(connection, ['MULTI'], OK)
    await expectReply(connection, ['CLIENT', 'SETNAME', 'm\0 n'], '+QUEUED\r\n')
    await expectReply(
      connection,
      ['EXEC'],
      `*1\r\n${checksEveryByte ? INVALID_NAME : OK}`,
    )
  })

  // The filters are new in Valkey 9.0: a syntax error before.
  const skip =
    activeProfile === 'valkey-9.0' ? false : 'the filters are new in Valkey 9.0'

  test('FLAGS and CAPA are read up to the NUL', { skip }, async () => {
    const connection = await connect()
    // The error, or `undefined` for a valid filter (ID matches no client).
    const rows: Array<[option: string, value: string, error?: string]> = [
      ['CAPA', 'r\0z'],
      ['CAPA', '\0z'],
      ['NOT-CAPA', 'r\0z'],
      ['CAPA', 'x\0z', 'Unknown capa found in the provided filter: x'],
      ['NOT-CAPA', 'x\0z', 'Unknown capa found in the NOT-CAPA filter: x'],
      ['FLAGS', 'N\0z'],
      ['NOT-FLAGS', 'N\0z'],
      ['FLAGS', '?\0z', 'Unknown flags found in the provided filter: ?'],
      ['NOT-FLAGS', '?\0z', 'Unknown flags found in the NOT-FLAGS filter: ?'],
    ]
    for (const [option, value, error] of rows) {
      for (const [subcommand, none] of [
        ['LIST', EMPTY],
        ['KILL', ':0\r\n'],
      ]) {
        await expectReply(
          connection,
          ['CLIENT', subcommand, 'ID', UNUSED_ID, option, value],
          error === undefined ? none : `-ERR ${error}\r\n`,
        )
      }
    }
  })

  test('what the filters select', { skip }, async () => {
    const observer = await connect()
    const client = await connect()
    const id = (await reply(client, 'CLIENT', 'ID')).slice(1, -2)

    async function assertSelects(
      rows: Array<[option: string, value: string, selected: boolean]>,
    ): Promise<void> {
      for (const [option, value, selected] of rows) {
        for (const [prefix, expected] of [
          ['', selected],
          ['NOT-', !selected],
        ] as const) {
          const args = ['CLIENT', 'LIST', 'ID', id, prefix + option, value]
          assert.strictEqual(
            (await reply(observer, ...args)) !== EMPTY,
            expected,
            JSON.stringify(args),
          )
        }
      }
    }

    // The peer address the server sees, which is not 127.0.0.1 in a container.
    const info = await reply(client, 'CLIENT', 'INFO')
    const [, ip] = / addr=(\S*):\d+ /.exec(info) ?? []
    await assertSelects([
      ['FLAGS', 'N\0z', true],
      ['FLAGS', 'x\0N', false],
      ['CAPA', '\0r', true],
      ['CAPA', 'r\0', false],
      ['IP', `${ip}\0z`, true],
      ['NAME', '\0b', false],
    ])

    // NAME compares C strings, LIB-NAME and LIB-VER every byte.
    await expectReply(client, ['CLIENT', 'SETNAME', 'nm\0b'], OK)
    await expectReply(client, ['CLIENT', 'SETINFO', 'LIB-NAME', 'ln\0x y'], OK)
    await expectReply(client, ['CLIENT', 'SETINFO', 'LIB-VER', '1\0 2'], OK)
    await assertSelects([
      ['NAME', 'nm\0zz', true],
      ['NAME', 'nm', true],
      ['NAME', 'n', false],
      ['LIB-NAME', 'ln\0x y', true],
      ['LIB-NAME', 'ln', false],
      ['LIB-VER', '1\0 2', true],
      ['LIB-VER', '1', false],
    ])

    await expectReply(client, ['CLIENT', 'SETNAME', '\0b'], OK)
    await assertSelects([
      ['NAME', '', true],
      ['NAME', 'b', false],
    ])
  })
})
