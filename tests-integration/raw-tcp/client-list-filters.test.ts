import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * CLIENT LIST TYPE / ID, and PUBSUB NUMPAT, over a bare socket (#714).
 *
 * Up to Valkey 8.0 CLIENT LIST takes TYPE with one value or ID with a list
 * (redis@7.0.15:src/networking.c:2998-3033). Valkey 8.1 parses the filters of
 * CLIENT KILL there, so TYPE and ID combine and the ids are a set. Probed on
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 8.1.0, 9.0.0.
 */
const testRunner = new TestRunner()
const killFilters = activeProfile === 'valkey-9.0'
const primaryType = activeProfile.startsWith('valkey-')

const EMPTY = '$0\r\n\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const INVALID_ID = '-ERR Invalid client ID\r\n'

describe(`Raw TCP CLIENT LIST filters (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  /** The `id=` of every line CLIENT LIST answers, in order. */
  async function listedIds(
    connection: RawRedisConnection,
    ...args: string[]
  ): Promise<string[]> {
    const text = await reply(connection, 'CLIENT', 'LIST', ...args)
    assert.match(text, /^\$\d+\r\n/)
    return [...text.matchAll(/^id=(\d+) /gm)].map(match => match[1])
  }

  test('malformed and empty filters', async () => {
    const connection = await connect()
    const rows: Array<[string[], string]> = [
      [['TYPE'], SYNTAX],
      [['ID'], SYNTAX],
      [['FOO'], SYNTAX],
      [['FOO', 'bar'], SYNTAX],
      [['TYPE', 'bogus'], "-ERR Unknown client type 'bogus'\r\n"],
      [['TYPE', 'master'], EMPTY],
      [['TYPE', 'replica'], EMPTY],
      [['TYPE', 'slave'], EMPTY],
      [
        ['TYPE', 'primary'],
        primaryType ? EMPTY : "-ERR Unknown client type 'primary'\r\n",
      ],
      [['ID', '999999999'], EMPTY],
      [
        ['ID', '-1'],
        killFilters ? '-ERR client-id should be greater than 0\r\n' : EMPTY,
      ],
      [
        ['ID', '0'],
        killFilters ? '-ERR client-id should be greater than 0\r\n' : EMPTY,
      ],
      [['ID', 'abc'], killFilters ? SYNTAX : INVALID_ID],
      [['ID', '1', 'abc'], killFilters ? SYNTAX : INVALID_ID],
      [['ID', '999999999', 'TYPE', 'normal'], killFilters ? EMPTY : INVALID_ID],
      [['TYPE', 'normal', 'ID', '999999999'], killFilters ? EMPTY : SYNTAX],
      [['TYPE', 'master', 'SKIPME', 'yes'], killFilters ? EMPTY : SYNTAX],
    ]
    for (const [args, expected] of rows) {
      assert.strictEqual(
        await reply(connection, 'CLIENT', 'LIST', ...args),
        expected,
        args.join(' '),
      )
    }
  })

  test('ID lists the clients with those ids', async () => {
    const first = await connect()
    const second = await connect()
    const a = await clientId(first)
    const b = await clientId(second)

    assert.deepStrictEqual(await listedIds(first, 'id', b), [b])
    assert.deepStrictEqual(
      await listedIds(first, 'ID', b, '999999999', a, b),
      killFilters ? [a, b] : [b, a, b],
    )
  })

  test('TYPE tells subscribers from normal clients', async () => {
    const normal = await connect()
    const subscriber = await connect()
    const normalId = await clientId(normal)
    const subscriberId = await clientId(subscriber)
    await reply(subscriber, 'SUBSCRIBE', randomKey())

    const pubsub = await listedIds(normal, 'TYPE', 'pubsub')
    assert.ok(pubsub.includes(subscriberId))
    assert.ok(!pubsub.includes(normalId))
    const normals = await listedIds(normal, 'type', 'NORMAL')
    assert.ok(normals.includes(normalId))
    assert.ok(!normals.includes(subscriberId))
  })

  test('inside MULTI it is queued and answered by EXEC', async () => {
    const connection = await connect()
    await reply(connection, 'MULTI')
    assert.strictEqual(
      await reply(connection, 'CLIENT', 'LIST', 'TYPE', 'master'),
      '+QUEUED\r\n',
    )
    assert.strictEqual(await reply(connection, 'EXEC'), `*1\r\n${EMPTY}`)
  })

  test('PUBSUB NUMPAT counts a pattern two clients share once', async () => {
    const observer = await connect()
    const first = await connect()
    const second = await connect()
    const numpat = async () =>
      Number((await reply(observer, 'PUBSUB', 'NUMPAT')).slice(1, -2))
    const shared = `${randomKey()}*`
    const before = await numpat()

    await reply(first, 'PSUBSCRIBE', shared)
    await reply(second, 'PSUBSCRIBE', shared)
    await reply(second, 'PSUBSCRIBE', `${randomKey()}*`)
    assert.strictEqual(await numpat(), before + 2)

    await reply(first, 'PUNSUBSCRIBE', shared)
    assert.strictEqual(await numpat(), before + 2)
    await reply(second, 'PUNSUBSCRIBE', shared)
    assert.strictEqual(await numpat(), before + 1)
  })
})
