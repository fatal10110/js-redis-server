import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { commandFrame, randomKey } from '../utils'
import { legacy } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'

/**
 * Real servers drop a connection that sends `POST` or `Host:` as a command, so
 * a browser made to send them an HTTP request gets nowhere
 * (`securityWarningCommand`, #718). It is `freeClientAsync`: no reply, and the
 * replies of the same batch are lost with it.
 */
const testRunner = new TestRunner()

describe(`Cross-protocol guard (${testRunner.getBackendName()})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) {
      connection.close()
    }
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function assertDropped(connection: RawRedisConnection): Promise<void> {
    assert.strictEqual((await connection.readUntilClose()).toString(), '')
  }

  async function get(key: string): Promise<string> {
    const connection = await connect()
    connection.write(commandFrame('GET', key))
    return (await connection.readRawFrame()).toString()
  }

  for (const line of [
    'POST / HTTP/1.1',
    'POST',
    'pOsT /',
    'Host: localhost',
    'HOST: localhost',
  ]) {
    test(`an inline "${line}" closes without a reply`, async () => {
      const connection = await connect()
      connection.write(`${line}\r\n`)
      await assertDropped(connection)
    })
  }

  test('a RESP array closes too', async () => {
    const connection = await connect()
    connection.write(commandFrame('post', '/'))
    await assertDropped(connection)
  })

  test('drops the replies before it in the batch and runs nothing after', async () => {
    const connection = await connect()
    const before = randomKey()
    const later = randomKey()
    connection.write(`SET ${before} 1\r\nPOST / HTTP/1.1\r\nSET ${later} 1\r\n`)
    await assertDropped(connection)
    assert.strictEqual(await get(before), '$1\r\n1\r\n')
    assert.strictEqual(await get(later), '$-1\r\n')
  })

  test('the Host: header drops an HTTP GET, whose request line is only an error', async () => {
    const connection = await connect()
    connection.write('GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
    await assertDropped(connection)
  })

  test('similar names are ordinary unknown commands', async () => {
    const connection = await connect()
    for (const name of ['HOST', 'POSTS']) {
      connection.write(`${name} x\r\n`)
      assert.match(
        (await connection.readRawFrame()).toString(),
        /^-ERR unknown command/,
      )
    }
    connection.write('PING\r\n')
    assert.strictEqual(
      (await connection.readRawFrame()).toString(),
      '+PONG\r\n',
    )
  })

  // 6.2 has the two names in its command table, so MULTI queues them and EXEC
  // runs the rest of the queue; from 7.0 the check is part of the failed lookup.
  test('inside MULTI', async () => {
    const connection = await connect()
    const first = randomKey()
    const last = randomKey()
    connection.write('MULTI\r\n')
    assert.strictEqual((await connection.readRawFrame()).toString(), '+OK\r\n')

    if (!legacy) {
      connection.write('POST x\r\n')
      await assertDropped(connection)
      return
    }

    for (const line of [`SET ${first} 1`, 'POST x', `SET ${last} 1`]) {
      connection.write(`${line}\r\n`)
      assert.strictEqual(
        (await connection.readRawFrame()).toString(),
        '+QUEUED\r\n',
      )
    }
    connection.write('EXEC\r\n')
    await assertDropped(connection)
    assert.strictEqual(await get(first), '$1\r\n1\r\n')
    assert.strictEqual(await get(last), '$1\r\n1\r\n')
  })

  test('a script is not a client to drop', async () => {
    const connection = await connect()
    for (const name of ['post', 'host:']) {
      connection.write(
        commandFrame('EVAL', `return redis.pcall('${name}')`, '0'),
      )
      const reply = (await connection.readRawFrame()).toString()
      if (legacy) {
        assert.strictEqual(reply, '$-1\r\n')
      } else {
        assert.match(reply, /^-ERR Unknown (Redis )?command called from script/)
      }
    }
    connection.write('PING\r\n')
    assert.strictEqual(
      (await connection.readRawFrame()).toString(),
      '+PONG\r\n',
    )
  })

  test('COMMAND INFO lists the two names on 6.2 only', async () => {
    const connection = await connect()
    connection.write(commandFrame('COMMAND', 'INFO', 'post', 'host:'))
    const entry = (name: string) =>
      `*7\r\n$${name.length}\r\n${name}\r\n:-1\r\n` +
      '*3\r\n+readonly\r\n+loading\r\n+stale\r\n:0\r\n:0\r\n:0\r\n' +
      '*2\r\n+@read\r\n+@slow\r\n'
    const reply = (await connection.readRawFrame()).toString()
    if (legacy) {
      assert.strictEqual(reply, `*2\r\n${entry('post')}${entry('host:')}`)
    } else {
      assert.match(reply, /^\*2\r\n(\$-1\r\n\$-1\r\n|\*-1\r\n\*-1\r\n)$/)
    }
  })
})
