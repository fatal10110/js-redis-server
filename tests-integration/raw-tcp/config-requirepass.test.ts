import { after, afterEach, before, beforeEach, describe, test } from 'node:test'
import { STANDALONE_AUTH_PASSWORD, TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * CONFIG GET / SET requirepass, and who has to authenticate once it changes
 * (#719, #725): a connection is authenticated from the start when it is opened
 * (or RESET) while there is no password, whatever is set afterwards.
 *
 * Byte for byte against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0. Runs on the password-protected server, and puts
 * its password back after every test.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const PONG = '+PONG\r\n'
const NOAUTH = '-NOAUTH Authentication required.\r\n'
const WRONGPASS =
  '-WRONGPASS invalid username-password pair or user is disabled.\r\n'
const NOPASS_CONFIGURED =
  '-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n'
const HELLO_NOAUTH = `-NOAUTH HELLO must be called with the client already authenticated, otherwise the ${
  activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'
    ? 'HELLO AUTH'
    : 'HELLO <proto> AUTH'
} <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time\r\n`

function getReply(name: string, value: string): string {
  return `*2\r\n$${name.length}\r\n${name}\r\n$${value.length}\r\n${value}\r\n`
}

describe(`CONFIG requirepass (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let admin: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandaloneAuth()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  beforeEach(async () => {
    admin = await connect()
    await expectReply(admin, ['AUTH', STANDALONE_AUTH_PASSWORD], OK)
  })

  afterEach(async () => {
    // Authenticated for good, so it can always put the password back.
    await setPassword(STANDALONE_AUTH_PASSWORD)
    for (const connection of connections.splice(0)) connection.close()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function setPassword(password: string | Buffer): Promise<void> {
    await expectReply(admin, ['CONFIG', 'SET', 'requirepass', password], OK)
  }

  test('CONFIG GET reports it', async () => {
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'requirepass'],
      getReply('requirepass', STANDALONE_AUTH_PASSWORD),
    )
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'requirep*'],
      getReply('requirepass', STANDALONE_AUTH_PASSWORD),
    )
    await setPassword('a b')
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'REQUIREPASS'],
      getReply(
        activeProfile === 'redis-6.2' ? 'requirepass' : 'REQUIREPASS',
        'a b',
      ),
    )
    await setPassword('')
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'requirepass'],
      getReply('requirepass', ''),
    )
  })

  test('a new password is asked of new connections only', async () => {
    await setPassword('pw2')
    await expectReply(admin, ['PING'], PONG)

    const client = await connect()
    await expectReply(client, ['PING'], NOAUTH)
    await expectReply(client, ['AUTH', STANDALONE_AUTH_PASSWORD], WRONGPASS)
    await expectReply(client, ['AUTH', 'pw2'], OK)
    await expectReply(client, ['PING'], PONG)

    // The old password no longer works, but losing that AUTH costs nothing.
    await expectReply(admin, ['AUTH', STANDALONE_AUTH_PASSWORD], WRONGPASS)
    await expectReply(admin, ['PING'], PONG)
  })

  test('a connection opened without a password stays authenticated', async () => {
    await setPassword('')
    const silent = await connect()
    const reset = await connect()
    await expectReply(reset, ['RESET'], '+RESET\r\n')
    // Connections are accepted in order: `silent` was, before this reply.
    await setPassword('pw3')

    await expectReply(silent, ['PING'], PONG)
    await expectReply(reset, ['PING'], PONG)
    await expectReply(reset, ['RESET'], '+RESET\r\n')
    await expectReply(reset, ['PING'], NOAUTH)
  })

  test('without a password an unauthenticated connection may do all but HELLO', async () => {
    const client = await connect()
    await expectReply(client, ['PING'], NOAUTH)
    await setPassword('')

    await expectReply(client, ['PING'], PONG)
    await expectReply(client, ['HELLO', '2'], HELLO_NOAUTH)
    await expectReply(client, ['AUTH', 'pw'], NOPASS_CONFIGURED)

    // It was never authenticated: the next password locks it out again.
    await setPassword('pw4')
    await expectReply(client, ['PING'], NOAUTH)

    await setPassword('')
    await expectReply(client, ['AUTH', 'default', 'anything'], OK)
    await setPassword('pw4')
    await expectReply(client, ['PING'], PONG)
  })

  test('takes any bytes', async () => {
    const password = Buffer.from([0x70, 0xff])
    await setPassword(password)
    await expectReply(
      admin,
      ['CONFIG', 'GET', 'requirepass'],
      Buffer.concat([
        Buffer.from('*2\r\n$11\r\nrequirepass\r\n$2\r\n'),
        password,
        Buffer.from('\r\n'),
      ]),
    )
    await expectReply(admin, ['AUTH', Buffer.from([0x70, 0xfe])], WRONGPASS)
    await expectReply(admin, ['AUTH', password], OK)
  })

  test('applies inside MULTI', async () => {
    await expectReply(admin, ['MULTI'], OK)
    await expectReply(
      admin,
      ['CONFIG', 'SET', 'requirepass', 'pw5'],
      '+QUEUED\r\n',
    )
    await expectReply(admin, ['PING'], '+QUEUED\r\n')
    await expectReply(admin, ['EXEC'], `*2\r\n${OK}${PONG}`)
    await expectReply(await connect(), ['PING'], NOAUTH)
  })
})
