import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { STANDALONE_AUTH_PASSWORD, TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { isValkey } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * AUTH / HELLO-AUTH handshake over bare sockets on a standalone server.
 *
 * The auth handshake (NOAUTH gating, WRONGPASS, the HELLO-specific NOAUTH, and
 * the side-effect-free rejection of HELLO SETNAME) is protocol negotiation the
 * client manages internally — there's no typed "send AUTH/HELLO now, show me
 * the raw reply" — so it belongs over the wire. Moved out of the ioredis suite,
 * where it used `.call(...)`.
 */
const testRunner = new TestRunner()

// Unique per run so the nil-reply assertion below never depends on a fixed
// key being absent from a shared, unflushed real server (#420).
const MISSING_KEY = `missing:${randomKey()}`

const NOAUTH = '-NOAUTH Authentication required.\r\n'
const WRONGPASS =
  '-WRONGPASS invalid username-password pair or user is disabled.\r\n'
const BAD_CLIENT_NAME =
  '-ERR Client names cannot contain spaces, newlines or special characters.\r\n'
const NOPASS_CONFIGURED =
  '-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n'
// 6.2 and 7.0 run the options of HELLO as they read them, 7.2+ once all are
// read (`hello.setname-after-auth`).
const authInline =
  activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'
// 6.2 and 7.0 leave `<proto>` out (`hello.noauth-proto-wording`).
const HELLO_NOAUTH = `-NOAUTH HELLO must be called with the client already authenticated, otherwise the ${
  authInline ? 'HELLO AUTH' : 'HELLO <proto> AUTH'
} <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time\r\n`

async function helloFlat(
  conn: RawRedisConnection,
  args: string[],
): Promise<string[]> {
  conn.write(commandFrame(...args))
  const reply = await conn.readFrame()
  assert.ok(Array.isArray(reply), 'HELLO should return a reply array')
  return reply.map(v => (Buffer.isBuffer(v) ? v.toString() : String(v)))
}

describe(`Raw TCP AUTH with no password configured (${testRunner.getBackendName()})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const conn = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(conn)
    return conn
  }

  test('single-arg AUTH errors when no password is configured', async () => {
    const conn = await connect()
    await expectReply(conn, ['AUTH', 'somepassword'], NOPASS_CONFIGURED)
  })

  test('two-arg AUTH for the default user succeeds (nopass)', async () => {
    const conn = await connect()
    await expectReply(conn, ['AUTH', 'default', 'anything'], '+OK\r\n')
  })

  test('two-arg AUTH for an unknown user is WRONGPASS', async () => {
    const conn = await connect()
    await expectReply(conn, ['AUTH', 'nobody', 'anything'], WRONGPASS)
  })

  test('HELLO ... AUTH is a no-op handshake when no password is configured', async () => {
    const conn = await connect()
    const flat = await helloFlat(conn, ['HELLO', '2', 'AUTH', 'default', ''])
    assert.ok(flat.includes('server'))
    assert.ok(flat.includes(isValkey ? 'valkey' : 'redis'))
  })
})

describe(`Raw TCP AUTH enforcement with requirepass (${testRunner.getBackendName()})`, () => {
  let port: number
  let conn: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandaloneAuth()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  test('HELLO refuses an invalid SETNAME before it asks for AUTH', async t => {
    // Its own connection: 6.2 and 7.0 end up authenticated.
    const conn = await RawRedisConnection.connect('127.0.0.1', port)
    t.after(() => conn.close())

    // Every version checks the name as it reads the option (#668).
    await expectReply(
      conn,
      ['HELLO', '2', 'SETNAME', 'bad name'],
      BAD_CLIENT_NAME,
    )
    await expectReply(
      conn,
      ['HELLO', '2', 'SETNAME', 'bad name', 'BOGUS'],
      BAD_CLIENT_NAME,
    )
    await expectReply(
      conn,
      [
        'HELLO',
        '3',
        'SETNAME',
        'bad name',
        'AUTH',
        'default',
        STANDALONE_AUTH_PASSWORD,
      ],
      BAD_CLIENT_NAME,
    )
    // 6.2 and 7.0 authenticate as they read AUTH, 7.2+ after the last option.
    await expectReply(
      conn,
      ['HELLO', '3', 'AUTH', 'default', 'wrong', 'SETNAME', 'bad name'],
      authInline ? WRONGPASS : BAD_CLIENT_NAME,
    )
    await expectReply(
      conn,
      [
        'HELLO',
        '3',
        'AUTH',
        'default',
        STANDALONE_AUTH_PASSWORD,
        'SETNAME',
        'bad name',
      ],
      BAD_CLIENT_NAME,
    )
    // So there the AUTH of the refused HELLO has unlocked the connection.
    await expectReply(conn, ['PING'], authInline ? '+PONG\r\n' : NOAUTH)
  })

  // One ordered sequence on a single connection: the negative cases must run
  // before the AUTH unlock, since AUTH success persists for the connection.
  test('drives the NOAUTH / WRONGPASS / unlock sequence', async () => {
    // Gated before authentication.
    await expectReply(conn, ['GET', MISSING_KEY], NOAUTH)
    await expectReply(conn, ['PING'], NOAUTH)

    // Wrong password.
    await expectReply(conn, ['AUTH', 'wrong'], WRONGPASS)

    // Bare HELLO is gated with the HELLO-specific NOAUTH.
    await expectReply(conn, ['HELLO', '2'], HELLO_NOAUTH)

    // From 7.2 a rejected HELLO does not apply its SETNAME; 6.2 and 7.0 set
    // the name while parsing the options, before the NOAUTH check.
    await expectReply(conn, ['HELLO', '2', 'SETNAME', 'leaked'], HELLO_NOAUTH)

    // Unlock.
    await expectReply(
      conn,
      ['AUTH', 'default', STANDALONE_AUTH_PASSWORD],
      '+OK\r\n',
    )

    conn.write(commandFrame('CLIENT', 'GETNAME'))
    const name = (await conn.readRawFrame()).toString()
    if (authInline) {
      assert.strictEqual(name, '$6\r\nleaked\r\n')
      await expectReply(conn, ['CLIENT', 'SETNAME', ''], '+OK\r\n')
    } else {
      // The failed SETNAME never stuck (empty/null name, never 'leaked').
      assert.ok(!name.includes('leaked'), `name leaked: ${name}`)
      assert.ok(
        name === '$-1\r\n' || name === '$0\r\n\r\n',
        `unexpected name reply: ${name}`,
      )
    }

    // Previously gated command now succeeds.
    await expectReply(conn, ['GET', MISSING_KEY], '$-1\r\n')
  })
})
