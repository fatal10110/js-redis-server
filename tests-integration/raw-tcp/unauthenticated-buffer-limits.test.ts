import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'
import { STANDALONE_AUTH_PASSWORD, TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { isValkey } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * How much a client that still has to authenticate may pile up on a
 * `requirepass` server (#574). Over a limit the server frees the client: it
 * closes the connection and drops the replies it has not written.
 *
 * - Input: 1MB not parsed yet, reached behind an AUTH that CLIENT PAUSE holds
 *   back (redis@7.4.4:src/networking.c:2739, valkey@9.0.0:src/networking.c:4100).
 * - Output: what the reply buffer of the connection holds. That is 16KB when
 *   the client connects and 1KB from about 0.2 seconds later on
 *   (redis@7.4.4:src/networking.c:3931, src/server.c:776; valkey@9.0.0:
 *   src/networking.c:5950).
 *
 * Probed on redis 6.2.14, 7.0.15, 7.2.4, 7.4.4 and 8.0.0 and on valkey 8.0.0
 * and 9.0.0.
 */
const testRunner = new TestRunner()

const NOAUTH = '-NOAUTH Authentication required.\r\n'
const NOPROTO = '-NOPROTO unsupported protocol version\r\n'
const WRONGPASS =
  '-WRONGPASS invalid username-password pair or user is disabled.\r\n'

const limitsInput = ['redis-7.4', 'redis-8.0', 'valkey-8.0', 'valkey-9.0']
const limitsOutput = ['redis-7.4', 'redis-8.0', 'valkey-9.0']
const inputLimited = limitsInput.includes(activeProfile)
const outputLimited = limitsOutput.includes(activeProfile)

/** How long to wait for the server to hang up before calling it a failure. */
const CLOSE_TIMEOUT_MS = 15000
/** By then the server has shrunk the reply buffer of a connection. */
const SETTLED_MS = 1000

describe(`Raw TCP unauthenticated buffer limits (${testRunner.getBackendName()})`, () => {
  let port: number
  let opened: RawRedisConnection[] = []

  async function connect(): Promise<RawRedisConnection> {
    const conn = await RawRedisConnection.connect('127.0.0.1', port)
    opened.push(conn)
    return conn
  }

  /** PING `count` times in one write. */
  function ping(conn: RawRedisConnection, count: number): void {
    conn.write('PING\r\n'.repeat(count))
  }

  async function expectReplies(
    conn: RawRedisConnection,
    count: number,
    reply = NOAUTH,
  ): Promise<void> {
    for (let i = 0; i < count; i++) {
      assert.strictEqual((await conn.readRawFrame()).toString(), reply)
    }
  }

  /** The connection closes, without a reply. */
  async function expectDropped(conn: RawRedisConnection): Promise<void> {
    const timeout = new AbortController()
    try {
      await assert.rejects(
        Promise.race([
          conn.readRawFrame(),
          delay(CLOSE_TIMEOUT_MS, 'still open', { signal: timeout.signal }),
        ]),
        // A server that closes with unread input resets the connection.
        /closed before a complete frame arrived|ECONNRESET|EPIPE/,
      )
    } finally {
      timeout.abort()
    }
  }

  async function expectOutcome(
    conn: RawRedisConnection,
    dropped: boolean,
    count: number,
  ): Promise<void> {
    if (dropped) {
      await expectDropped(conn)
      return
    }
    await expectReplies(conn, count)
    await expectReply(conn, ['PING'], NOAUTH)
  }

  async function logIn(conn: RawRedisConnection): Promise<void> {
    await expectReply(conn, ['AUTH', STANDALONE_AUTH_PASSWORD], '+OK\r\n')
  }

  before(async () => {
    port = await testRunner.setupRawStandaloneAuth()
  })

  afterEach(() => {
    for (const conn of opened) {
      conn.close()
    }
    opened = []
  })

  after(() => testRunner.cleanup())

  test('a new connection gets 16KB of replies at once', async () => {
    // On a busy machine the buffer may shrink before the server reads this, so
    // one connection out of five is enough.
    for (let attempt = 1; ; attempt++) {
      const conn = await connect()
      // 475 * 34 + 6 * 39 = 16384 bytes.
      conn.write('PING\r\n'.repeat(475) + 'HELLO 9\r\n'.repeat(6))
      try {
        await expectReplies(conn, 1)
      } catch (err) {
        if (attempt === 5) {
          throw err
        }
        continue
      }
      await expectReplies(conn, 474)
      await expectReplies(conn, 6, NOPROTO)
      await expectReply(conn, ['PING'], NOAUTH)
      return
    }
  })

  test('one reply over 16KB drops a new connection', async () => {
    const conn = await connect()
    conn.write('PING\r\n'.repeat(475) + 'HELLO 9\r\n'.repeat(6) + 'PING\r\n')
    if (outputLimited) {
      await expectDropped(conn)
      return
    }
    await expectReplies(conn, 475)
    await expectReplies(conn, 6, NOPROTO)
    await expectReplies(conn, 1)
  })

  test('a settled connection gets 1KB of replies at once', async () => {
    const conn = await connect()
    await delay(SETTLED_MS)
    // 1020 bytes, twice: only what is not written yet counts.
    for (let i = 0; i < 2; i++) {
      ping(conn, 30)
      await expectReplies(conn, 30)
    }
    // 1054 bytes.
    ping(conn, 31)
    await expectOutcome(conn, outputLimited, 31)
  })

  test('a long pipeline of few replies per read is answered', async () => {
    const conn = await connect()
    await delay(SETTLED_MS)
    // 10KB of replies, but fewer than 20 to each read: the server reads 16KB to
    // 32KB at a time and writes the replies before it reads on.
    conn.write(
      Buffer.concat(Array(300).fill(commandFrame('ECHO', 'x'.repeat(2000)))),
    )
    await expectReplies(conn, 300)
  })

  test('AUTH lifts the output limit', async () => {
    const conn = await connect()
    await logIn(conn)
    await delay(SETTLED_MS)
    ping(conn, 600)
    await expectReplies(conn, 600, '+PONG\r\n')
  })

  test('RESET restores the output limit, except on Valkey', async () => {
    const conn = await connect()
    await logIn(conn)
    await delay(SETTLED_MS)
    await expectReply(conn, ['RESET'], '+RESET\r\n')
    ping(conn, 600)
    await expectOutcome(conn, outputLimited && !isValkey, 600)
  })

  test('replies made before RESET count, once a new block is needed', async () => {
    const conn = await connect()
    await logIn(conn)
    await delay(SETTLED_MS)
    const big = 'x'.repeat(2000)
    const batch = Buffer.concat([
      commandFrame('ECHO', big),
      commandFrame('RESET'),
    ])
    const expectHead = async () => {
      await expectReplies(conn, 1, `$2000\r\n${big}\r\n`)
      await expectReplies(conn, 1, '+RESET\r\n')
    }

    // ECHO overflows the 1KB buffer into a block of 20464 bytes while the
    // client is logged in, so the 572 errors after RESET still fit.
    conn.write(Buffer.concat([batch, Buffer.from('PING\r\n'.repeat(572))]))
    await expectHead()
    await expectReplies(conn, 572)

    await logIn(conn)
    conn.write(Buffer.concat([batch, Buffer.from('PING\r\n'.repeat(700))]))
    if (outputLimited && !isValkey) {
      await expectDropped(conn)
      return
    }
    await expectHead()
    await expectReplies(conn, 700)
  })

  describe('input behind a paused AUTH', () => {
    const MB = 1024 * 1024
    const PAUSE_MS = 2000
    const chunk = commandFrame('AUTH', 'x'.repeat(16000))

    /**
     * Pause the server, send AUTH, which waits, and then `size` bytes that end
     * in the middle of a request.
     */
    async function pileUp(size: number): Promise<RawRedisConnection> {
      const admin = await connect()
      // Waits for the pause of the test before: nothing ends PAUSE ALL early.
      await logIn(admin)
      const pause = ['CLIENT', 'PAUSE', String(PAUSE_MS), 'ALL']
      await expectReply(admin, pause, '+OK\r\n')

      const conn = await connect()
      conn.write(commandFrame('AUTH', 'wrong'))
      // The server parses AUTH on its own, so it is not part of the pile.
      await delay(200)
      const count = Math.floor(size / chunk.length)
      const rest = size - count * chunk.length
      conn.write(
        Buffer.concat([...Array(count).fill(chunk), chunk.subarray(0, rest)]),
      )
      return conn
    }

    async function expectKept(conn: RawRedisConnection): Promise<void> {
      const outcome = await Promise.race([
        conn.readRawFrame().then(String, String),
        delay(PAUSE_MS / 2, 'open'),
      ])
      assert.strictEqual(outcome, 'open')
    }

    test('1MB is kept', async () => {
      await expectKept(await pileUp(MB))
    })

    test('one byte over 1MB drops the connection', async () => {
      const conn = await pileUp(MB + 1)
      await (inputLimited ? expectDropped(conn) : expectKept(conn))
    })

    test('AUTH is answered after the pause', async () => {
      const conn = await pileUp(0)
      await expectReplies(conn, 1, WRONGPASS)
      await expectReply(conn, ['PING'], NOAUTH)
    })
  })
})
