import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually } from '../utils'
import { legacy, SCRIPT_LIB } from '../profile-wording'
import { RawRedisConnection, respNumber } from './raw-connection'
import { expectReply, send } from './helpers'

/**
 * SAVE, BGSAVE and BGREWRITEAOF (#216), checked against redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * A real server may still run the child of an earlier command (or of its own
 * `save` points), which changes the reply: those that depend on it are retried
 * until the server is idle.
 */
const testRunner = new TestRunner()
const valkey9 = activeProfile === 'valkey-9.0'

const SYNTAX = '-ERR syntax error\r\n'
const QUEUED = '+QUEUED\r\n'
const SAVE_STARTED = '+Background saving started\r\n'
const SAVE_SCHEDULED = '+Background saving scheduled\r\n'
const SAVE_IN_PROGRESS = '-ERR Background save already in progress\r\n'
const REWRITE_STARTED = '+Background append only file rewriting started\r\n'
const REWRITE_SCHEDULED = '+Background append only file rewriting scheduled\r\n'
const arity = (command: string) =>
  `-ERR wrong number of arguments for '${command}' command\r\n`

describe(`Raw TCP persistence commands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let conn: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  afterEach(async () => {
    // Lets the background jobs of one test finish before the next.
    await expectWhenIdle(['SAVE'], '+OK\r\n')
  })

  async function expectWhenIdle(
    args: string[],
    expected: string,
  ): Promise<void> {
    await eventually(() => expectReply(conn, args, expected))
  }

  async function expectExec(
    commands: string[][],
    replies: string[],
  ): Promise<void> {
    // Compared once EXEC has answered, so that a retry starts outside MULTI.
    const actual: string[] = []
    for (const command of [['MULTI'], ...commands, ['EXEC']]) {
      conn.write(commandFrame(...command))
      actual.push((await conn.readRawFrame()).toString())
    }
    assert.deepStrictEqual(actual, [
      '+OK\r\n',
      ...commands.map(() => QUEUED),
      `*${replies.length}\r\n${replies.join('')}`,
    ])
  }

  async function lastSave(): Promise<number> {
    conn.write(commandFrame('LASTSAVE'))
    return respNumber(await conn.readFrame())
  }

  /** Saves, and returns LASTSAVE once a new save would change it. */
  async function saveInAnEarlierSecond(): Promise<number> {
    await expectWhenIdle(['SAVE'], '+OK\r\n')
    const saved = await lastSave()
    await delay(1100)
    return saved
  }

  test('each command answers its own status', async () => {
    await expectWhenIdle(['SAVE'], '+OK\r\n')
    await expectWhenIdle(['BGSAVE'], SAVE_STARTED)
    await expectWhenIdle(['BGSAVE', 'Schedule'], SAVE_STARTED)
    await expectWhenIdle(['BGREWRITEAOF'], REWRITE_STARTED)
  })

  test('arguments are checked', async () => {
    await expectReply(conn, ['SAVE', 'x'], arity('save'))
    await expectReply(conn, ['BGREWRITEAOF', 'x'], arity('bgrewriteaof'))
    await expectReply(conn, ['BGSAVE', 'x'], SYNTAX)
    await expectReply(conn, ['BGSAVE', 'SCHEDULE', 'x'], SYNTAX)
    await expectReply(conn, ['BGSAVE', 'CANCEL', 'x'], SYNTAX)
  })

  test('BGSAVE CANCEL is an option from Valkey 8.1', async () => {
    await expectReply(
      conn,
      ['BGSAVE', 'CANCEL'],
      valkey9
        ? '-ERR Background saving is currently not in progress or scheduled\r\n'
        : SYNTAX,
    )
  })

  test('SAVE and BGSAVE move LASTSAVE', async () => {
    for (const command of ['SAVE', 'BGSAVE']) {
      const start = await lastSave()
      await eventually(async () => {
        await send(conn, [command])
        const last = await lastSave()
        assert.ok(last > start, `LASTSAVE still ${last} after ${command}`)
      })
    }
  })

  test('a BGSAVE inside MULTI moves LASTSAVE only after EXEC', async () => {
    const start = await eventually(async () => {
      const saved = await saveInAnEarlierSecond()
      await expectExec(
        [['BGSAVE'], ['LASTSAVE']],
        [legacy ? SAVE_STARTED : SAVE_SCHEDULED, `:${saved}\r\n`],
      )
      return saved
    })
    await eventually(async () => {
      const last = await lastSave()
      assert.ok(last > start, `LASTSAVE still ${last} after EXEC`)
    })
  })

  test(
    'a BGSAVE cancelled in its own MULTI does not move LASTSAVE',
    { skip: !valkey9 },
    async () => {
      await eventually(async () => {
        const saved = await saveInAnEarlierSecond()
        await expectExec(
          [['BGSAVE'], ['BGSAVE', 'CANCEL']],
          [SAVE_SCHEDULED, '+Scheduled background saving cancelled\r\n'],
        )
        // Real servers start a scheduled save from a timer.
        await delay(300)
        assert.strictEqual(await lastSave(), saved)
      })
    },
  )

  test('scripts cannot call them', async () => {
    for (const command of ['SAVE', 'BGSAVE', 'BGREWRITEAOF']) {
      conn.write(commandFrame('EVAL', `return redis.pcall('${command}')`, '0'))
      const reply = (await conn.readRawFrame()).toString()
      assert.ok(
        reply.startsWith('-') && reply.includes(SCRIPT_LIB.notAllowed),
        reply,
      )
    }
  })

  test('SAVE inside MULTI is refused from 7.0', async () => {
    if (legacy) {
      await eventually(() => expectExec([['SAVE']], ['+OK\r\n']))
      return
    }

    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(
      conn,
      ['SAVE'],
      valkey9
        ? "-ERR Command 'save' not allowed inside a transaction\r\n"
        : '-ERR Command not allowed inside a transaction\r\n',
    )
    await expectReply(
      conn,
      ['EXEC'],
      '-EXECABORT Transaction discarded because of previous errors.\r\n',
    )
  })

  test('background jobs inside MULTI are scheduled from 7.0', async () => {
    const commands = [
      ['BGSAVE'],
      ['BGSAVE'],
      ['BGSAVE', 'SCHEDULE'],
      ['BGREWRITEAOF'],
      ['BGSAVE', 'x'],
    ]
    await eventually(() =>
      expectExec(
        commands,
        legacy
          ? [
              SAVE_STARTED,
              SAVE_IN_PROGRESS,
              SAVE_IN_PROGRESS,
              REWRITE_SCHEDULED,
              SYNTAX,
            ]
          : [
              SAVE_SCHEDULED,
              SAVE_SCHEDULED,
              SAVE_SCHEDULED,
              REWRITE_SCHEDULED,
              SYNTAX,
            ],
      ),
    )
  })

  test('a rewrite started inside MULTI holds a BGSAVE back on 6.2', async () => {
    const commands = [
      ['BGREWRITEAOF'],
      ['BGREWRITEAOF'],
      ['BGSAVE'],
      ['BGSAVE', 'SCHEDULE'],
    ]
    await eventually(() =>
      expectExec(
        commands,
        legacy
          ? [
              REWRITE_STARTED,
              '-ERR Background append only file rewriting already in progress\r\n',
              "-ERR Another child process is active (AOF?): can't BGSAVE right now. Use BGSAVE SCHEDULE in order to schedule a BGSAVE whenever possible.\r\n",
              SAVE_SCHEDULED,
            ]
          : [
              REWRITE_SCHEDULED,
              REWRITE_SCHEDULED,
              SAVE_SCHEDULED,
              SAVE_SCHEDULED,
            ],
      ),
    )
  })

  test(
    'BGSAVE CANCEL cancels the BGSAVE of the same MULTI',
    { skip: !valkey9 },
    async () => {
      await eventually(() =>
        expectExec(
          [['BGSAVE'], ['BGSAVE', 'CANCEL'], ['BGSAVE', 'CANCEL']],
          [
            SAVE_SCHEDULED,
            '+Scheduled background saving cancelled\r\n',
            '-ERR Background saving is currently not in progress or scheduled\r\n',
          ],
        ),
      )
    },
  )
})
