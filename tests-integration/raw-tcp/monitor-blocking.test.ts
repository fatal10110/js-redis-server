import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * What MONITOR shows of a command that blocks, of MIGRATE's credentials and of
 * an EXEC refused before it runs (#713). The same on redis 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0 / 9.0.0. Lines are picked by the
 * connection they come from: other clients share the real backend.
 */
const testRunner = new TestRunner()

const suite = `Raw TCP MONITOR of blocking, MIGRATE and refused EXEC (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, () => {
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
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function connectMonitor(): Promise<Monitor> {
    const connection = await connect()
    await expectReply(connection, ['MONITOR'], '+OK\r\n')
    return new Monitor(connection)
  }

  describe('a blocking command is fed when it blocks, and only then', () => {
    type Case = {
      setup?: (key: string) => string[]
      block: (key: string) => string[]
      wake: (key: string) => string[]
    }
    const push = (key: string) => ['RPUSH', key, 'x']
    const zadd = (key: string) => ['ZADD', key, '1', 'x']
    const xadd = (key: string) => ['XADD', key, '1-1', 'f', 'v']
    const cases: Case[] = [
      { block: k => ['BLPOP', k, '0'], wake: push },
      { block: k => ['BRPOPLPUSH', k, `${k}:d`, '0'], wake: push },
      {
        block: k => ['BLMOVE', k, `${k}:d`, 'LEFT', 'LEFT', '0'],
        wake: push,
      },
      { block: k => ['BZPOPMIN', k, '0'], wake: zadd },
      {
        block: k => ['XREAD', 'BLOCK', '0', 'STREAMS', k, '0'],
        wake: xadd,
      },
      {
        setup: k => ['XGROUP', 'CREATE', k, 'g', '0', 'MKSTREAM'],
        block: k => [
          ...['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0'],
          ...['STREAMS', k, '>'],
        ],
        wake: xadd,
      },
    ]
    if (activeProfile !== 'redis-6.2') {
      cases.push(
        { block: k => ['BLMPOP', '0', '1', k, 'LEFT'], wake: push },
        { block: k => ['BZMPOP', '0', '1', k, 'MIN'], wake: zadd },
      )
    }

    for (const { setup, block, wake } of cases) {
      test(`${block('k')[0]} comes before the command that wakes it`, async () => {
        const key = `monitor-block:${randomKey()}`
        const blocked = await connect()
        const writer = await connect()
        if (setup) await send(writer, setup(key))
        const monitor = await connectMonitor()
        await monitor.follow(blocked, writer)

        blocked.write(commandFrame(...block(key)))
        assert.strictEqual(await monitor.next(), line(block(key)))
        await send(writer, wake(key))
        await blocked.readRawFrame()

        assert.deepStrictEqual(await monitor.rest(blocked), [line(wake(key))])
      })
    }

    test('a timeout does not feed it again', async () => {
      const key = `monitor-block:${randomKey()}`
      const blocked = await connect()
      const other = await connect()
      const monitor = await connectMonitor()
      await monitor.follow(blocked, other)

      const block = ['BLMOVE', key, `${key}:d`, 'LEFT', 'LEFT', '1']
      blocked.write(commandFrame(...block))
      const admin = await connect()
      const flagged = new RegExp(
        ` addr=${monitor.sourceOf(blocked).replaceAll('.', '\\.')} .* flags=b `,
      )
      await eventually(
        async () => {
          admin.write(commandFrame('CLIENT', 'LIST'))
          assert.match((await admin.readRawFrame()).toString(), flagged)
        },
        { retryDelayMs: 10 },
      )
      await expectReply(other, ['SET', `${key}:s`, 'v'], '+OK\r\n')
      assert.match((await blocked.readRawFrame()).toString(), /^[$*]-1\r\n$/)

      assert.deepStrictEqual(await monitor.rest(blocked), [
        line(block),
        line(['SET', `${key}:s`, 'v']),
      ])
    })

    test('an error on its wake does not feed it again', async () => {
      const key = `monitor-block:${randomKey()}`
      const blocked = await connect()
      const other = await connect()
      await send(other, ['XGROUP', 'CREATE', key, 'g', '0', 'MKSTREAM'])
      const monitor = await connectMonitor()
      await monitor.follow(blocked, other)

      const block = [
        ...['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0'],
        ...['STREAMS', key, '>'],
      ]
      blocked.write(commandFrame(...block))
      assert.strictEqual(await monitor.next(), line(block))
      const destroy = ['XGROUP', 'DESTROY', key, 'g']
      await expectReply(other, destroy, ':1\r\n')
      assert.match((await blocked.readRawFrame()).toString(), /^-NOGROUP /)

      assert.deepStrictEqual(await monitor.rest(blocked), [line(destroy)])
    })

    test('a MONITOR started while it is blocked never shows it', async () => {
      const key = `monitor-block:${randomKey()}`
      const blocked = await connect()
      const writer = await connect()
      const first = await connectMonitor()
      await first.follow(blocked)

      blocked.write(commandFrame('BLPOP', key, '0'))
      assert.strictEqual(await first.next(), line(['BLPOP', key, '0']))
      const late = await connectMonitor()
      late.sources.add(first.sourceOf(blocked))
      await send(writer, ['RPUSH', key, 'x'])
      await blocked.readRawFrame()

      assert.deepStrictEqual(await late.rest(blocked), [])
    })

    test('served at once or run by EXEC, it is fed once', async () => {
      const key = `monitor-block:${randomKey()}`
      const actor = await connect()
      const monitor = await connectMonitor()
      await monitor.follow(actor)

      const commands = [
        ['RPUSH', key, 'x'],
        ['BLPOP', key, '0'],
        ['MULTI'],
        ['BLPOP', key, '0'],
        ['EXEC'],
      ]
      for (const command of commands) await send(actor, command)

      assert.deepStrictEqual(await monitor.rest(actor), commands.map(line))
    })
  })

  describe('MIGRATE credentials are redacted as far as its options are read', () => {
    const R = '(redacted)'
    const cases: Array<{
      key?: string
      timeout?: string
      options: string[]
      shown: string[]
    }> = [
      { options: ['AUTH', 'pw1'], shown: ['AUTH', R] },
      { options: ['auth2', 'usr', 'pw2'], shown: ['auth2', R, R] },
      {
        options: ['COPY', 'AUTH', 'a1', 'AUTH2', 'u2', 'p2', 'REPLACE'],
        shown: ['COPY', 'AUTH', R, 'AUTH2', R, R, 'REPLACE'],
      },
      { options: ['AUTH', 'AUTH'], shown: ['AUTH', R] },
      { options: ['AUTH', 'pw1', 'BOGUS'], shown: ['AUTH', R, 'BOGUS'] },
      { options: ['BOGUS', 'AUTH', 'pw1'], shown: ['BOGUS', 'AUTH', 'pw1'] },
      { options: ['AUTH'], shown: ['AUTH'] },
      { options: ['AUTH2', 'usr'], shown: ['AUTH2', 'usr'] },
      { options: ['AUTH', 'pw1', 'AUTH'], shown: ['AUTH', R, 'AUTH'] },
      {
        options: ['AUTH', 'pw1', 'KEYS', 'k1'],
        shown: ['AUTH', R, 'KEYS', 'k1'],
      },
      {
        key: '',
        options: ['AUTH', 'pw1', 'KEYS', 'AUTH', 'k1'],
        shown: ['AUTH', R, 'KEYS', 'AUTH', 'k1'],
      },
      { timeout: 'zz', options: ['AUTH', 'pw1'], shown: ['AUTH', R] },
    ]

    for (const { key, timeout = '100', options, shown } of cases) {
      const suffix = `${key === '' ? ' (key "")' : ''}${timeout === 'zz' ? ' (bad timeout)' : ''}`
      test(`${options.join(' ')}${suffix}`, async () => {
        const actor = await connect()
        const monitor = await connectMonitor()
        await monitor.follow(actor)
        const head = [
          ...['MIGRATE', '127.0.0.1', '1'],
          ...[key ?? `monitor-migrate:${randomKey()}`, '0', timeout],
        ]
        await send(actor, [...head, ...options])
        assert.deepStrictEqual(await monitor.rest(actor), [
          line([...head, ...shown]),
        ])
      })
    }

    test('with a key to send, in EXEC and from a script', async () => {
      const key = `monitor-migrate:${randomKey()}`
      const actor = await connect()
      const monitor = await connectMonitor()
      await monitor.follow(actor)
      const head = ['127.0.0.1', '1', key, '0', '100']
      const migrate = ['MIGRATE', ...head, 'AUTH', 'pw1']
      const redacted = line(['MIGRATE', ...head, 'AUTH', R])

      await send(actor, ['SET', key, 'v'])
      await send(actor, migrate)
      await send(actor, ['DEL', key])
      await send(actor, ['MULTI'])
      await send(actor, migrate)
      await send(actor, ['EXEC'])
      const script =
        "return redis.pcall('migrate',ARGV[1],ARGV[2],KEYS[1],0,100,'AUTH','pw1')"
      const evalCommand = ['EVAL', script, '1', key, '127.0.0.1', '1']
      await send(actor, evalCommand)

      assert.deepStrictEqual(await monitor.rest(actor, key), [
        line(['SET', key, 'v']),
        redacted,
        line(['DEL', key]),
        line(['MULTI']),
        redacted,
        line(['EXEC']),
        line(evalCommand),
        line(['migrate', ...head, 'AUTH', R]),
      ])
    })
  })

  describe('an EXEC refused before it runs is fed', () => {
    const ARITY =
      "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command\r\n"

    test('EXEC with an argument, with and without MULTI', async () => {
      const key = `monitor-exec:${randomKey()}`
      const actor = await connect()
      const monitor = await connectMonitor()
      await monitor.follow(actor)

      await expectReply(actor, ['EXEC', 'x'], ARITY)
      await send(actor, ['MULTI'])
      await send(actor, ['SET', key, 'v'])
      await expectReply(actor, ['EXEC', 'x', 'y'], ARITY)
      // Any other command with a wrong argument count is not.
      await send(actor, ['GET'])

      assert.deepStrictEqual(
        await monitor.rest(actor),
        [['EXEC', 'x'], ['MULTI'], ['EXEC', 'x', 'y']].map(line),
      )
    })

    test('EXEC on a subscribed RESP2 connection, unlike GET', async () => {
      const channel = `monitor-exec:${randomKey()}`
      const actor = await connect()
      const monitor = await connectMonitor()
      await monitor.follow(actor)

      await send(actor, ['SUBSCRIBE', channel])
      actor.write(commandFrame('GET', channel))
      assert.match((await actor.readRawFrame()).toString(), /^-ERR Can't /)
      actor.write(commandFrame('EXEC'))
      assert.match(
        (await actor.readRawFrame()).toString(),
        /^-EXECABORT Transaction discarded because of: Can't execute 'exec'/,
      )

      assert.deepStrictEqual(
        await monitor.rest(actor),
        [['SUBSCRIBE', channel], ['EXEC']].map(line),
      )
    })

    test('the monitoring connection sees its own after the reply', async () => {
      const monitor = await connectMonitor()
      const marker = randomKey()
      await monitor.follow(monitor.connection)

      monitor.connection.write(commandFrame('EXEC', marker))
      assert.strictEqual(await monitor.nextReply(), ARITY)
      assert.strictEqual(await monitor.next(), line(['EXEC', marker]))
    })
  })
})

/** A monitor line's arguments as Redis quotes them (plain ASCII only). */
function line(argv: readonly string[]): string {
  return argv.map(arg => `"${arg}"`).join(' ')
}

/** A MONITOR connection read for the lines of the connections it follows. */
class Monitor {
  readonly sources = new Set<string>()
  private readonly bySource = new Map<RawRedisConnection, string>()

  constructor(readonly connection: RawRedisConnection) {}

  sourceOf(connection: RawRedisConnection): string {
    const source = this.bySource.get(connection)
    assert.ok(source, 'connection not followed')
    return source
  }

  /** Learn each connection's address from the line of a PING it sends. */
  async follow(...connections: RawRedisConnection[]): Promise<void> {
    for (const connection of connections) {
      const marker = randomKey()
      connection.write(commandFrame('PING', marker))
      if (connection !== this.connection) await connection.readRawFrame()
      let read = await this.read()
      while (!read.args.includes(marker)) read = await this.read()
      this.sources.add(read.source)
      this.bySource.set(connection, read.source)
    }
  }

  /** The arguments of the next line from a followed connection. */
  async next(): Promise<string> {
    let read = await this.read()
    while (!this.sources.has(read.source)) read = await this.read()
    return read.args
  }

  /** The next frame that is not a monitor line. */
  async nextReply(): Promise<string> {
    let raw = await this.readRaw()
    while (LINE.test(raw)) raw = await this.readRaw()
    return raw
  }

  /**
   * The lines left from the followed connections, and those of scripts that
   * mention `scriptKey`, up to a PING `connection` sends now.
   */
  async rest(
    connection: RawRedisConnection,
    scriptKey?: string,
  ): Promise<string[]> {
    const marker = randomKey()
    await send(connection, ['PING', marker])
    const lines: string[] = []
    for (;;) {
      const { source, args } = await this.read()
      if (args.includes(marker)) return lines
      const fromScript =
        source === 'lua' && scriptKey !== undefined && args.includes(scriptKey)
      if (fromScript || this.sources.has(source)) lines.push(args)
    }
  }

  private async read(): Promise<{ source: string; args: string }> {
    for (;;) {
      const match = LINE.exec(await this.readRaw())
      if (match) return { source: match[1], args: match[2] }
    }
  }

  private async readRaw(): Promise<string> {
    let timer: NodeJS.Timeout | undefined
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error('no monitor line within 5 s')),
        5000,
      )
    })
    try {
      const frame = this.connection.readRawFrame()
      return (await Promise.race([frame, timeout])).toString()
    } finally {
      clearTimeout(timer)
    }
  }
}

const LINE = /^\+\d+\.\d{6} \[\d+ ([^\]]+)\] (.*)\r\n$/
