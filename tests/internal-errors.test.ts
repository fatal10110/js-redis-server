import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { connect } from 'node:net'
import { once } from 'node:events'
import {
  RedisResult,
  RedisServerState,
  RedisValue,
  Resp2Server,
  createRedisCommandExecutor,
  defineCommand,
  t,
} from '../src/internal'
import { createRedisSessionHarness } from './core-session-test-helpers'
import { commandFrame } from './shared-test-helpers'

/**
 * A JS exception that is not a RedisCommandError is a bug in the mock (#717).
 * It gets the same reply wherever the command runs, and is reported to the
 * logger, or to `console.error` without one.
 */

let thrown: unknown

const boom = defineCommand({
  name: 'boom',
  schema: t.object({}),
  flags: ['readonly'],
  keys: () => [],
  execute: () => {
    throw thrown
  },
})

/** A command whose argument parsing, not its `execute`, throws. */
const badParse = defineCommand({
  name: 'badparse',
  schema: t.object({}),
  flags: ['readonly'],
  keys: () => {
    throw thrown
  },
  execute: () => RedisResult.ok(),
})

const extraCommands = [boom, badParse]

function internalError(detail: string): RedisResult {
  return RedisResult.error(`internal server error: ${detail}`, 'ERR')
}

const evalArgs = (script: string) => [Buffer.from(script), Buffer.from('0')]

describe('internal errors', () => {
  let logged: unknown[]

  beforeEach(() => {
    thrown = new TypeError('boom type error')
    logged = []
    mock.method(console, 'error', (err: unknown) => logged.push(err))
  })

  afterEach(() => mock.restoreAll())

  describe('one reply and one report wherever the command runs', () => {
    const { session } = createRedisSessionHarness({ extraCommands })
    const expected = internalError('boom type error')

    test('standalone', async () => {
      assert.deepStrictEqual(await session.execute('boom', []), expected)
      assert.deepStrictEqual(logged, [thrown])
    })

    test('while the command is planned', async () => {
      assert.deepStrictEqual(await session.execute('badparse', []), expected)
      assert.deepStrictEqual(logged, [thrown])
    })

    test('in its EXEC slot, and the other commands still run', async () => {
      await session.execute('multi', [])
      await session.execute('ping', [])
      await session.execute('boom', [])
      await session.execute('ping', [])
      assert.deepStrictEqual(
        await session.execute('exec', []),
        RedisResult.create(
          RedisValue.array([
            RedisValue.simpleString('PONG'),
            expected.value,
            RedisValue.simpleString('PONG'),
          ]),
        ),
      )
      assert.deepStrictEqual(logged, [thrown])
    })

    test('at queue time it aborts the transaction', async () => {
      await session.execute('multi', [])
      assert.deepStrictEqual(await session.execute('badparse', []), expected)
      assert.deepStrictEqual(
        await session.execute('exec', []),
        RedisResult.error(
          'Transaction discarded because of previous errors.',
          'EXECABORT',
        ),
      )
      assert.deepStrictEqual(logged, [thrown])
    })

    for (const command of ['boom', 'badparse']) {
      test(`from a script (${command})`, async () => {
        assert.deepStrictEqual(
          (
            await session.execute(
              'eval',
              evalArgs(`return redis.pcall('${command}').err`),
            )
          ).value,
          RedisValue.bulkString(
            Buffer.from('ERR internal server error: boom type error'),
          ),
        )
        assert.deepStrictEqual(logged, [thrown])

        const { value } = await session.execute(
          'eval',
          evalArgs(`return redis.call('${command}')`),
        )
        assert.ok(value.kind === 'error')
        assert.strictEqual(value.code, 'ERR')
        assert.match(
          value.message,
          /^internal server error: boom type error script: [0-9a-f]{40}, on @user_script:1\.$/,
        )
        assert.deepStrictEqual(logged, [thrown, thrown])
      })
    }
  })

  test('a thrown value that is not an Error is described', async () => {
    const { session } = createRedisSessionHarness({ extraCommands })
    for (const [value, detail] of [
      ['str', 'str'],
      [undefined, 'undefined'],
      [null, 'null'],
      [{ a: 1 }, '{ a: 1 }'],
      [Object.create(null), '[Object: null prototype] {}'],
      [new RangeError(), 'RangeError'],
    ] as const) {
      thrown = value
      logged.length = 0
      const expected = internalError(detail)
      assert.deepStrictEqual(await session.execute('boom', []), expected)
      await session.execute('multi', [])
      await session.execute('boom', [])
      assert.deepStrictEqual(
        await session.execute('exec', []),
        RedisResult.create(RedisValue.array([expected.value])),
      )
      assert.deepStrictEqual(logged, [value, value])
    }
  })

  describe('over a connection', () => {
    async function run(
      logger: { error(err: unknown): void } | undefined,
      frames: Buffer[],
      expected: string,
    ): Promise<void> {
      const server = new Resp2Server({
        server: new RedisServerState(),
        executor: createRedisCommandExecutor({ extraCommands }),
        logger,
      })
      await server.listen(0)
      const client = connect(server.getPort(), '127.0.0.1')
      try {
        let received = ''
        client.on('data', chunk => (received += chunk.toString('latin1')))
        client.write(Buffer.concat(frames))
        while (received.length < expected.length) {
          await once(client, 'data')
        }
        assert.strictEqual(received, expected)
      } finally {
        client.destroy()
        await server.close()
      }
    }

    test('the connection stays open and the pipeline is answered', async () => {
      await run(
        undefined,
        [commandFrame('PING'), commandFrame('BOOM'), commandFrame('PING')],
        '+PONG\r\n-ERR internal server error: boom type error\r\n+PONG\r\n',
      )
      assert.deepStrictEqual(logged, [thrown])
    })

    test('a line break in the message does not break the frame', async () => {
      thrown = new Error('a\r\nb')
      await run(
        undefined,
        [commandFrame('BOOM'), commandFrame('PING')],
        '-ERR internal server error: a  b\r\n+PONG\r\n',
      )
    })

    test('a logger replaces the console', async () => {
      const errors: unknown[] = []
      await run(
        { error: err => errors.push(err) },
        [commandFrame('BOOM')],
        '-ERR internal server error: boom type error\r\n',
      )
      assert.deepStrictEqual(errors, [thrown])
      assert.deepStrictEqual(logged, [])
    })
  })

  test('closing a session with a parked command is not an internal error', async () => {
    for (const end of ['close', 'endInput'] as const) {
      const { session } = createRedisSessionHarness({ extraCommands })
      const parked = session.execute('blpop', [
        Buffer.from('k'),
        Buffer.from('0'),
      ])
      while (!session.parked) {
        await new Promise(resolve => setImmediate(resolve))
      }
      session[end]()
      await assert.rejects(parked, { name: 'AbortError' })
      session.close()
    }
    assert.deepStrictEqual(logged, [])
  })
})

describe('Resp2Server listen failure', () => {
  test('rejects, and is not logged as well', async () => {
    const errors: unknown[] = []
    const options = {
      executor: createRedisCommandExecutor(),
      logger: { error: (err: unknown) => errors.push(err) },
    }
    const first = new Resp2Server({
      ...options,
      server: new RedisServerState(),
    })
    const second = new Resp2Server({
      ...options,
      server: new RedisServerState(),
    })
    await first.listen(0)
    try {
      await assert.rejects(second.listen(first.getPort()), {
        code: 'EADDRINUSE',
      })
      assert.deepStrictEqual(errors, [])

      // The server is still usable, and a later error is still logged.
      await second.listen(0)
      const late = new Error('late')
      second.server.emit('error', late)
      assert.deepStrictEqual(errors, [late])
    } finally {
      await first.close()
      await second.close()
    }
  })
})
