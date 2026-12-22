import { test, describe, afterEach, beforeEach } from 'node:test'
import assert from 'node:assert'
import { getEventListeners } from 'node:events'
import {
  ExecCommandAbortError,
  RedisCommandError,
  UnknownRedisCommandError,
  UnknownSubcommandError,
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
  createInMemoryClient,
  createInMemoryRedis,
} from '../src'
import type {
  InMemoryRedis,
  InMemoryRedisClient,
  RedisNativeReply,
} from '../src'

const CLOSED = { name: 'Error', message: 'InMemoryRedisClient is closed' }
const WRONGTYPE =
  'WRONGTYPE Operation against a key holding the wrong kind of value'

/** The connection's own signal, which every push reader waits on. */
function sessionSignal(client: InMemoryRedisClient): AbortSignal {
  return (client as unknown as { session: { signal: AbortSignal } }).session
    .signal
}

async function collect(
  pushes: AsyncIterable<RedisNativeReply>,
): Promise<RedisNativeReply[]> {
  const frames: RedisNativeReply[] = []
  for await (const frame of pushes) {
    frames.push(frame)
  }
  return frames
}

describe('InMemoryRedisClient lifecycle and errors (#710)', () => {
  let instance: InMemoryRedis
  let client: InMemoryRedisClient
  let other: InMemoryRedisClient

  beforeEach(async () => {
    instance = await createInMemoryRedis()
    client = instance.connect()
    other = instance.connect()
  })

  afterEach(() => {
    client.close()
    other.close()
    instance.close()
  })

  async function killClient(): Promise<void> {
    const id = await client.command('CLIENT', 'ID')
    assert.strictEqual(
      await other.command('CLIENT', 'KILL', 'ID', String(id)),
      1,
    )
  }

  describe('errors', () => {
    for (const protocol of [2, 3]) {
      test(`RESP${protocol}: EXEC returns a failed command's error in its place`, async () => {
        await client.command('HELLO', protocol)
        await client.command('MULTI')
        await client.command('SET', 's', 'v')
        await client.command('INCR', 'n')
        await client.command('LPUSH', 's', 'x')
        await client.command('INCR', 'n')

        const replies = await client.command('EXEC')
        assert.ok(Array.isArray(replies))
        const [set, first, failed, second] = replies
        assert.deepStrictEqual([set, first, second], ['OK', 1, 2])
        assert.ok(failed instanceof WrongTypeRedisError)
        assert.strictEqual(failed.message, WRONGTYPE)
        assert.strictEqual(await client.command('GET', 'n'), '2')
      })
    }

    test('an error reply rejects with the exported class for it', async () => {
      await client.command('SET', 's', 'v')
      const cases = [
        [['LPUSH', 's', 'x'], WrongTypeRedisError, 'WRONGTYPE', WRONGTYPE],
        [['NOPE'], UnknownRedisCommandError, 'ERR', /^ERR unknown command/],
        [
          ['CONFIG', 'NOPE'],
          UnknownSubcommandError,
          'ERR',
          /^ERR unknown subcommand/,
        ],
        [
          ['GET'],
          WrongNumberOfArgumentsError,
          'ERR',
          "ERR wrong number of arguments for 'get' command",
        ],
      ] as const
      for (const [[name, ...args], errorClass, code, message] of cases) {
        await assert.rejects(client.command(name, ...args), (err: unknown) => {
          assert.ok(err instanceof errorClass, name)
          assert.ok(err instanceof RedisCommandError)
          assert.strictEqual(err.constructor, errorClass)
          assert.strictEqual(err.code, code)
          if (typeof message === 'string') {
            assert.strictEqual(err.message, message)
          } else {
            assert.match(err.message, message)
          }
          return true
        })
      }
    })

    test('an error without a class of its own stays a RedisCommandError', async () => {
      await client.command('SET', 's', 'v')
      const plain = (err: unknown) =>
        (err as Error).constructor === RedisCommandError
      await assert.rejects(client.command('INCR', 's'), plain)

      await client.command('MULTI')
      await assert.rejects(client.command('NOPE'), UnknownRedisCommandError)
      await assert.rejects(
        client.command('EXEC'),
        (err: unknown) => plain(err) && !(err instanceof ExecCommandAbortError),
      )
    })
  })

  describe('pushes()', () => {
    test('leaves no listener behind on either signal', async () => {
      const reader = new AbortController()
      await client.command('SUBSCRIBE', 'ch')
      for (let i = 0; i < 50; i++) {
        const pushes = client.pushes(reader.signal)[Symbol.asyncIterator]()
        const next = pushes.next()
        await other.command('PUBLISH', 'ch', String(i))
        assert.deepStrictEqual((await next).value, ['message', 'ch', String(i)])
        await pushes.return?.()
      }
      for (const signal of [reader.signal, sessionSignal(client)]) {
        assert.strictEqual(getEventListeners(signal, 'abort').length, 0)
      }
    })

    test("ends on the caller's signal, and on close", async () => {
      const reader = new AbortController()
      await client.command('SUBSCRIBE', 'ch')
      const bySignal = collect(client.pushes(reader.signal))
      reader.abort()
      assert.deepStrictEqual(await bySignal, [])

      const byClose = collect(client.pushes(new AbortController().signal))
      const withoutSignal = collect(client.pushes())
      client.close()
      assert.deepStrictEqual(await byClose, [])
      assert.deepStrictEqual(await withoutSignal, [])
    })

    for (const how of ['QUIT', 'CLIENT KILL'] as const) {
      test(`${how} ends it after the messages that came first`, async () => {
        const id = String(await client.command('CLIENT', 'ID'))
        await client.command('SUBSCRIBE', 'ch')
        await other.command('PUBLISH', 'ch', 'one')
        await other.command('PUBLISH', 'ch', 'two')
        if (how === 'QUIT') {
          assert.strictEqual(await client.command('QUIT'), 'OK')
        } else {
          await other.command('CLIENT', 'KILL', 'ID', id)
        }
        assert.deepStrictEqual(await collect(client.pushes()), [
          ['message', 'ch', 'one'],
          ['message', 'ch', 'two'],
        ])
      })
    }
  })

  describe('closed connection', () => {
    test('close() rejects what was issued before it and does not run it', async () => {
      const pending = [
        client.command('SET', 'k', 'v'),
        client.command('INCR', 'n'),
      ]
      client.close()
      for (const command of pending) {
        await assert.rejects(command, CLOSED)
      }
      assert.strictEqual(await other.command('EXISTS', 'k', 'n'), 0)
    })

    test('close() and a kill reject a parked command', async () => {
      const parked = client.command('BLPOP', 'l', 0)
      await other.command('PING')
      client.close()
      await assert.rejects(parked, CLOSED)

      client = instance.connect()
      const id = await client.command('CLIENT', 'ID')
      const killed = client.command('BLPOP', 'l', 0)
      await other.command('CLIENT', 'KILL', 'ID', String(id))
      await assert.rejects(killed, CLOSED)
    })

    test('after a CLIENT KILL by another connection', async () => {
      await killClient()
      await assert.rejects(client.command('PING'), CLOSED)
      assert.strictEqual(await other.command('PING'), 'PONG')
    })

    test('a CLIENT KILL of itself is answered, then closes', async () => {
      const id = await client.command('CLIENT', 'ID')
      const kill = client.command(
        'CLIENT',
        'KILL',
        'ID',
        String(id),
        'SKIPME',
        'no',
      )
      const next = client.command('SET', 'k', 'v')
      assert.strictEqual(await kill, 1)
      await assert.rejects(next, CLOSED)
      await assert.rejects(client.command('PING'), CLOSED)
      assert.strictEqual(await other.command('EXISTS', 'k'), 0)
    })

    test('a CLIENT KILL of itself inside EXEC closes after the EXEC reply', async () => {
      const id = String(await client.command('CLIENT', 'ID'))
      await client.command('MULTI')
      await client.command('CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no')
      const exec = client.command('EXEC')
      const next = client.command('SET', 'k', 'v')
      assert.deepStrictEqual(await exec, [1])
      await assert.rejects(next, CLOSED)
      await assert.rejects(client.command('PING'), CLOSED)
      assert.strictEqual(await other.command('EXISTS', 'k'), 0)
    })

    test('QUIT is answered, then closes; what follows it does not run', async () => {
      const quit = client.command('QUIT')
      const next = client.command('SET', 'k', 'v')
      assert.strictEqual(await quit, 'OK')
      await assert.rejects(next, CLOSED)
      await assert.rejects(client.command('PING'), CLOSED)
      assert.strictEqual(await other.command('EXISTS', 'k'), 0)
    })

    for (const compatibility of ['redis-6.2', 'redis-8.0'] as const) {
      test(`POST is dropped without a reply on ${compatibility} (#718)`, async () => {
        const dropped = await createInMemoryClient({ compatibility })
        await assert.rejects(dropped.command('POST', 'x'), CLOSED)
        await assert.rejects(dropped.command('PING'), CLOSED)
        dropped.close()
      })
    }

    test('an EXEC that runs POST is dropped too on redis-6.2 (#718)', async () => {
      const dropped = await createInMemoryClient({ compatibility: 'redis-6.2' })
      await dropped.command('MULTI')
      assert.strictEqual(await dropped.command('POST', 'x'), 'QUEUED')
      await assert.rejects(dropped.command('EXEC'), CLOSED)
      await assert.rejects(dropped.command('PING'), CLOSED)
      dropped.close()
    })

    test('close() after QUIT still tears an owned instance down', async () => {
      const owned = await createInMemoryClient()
      assert.strictEqual(await owned.command('QUIT'), 'OK')
      owned.close()
      owned.close()
      await assert.rejects(owned.command('PING'), CLOSED)
    })
  })

  describe('CLIENT REPLY', () => {
    test('OFF: nothing is answered, errors included, until ON', async () => {
      assert.strictEqual(
        await client.command('CLIENT', 'REPLY', 'OFF'),
        undefined,
      )
      assert.strictEqual(await client.command('SET', 'k', 'v'), undefined)
      assert.strictEqual(await client.command('LPUSH', 'k', 'x'), undefined)
      assert.strictEqual(await client.command('CLIENT', 'REPLY', 'ON'), 'OK')
      assert.strictEqual(await client.command('GET', 'k'), 'v')
    })

    test('SKIP: only the next command is not answered', async () => {
      assert.strictEqual(
        await client.command('CLIENT', 'REPLY', 'SKIP'),
        undefined,
      )
      assert.strictEqual(await client.command('PING'), undefined)
      assert.strictEqual(await client.command('PING'), 'PONG')
    })
  })
})
