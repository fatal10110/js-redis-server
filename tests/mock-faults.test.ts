import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { connect, type Socket } from 'node:net'
import { once } from 'node:events'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../src/mock'
import { commandFrame } from './shared-test-helpers'

const LOADING = 'LOADING Redis is loading the dataset in memory'
const HOUR = 3_600_000

async function openClient(t: TestContext, port: number): Promise<Socket> {
  const socket = connect(port, '127.0.0.1')
  t.after(() => socket.destroy())
  await once(socket, 'connect')
  return socket
}

async function reply(socket: Socket): Promise<string> {
  const [chunk] = (await once(socket, 'data')) as [Buffer]
  return chunk.toString()
}

function call(socket: Socket, ...args: string[]): Promise<string> {
  socket.write(commandFrame(...args))
  return reply(socket)
}

/** Repeat a command until its reply is as expected; the test times out if not. */
async function callUntil(
  socket: Socket,
  expected: (answer: string) => boolean,
  ...args: string[]
): Promise<void> {
  while (!expected(await call(socket, ...args)));
}

async function startMock(
  t: TestContext,
  options: CreateRedisMockOptions = {},
): Promise<RedisMock> {
  const mock = await createRedisMock(options)
  t.after(() => mock.close())
  return mock
}

const targets: Record<string, CreateRedisMockOptions> = {
  standalone: {},
  cluster: { cluster: { masters: 2, replicas: 1 } },
}

// `{b}` is in a slot of the first master, the node `mock.port` belongs to.
for (const [name, options] of Object.entries(targets)) {
  describe(`mock.failNext(), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('fails the next matching command once, without running it', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)

      mock.failNext('INCR', LOADING)
      assert.strictEqual(await call(client, 'PING'), '+PONG\r\n')
      assert.strictEqual(await call(client, 'incr', '{b}n'), `-${LOADING}\r\n`)
      assert.strictEqual(await call(client, 'EXISTS', '{b}n'), ':0\r\n')
      assert.strictEqual(await call(client, 'INCR', '{b}n'), ':1\r\n')
    })

    test('reset() forgets the failures and the delays, flush() does not', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      mock.failNext('GET', LOADING)
      mock.failNext('GET', LOADING)
      await mock.flush()
      assert.strictEqual(await call(client, 'GET', '{b}k'), `-${LOADING}\r\n`)

      mock.delay('PING', HOUR)
      const held = call(client, 'PING')
      await mock.reset()
      assert.strictEqual(await held, '+PONG\r\n')
      assert.strictEqual(await call(client, 'PING'), '+PONG\r\n')
      assert.strictEqual(await call(client, 'GET', '{b}k'), '$-1\r\n')
    })
  })

  describe(`mock.delay(), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('holds back the reply, not the command or other clients', async t => {
      const mock = await startMock(t, options)
      const slow = await openClient(t, mock.port)
      const other = await openClient(t, mock.port)

      mock.delay('incr', HOUR)
      let answered = false
      const held = call(slow, 'INCR', '{b}n').then(answer => {
        answered = true
        return answer
      })
      await callUntil(other, a => a === '$1\r\n1\r\n', 'GET', '{b}n')
      assert.strictEqual(answered, false)

      mock.delay('incr', 0)
      assert.strictEqual(await held, ':1\r\n')
      assert.strictEqual(await call(slow, 'INCR', '{b}n'), ':2\r\n')
    })

    test('answers after the given time, in order', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      mock.delay('GET', 100)
      for (let i = 0; i < 2; i++) {
        const start = performance.now()
        client.write(
          Buffer.concat([
            Buffer.from(commandFrame('GET', '{b}k')),
            Buffer.from(commandFrame('PING')),
          ]),
        )
        let answer = ''
        while (!answer.endsWith('+PONG\r\n')) answer += await reply(client)
        assert.strictEqual(answer, '$-1\r\n+PONG\r\n')
        assert.ok(performance.now() - start >= 95)
      }
    })
  })
}

describe('mock.failNext() (#723)', { timeout: 20_000 }, () => {
  test('calls add up, and are used in order', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    mock.failNext('GET', 'BUSY one')
    mock.failNext('SET', 'READONLY two')
    mock.failNext('GET', 'no code')

    assert.strictEqual(await call(client, 'GET', 'k'), '-BUSY one\r\n')
    assert.strictEqual(await call(client, 'GET', 'k'), '-ERR no code\r\n')
    assert.strictEqual(await call(client, 'GET', 'k'), '$-1\r\n')
    assert.strictEqual(await call(client, 'SET', 'k', 'v'), '-READONLY two\r\n')
  })

  for (const compatibility of ['redis-6.2', 'redis-8.0'] as const) {
    test(`takes a container or one subcommand, ${compatibility}`, async t => {
      const mock = await startMock(t, { compatibility })
      const client = await openClient(t, mock.port)
      mock.failNext('CONFIG|GET', LOADING)
      assert.strictEqual(
        await call(client, 'CONFIG', 'SET', 'maxmemory', '0'),
        '+OK\r\n',
      )
      assert.strictEqual(
        await call(client, 'config', 'get', 'maxmemory'),
        `-${LOADING}\r\n`,
      )
      mock.failNext('config', LOADING)
      assert.strictEqual(
        await call(client, 'CONFIG', 'SET', 'maxmemory', '0'),
        `-${LOADING}\r\n`,
      )
    })
  }

  test('in MULTI refuses to queue the command, so EXEC aborts', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    mock.failNext('SET', LOADING)
    await call(client, 'MULTI')
    assert.strictEqual(await call(client, 'SET', 'k', 'v'), `-${LOADING}\r\n`)
    assert.strictEqual(await call(client, 'SET', 'k', 'v'), '+QUEUED\r\n')
    assert.strictEqual(
      await call(client, 'EXEC'),
      '-EXECABORT Transaction discarded because of previous errors.\r\n',
    )
    assert.strictEqual(await call(client, 'EXISTS', 'k'), ':0\r\n')
  })

  test('in MULTI a failed command that is never queued aborts EXEC too (#938)', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    for (const command of [['DISCARD'], ['WATCH', 'k'], ['MULTI'], ['RESET']]) {
      await call(client, 'MULTI')
      await call(client, 'SET', 'k', 'v')
      mock.failNext(command[0], LOADING)
      assert.strictEqual(await call(client, ...command), `-${LOADING}\r\n`)
      assert.strictEqual(
        await call(client, 'EXEC'),
        '-EXECABORT Transaction discarded because of previous errors.\r\n',
        command[0],
      )
    }
    assert.strictEqual(await call(client, 'EXISTS', 'k'), ':0\r\n')
  })

  test('fails a command that is queued already when EXEC runs it', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    await call(client, 'MULTI')
    await call(client, 'SET', 'a', '1')
    await call(client, 'GET', 'a')
    mock.failNext('SET', LOADING)
    assert.strictEqual(
      await call(client, 'EXEC'),
      `*2\r\n-${LOADING}\r\n$-1\r\n`,
    )
  })

  test('a failed EXEC discards the transaction', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    await call(client, 'MULTI')
    await call(client, 'SET', 'k', 'v')
    mock.failNext('EXEC', LOADING)
    assert.strictEqual(
      await call(client, 'EXEC'),
      `-EXECABORT Transaction discarded because of: ${LOADING}\r\n`,
    )
    assert.strictEqual(await call(client, 'EXISTS', 'k'), ':0\r\n')
  })

  test('fails the calls of scripts', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    const script = (fn: string) => `return redis.${fn}('set', KEYS[1], 'v')`

    mock.failNext('SET', LOADING)
    assert.strictEqual(
      await call(client, 'EVAL', script('pcall'), '1', 'k'),
      `-${LOADING}\r\n`,
    )
    mock.failNext('SET', LOADING)
    const raised = await call(client, 'EVAL', script('call'), '1', 'k')
    assert.ok(raised.startsWith(`-${LOADING} script: `), raised)
    assert.strictEqual(await call(client, 'EXISTS', 'k'), ':0\r\n')
    assert.strictEqual(
      await call(client, 'EVAL', script('call'), '1', 'k'),
      '+OK\r\n',
    )
  })

  test('is not used up by a command the server refuses itself', async t => {
    const mock = await startMock(t, { cluster: { masters: 2 } })
    const [first, second] = await Promise.all(
      mock.addresses().map(({ port }) => openClient(t, port)),
    )
    mock.failNext('GET', LOADING)
    assert.match(await call(first, 'GET'), /^-ERR wrong number/)
    assert.match(await call(second, 'GET', '{b}k'), /^-MOVED /)
    assert.strictEqual(await call(first, 'GET', '{b}k'), `-${LOADING}\r\n`)
  })

  test('counts as a rejected call, as a real refusal does', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    mock.failNext('GET', LOADING)
    await call(client, 'GET', 'k')
    const stats = await call(client, 'INFO', 'commandstats')
    assert.match(stats, /cmdstat_get:calls=0,.*rejected_calls=1,failed_calls=0/)
  })

  test('refuses what could never match', async t => {
    const mock = await startMock(t)
    for (const command of ['GTE', 'CONFIG GET', 'config|gte', 'get|k', '']) {
      assert.throws(() => mock.failNext(command, LOADING), /Unknown command/)
      assert.throws(() => mock.delay(command, 1), /Unknown command/)
    }
    assert.throws(() => mock.failNext('GET', ''), /Invalid error/)
    for (const ms of [-1, 1.5, NaN, 2 ** 31]) {
      assert.throws(() => mock.delay('GET', ms), /Invalid delay/)
    }
  })
})

describe('mock.delay() (#723)', { timeout: 20_000 }, () => {
  test('holds back errors, +QUEUED and the replies of EXEC and EVAL', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    const timed = async (...args: string[]) => {
      const start = performance.now()
      const answer = await call(client, ...args)
      return [answer, performance.now() - start >= 95]
    }
    mock.delay('GET', 100)
    mock.failNext('GET', LOADING)
    assert.deepStrictEqual(await timed('GET', 'k'), [`-${LOADING}\r\n`, true])

    await call(client, 'MULTI')
    assert.deepStrictEqual(await timed('GET', 'k'), ['+QUEUED\r\n', true])
    mock.delay('GET', HOUR)
    // Neither EXEC nor a script waits for the commands it runs.
    assert.strictEqual(await call(client, 'EXEC'), '*1\r\n$-1\r\n')
    const script = "return redis.call('get', KEYS[1])"
    assert.strictEqual(await call(client, 'EVAL', script, '1', 'k'), '$-1\r\n')
    mock.delay('EVAL', 100)
    assert.deepStrictEqual(await timed('EVAL', script, '1', 'k'), [
      '$-1\r\n',
      true,
    ])
  })

  test('one subcommand has a delay of its own', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    const other = await openClient(t, mock.port)
    mock.delay('client', HOUR)
    mock.delay('client|id', 1)
    assert.match(await call(client, 'CLIENT', 'ID'), /^:\d+\r\n$/)

    const held = call(client, 'CLIENT', 'SETNAME', 'x')
    await call(other, 'PING')
    mock.delay('client|id', 0)
    mock.delay('client', 0)
    assert.strictEqual(await held, '+OK\r\n')
  })

  test('a client that hangs up is gone at once', async t => {
    const mock = await startMock(t)
    const slow = await openClient(t, mock.port)
    const other = await openClient(t, mock.port)
    mock.delay('INCR', HOUR)
    slow.write(commandFrame('INCR', 'n'))
    await callUntil(other, a => a === '$1\r\n1\r\n', 'GET', 'n')
    slow.end()
    await callUntil(
      other,
      a => a.match(/\bid=/g)?.length === 1,
      'CLIENT',
      'LIST',
    )
  })

  test('a message published during a held QUIT is dropped', async t => {
    const mock = await startMock(t)
    const slow = await openClient(t, mock.port)
    const other = await openClient(t, mock.port)
    await call(slow, 'SUBSCRIBE', 'ch')
    mock.delay('QUIT', HOUR)
    let answer = ''
    slow.on('data', chunk => (answer += chunk.toString()))
    const ended = once(slow, 'close')
    slow.write(commandFrame('QUIT'))
    await callUntil(other, a => a.includes('cmd=quit '), 'CLIENT', 'LIST')
    await call(other, 'PUBLISH', 'ch', 'hi')
    mock.delay('QUIT', 0)
    await ended
    assert.strictEqual(answer, '+OK\r\n')
  })

  test('close() does not wait for a held reply', async t => {
    const mock = await startMock(t)
    const slow = await openClient(t, mock.port)
    const other = await openClient(t, mock.port)
    mock.delay('INCR', HOUR)
    slow.write(commandFrame('INCR', 'n'))
    await callUntil(other, a => a === '$1\r\n1\r\n', 'GET', 'n')
    const ended = once(slow.resume(), 'close')
    await mock.close()
    await ended
  })
})

const HELLO = ['HELLO', '3']
const TRACKING = ['CLIENT', 'TRACKING', 'ON']
const PUBLISH_OWN = "return redis.call('publish', 'ch', 'own')"

function frame(type: '*' | '>', ...parts: string[]): string {
  const bulks = parts.map(part => `$${part.length}\r\n${part}\r\n`)
  return `${type}${parts.length}\r\n${bulks.join('')}`
}

function invalidation(key: string): string {
  return `>2\r\n$10\r\ninvalidate\r\n*1\r\n$${key.length}\r\n${key}\r\n`
}

// A real server has the reply in the client's output buffer by the time other
// clients push something: read late there, the order is the same.
for (const compatibility of [
  'redis-6.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-9.0',
] as const) {
  describe(`pushes during mock.delay(), ${compatibility} (#723)`, () => {
    /**
     * What a client gets when the reply to its `command` is held back until
     * another client has run `meanwhile`.
     */
    async function assertAnswer(
      t: TestContext,
      setup: string[][],
      command: string[],
      meanwhile: string[],
      expected: string,
    ): Promise<void> {
      const mock = await startMock(t, { compatibility })
      const slow = await openClient(t, mock.port)
      const other = await openClient(t, mock.port)
      await call(other, 'MSET', 'k', 'old', 'k2', 'old')
      for (const args of setup) await call(slow, ...args)

      let answer = ''
      slow.on('data', chunk => (answer += chunk.toString()))
      const [name] = command
      mock.delay(name, HOUR)
      slow.write(commandFrame(...command))
      const ran = `cmd=${name.toLowerCase()} `
      await callUntil(other, list => list.includes(ran), 'CLIENT', 'LIST')
      await call(other, ...meanwhile)
      mock.delay(name, 0)
      while (answer.length < expected.length) await once(slow, 'data')
      assert.strictEqual(answer, expected)
    }

    test('an invalidation follows the reply it is about', t =>
      assertAnswer(
        t,
        [HELLO, TRACKING],
        ['GET', 'k'],
        ['SET', 'k', 'new'],
        `$3\r\nold\r\n${invalidation('k')}`,
      ))

    test("another client's invalidation follows the command's own", t =>
      assertAnswer(
        t,
        [HELLO, TRACKING, ['GET', 'k'], ['GET', 'k2']],
        ['SET', 'k', 'new'],
        ['DEL', 'k2'],
        `+OK\r\n${invalidation('k')}${invalidation('k2')}`,
      ))

    test('a message follows the confirmation of SUBSCRIBE', t =>
      assertAnswer(
        t,
        [],
        ['SUBSCRIBE', 'ch'],
        ['PUBLISH', 'ch', 'hi'],
        `*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n${frame('*', 'message', 'ch', 'hi')}`,
      ))

    test('a message the command made stays where it is without a delay', t => {
      const own = frame('>', 'message', 'ch', 'own')
      const reply =
        compatibility === 'redis-6.2' ? `${own}:1\r\n` : `:1\r\n${own}`
      return assertAnswer(
        t,
        [HELLO, ['SUBSCRIBE', 'ch']],
        ['EVAL', PUBLISH_OWN, '0'],
        ['PUBLISH', 'ch', 'hi'],
        `${reply}${frame('>', 'message', 'ch', 'hi')}`,
      )
    })
  })
}
