import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { connect, createServer, type Socket } from 'node:net'
import { once } from 'node:events'
import { Redis } from 'ioredis'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../src/mock'
import type { RecordedCommand } from '../src/mock-inspector'
import { commandFrame, errorWithMessage } from './shared-test-helpers'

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

function call(socket: Socket, ...args: (string | Buffer)[]): Promise<string> {
  socket.write(commandFrame(...args))
  return reply(socket)
}

async function startMock(
  t: TestContext,
  options: CreateRedisMockOptions = {},
): Promise<RedisMock> {
  const mock = await createRedisMock(options)
  t.after(() => mock.close())
  return mock
}

function sent(commands: readonly RecordedCommand[]): string[] {
  return commands.map(({ command, args }) => [command, ...args].join(' '))
}

/** The executor every node of the mock shares. */
function hooks(mock: RedisMock, port: number) {
  const states = mock.nodes?.map(({ server }) => server) ?? [mock.state!]
  const [session] = states
    .filter(state => state.port === port)
    .flatMap(state => state.getConnectedClients())
  const { executor } = session as unknown as {
    executor: { onCommand?: unknown; onBlock?: unknown }
  }
  return { onCommand: executor.onCommand, onBlock: executor.onBlock }
}

const UNUSED = { onCommand: undefined, onBlock: undefined }

const targets: Record<string, CreateRedisMockOptions> = {
  standalone: {},
  cluster: { cluster: { masters: 2, replicas: 1 } },
}

// `{b}` is in a slot of the first master, the node `mock.port` belongs to;
// `{a}` in one of the second master.
for (const [name, options] of Object.entries(targets)) {
  const recording = { ...options, recordCommands: true }

  describe(`mock.commands(), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('lists what each client sent, in order', async t => {
      const mock = await startMock(t, recording)
      const worker = await openClient(t, mock.port)
      const other = await openClient(t, mock.port)
      await call(worker, 'CLIENT', 'SETNAME', 'worker')
      await call(other, 'PING')
      await call(worker, 'set', '{b}k', 'v')

      assert.deepStrictEqual(sent(mock.commands()), [
        'CLIENT SETNAME worker',
        'PING',
        'SET {b}k v',
      ])
      const last = mock.commands().at(-1)!
      assert.deepStrictEqual(last, {
        command: 'SET',
        args: ['{b}k', 'v'],
        rawArgs: [Buffer.from('{b}k'), Buffer.from('v')],
        database: 0,
        client: {
          id: last.client.id,
          name: 'worker',
          address: `127.0.0.1:${worker.localPort}`,
          nodePort: mock.port,
        },
      })
      const byWorker = mock
        .commands()
        .filter(({ client }) => client.id === last.client.id)
      assert.deepStrictEqual(sent(byWorker), [
        'CLIENT SETNAME worker',
        'SET {b}k v',
      ])
    })

    test('has refused and unknown commands, and binary arguments', async t => {
      const mock = await startMock(t, { ...recording, requirepass: 'secret' })
      const client = await openClient(t, mock.port)
      const binary = Buffer.from([0xff, 0x00])

      assert.match(await call(client, 'GET', '{b}k'), /^-NOAUTH/)
      await call(client, 'AUTH', 'secret')
      assert.match(await call(client, 'NOPE'), /^-ERR unknown command/)
      assert.match(await call(client, 'GET'), /^-ERR wrong number/)
      await call(client, 'SET', '{b}k', binary)

      const commands = mock.commands()
      assert.deepStrictEqual(sent(commands.slice(0, 4)), [
        'GET {b}k',
        'AUTH secret',
        'NOPE',
        'GET',
      ])
      assert.deepStrictEqual(commands[4].rawArgs[1], binary)
    })

    test('has a queued command once, and not what a script runs', async t => {
      const mock = await startMock(t, recording)
      const client = await openClient(t, mock.port)
      const script = "return redis.call('INCR', KEYS[1])"
      await call(client, 'MULTI')
      await call(client, 'INCR', '{b}n')
      await call(client, 'EXEC')
      await call(client, 'EVAL', script, '1', '{b}n')

      assert.deepStrictEqual(sent(mock.commands()), [
        'MULTI',
        'INCR {b}n',
        'EXEC',
        `EVAL ${script} 1 {b}n`,
      ])
    })

    test('reset() empties it, flush() does not', async t => {
      const mock = await startMock(t, recording)
      const client = await openClient(t, mock.port)
      await call(client, 'PING')
      const before = mock.commands()
      await mock.flush()
      assert.strictEqual(mock.commands().length, 1)
      await mock.reset()
      assert.deepStrictEqual(mock.commands(), [])
      assert.strictEqual(before.length, 1)

      await call(client, 'ECHO', 'a')
      assert.deepStrictEqual(sent(mock.commands()), ['ECHO a'])
    })

    test('throws on a mock that records nothing', async t => {
      const mock = await startMock(t, options)
      assert.throws(
        () => mock.commands(),
        errorWithMessage(
          'No commands are recorded: create the mock with { recordCommands: true }',
        ),
      )
    })
  })

  describe(`mock.on('command'), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('calls the listener until it is removed', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      const seen: RecordedCommand[] = []
      const listener = (command: RecordedCommand) => seen.push(command)

      await call(client, 'PING')
      const remove = mock.on('command', listener)
      const removeSecond = mock.on('command', listener)
      await call(client, 'ECHO', 'both')
      removeSecond()
      removeSecond()
      await call(client, 'ECHO', 'one')
      remove()
      await call(client, 'ECHO', 'none')

      assert.deepStrictEqual(sent(seen), ['ECHO both', 'ECHO both', 'ECHO one'])
      assert.deepStrictEqual(hooks(mock, mock.port), UNUSED)
    })

    test('calls it before the command runs', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      mock.on('command', ({ command }) => {
        if (command === 'GET') mock.failNext('GET', 'LOADING wait')
      })
      assert.strictEqual(await call(client, 'GET', '{b}k'), '-LOADING wait\r\n')
    })

    test('refuses another event', async t => {
      const mock = await startMock(t, options)
      assert.throws(
        () => mock.on('commands' as 'command', () => {}),
        errorWithMessage("Unknown event 'commands'"),
      )
    })
  })

  describe(`mock.waitForBlocked(), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('resolves once a client is blocked on the key', async t => {
      const mock = await startMock(t, options)
      const consumer = await openClient(t, mock.port)
      const producer = await openClient(t, mock.port)

      const blocked = mock.waitForBlocked('{b}jobs')
      const job = call(consumer, 'BLPOP', '{b}other', '{b}jobs', '0')
      await blocked
      assert.deepStrictEqual(hooks(mock, mock.port), UNUSED)
      await mock.waitForBlocked(Buffer.from('{b}jobs')) // blocked already

      const [client] = await mock.blockedClients()
      assert.deepStrictEqual(await mock.blockedClients(), [
        {
          command: 'BLPOP',
          keys: ['{b}other', '{b}jobs'],
          database: 0,
          client: {
            id: client.client.id,
            name: null,
            address: `127.0.0.1:${consumer.localPort}`,
            nodePort: mock.port,
          },
        },
      ])
      assert.strictEqual(
        await call(producer, 'RPUSH', '{b}jobs', 'a'),
        ':1\r\n',
      )
      assert.strictEqual(await job, '*2\r\n$7\r\n{b}jobs\r\n$1\r\na\r\n')
      assert.deepStrictEqual(await mock.blockedClients(), [])
    })

    test('does not take a client just served for a blocked one', async t => {
      const mock = await startMock(t, options)
      const consumer = await openClient(t, mock.port)
      const entry = (value: string) => ({
        key: '{b}jobs',
        type: 'list' as const,
        value: [value],
      })

      for (const value of ['a', 'b', 'c']) {
        const job = call(consumer, 'BLPOP', '{b}jobs', '0')
        await mock.waitForBlocked('{b}jobs')
        await mock.seed([entry(value)])
        assert.deepStrictEqual(await mock.blockedClients(), [])
        let again = false
        const next = mock.waitForBlocked('{b}jobs').then(() => (again = true))
        assert.match(await job, new RegExp(`${value}\r\n$`))
        await call(consumer, 'PING')
        assert.strictEqual(again, false)

        const last = call(consumer, 'BLPOP', '{b}jobs', '0')
        await next
        await mock.seed([entry(value)])
        await last
      }
    })

    test('ignores blocking commands in MULTI and in scripts', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      let blocked = false
      const waiting = mock.waitForBlocked('{b}k').then(() => (blocked = true))

      await call(client, 'MULTI')
      await call(client, 'BLPOP', '{b}k', '0')
      assert.strictEqual(await call(client, 'EXEC'), '*1\r\n*-1\r\n')
      const script = "return redis.call('BLPOP', KEYS[1], 0)"
      assert.strictEqual(
        await call(client, 'EVAL', script, '1', '{b}k'),
        '$-1\r\n',
      )
      assert.strictEqual(blocked, false)

      const parked = call(client, 'BLPOP', '{b}k', '1')
      await waiting
      await mock.advanceTime(1_000)
      assert.deepStrictEqual(await mock.blockedClients(), [])
      assert.strictEqual(await parked, '*-1\r\n')
    })

    test('ignores other keys and a client CLIENT PAUSE holds', async t => {
      const mock = await startMock(t, options)
      const admin = await openClient(t, mock.port)
      const client = await openClient(t, mock.port)
      let blocked = false
      const waiting = mock.waitForBlocked('{b}k').then(() => (blocked = true))

      const other = call(client, 'BLPOP', '{b}other', '0')
      await mock.waitForBlocked('{b}other')
      await call(admin, 'RPUSH', '{b}other', 'a')
      await other

      await call(admin, 'CLIENT', 'PAUSE', '3600000', 'WRITE')
      const parked = call(client, 'BLPOP', '{b}k', '0')
      while (!/cmd=blpop/.test(await call(admin, 'CLIENT', 'LIST')));
      assert.deepStrictEqual(await mock.blockedClients(), [])
      assert.strictEqual(blocked, false)

      await call(admin, 'CLIENT', 'UNPAUSE')
      await waiting
      await call(admin, 'RPUSH', '{b}k', 'a')
      await parked
    })

    test('goes on over a restart, and rejects when the mock closes', async t => {
      const mock = await startMock(t, options)
      const blocked = mock.waitForBlocked('{b}k')
      await mock.restart()
      const client = await openClient(t, mock.port)
      client.write(commandFrame('BLPOP', '{b}k', '0'))
      await blocked

      const never = mock.waitForBlocked('{b}never')
      await mock.close()
      await assert.rejects(
        never,
        errorWithMessage(
          "The mock closed before a client blocked on '{b}never'",
        ),
      )
      assert.deepStrictEqual(await mock.blockedClients(), [])
    })

    test('rejects on a closed mock, until it is started again', async t => {
      const mock = await startMock(t, options)
      const closed = /The mock closed before a client blocked on '\{b\}jobs'/
      await mock.close()
      await assert.rejects(mock.waitForBlocked('{b}jobs'), closed)

      await mock.restart()
      const consumer = await openClient(t, mock.port)
      consumer.write(commandFrame('BLPOP', '{b}jobs', '0'))
      await mock.waitForBlocked('{b}jobs')
    })

    test('rejects when a restart fails', async t => {
      const mock = await startMock(t, options)
      await mock.close()
      const occupant = createServer()
      t.after(() => occupant.close())
      occupant.listen(mock.port, '127.0.0.1')
      await once(occupant, 'listening')

      const restart = mock.restart()
      const wait = mock.waitForBlocked('{b}jobs')
      await assert.rejects(restart, { code: 'EADDRINUSE' })
      await assert.rejects(wait, /The mock closed/)
    })

    test('blockedClients() has a client in WAIT, without keys', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      const other = await openClient(t, mock.port)
      await call(client, 'SET', '{b}k', 'v')
      const waited = call(client, 'WAIT', '9', '1000')
      while ((await mock.blockedClients()).length === 0) {
        await call(other, 'PING')
      }
      const [{ command, keys }] = await mock.blockedClients()
      assert.deepStrictEqual({ command, keys }, { command: 'WAIT', keys: [] })
      await mock.advanceTime(1_000)
      assert.match(await waited, /^:\d\r\n$/)
    })
  })

  describe(`mock.watchedKeys(), ${name} (#723)`, { timeout: 20_000 }, () => {
    test('lists the keys each client watches', async t => {
      const mock = await startMock(t, options)
      const first = await openClient(t, mock.port)
      const second = await openClient(t, mock.port)
      await call(first, 'CLIENT', 'SETNAME', 'first')
      await call(second, 'CLIENT', 'SETNAME', 'second')
      const watched = () =>
        mock
          .watchedKeys()
          .map(({ key, database, client }) => [client.name, database, key])

      assert.deepStrictEqual(watched(), [])
      await call(first, 'WATCH', '{b}k', '{b}l', '{b}k')
      await call(second, 'WATCH', '{b}k')
      assert.deepStrictEqual(watched(), [
        ['first', 0, '{b}k'],
        ['first', 0, '{b}l'],
        ['second', 0, '{b}k'],
      ])

      await call(second, 'SET', '{b}l', 'v') // `first` watches nothing now
      assert.deepStrictEqual(watched(), [['second', 0, '{b}k']])
      await call(second, 'UNWATCH')
      assert.deepStrictEqual(watched(), [])
    })

    test('keeps the keys a flush removes until EXEC', async t => {
      const mock = await startMock(t, options)
      const client = await openClient(t, mock.port)
      const watched = () => mock.watchedKeys().map(({ key }) => key)

      await call(client, 'SET', '{b}k', 'v')
      await call(client, 'WATCH', '{b}k')
      await mock.flush()
      assert.deepStrictEqual(watched(), ['{b}k'])
      await call(client, 'MULTI')
      assert.strictEqual(await call(client, 'EXEC'), '*-1\r\n')
      assert.deepStrictEqual(watched(), [])
    })
  })
}

describe('mock inspection (#723)', { timeout: 20_000 }, () => {
  test('names the node of a cluster', async t => {
    const mock = await startMock(t, {
      cluster: { masters: 2 },
      recordCommands: true,
    })
    const { port } = mock.addresses()[1]
    const consumer = await openClient(t, port)
    const watcher = await openClient(t, port)
    const nodePorts = (entries: { client: { nodePort: number } }[]) =>
      entries.map(({ client }) => client.nodePort)

    await call(watcher, 'WATCH', '{a}k')
    consumer.write(commandFrame('BLPOP', '{a}k', '0'))
    await mock.waitForBlocked('{a}k')
    assert.deepStrictEqual(nodePorts(await mock.blockedClients()), [port])
    assert.deepStrictEqual(nodePorts(mock.watchedKeys()), [port])
    assert.deepStrictEqual(nodePorts(mock.commands()), [port, port])
  })

  test('names the database', async t => {
    const mock = await startMock(t, { recordCommands: true })
    const client = await openClient(t, mock.port)
    await call(client, 'WATCH', 'k')
    await call(client, 'SELECT', '3')
    await call(client, 'WATCH', 'k')
    client.write(commandFrame('BLPOP', 'jobs', '0'))
    await mock.waitForBlocked('jobs')

    const databases = (entries: { database: number }[]) =>
      entries.map(({ database }) => database)
    assert.deepStrictEqual(databases(mock.watchedKeys()), [0, 3])
    assert.deepStrictEqual(databases(await mock.blockedClients()), [3])
    assert.deepStrictEqual(databases(mock.commands()), [0, 0, 3, 3])
  })

  test('costs nothing until it is used', async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    await call(client, 'PING')
    await mock.blockedClients()
    mock.watchedKeys()
    assert.deepStrictEqual(hooks(mock, mock.port), UNUSED)
  })

  test("an error in a listener is the test's, not the client's", async t => {
    const mock = await startMock(t)
    const client = await openClient(t, mock.port)
    const failure = new Error('assertion of the test')
    mock.on('command', () => {
      throw failure
    })
    // Taken off node:test, which would fail this test for it.
    const listeners = process.listeners('uncaughtException')
    process.removeAllListeners('uncaughtException')
    const uncaught = once(process, 'uncaughtException')
    t.after(() => {
      for (const listener of listeners) {
        process.on('uncaughtException', listener)
      }
    })
    assert.strictEqual(await call(client, 'PING'), '+PONG\r\n')
    assert.deepStrictEqual(await uncaught, [failure, 'uncaughtException'])
  })

  test('works with a client library', async t => {
    const mock = await startMock(t, { recordCommands: true })
    const consumer = new Redis(mock.url, { connectionName: 'consumer' })
    const producer = new Redis(mock.url)
    t.after(() => {
      consumer.disconnect()
      producer.disconnect()
    })

    const job = consumer.blpop('jobs', 0)
    await mock.waitForBlocked('jobs')
    await producer.rpush('jobs', 'a')
    assert.deepStrictEqual(await job, ['jobs', 'a'])

    const byConsumer = mock
      .commands()
      .filter(({ client }) => client.name === 'consumer')
    assert.ok(sent(byConsumer).includes('BLPOP jobs 0'))
  })
})
