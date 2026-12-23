import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { line, Monitor } from './monitor-lines'
import { RawRedisConnection } from './raw-connection'

/**
 * MONITOR lines are written like replies, so CLIENT REPLY OFF and SKIP drop
 * them, unlike pub/sub messages and other pushes (#802).
 */
const testRunner = new TestRunner()
// 6.2 flags the whole CLIENT container `admin`, which MONITOR never shows.
const clientLines = (...argvs: string[][]) =>
  activeProfile === 'redis-6.2' ? [] : argvs.map(line)
const REPLY_ON = ['CLIENT', 'REPLY', 'ON']

describe(`Raw TCP MONITOR with replies off (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let other: RawRedisConnection
  let otherId: string
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    ;[other, otherId] = await connectWithId()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connectWithId(): Promise<[RawRedisConnection, string]> {
    const conn = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(conn)
    conn.write(commandFrame('CLIENT', 'ID'))
    return [conn, String(await conn.readFrame())]
  }

  /** A connection about to monitor itself and `other`. */
  async function createMonitor(): Promise<[Monitor, string]> {
    const [conn, id] = await connectWithId()
    const monitor = new Monitor(conn)
    for (const followed of [id, otherId]) {
      const address = / addr=(\S+)/.exec(await clientLine(followed))
      assert.ok(address)
      monitor.sources.add(address[1])
    }
    return [monitor, id]
  }

  async function clientLine(id: string): Promise<string> {
    other.write(commandFrame('CLIENT', 'LIST'))
    const list = String(await other.readFrame())
    const found = new RegExp(`^id=${id} .*`, 'm').exec(list)
    assert.ok(found, `no client ${id}:\n${list}`)
    return found[0]
  }

  /** Wait until the last command of client `id` is `name`: it gets no reply. */
  async function waitCommand(id: string, name: string): Promise<void> {
    const deadline = Date.now() + 5000
    while (!(await clientLine(id)).includes(` cmd=${name}`)) {
      assert.ok(Date.now() < deadline, `client ${id} never ran ${name}`)
      await delay(10)
    }
  }

  function writeAll(monitor: Monitor, commands: string[][]): void {
    monitor.connection.write(
      Buffer.concat(commands.map(args => commandFrame(...args))),
    )
  }

  /** What `monitor` gets for `commands`, and what it had not read before. */
  async function traceOf(
    monitor: Monitor,
    commands: string[][],
  ): Promise<string[]> {
    const marker = randomKey()
    writeAll(monitor, [...commands, ['PING', marker]])
    const seen = await monitor.trace(marker)
    assert.strictEqual(seen.pop(), `$${marker.length}\r\n${marker}\r\n`)
    return seen
  }

  test('OFF drops every line until ON', async () => {
    const [monitor, id] = await createMonitor()
    await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
    writeAll(monitor, [['CLIENT', 'REPLY', 'OFF']])
    await waitCommand(id, 'client')
    await send(other, ['PING', 'lost'])

    assert.deepStrictEqual(
      await traceOf(monitor, [['PING', 'own'], REPLY_ON]),
      ['+OK\r\n', ...clientLines(REPLY_ON)],
    )
    await send(other, ['PING', 'seen'])
    assert.strictEqual(await monitor.next(), line(['PING', 'seen']))
  })

  test('MONITOR under OFF starts without a reply, its lines dropped', async () => {
    const [monitor, id] = await createMonitor()
    writeAll(monitor, [['CLIENT', 'REPLY', 'OFF'], ['MONITOR']])
    await waitCommand(id, 'monitor')
    await send(other, ['PING', 'lost'])

    assert.deepStrictEqual(await traceOf(monitor, [REPLY_ON]), [
      '+OK\r\n',
      ...clientLines(REPLY_ON),
    ])
    await send(other, ['PING', 'seen'])
    assert.strictEqual(await monitor.next(), line(['PING', 'seen']))
  })

  test('SKIP drops the lines up to the end of the next command', async () => {
    const [monitor, id] = await createMonitor()
    await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
    const skip = ['CLIENT', 'REPLY', 'SKIP']
    writeAll(monitor, [skip])
    await waitCommand(id, 'client')
    await send(other, ['PING', 'lost'])

    assert.deepStrictEqual(
      await traceOf(monitor, [['PING', 'own']]),
      clientLines(skip),
    )
  })

  test('the lines of its own EXEC are dropped too', async () => {
    const [monitor] = await createMonitor()
    await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
    const off = ['CLIENT', 'REPLY', 'OFF']
    assert.deepStrictEqual(
      await traceOf(monitor, [
        off,
        ['MULTI'],
        ['PING', 'q'],
        ['EXEC'],
        REPLY_ON,
      ]),
      ['+OK\r\n', ...clientLines(REPLY_ON)],
    )
  })

  test('an ON queued in MULTI brings back the lines from there on', async () => {
    const [monitor] = await createMonitor()
    await expectReply(monitor.connection, ['MONITOR'], '+OK\r\n')
    const seen = await traceOf(monitor, [
      ['CLIENT', 'REPLY', 'OFF'],
      ['MULTI'],
      ['PING', 'q'],
      REPLY_ON,
      ['PING', 'r'],
      ['EXEC'],
      REPLY_ON,
    ])
    // Valkey 9.0 refuses CLIENT REPLY inside MULTI.
    const execLines =
      activeProfile === 'valkey-9.0'
        ? []
        : [...clientLines(REPLY_ON), line(['PING', 'r']), line(['EXEC'])]
    // Only the lines: the shape of such an EXEC reply is a documented
    // divergence (docs/COMMANDS.md).
    assert.deepStrictEqual(
      seen.filter(frame => frame.startsWith('"')),
      [...execLines, ...clientLines(REPLY_ON)],
    )
  })
})
