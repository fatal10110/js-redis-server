import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
} from '../src/internal'
import type { CompatibilitySpec } from '../src/internal'

/** A server whose monitor feed is recorded as text argument vectors. */
function createMonitoredServer(
  options: { requirepass?: string; compatibility?: CompatibilitySpec } = {},
) {
  const server = new RedisServerState(options)
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const events: string[][] = []
  server.monitorFeed.subscribe(event => {
    events.push([event.command, ...event.args].map(arg => arg.toString()))
  })
  const run = (session: ClientSession, command: string, ...args: string[]) =>
    session.execute(
      command,
      args.map(arg => Buffer.from(arg)),
    )
  return {
    events,
    run,
    session: () => new ClientSession({ server, executor }),
  }
}

const settle = () => new Promise(resolve => setImmediate(resolve))

describe('MONITOR feed of commands that wait or are refused (#713)', () => {
  // Pinned to redis 7.0: redis 7.2.0 - 7.4.5 and 8.0.0 - 8.0.3 never show a
  // postponed command (see the #776 tests below).
  test('CLIENT PAUSE postpones a command unseen; it is fed when it blocks', async () => {
    const { events, run, session } = createMonitoredServer({
      compatibility: 'redis-7.0',
    })
    const admin = session()
    const blocked = session()

    await run(admin, 'client', 'pause', '60000', 'write')
    const reply = run(blocked, 'blpop', 'l', '0')
    await settle()
    events.length = 0
    await run(admin, 'ping')
    assert.deepStrictEqual(events, [['ping']])

    await run(admin, 'client', 'unpause')
    await settle()
    assert.deepStrictEqual(
      events.filter(([command]) => command === 'blpop'),
      [['blpop', 'l', '0']],
    )

    await run(admin, 'rpush', 'l', 'x')
    await reply
    assert.deepStrictEqual(
      events.filter(([command]) => command !== 'client'),
      [['ping'], ['blpop', 'l', '0'], ['rpush', 'l', 'x']],
    )
    admin.close()
    blocked.close()
  })

  test('a client that leaves while blocked has been fed', async () => {
    const { events, run, session } = createMonitoredServer()
    const blocked = session()
    const reply = run(blocked, 'blpop', 'l', '0').catch(() => undefined)
    await settle()
    blocked.close()
    await reply
    assert.deepStrictEqual(events, [['blpop', 'l', '0']])
  })

  // Probed on all seven profiles: of what an unauthenticated client sends,
  // only EXEC is shown.
  test('EXEC refused with NOAUTH is fed, GET is not', async () => {
    const { events, run, session } = createMonitoredServer({
      requirepass: 'secret',
    })
    const actor = session()
    assert.strictEqual((await run(actor, 'get', 'k')).value.kind, 'error')
    assert.strictEqual((await run(actor, 'exec')).value.kind, 'error')
    assert.deepStrictEqual(events, [['exec']])
    actor.close()
  })
})

describe('MONITOR feed of a command CLIENT PAUSE postponed (#776)', () => {
  const shown = [['set', 'k', 'v']]
  const cases: Array<[CompatibilitySpec, string[][]]> = [
    ['redis-6.2', shown],
    ['redis-7.0', shown],
    ['redis-7.2', []],
    ['redis-7.4', []],
    ['redis-8.0', []],
    ['valkey-8.0', []],
    ['valkey-9.0', shown],
    // The first patch of each branch that shows it again, and the one before.
    [{ flavor: 'redis', version: '7.2.17' }, []],
    [{ flavor: 'redis', version: '7.4.5' }, []],
    [{ flavor: 'redis', version: '7.4.6' }, shown],
    [{ flavor: 'redis', version: '8.0.3' }, []],
    [{ flavor: 'redis', version: '8.0.4' }, shown],
    [{ flavor: 'redis', version: '8.2.0' }, shown],
    [{ flavor: 'valkey', version: '7.2.9' }, []],
    [{ flavor: 'valkey', version: '7.2.10' }, shown],
    [{ flavor: 'valkey', version: '8.0.4' }, []],
    [{ flavor: 'valkey', version: '8.0.5' }, shown],
    [{ flavor: 'valkey', version: '8.1.1' }, []],
    [{ flavor: 'valkey', version: '8.1.2' }, shown],
  ]
  for (const [compatibility, expected] of cases) {
    const name =
      typeof compatibility === 'string'
        ? compatibility
        : Object.values(compatibility).join(' ')
    test(`${name} ${expected.length > 0 ? 'shows' : 'skips'} it`, async () => {
      const { events, run, session } = createMonitoredServer({ compatibility })
      const admin = session()
      const writer = session()
      await run(admin, 'client', 'pause', '60000', 'write')
      const reply = run(writer, 'set', 'k', 'v')
      await settle()
      await run(admin, 'client', 'unpause')
      await reply
      await run(writer, 'get', 'k')
      assert.deepStrictEqual(
        events.filter(([command]) => command !== 'client'),
        [...expected, ['get', 'k']],
      )
      admin.close()
      writer.close()
    })
  }
})
