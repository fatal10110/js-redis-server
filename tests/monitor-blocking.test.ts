import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
} from '../src/internal'

/** A server whose monitor feed is recorded as text argument vectors. */
function createMonitoredServer(requirepass?: string) {
  const server = new RedisServerState({ requirepass })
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
  test('CLIENT PAUSE postpones a command unseen; it is fed when it blocks', async () => {
    const { events, run, session } = createMonitoredServer()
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
    const { events, run, session } = createMonitoredServer('secret')
    const actor = session()
    assert.strictEqual((await run(actor, 'get', 'k')).value.kind, 'error')
    assert.strictEqual((await run(actor, 'exec')).value.kind, 'error')
    assert.deepStrictEqual(events, [['exec']])
    actor.close()
  })
})
