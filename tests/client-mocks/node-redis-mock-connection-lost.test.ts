import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import {
  ClientClosedError,
  DisconnectsClientError,
  SocketClosedUnexpectedlyError,
  WatchError,
} from 'redis'
import {
  createNodeRedisMock,
  type CreateNodeRedisMockStandaloneOptions,
  type NodeRedisMockClient,
} from '../../src/client-mocks/node-redis-mock'

// #774: a command that makes the server close the connection. Each expectation
// was observed through real node-redis 6.0.0 (4.7.1 and 5.12.5 behave alike)
// against Redis 6.2.14 and 8.0.0, unless the test says it differs.

const NO_RECONNECT = { socket: { reconnectStrategy: false } } as const

const LOST = ['error SocketClosedUnexpectedlyError [open]']
const RECONNECTED = [
  ...LOST,
  'reconnecting [open]',
  'connect [open]',
  'ready [open,ready]',
]
const GAVE_UP = [...LOST, 'error SocketClosedUnexpectedlyError []']

const DROPPING = [
  ['POST', 'x'],
  ['Host:', 'x'],
  ['SHUTDOWN', 'NOSAVE'],
]

function settle(ms = 20): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/**
 * Once `client` is through the next loss of its connection: ready again, or
 * given up. Call it before the loss. A timer could end before either.
 */
function recovered(client: NodeRedisMockClient): Promise<void> {
  return new Promise(resolve => {
    client.on('error', () => {
      if (!client.isOpen) resolve()
      // Only from here: a new client still has its first 'ready' to emit.
      else client.once('ready', () => resolve())
    })
  })
}

describe('node-redis mock: the server closes the connection', () => {
  const openClients: NodeRedisMockClient[] = []

  afterEach(() => {
    for (const client of openClients.splice(0)) {
      if (client.isOpen) {
        client.destroy()
      }
    }
  })

  async function open(
    options: CreateNodeRedisMockStandaloneOptions = {},
  ): Promise<{ client: NodeRedisMockClient; events: string[] }> {
    const client = await createNodeRedisMock(options)
    openClients.push(client)
    await settle(0)
    const events: string[] = []
    for (const name of ['error', 'reconnecting', 'connect', 'ready', 'end']) {
      client.on(name, (err?: Error) => {
        const state = [client.isOpen && 'open', client.isReady && 'ready']
        events.push(
          `${name} ${err ? `${err.constructor.name} ` : ''}[${state.filter(Boolean).join()}]`,
        )
      })
    }
    return { client, events }
  }

  async function killSelf(client: NodeRedisMockClient): Promise<string[]> {
    const id = String(await client.sendCommand(['CLIENT', 'ID']))
    return ['CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no']
  }

  for (const RESP of [2, 3] as const) {
    describe(`default reconnectStrategy (RESP${RESP})`, () => {
      test('QUIT answers, then the client reconnects', async () => {
        const { client, events } = await open({ RESP })
        await client.set('k', '1')
        assert.strictEqual(await client.sendCommand(['QUIT']), 'OK')
        assert.strictEqual(client.isReady, true)
        // Written to the closed connection: the client has not seen it yet.
        await assert.rejects(client.ping(), SocketClosedUnexpectedlyError)
        assert.strictEqual(client.isOpen, true)
        assert.strictEqual(client.isReady, false)
        // Queued until the client is ready again.
        assert.strictEqual(await client.get('k'), '1')
        assert.deepStrictEqual(events, RECONNECTED)
      })

      test('CLIENT KILL of itself answers, then the client reconnects', async () => {
        const { client, events } = await open({ RESP })
        assert.strictEqual(await client.sendCommand(await killSelf(client)), 1)
        await assert.rejects(client.ping(), SocketClosedUnexpectedlyError)
        assert.strictEqual(await client.ping(), 'PONG')
        assert.deepStrictEqual(events, RECONNECTED)
      })

      test('a command dropped without a reply rejects', async () => {
        for (const command of DROPPING) {
          const { client, events } = await open({ RESP })
          await assert.rejects(
            client.sendCommand(command),
            SocketClosedUnexpectedlyError,
          )
          assert.strictEqual(await client.ping(), 'PONG')
          assert.deepStrictEqual(events, RECONNECTED, command[0])
        }
      })

      test('subscriptions are made again', async () => {
        const { client } = await open({ RESP })
        const publisher = client.duplicate()
        openClients.push(publisher)
        const messages: string[] = []
        await client.subscribe('ch', message => messages.push(message))
        const back = recovered(client)
        await client.sendCommand(['QUIT'])
        assert.strictEqual(await publisher.publish('ch', 'lost'), 0)
        await back
        assert.strictEqual(await publisher.publish('ch', 'kept'), 1)
        await settle()
        assert.deepStrictEqual(messages, ['kept'])
      })
    })

    for (const [strategy, socket] of [
      ['default reconnectStrategy', {}],
      ['reconnectStrategy: false', NO_RECONNECT.socket],
    ] as const) {
      describe(`pub/sub, ${strategy} (RESP${RESP})`, () => {
        /** What reaches `client`'s listeners once it is connected again. */
        async function receivedAfter(
          client: NodeRedisMockClient,
          received: string[],
          through: Promise<void>,
        ): Promise<string[]> {
          await through
          await client.connect()
          const publisher = client.duplicate()
          openClients.push(publisher)
          await publisher.publish('ch', 'hi')
          await settle()
          return received
        }

        test('an unsubscribe behind QUIT rejects and keeps the subscription', async () => {
          type Unsubscribe = (
            client: NodeRedisMockClient,
            listener: () => void,
          ) => Promise<void>
          const cases: Unsubscribe[] = [
            client => client.unsubscribe('ch'),
            (client, listener) => client.unsubscribe('ch', listener),
            client => client.unsubscribe(),
            client => client.pUnsubscribe('c*'),
          ]
          for (const [i, unsubscribe] of cases.entries()) {
            const { client } = await open({ RESP, socket })
            const received: string[] = []
            const listener = () => void received.push('message')
            await (i === 3
              ? client.pSubscribe('c*', listener)
              : client.subscribe('ch', listener))
            const through = recovered(client)
            await client.sendCommand(['QUIT'])
            await assert.rejects(
              unsubscribe(client, listener),
              SocketClosedUnexpectedlyError,
            )
            assert.deepStrictEqual(
              await receivedAfter(client, received, through),
              ['message'],
            )
          }
        })

        test('an unsubscribe behind QUIT rejects without a subscription', async () => {
          const { client } = await open({ RESP, socket })
          await client.sendCommand(['QUIT'])
          await assert.rejects(
            client.unsubscribe('ch'),
            SocketClosedUnexpectedlyError,
          )
        })

        test("(un)subscribe from the first 'error' listener", async () => {
          const gaveUp = strategy !== 'default reconnectStrategy'
          for (const subscribed of [false, true]) {
            const { client } = await open({ RESP, socket })
            const received: string[] = []
            const listener = () => void received.push('message')
            if (subscribed) {
              await client.subscribe('ch', listener)
            }
            const issued = new Promise<void>((resolve, reject) => {
              client.once('error', () => {
                const command = subscribed
                  ? client.unsubscribe('ch')
                  : client.subscribe('ch', listener)
                command.then(resolve, reject)
              })
            })
            // Settles while QUIT is still awaited.
            issued.catch(() => undefined)
            const through = recovered(client)
            await client.sendCommand(['QUIT'])
            if (gaveUp) {
              await assert.rejects(issued, SocketClosedUnexpectedlyError)
            } else {
              await issued
            }
            assert.deepStrictEqual(
              await receivedAfter(client, received, through),
              subscribed === gaveUp ? ['message'] : [],
            )
          }
        })
      })
    }
  }

  test('destroy() rejects a subscribe() or unsubscribe() without an answer', async () => {
    const { client } = await open()
    await client.subscribe('ch', () => undefined)
    const rejected = [
      assert.rejects(
        client.subscribe('other', () => undefined),
        DisconnectsClientError,
      ),
      assert.rejects(client.unsubscribe('ch'), DisconnectsClientError),
    ]
    client.destroy()
    await Promise.all(rejected)
  })

  test('commands issued along with QUIT: those before it are answered', async () => {
    const { client } = await open()
    const [set, quit, incr] = await Promise.allSettled([
      client.set('k', '1'),
      client.sendCommand(['QUIT']),
      client.incr('k'),
    ])
    assert.strictEqual(set.status, 'fulfilled')
    assert.strictEqual(quit.status, 'fulfilled')
    assert.ok(
      incr.status === 'rejected' &&
        incr.reason instanceof SocketClosedUnexpectedlyError,
    )
    assert.strictEqual(await client.get('k'), '1')
  })

  test('commands issued from the event handlers run after the reconnect', async () => {
    const { client } = await open()
    const replies: Promise<unknown>[] = []
    for (const name of ['error', 'reconnecting', 'connect', 'ready']) {
      client.once(name, () => replies.push(client.ping()))
    }
    const back = recovered(client)
    await client.sendCommand(['QUIT'])
    await back
    assert.deepStrictEqual(await Promise.all(replies), [
      'PONG',
      'PONG',
      'PONG',
      'PONG',
    ])
  })

  test('inside MULTI, exec() rejects and nothing runs', async () => {
    for (const command of [['QUIT'], ['POST', 'x']]) {
      const { client, events } = await open()
      await assert.rejects(
        client.multi().set('k', '1').addCommand(command).incr('k').exec(),
        SocketClosedUnexpectedlyError,
      )
      assert.strictEqual(await client.get('k'), null)
      assert.deepStrictEqual(events, RECONNECTED)
    }
  })

  test('before Redis 7.0 POST is queued, and drops the reply of EXEC', async () => {
    const { client } = await open({ compatibility: 'redis-6.2' })
    await assert.rejects(
      client.multi().set('k', '1').addCommand(['POST', 'x']).exec(),
      SocketClosedUnexpectedlyError,
    )
    assert.strictEqual(await client.get('k'), '1')
  })

  test('CLIENT KILL of itself inside MULTI', async () => {
    const { client, events } = await open()
    const back = recovered(client)
    // Last in the queue: EXEC still answers in full.
    assert.deepStrictEqual(
      await client
        .multi()
        .set('k', '1')
        .addCommand(await killSelf(client))
        .exec(),
      ['OK', 1],
    )
    await back
    assert.deepStrictEqual(events, RECONNECTED)
    // Then a command after it: the reply is cut short, but all of them ran.
    await assert.rejects(
      client
        .multi()
        .addCommand(await killSelf(client))
        .incr('k')
        .exec(),
      SocketClosedUnexpectedlyError,
    )
    assert.strictEqual(await client.get('k'), '2')
  })

  test('execAsPipeline() rejects; what came before QUIT ran', async () => {
    const { client } = await open()
    await assert.rejects(
      client
        .multi()
        .set('k', '1')
        .addCommand(['QUIT'])
        .incr('k')
        .execAsPipeline(),
      SocketClosedUnexpectedlyError,
    )
    assert.strictEqual(await client.get('k'), '1')
  })

  test('the selected database is kept; a WATCH fails the next transaction', async () => {
    const { client } = await open()
    await client.select(1)
    await client.set('k', 'db1')
    await client.watch('k')
    const back = recovered(client)
    await client.sendCommand(['QUIT'])
    await back
    assert.strictEqual(await client.get('k'), 'db1')
    await assert.rejects(client.multi().set('k', '1').exec(), WatchError)
  })

  test('a client killed by another one, idle or blocked', async () => {
    const { client, events } = await open()
    const other = client.duplicate()
    openClients.push(other)
    const kill = async () => {
      const id = String(await client.sendCommand(['CLIENT', 'ID']))
      return () => other.sendCommand(['CLIENT', 'KILL', 'ID', id])
    }

    const back = recovered(client)
    assert.strictEqual(await (await kill())(), 1)
    await back
    assert.strictEqual(await client.ping(), 'PONG')
    assert.deepStrictEqual(events, RECONNECTED)

    const killBlocked = await kill()
    const blocked = client.sendCommand(['BLPOP', 'none', '0'])
    const queued = client.ping()
    const rejected = Promise.all([
      assert.rejects(blocked, SocketClosedUnexpectedlyError),
      assert.rejects(queued, SocketClosedUnexpectedlyError),
    ])
    await settle()
    assert.strictEqual(await killBlocked(), 1)
    await rejected
    assert.strictEqual(await client.ping(), 'PONG')
  })

  describe('reconnectStrategy: false', () => {
    test('QUIT answers, then the client is closed', async () => {
      const { client, events } = await open(NO_RECONNECT)
      assert.strictEqual(await client.sendCommand(['QUIT']), 'OK')
      await assert.rejects(client.ping(), SocketClosedUnexpectedlyError)
      assert.strictEqual(client.isOpen, false)
      assert.strictEqual(client.isReady, false)
      await assert.rejects(client.ping(), ClientClosedError)
      await assert.rejects(client.quit(), ClientClosedError)
      assert.throws(() => client.destroy(), ClientClosedError)
      assert.deepStrictEqual(events, GAVE_UP)
    })

    test('a command dropped without a reply rejects; the next finds a closed client', async () => {
      for (const command of DROPPING) {
        const { client, events } = await open(NO_RECONNECT)
        await assert.rejects(
          client.sendCommand(command),
          SocketClosedUnexpectedlyError,
        )
        await assert.rejects(client.ping(), ClientClosedError)
        assert.deepStrictEqual(events, GAVE_UP, command[0])
      }
    })

    test('connect() opens it again', async () => {
      const { client } = await open(NO_RECONNECT)
      await client.set('k', '1')
      const gaveUp = recovered(client)
      await client.sendCommand(['QUIT'])
      await gaveUp
      await client.connect()
      assert.strictEqual(await client.get('k'), '1')
    })

    test('duplicate() copies the option unless overridden', async () => {
      const { client } = await open(NO_RECONNECT)
      for (const [duplicate, staysOpen] of [
        [client.duplicate(), false],
        [client.duplicate({ socket: {} }), true],
      ] as const) {
        openClients.push(duplicate)
        const through = recovered(duplicate)
        await duplicate.sendCommand(['QUIT'])
        await through
        assert.strictEqual(duplicate.isOpen, staysOpen)
      }
    })
  })

  test('a reconnectStrategy function decides', async () => {
    const calls: [number, string][] = []
    const returning = async (result: unknown) => {
      const { client, events } = await open({
        socket: {
          reconnectStrategy: (retries, cause) => {
            calls.push([retries, cause.constructor.name])
            if (result === 'throws') {
              throw new Error('boom')
            }
            return result as number
          },
        },
      })
      const through = recovered(client)
      await client.sendCommand(['QUIT'])
      await through
      return events
    }

    assert.deepStrictEqual(await returning(50), RECONNECTED)
    assert.deepStrictEqual(calls, [[0, 'SocketClosedUnexpectedlyError']])
    assert.deepStrictEqual(await returning(false), GAVE_UP)
    assert.deepStrictEqual(await returning(new Error('no')), GAVE_UP)
    // A strategy that fails is reported, and the default one used.
    const [lost, ...rest] = RECONNECTED
    assert.deepStrictEqual(await returning('throws'), [
      lost,
      'error Error [open]',
      ...rest,
    ])
    assert.deepStrictEqual(await returning('not a delay'), [
      lost,
      'error TypeError [open]',
      ...rest,
    ])
  })

  describe('closing before the client saw the connection go', () => {
    test('destroy() flushes and nothing reconnects', async () => {
      const { client, events } = await open()
      await client.sendCommand(['QUIT'])
      const ping = assert.rejects(client.ping(), DisconnectsClientError)
      client.destroy()
      await ping
      await settle()
      assert.deepStrictEqual(events, ['end []'])
    })

    test('destroy() while reconnecting', async () => {
      const { client, events } = await open()
      const flushed = new Promise<void>((resolve, reject) => {
        client.once('reconnecting', () => {
          assert
            .rejects(client.ping(), DisconnectsClientError)
            .then(resolve, reject)
          client.destroy()
        })
      })
      await client.sendCommand(['QUIT'])
      await flushed
      await settle()
      assert.deepStrictEqual(events, [...LOST, 'reconnecting [open]', 'end []'])
    })

    // By then node-redis has rejected what was lost, and it goes on.
    test('destroy() from the reconnectStrategy', async () => {
      const { client, events } = await open({
        socket: {
          reconnectStrategy: () => {
            client.destroy()
            return 10
          },
        },
      })
      await assert.rejects(
        client.sendCommand(['POST', 'x']),
        SocketClosedUnexpectedlyError,
      )
      await settle()
      assert.deepStrictEqual(events, [...LOST, 'end []', 'reconnecting []'])
    })

    // Real node-redis' quit() never settles here: its QUIT goes to the closed
    // socket. The facade closes instead of hanging.
    test('quit() closes the client', async () => {
      const { client, events } = await open()
      await client.sendCommand(['QUIT'])
      assert.strictEqual(await client.quit(), 'OK')
      await settle()
      assert.deepStrictEqual(events, ['end []'])
    })

    test('quit() while reconnecting runs what was queued first', async () => {
      const { client } = await open()
      const queued = new Promise((resolve, reject) => {
        client.once('reconnecting', () => {
          const get = client.set('k', '1')
          Promise.all([get, client.quit()]).then(resolve, reject)
        })
      })
      await client.sendCommand(['QUIT'])
      assert.deepStrictEqual(await queued, ['OK', 'OK'])
      assert.strictEqual(client.isOpen, false)
    })

    test('destroy() then connect() gives one new connection', async () => {
      const { client, events } = await open()
      await client.sendCommand(['QUIT'])
      client.destroy()
      const connected = client.connect()
      assert.strictEqual(await client.ping(), 'PONG')
      await connected
      await settle()
      assert.deepStrictEqual(events, [
        'end []',
        'connect [open]',
        'ready [open,ready]',
      ])
    })
  })
})
