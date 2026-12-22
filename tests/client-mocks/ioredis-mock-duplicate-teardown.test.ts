import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { once } from 'node:events'
import type { Cluster, Redis } from 'ioredis'
import { createIoredisMock } from '../../src/index'
import { RedisServerState } from '../../src/state'

// #712: each client of a mock closes on its own, as clients of one real server
// do; the in-memory server goes with the last of them.

type Client = Redis | Cluster

/** `duplicate()`, whose overloads a union of both clients cannot call. */
function duplicateOf(client: Client): Client {
  return (client as Redis).duplicate()
}

const CLOSES = {
  quit: async (client: Client) => {
    const ended = once(client, 'end')
    assert.strictEqual(await client.quit(), 'OK')
    await ended
  },
  disconnect: async (client: Client) => {
    const ended = once(client, 'end')
    client.disconnect()
    await ended
  },
}

const KINDS: Record<string, () => Promise<Client>> = {
  standalone: () => createIoredisMock(),
  cluster: () =>
    createIoredisMock({ cluster: { masters: 2, replicasPerMaster: 1 } }),
}

const serverClose = mock.method(RedisServerState.prototype, 'close')

/** Whether the mock's server is closed (each node's, on a cluster). */
async function serverClosed(): Promise<boolean> {
  // disconnect() does not wait for the teardown.
  await new Promise(resolve => setTimeout(resolve, 20))
  return serverClose.mock.callCount() > 0
}

for (const [kind, create] of Object.entries(KINDS)) {
  for (const [how, close] of Object.entries(CLOSES)) {
    describe(`createIoredisMock — duplicates and ${how}() (${kind})`, () => {
      beforeEach(() => serverClose.mock.resetCalls())

      test('a duplicate, and a duplicate of it, outlive the original', async () => {
        const original = await create()
        const duplicate = duplicateOf(original)
        const nested = duplicateOf(duplicate)
        await original.set('k', 'v')
        assert.strictEqual(await duplicate.get('k'), 'v')
        assert.strictEqual(await nested.get('k'), 'v')

        await close(original)
        assert.strictEqual(await duplicate.get('k'), 'v')

        await close(duplicate)
        assert.strictEqual(await nested.set('k', 'w'), 'OK')
        assert.strictEqual(await nested.get('k'), 'w')
        assert.strictEqual(await serverClosed(), false)

        await close(nested)
        assert.strictEqual(await serverClosed(), true)
      })

      test('closing a duplicate leaves the original', async () => {
        const original = await create()
        const duplicate = duplicateOf(original)
        assert.strictEqual(await duplicate.set('k', 'v'), 'OK')
        await close(duplicate)
        assert.strictEqual(await original.get('k'), 'v')
        assert.strictEqual(await serverClosed(), false)
        await close(original)
        assert.strictEqual(await serverClosed(), true)
      })
    })
  }
}

describe('createIoredisMock — duplicates of a standalone mock', () => {
  const clients: Redis[] = []

  beforeEach(() => serverClose.mock.resetCalls())
  afterEach(async () => {
    await Promise.all(clients.splice(0).map(client => client.quit()))
    assert.strictEqual(await serverClosed(), true)
  })

  test('a subscribed duplicate still receives messages', async () => {
    const original = await createIoredisMock()
    const subscriber = original.duplicate()
    const publisher = original.duplicate()
    clients.push(subscriber, publisher)
    await subscriber.subscribe('news')
    await original.quit()

    const received = once(subscriber, 'message')
    await publisher.publish('news', 'hello')
    assert.deepStrictEqual(await received, ['news', 'hello'])
  })

  test('a client connected again keeps the server open', async () => {
    const original = await createIoredisMock()
    const duplicate = original.duplicate()
    clients.push(original)
    await duplicate.set('k', 'v')
    await CLOSES.quit(original)
    await original.connect()
    await CLOSES.quit(duplicate)
    assert.strictEqual(await original.get('k'), 'v')
    assert.strictEqual(await serverClosed(), false)
  })

  test('a killed client is released by its quit(), which rejects', async () => {
    const original = await createIoredisMock()
    const duplicate = original.duplicate()
    clients.push(original)
    const id = await duplicate.client('ID')
    const ended = once(duplicate, 'end')
    await original.client('KILL', 'ID', id)
    await ended
    await assert.rejects(duplicate.quit(), { message: /closed/ })
  })
})
