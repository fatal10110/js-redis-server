import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import { ClientClosedError, SimpleError } from 'redis'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
} from '../../src/client-mocks/node-redis-mock'

// #712: a SELECT the server refuses rejects and changes nothing. Each
// expectation was observed through real node-redis 6.0.0 (with
// `reconnectStrategy: false`, as the facade never retries) against Redis 8.0.0,
// at RESP2 and RESP3.

const OUT_OF_RANGE = {
  name: 'Error',
  message: 'ERR DB index is out of range',
}

for (const RESP of [2, 3] as const) {
  describe(`node-redis mock: select() errors (RESP${RESP})`, () => {
    let client: NodeRedisMockClient

    afterEach(() => {
      if (client.isOpen) {
        client.destroy()
      }
    })

    async function selectedDatabase(): Promise<string | undefined> {
      const info = String(await client.sendCommand(['CLIENT', 'INFO']))
      return /\bdb=(\d+)/.exec(info)?.[1]
    }

    test('rejects a database the server refuses', async () => {
      client = await createNodeRedisMock({ RESP })
      for (const db of [99, -1]) {
        await assert.rejects(client.select(db), (err: Error) => {
          assert.ok(err instanceof SimpleError)
          assert.strictEqual(err.message, OUT_OF_RANGE.message)
          return true
        })
      }
      await assert.rejects(client.select(1.5), {
        message: 'ERR value is not an integer or out of range',
      })
    })

    test('keeps the selected database, also after quit() and connect()', async () => {
      client = await createNodeRedisMock({ RESP })
      await client.select(1)
      await client.set('k', 'v')
      await assert.rejects(client.select(99), OUT_OF_RANGE)
      assert.strictEqual(await selectedDatabase(), '1')

      await client.quit()
      await client.connect()
      assert.strictEqual(await selectedDatabase(), '1')
      assert.strictEqual(await client.get('k'), 'v')
    })

    test('a refused select() in multi() is adopted, so connect() rejects and the client stays closed', async () => {
      client = await createNodeRedisMock({ RESP })
      await assert.rejects(client.multi().select(99).get('k').exec(), {
        message: /^1 commands failed/,
      })
      // The connection itself stayed on its database, and still subscribes.
      assert.strictEqual(await client.get('k'), null)
      await client.subscribe('news', () => {})
      await client.unsubscribe('news')
      await client.quit()

      const errors: Error[] = []
      client.on('error', err => errors.push(err))
      const connecting = client.connect()
      // A queued blocking command must not hold the close up.
      const blocked = client.sendCommand(['BLPOP', 'empty', '0'])
      await Promise.all([
        assert.rejects(connecting, OUT_OF_RANGE),
        assert.rejects(blocked, OUT_OF_RANGE),
      ])
      assert.deepStrictEqual(
        errors.map(err => err.message),
        [OUT_OF_RANGE.message],
      )
      assert.strictEqual(client.isOpen, false)
      assert.strictEqual(client.isReady, false)
      await assert.rejects(client.get('k'), ClientClosedError)
    })
  })
}
