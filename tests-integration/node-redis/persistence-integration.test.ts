import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { RedisClientType } from 'redis'
import { TestRunner } from '../test-config'
import { eventually } from '../utils'

const testRunner = new TestRunner()

// A real server may still run an earlier background child, which changes the
// reply: every row is retried until the server is idle.
describe(`Persistence commands (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClientType

  before(async () => {
    client = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('SAVE, BGSAVE and BGREWRITEAOF answer their status', async () => {
    const rows: [() => Promise<unknown>, string][] = [
      [() => client.sendCommand(['SAVE']), 'OK'],
      [() => client.bgSave(), 'Background saving started'],
      [() => client.bgSave({ SCHEDULE: true }), 'Background saving started'],
      [
        () => client.bgRewriteAof(),
        'Background append only file rewriting started',
      ],
    ]
    for (const [send, expected] of rows) {
      await eventually(async () => assert.strictEqual(await send(), expected))
    }
  })

  test('a poll of LASTSAVE sees the BGSAVE it waits for', async () => {
    const start = Number(await client.lastSave())
    await eventually(async () => {
      await client.bgSave().catch(() => undefined)
      assert.ok(Number(await client.lastSave()) > start)
    })
  })
})
