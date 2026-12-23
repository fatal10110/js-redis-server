import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { Redis } from 'ioredis'
import { TestRunner } from '../test-config'
import { eventually } from '../utils'

const testRunner = new TestRunner()

// A real server may still run an earlier background child, which changes the
// reply: every row is retried until the server is idle.
describe(`Persistence commands (ioredis, ${testRunner.getBackendName()})`, () => {
  let client: Redis

  before(async () => {
    client = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('SAVE, BGSAVE and BGREWRITEAOF answer their status', async () => {
    const rows: [() => Promise<unknown>, string][] = [
      [() => client.save(), 'OK'],
      [() => client.bgsave(), 'Background saving started'],
      [() => client.bgsave('SCHEDULE'), 'Background saving started'],
      [
        () => client.bgrewriteaof(),
        'Background append only file rewriting started',
      ],
    ]
    for (const [send, expected] of rows) {
      await eventually(async () => assert.strictEqual(await send(), expected))
    }
  })

  test('a poll of LASTSAVE sees the BGSAVE it waits for', async () => {
    const start = Number(await client.lastsave())
    await eventually(async () => {
      await client.bgsave().catch(() => undefined)
      assert.ok(Number(await client.lastsave()) > start)
    })
  })
})
