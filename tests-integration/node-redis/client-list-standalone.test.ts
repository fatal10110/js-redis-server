import { RedisClientType } from 'redis'
import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'

const testRunner = new TestRunner()

describe(`CLIENT LIST filters standalone integration (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClientType

  before(async () => {
    client = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('CLIENT LIST ID and TYPE select clients', async () => {
    const id = await client.clientId()
    const byId = await client.clientList({ ID: String(id) })
    assert.deepStrictEqual(
      byId.map(entry => entry.id),
      [id],
    )

    const normal = await client.clientList({ TYPE: 'NORMAL' })
    assert.ok(normal.some(entry => entry.id === id))
  })

  test('INFO everything holds every section', async () => {
    const info = await client.info('everything')
    assert.match(info, /^# Server\r$/m)
    assert.match(info, /^# Commandstats\r$/m)
    assert.match(info, /^maxmemory_policy:/m)
  })
})
