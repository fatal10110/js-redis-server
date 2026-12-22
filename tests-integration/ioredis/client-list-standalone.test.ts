import { Redis } from 'ioredis'
import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'

const testRunner = new TestRunner()

describe(`CLIENT LIST filters standalone integration (${testRunner.getBackendName()})`, () => {
  let client: Redis

  before(async () => {
    client = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('CLIENT LIST ID and TYPE select clients', async () => {
    const id = await client.client('ID')
    const byId = (await client.client('LIST', 'ID', id)) as string
    assert.match(byId, new RegExp(`^id=${id} .*\n$`))

    const normal = (await client.client('LIST', 'TYPE', 'normal')) as string
    assert.match(normal, new RegExp(`^id=${id} `, 'm'))
    assert.strictEqual(await client.client('LIST', 'TYPE', 'master'), '')
  })

  test('INFO everything holds every section', async () => {
    const info = await client.info('everything')
    assert.match(info, /^# Server\r$/m)
    assert.match(info, /^# Commandstats\r$/m)
    assert.match(info, /^maxmemory_policy:/m)
  })
})
