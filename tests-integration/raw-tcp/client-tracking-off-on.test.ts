import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { TrackingClient, invalidate } from './tracking-client'

/**
 * CLIENT TRACKING OFF and RESET leave the keys a client read in the tracking
 * table (`disableTracking`, redis@7.2.4:src/tracking.c:61-100): only a close
 * drops them (#715), so turning tracking on again brings their invalidations
 * back. Identical on every profile.
 */
const testRunner = new TestRunner()

describe(`CLIENT TRACKING off and on (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let client: TrackingClient

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    client = await TrackingClient.open(port, true, '0')
  })

  after(async () => {
    client?.close()
    await testRunner.cleanup()
  })

  const trackingOn = async () =>
    assert.strictEqual(await client.call('CLIENT', 'TRACKING', 'ON'), '+OK\r\n')

  test('keys read before CLIENT TRACKING OFF are still invalidated', async () => {
    const key = randomKey()
    await trackingOn()
    await client.call('GET', key)
    await client.call('CLIENT', 'TRACKING', 'OFF')
    await trackingOn()
    assert.deepStrictEqual(await client.callFrames(2, 'SET', key, '1'), [
      '+OK\r\n',
      invalidate(key),
    ])
  })

  test('keys read before RESET are still invalidated', async () => {
    const key = randomKey()
    await trackingOn()
    await client.call('GET', key)
    assert.strictEqual(await client.call('RESET'), '+RESET\r\n')
    await client.call('HELLO', '3')
    await trackingOn()
    assert.deepStrictEqual(await client.callFrames(2, 'SET', key, '1'), [
      '+OK\r\n',
      invalidate(key),
    ])
  })
})
