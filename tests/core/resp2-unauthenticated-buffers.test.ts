import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as delay } from 'node:timers/promises'

import {
  Resp2SessionAdapter,
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from '../../src/internal'
import { createRedisSessionHarness } from '../core-session-test-helpers'
import { InMemoryTransport } from '../in-memory-transport-test-helper'
import { commandFrame } from '../shared-test-helpers'

/**
 * What tests-integration/raw-tcp/unauthenticated-buffer-limits.test.ts cannot
 * reach: releases between the presets, and input that an in-process client
 * hands over in one piece (#574).
 */
const NOAUTH = '-NOAUTH Authentication required.\r\n'

function start(compatibility: CompatibilitySpec) {
  const { server, session } = createRedisSessionHarness({
    requirepass: 'pw',
    compatibility,
  })
  const transport = new InMemoryTransport()
  const running = new Resp2SessionAdapter({ transport, session }).run()
  return { server, transport, running }
}

/** Ages for {@link pings}; a clock that went back keeps a slow run `NEW`. */
const NEW = -60_000
const SETTLED = 1000

/** The replies to `count` PINGs in one write, `ageMs` after connecting. */
async function pings(
  spec: CompatibilitySpec,
  count: number,
  ageMs: number,
): Promise<number> {
  const { server, transport, running } = start(spec)
  server.clock.setTime(server.clock.now() + ageMs)
  transport.feed(Buffer.from('PING\r\n'.repeat(count)))
  transport.endRead()
  await running
  return transport.getWrittenBuffer().length / NOAUTH.length
}

describe('buffer limits of an unauthenticated client', () => {
  test('the releases that got each limit', () => {
    const boundaries = [
      ['input', 'redis', '7.2.16', '7.4.0'],
      ['input', 'valkey', '7.2.9', '8.0.0'],
      ['output', 'redis', '6.2.17', '6.2.18'],
      ['output', 'redis', '7.0.15', '7.2.8'],
      ['output', 'redis', '7.4.2', '7.4.3'],
      ['output', 'valkey', '7.2.8', '7.2.9'],
      ['output', 'valkey', '8.0.2', '8.0.3'],
      ['output', 'valkey', '8.1.0', '8.1.1'],
    ] as const
    for (const [kind, flavor, last, first] of boundaries) {
      const has = (version: string) =>
        resolveCompatibilityProfile({ flavor, version }).has(
          `client.unauthenticated-${kind}-limit`,
        )
      assert.strictEqual(has(last), false, `${kind} ${flavor} ${last}`)
      assert.strictEqual(has(first), true, `${kind} ${flavor} ${first}`)
    }
  })

  test('the reply buffer shrinks from Redis 7.0 on', async () => {
    const redis62 = { flavor: 'redis', version: '6.2.18' } as const
    assert.strictEqual(await pings(redis62, 481, SETTLED), 481)
    assert.strictEqual(await pings(redis62, 482, SETTLED), 0)

    const redis72 = { flavor: 'redis', version: '7.2.8' } as const
    assert.strictEqual(await pings(redis72, 481, NEW), 481)
    assert.strictEqual(await pings(redis72, 482, NEW), 0)
    assert.strictEqual(await pings(redis72, 30, SETTLED), 30)
    assert.strictEqual(await pings(redis72, 31, SETTLED), 0)
  })

  test('a large chunk is answered in portions, not dropped', async () => {
    const { transport, running } = start('redis-7.4')
    const command = commandFrame('ECHO', 'x'.repeat(1000))
    transport.feed(Buffer.concat(Array(1500).fill(command)))
    transport.endRead()
    await running
    assert.strictEqual(
      transport.getWrittenBuffer().toString(),
      NOAUTH.repeat(1500),
    )
  })

  test('a large chunk behind a paused AUTH is dropped', async () => {
    const auth = commandFrame('AUTH', 'x'.repeat(16000))
    for (const [spec, dropped] of [
      ['redis-7.2', false],
      ['redis-7.4', true],
    ] as const) {
      const { server, transport, running } = start(spec)
      server.clientPause.pause(server.clock.now() + 60_000, 'all')
      transport.feed(Buffer.concat(Array(80).fill(auth)))
      const outcome = await Promise.race([
        running.then(() => 'dropped'),
        delay(200, 'open'),
      ])
      assert.strictEqual(outcome, dropped ? 'dropped' : 'open', spec)
      assert.strictEqual(transport.getWrittenBuffer().length, 0)
      transport.close()
      await running
    }
  })
})
