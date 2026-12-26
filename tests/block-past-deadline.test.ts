import assert from 'node:assert'
import { test } from 'node:test'
import { ServerClock } from '../src/core/clock'
import { createByteCluster } from './valkey-cluster'

/** A process that stalls 100 ms before each look at the time. */
class StallingClock extends ServerClock {
  private stalls = 0

  override waitTime(): number {
    return super.waitTime() + 100 * this.stalls++
  }
}

/**
 * A command whose timeout is over before it gets to wait has blocked all the
 * same, as on a real server, whose timeouts are looked at later (#946).
 */
test('a block that is over at once counts no bytes for its slot', async () => {
  for (const profile of ['valkey-8.0', 'valkey-9.0'] as const) {
    const cluster = createByteCluster(profile, { clock: new StallingClock() })
    try {
      const run = cluster.connect()
      await run('CONFIG SET cluster-slot-stats-enabled yes')
      assert.strictEqual(await run('BLPOP {bar}l 0.01'), '*-1\r\n')
      const stats = cluster.nodes[0].state.slotStats.get(5061)
      assert.strictEqual(stats.networkBytesIn, 0, profile)
      assert.strictEqual(stats.networkBytesOut, 0, profile)
    } finally {
      cluster.close()
    }
  }
})

test('a block that is over at once has no latency on 7.0', async () => {
  const cluster = createByteCluster('redis-7.0', { clock: new StallingClock() })
  try {
    const run = cluster.connect()
    assert.strictEqual(await run('BLPOP k 0.01'), '*-1\r\n')
    assert.strictEqual(await run('WAIT 1 10'), ':0\r\n')
    assert.strictEqual(await run('LATENCY HISTOGRAM blpop wait'), '*0\r\n')
  } finally {
    cluster.close()
  }
})
