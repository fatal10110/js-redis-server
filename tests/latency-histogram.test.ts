import assert from 'node:assert'
import { test } from 'node:test'
import { RedisServerState } from '../src/internal'
import { latencyBucket } from '../src/state/server-stats'

/** LATENCY HISTOGRAM of latencies a real server cannot be made to have (#916). */
function bucketsOf(...usecs: number[]) {
  const { stats } = new RedisServerState()
  const { latencies } = stats.command('get')
  for (const bucket of usecs.map(latencyBucket)) {
    latencies.set(bucket, (latencies.get(bucket) ?? 0) + 1)
  }
  const [{ calls, buckets }] = stats.latencyHistograms()
  assert.strictEqual(calls, usecs.length)
  return buckets
}

test('buckets double from 1024 ns on and count what is below too', () => {
  assert.deepStrictEqual(bucketsOf(40, 0, 3, 1, 1, 100, 33), [
    [1, 3],
    [4, 4],
    [33, 5],
    [66, 6],
    [132, 7],
  ])
})

test('the last bucket ends with the histogram, at 2^30 ns', () => {
  // Probed: EVAL scripts of over 0.6 s are in bucket 1073741.
  assert.deepStrictEqual(bucketsOf(541_000, 542_000, 5_000_000), [
    [541065, 1],
    [1073741, 3],
  ])
})

test('commands without latencies have none, a container comes first', () => {
  const { stats } = new RedisServerState()
  assert.deepStrictEqual(stats.latencyHistograms(), [])
  stats.command('command|count').latencies.set(1003, 2)
  stats.command('command').latencies.set(2007, 1)
  stats.command('get').calls++
  assert.deepStrictEqual(stats.latencyHistograms(), [
    { name: 'command', calls: 1, buckets: [[2, 1]] },
    { name: 'command|count', calls: 2, buckets: [[1, 2]] },
  ])
})
