import assert from 'node:assert'
import { test } from 'node:test'
import { RedisServerState } from '../src/internal'

/**
 * INFO latencystats by `latency-tracking-info-percentiles` (#861), with
 * latencies a real server cannot be made to have.
 */
function recorded() {
  const server = new RedisServerState()
  // 2 us and 100 us, by the highest value of their buckets.
  server.stats.command('get').latencies = new Map([
    [100351, 1],
    [2007, 1],
  ])
  return server
}

test('percentile 0 is the lowest value of the first bucket', () => {
  const { stats } = recorded()
  stats.latencyPercentiles = [0, -0, 1e-7, 50, 100]
  assert.deepStrictEqual(stats.latencyLines(), [
    'latency_percentiles_usec_get:p0=2.000,p-0=2.000,p0=2.007,p50=2.007,p100=100.351',
  ])
})

test('resetSettings puts both latency parameters back', () => {
  const server = recorded()
  const lines = server.stats.latencyLines()
  server.stats.latencyTracking = false
  server.stats.latencyPercentiles = []
  assert.deepStrictEqual(server.stats.latencyLines(), [])

  server.resetSettings()
  assert.deepStrictEqual(server.stats.latencyLines(), lines)
  assert.match(lines[0], /:p50=2\.007,p99=100\.351,p99\.9=100\.351$/)
})
