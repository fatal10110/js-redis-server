import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  cloneRedisDataValue,
  createStreamData,
  type RedisStreamData,
} from '../src/state/data-types'
import { streamNodes } from '../src/state/stream-nodes'

function streamWith(count: number): RedisStreamData {
  const stream = createStreamData()
  for (let ms = 1; ms <= count; ms++) {
    stream.entries.push({
      id: { ms: BigInt(ms), seq: 0n },
      fields: [Buffer.from('f'), Buffer.from('v')],
    })
  }
  return stream
}

function sizes(stream: RedisStreamData): number[] {
  return streamNodes(stream).map(node => node.entries)
}

describe('stream node layout', () => {
  test('a stream stored without a layout gets the one appends build', () => {
    assert.deepStrictEqual(sizes(streamWith(250)), [100, 100, 50])
    assert.deepStrictEqual(sizes(streamWith(0)), [])
  })

  test('a layout that no longer covers the entries is rebuilt', () => {
    const stream = streamWith(150)
    assert.deepStrictEqual(sizes(stream), [100, 50])
    stream.entries.splice(0, 120)
    assert.deepStrictEqual(sizes(stream), [30])
  })

  test('a clone keeps its own copy of the layout', () => {
    const stream = streamWith(150)
    streamNodes(stream)[0].deleted = 7
    const clone = cloneRedisDataValue(stream) as RedisStreamData
    assert.deepStrictEqual(clone.nodes, stream.nodes)
    streamNodes(clone)[0].deleted = 8
    assert.strictEqual(streamNodes(stream)[0].deleted, 7)
  })
})
