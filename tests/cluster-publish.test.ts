import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setImmediate as nextLoop } from 'node:timers/promises'
import { buildClusterNodes } from '../src/cluster'
import { ClientSession } from '../src/core/client-session'
import { RedisValue } from '../src/core/redis-value'
import { parseKeyspaceNotifyFlags } from '../src/state'

// #695: what the raw-tcp suite cannot see from a client.
function createCluster() {
  const { nodes } = buildClusterNodes({
    masters: 2,
    replicasPerMaster: 1,
    basePort: 7000,
  })
  const received: string[] = []
  const names = ['A', 'B', 'replica of A', 'replica of B']
  for (const [i, { state }] of nodes.entries()) {
    const record = (kind: string) => (event: { message: Buffer }) =>
      received.push(`${names[i]} ${kind} ${event.message}`)
    state.pubsubBroker.subscribe(Buffer.from('b'), record('channel'))
    state.pubsubBroker.ssubscribe(Buffer.from('b'), record('shard'))
    state.pubsubBroker.psubscribe(Buffer.from('__key*'), record('keyspace'))
  }
  // Slot 3300, `b`, is on the first master.
  const [master, other] = nodes
  const session = new ClientSession({
    server: master.state,
    executor: master.executor,
  })
  const run = async (...args: string[]) => {
    const [name, ...rest] = args.map(arg => Buffer.from(arg))
    return (await session.execute(name, rest)).value
  }
  return { nodes, master, other, received, run }
}

describe('cluster PUBLISH fan-out', () => {
  test('PUBLISH reaches every node once', async () => {
    const { received, run } = createCluster()
    assert.deepStrictEqual(
      await run('PUBLISH', 'b', 'hi'),
      RedisValue.integer(1),
    )
    await nextLoop()
    assert.deepStrictEqual(received, [
      'A channel hi',
      'B channel hi',
      'replica of A channel hi',
      'replica of B channel hi',
    ])
  })

  test('SPUBLISH stays in its shard, as do keyspace notifications', async () => {
    const { nodes, received, run } = createCluster()
    for (const { state } of nodes) {
      state.notifyKeyspaceEvents = parseKeyspaceNotifyFlags('KEA')!
    }
    await run('SPUBLISH', 'b', 'hi')
    await run('SET', 'b', '1')
    await nextLoop()
    assert.deepStrictEqual(received, [
      'A shard hi',
      'replica of A shard hi',
      'A keyspace set',
      'A keyspace b',
      // The replica's own, for the write it replicates (#752).
      'replica of A keyspace set',
      'replica of A keyspace b',
    ])
  })

  test('another node delivers between two of its commands', async () => {
    const { other, received, run } = createCluster()
    const turn = await other.state.turnQueue.waitTurn()

    await run('PUBLISH', 'b', '1')
    await run('PUBLISH', 'b', '2')
    await nextLoop()
    const fromOther = () => received.filter(line => line.startsWith('B '))
    assert.deepStrictEqual(fromOther(), [])

    turn.release()
    await nextLoop()
    assert.deepStrictEqual(fromOther(), ['B channel 1', 'B channel 2'])
  })
})
