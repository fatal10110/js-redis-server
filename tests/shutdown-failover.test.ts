import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  REDIS_CLUSTER_SLOT_COUNT,
  RedisClusterTopology,
  RedisResult,
  RedisServerState,
  createClusterCommands,
  createClusterPolicy,
  createRedisCommandExecutor,
  type RedisClusterNode,
} from '../src/internal'

/**
 * SHUTDOWN FAILOVER on a cluster node (#829), captured from a valkey-server
 * 9.0.0 cluster of its own. CI runs its cluster suites against redis 8.0 only,
 * which has no FAILOVER. The takeover by the replica is not modelled: the mock
 * node goes on after any SHUTDOWN.
 */
type NodeId = 'master' | 'replica' | 'slotless'

function createNodeSession(
  nodeId: NodeId,
  compatibility: 'valkey-9.0' | 'valkey-8.0' = 'valkey-9.0',
): ClientSession {
  const slots: [number, number][] = [[0, REDIS_CLUSTER_SLOT_COUNT - 1]]
  const host = '127.0.0.1'
  const nodes: RedisClusterNode[] = [
    { id: 'master', role: 'master', host, port: 7000, slots },
    {
      id: 'replica',
      role: 'replica',
      masterId: 'master',
      host,
      port: 7001,
      slots,
    },
    { id: 'slotless', role: 'master', host, port: 7002, slots: [] },
  ]
  const topology = new RedisClusterTopology(nodes)
  const states = new Map(
    nodes.map(({ id }) => [
      id,
      new RedisServerState({ compatibility, clusterTopology: topology }),
    ]),
  )
  RedisServerState.connectClusterNodes(states)

  const server = states.get(nodeId)!
  const nodeRole = nodeId === 'replica' ? 'replica' : 'master'
  const executor = createRedisCommandExecutor({
    compatibility: server.profile,
    extraCommands: createClusterCommands(nodeId),
    policies: [createClusterPolicy({ localNodeId: nodeId, topology })],
  })
  return new ClientSession({ server, executor, nodeRole })
}

async function shutdown(
  session: ClientSession,
  options: string,
): Promise<RedisResult> {
  return session.execute(
    'shutdown',
    options.split(' ').map(option => Buffer.from(option)),
  )
}

async function assertError(
  session: ClientSession,
  options: string,
  message: string,
): Promise<void> {
  assert.deepStrictEqual(
    (await shutdown(session, options)).value,
    RedisResult.error(message, 'ERR').value,
    options,
  )
}

describe('SHUTDOWN FAILOVER in a cluster', () => {
  test('a node shuts down, whatever its role', async () => {
    for (const nodeId of ['master', 'replica', 'slotless'] as const) {
      for (const options of ['FAILOVER', 'nosave now failover']) {
        assert.deepStrictEqual(
          await shutdown(createNodeSession(nodeId), options),
          RedisResult.serverExit(),
          `${nodeId}: ${options}`,
        )
      }
    }
  })

  test('SAFE still refuses on a master with slots, without FORCE', async () => {
    const master = createNodeSession('master')
    await assertError(
      master,
      'SAFE FAILOVER',
      'Errors trying to SHUTDOWN. Check logs.',
    )
    assert.deepStrictEqual(
      await shutdown(master, 'SAFE FAILOVER FORCE'),
      RedisResult.serverExit(),
    )
    for (const nodeId of ['replica', 'slotless'] as const) {
      assert.deepStrictEqual(
        await shutdown(createNodeSession(nodeId), 'SAFE FAILOVER'),
        RedisResult.serverExit(),
        nodeId,
      )
    }
  })

  test('illegal combinations are syntax errors', async () => {
    const master = createNodeSession('master')
    await assertError(master, 'ABORT FAILOVER', 'syntax error')
    await assertError(master, 'SAVE NOSAVE FAILOVER', 'syntax error')
  })

  test('it is a syntax error before Valkey 9.0', async () => {
    const master = createNodeSession('master', 'valkey-8.0')
    await assertError(master, 'FAILOVER', 'syntax error')
  })
})
