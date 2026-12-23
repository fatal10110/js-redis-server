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
} from '../src/internal'

/**
 * SHUTDOWN SAFE in a cluster (#655), captured from a valkey-server 9.0.0 of its
 * own with `--cluster-enabled yes` and slots assigned. CI runs its cluster
 * suites against redis 8.0 only, which has no SAFE.
 */
const slots: [number, number][] = [[0, REDIS_CLUSTER_SLOT_COUNT - 1]]
const topology = new RedisClusterTopology([
  { id: 'master', role: 'master', host: '127.0.0.1', port: 7000, slots },
  {
    id: 'replica',
    role: 'replica',
    masterId: 'master',
    host: '127.0.0.1',
    port: 7001,
    slots,
  },
])

function createNodeSession(nodeRole: 'master' | 'replica'): ClientSession {
  const server = new RedisServerState({
    compatibility: 'valkey-9.0',
    clusterTopology: topology,
  })
  const executor = createRedisCommandExecutor({
    compatibility: server.profile,
    extraCommands: createClusterCommands(nodeRole),
    policies: [createClusterPolicy({ localNodeId: nodeRole, topology })],
  })
  return new ClientSession({ server, executor, nodeRole })
}

async function shutdown(
  nodeRole: 'master' | 'replica',
  ...options: string[]
): Promise<RedisResult> {
  return createNodeSession(nodeRole).execute(
    'shutdown',
    options.map(option => Buffer.from(option)),
  )
}

describe('SHUTDOWN SAFE in a cluster', () => {
  test('a master refuses it without FORCE', async () => {
    for (const options of [['SAFE'], ['SAFE', 'NOW'], ['SAFE', 'SAVE']]) {
      assert.deepStrictEqual(
        (await shutdown('master', ...options)).value,
        RedisResult.error('Errors trying to SHUTDOWN. Check logs.', 'ERR')
          .value,
      )
    }
  })

  test('FORCE, or a replica, shuts down', async () => {
    assert.deepStrictEqual(
      await shutdown('master', 'SAFE', 'FORCE'),
      RedisResult.serverExit(),
    )
    assert.deepStrictEqual(
      await shutdown('replica', 'SAFE'),
      RedisResult.serverExit(),
    )
  })
})
