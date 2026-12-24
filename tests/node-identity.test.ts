import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  RedisClusterTopology,
  RedisServerState,
  type CommandExecutor,
  type CompatibilitySpec,
  type RedisClusterNode,
} from '../src/internal'
import { buildClusterNodes } from '../src/cluster'
import { encodeRedisResult } from '../src/core/resp-encoder'

/**
 * A node's id and role live on its `RedisServerState` (#367), so one executor
 * serves every node of a cluster, and a standalone server too.
 */
function connect(server: RedisServerState, executor: CommandExecutor) {
  const session = new ClientSession({ server, executor })
  return async (command: string): Promise<string> => {
    const [name, ...args] = command.split(' ').map(word => Buffer.from(word))
    return encodeRedisResult(await session.execute(name, args), {
      version: session.protocolVersion,
      profile: server.profile,
    }).toString()
  }
}

/** Two masters, then the replica of each. */
function createCluster(compatibility: CompatibilitySpec = 'valkey-9.0') {
  return buildClusterNodes({
    masters: 2,
    replicasPerMaster: 1,
    basePort: 7000,
    compatibility,
  }).nodes
}

const DISABLED = '-ERR This instance has cluster support disabled\r\n'

describe('node identity', () => {
  test('one executor answers as whichever node it runs on', async () => {
    const nodes = createCluster()
    const [{ executor }] = nodes
    for (const node of nodes) {
      assert.strictEqual(node.executor, executor, node.id)
      const run = connect(node.state, executor)
      assert.strictEqual(
        await run('CLUSTER MYID'),
        `$${node.id.length}\r\n${node.id}\r\n`,
      )
      const myself = (await run('CLUSTER NODES'))
        .split('\n')
        .filter(line => line.includes('myself,'))
      assert.strictEqual(myself.length, 1)
      assert.ok(myself[0].startsWith(`${node.id} `), myself[0])
    }
  })

  test('the shared executor routes for the node it runs on', async () => {
    const [first, second, replica] = createCluster()
    const onFirst = connect(first.state, first.executor)
    const onSecond = connect(second.state, first.executor)
    const onReplica = connect(replica.state, first.executor)

    // `b` is slot 3300, on the first master; `a` is 15495, on the second.
    assert.strictEqual(await onFirst('SET b 1'), '+OK\r\n')
    assert.strictEqual(
      await onSecond('SET b 1'),
      '-MOVED 3300 127.0.0.1:7000\r\n',
    )
    assert.strictEqual(
      await onReplica('GET b'),
      '-MOVED 3300 127.0.0.1:7000\r\n',
    )
    assert.strictEqual(await onReplica('READONLY'), '+OK\r\n')
    assert.strictEqual(await onReplica('GET b'), '$1\r\n1\r\n')

    // Transactions open on two nodes at once keep their own slots.
    for (const run of [onFirst, onSecond]) {
      assert.strictEqual(await run('MULTI'), '+OK\r\n')
    }
    assert.strictEqual(await onFirst('GET b'), '+QUEUED\r\n')
    assert.strictEqual(await onSecond('GET a'), '+QUEUED\r\n')
    assert.strictEqual(await onFirst('EXEC'), '*1\r\n$1\r\n1\r\n')
    assert.strictEqual(await onSecond('EXEC'), '*1\r\n$-1\r\n')
  })

  test('the same executor serves a standalone server', async () => {
    const [{ executor }] = createCluster('redis-8.0')
    const server = new RedisServerState({ compatibility: 'redis-8.0' })
    const run = connect(server, executor)

    for (const command of [
      'CLUSTER INFO',
      'CLUSTER MYID',
      'READONLY',
      'READWRITE',
      'ASKING',
    ]) {
      assert.strictEqual(await run(command), DISABLED, command)
    }
    // Keys in two slots: nothing is routed.
    assert.strictEqual(await run('MSET a 1 b 2'), '+OK\r\n')
    assert.match(await run('HELLO'), /\$4\r\nrole\r\n\$6\r\nmaster\r\n/)
  })

  test('HELLO reports the role the node has now', async () => {
    const [master, , replica] = createCluster()
    const role = async (state: RedisServerState) =>
      /\$4\r\nrole\r\n\$\d+\r\n(\w+)\r\n/.exec(
        await connect(state, master.executor)('HELLO'),
      )?.[1]

    assert.strictEqual(await role(master.state), 'master')
    assert.strictEqual(await role(replica.state), 'replica')
    const onReplica = connect(replica.state, replica.executor)
    assert.strictEqual(await onReplica('CLUSTER REPLICATE NO ONE'), '+OK\r\n')
    assert.strictEqual(await role(replica.state), 'master')
  })

  test('a cluster topology needs the id of one of its nodes', () => {
    const node: RedisClusterNode = {
      id: 'local',
      role: 'master',
      host: '127.0.0.1',
      port: 7000,
      slots: [[0, 16383]],
    }
    const clusterTopology = new RedisClusterTopology([node])
    assert.throws(
      () => new RedisServerState({ clusterTopology }),
      /clusterTopology needs the clusterNodeId of this server/,
    )
    assert.throws(
      () => new RedisServerState({ clusterTopology, clusterNodeId: 'other' }),
      /clusterNodeId other is not in clusterTopology/,
    )
    assert.throws(
      () => new RedisServerState({ clusterNodeId: 'local' }),
      /clusterNodeId local is not in clusterTopology/,
    )
    const server = new RedisServerState({
      clusterTopology,
      clusterNodeId: 'local',
    })
    assert.strictEqual(server.clusterNode, node)
  })
})
