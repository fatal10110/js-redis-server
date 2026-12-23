import assert from 'node:assert'
import { describe, test } from 'node:test'

import { buildClusterNodes } from '../src/cluster'
import { ClientSession } from '../src/internal'
import type { RedisMutationEvent } from '../src/state/mutation-events'
import { createRedisSessionHarness } from './core-session-test-helpers'

type Session = Pick<ClientSession, 'execute'>

async function run(session: Session, ...words: string[]) {
  const [name, ...args] = words
  const { value } = await session.execute(
    name,
    args.map(arg => Buffer.from(arg)),
  )
  return value
}

async function info(session: Session, key: string) {
  const value = await run(session, 'vinfo', key)
  assert.ok(value.kind === 'map')
  return Object.fromEntries(
    value.entries.map(([name, field]) => [
      'value' in name && String(name.value),
      'value' in field && field.value,
    ]),
  )
}

// The wire behavior is in tests-integration/raw-tcp/vector-set.test.ts.
describe('vector sets (#347)', () => {
  test('DUMP writes what redis-server 8.0.0 does for one element', async () => {
    // Its node was on level 0, which a real server draws at random.
    const expected =
      '\x07\x81\xbd\xe7-\xa2\xbb\x1e\xb4\x00\x02\x03\x02\x01\x02P\x01\x02' +
      '\x01\x02\x04\x05\xc3\x160\x04\x00\x00\x00?\x00\xe0\t\x03\x00\xbf' +
      '\xa0\x13\xc0\x07@# \x0b\x01\x00\xbf\x05\x01a\x05\x03\x7f\xe7\xcd' +
      '\x02\x05\x02\x01\x02\x00\x02\x00\x02 \x02\x81?i\xb1\xe8@\xafEo' +
      '\x00\x0c\x00r\x12\xd0\x10I@f\xb1'
    const { server, session } = createRedisSessionHarness()
    try {
      const vector = ['values', '4', '1', '2', '3', '4']
      await run(session, 'vadd', 'k', 'reduce', '3', ...vector, 'a')
      const dump = await run(session, 'dump', 'k')
      assert.ok(dump.kind === 'bulk-string' && dump.value)
      assert.strictEqual(dump.value.toString('latin1'), expected)
    } finally {
      server.close()
    }
  })

  test('numbers the sets of a server, and the nodes of a set', async () => {
    const { server, session } = createRedisSessionHarness()
    try {
      await run(session, 'vadd', 'a', 'values', '1', '1', 'x')
      await run(session, 'vadd', 'b', 'values', '1', '1', 'x')
      await run(session, 'vadd', 'b', 'values', '1', '2', 'x')
      await run(session, 'vadd', 'b', 'values', '1', '2', 'y')
      await run(session, 'vrem', 'b', 'y')
      const [a, b] = [await info(session, 'a'), await info(session, 'b')]
      assert.deepStrictEqual([a['vset-uid'], b['vset-uid']], [0, 1])
      assert.strictEqual(b['hnsw-max-node-uid'], 3)
      assert.strictEqual(b.size, 1)
    } finally {
      server.close()
    }
  })

  test('DEBUG RELOAD keeps the sets, under new uids', async () => {
    const { server, session } = createRedisSessionHarness({
      enableDebugCommand: 'yes',
    })
    try {
      await run(session, 'vadd', 'k', 'values', '1', '-2', 'x', 'setattr', 'at')
      const element = () => [
        ...server.getDatabase(0).readVectorSet(Buffer.from('k'))!.elements,
      ]
      const before = element()
      await run(session, 'debug', 'reload')
      assert.deepStrictEqual(element(), before)
      assert.strictEqual((await info(session, 'k'))['vset-uid'], 1)
    } finally {
      server.close()
    }
  })

  test('a stored set does not change with a copy of it', async () => {
    const { server, session } = createRedisSessionHarness()
    try {
      await run(session, 'vadd', 'k', 'values', '1', '1', 'x', 'setattr', 'at')
      const db = server.getDatabase(0)
      const copy = db.get(Buffer.from('k'))
      assert.ok(copy?.type === 'vectorset')
      for (const element of copy.elements.values()) {
        element.vector.fill(0)
        element.attributes?.fill(0)
      }
      copy.elements.clear()
      const [stored] = db.readVectorSet(Buffer.from('k'))!.elements.values()
      assert.deepStrictEqual(stored.vector, Buffer.from([127]))
      assert.deepStrictEqual(stored.attributes, Buffer.from('at'))
    } finally {
      server.close()
    }
  })

  // `if (added) RedisModule_ReplicateVerbatim(ctx)` (vset.c:782).
  test('replicates an addition and a removal, not a replaced vector', async () => {
    const { nodes, replicationLinks } = buildClusterNodes({
      masters: 1,
      replicasPerMaster: 1,
      basePort: 0,
      compatibility: 'redis-8.0',
    })
    const master = nodes.find(node => node.role === 'master')
    const replica = nodes.find(node => node.role === 'replica')
    assert.ok(master && replica)
    const session = new ClientSession({
      server: master.state,
      executor: master.executor,
    })
    const key = Buffer.from('k')
    const db = replica.state.getDatabase(0)
    const vectors = () =>
      Array.from(db.readVectorSet(key)?.elements.values() ?? [], ({ l2 }) => l2)
    const deletions: RedisMutationEvent[] = []
    db.subscribe(event => {
      if (event.type === 'delete') deletions.push(event)
    })
    try {
      await run(session, 'vadd', 'k', 'values', '1', '3', 'a')
      assert.deepStrictEqual(vectors(), [3])
      await run(session, 'vadd', 'k', 'values', '1', '4', 'a')
      assert.deepStrictEqual(vectors(), [3])
      await run(session, 'vrem', 'k', 'none')
      await run(session, 'vrem', 'k', 'a')
      assert.strictEqual(db.getType(key), null)
      // No replica publishes `del` for it either.
      assert.deepStrictEqual(
        deletions.map(event => event.notification?.unannounced),
        [true],
      )
    } finally {
      for (const link of replicationLinks) link.close()
      for (const node of nodes) node.state.close()
    }
  })
})
