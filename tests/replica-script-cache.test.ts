import { describe, test } from 'node:test'
import assert from 'node:assert'
import { createHash } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { ClientSession } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'
import type { CompatibilitySpec } from '../src/internal'

// #763: SCRIPT LOAD and SCRIPT FLUSH reach the replicas on 6.2 only
// (redis@6.2.14 scripting.c:1909-1939), and so do the scripts of a full
// resync (rdb.c:1304, 2543). Captured from a real master and its replica:
// redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0.

const LOADED = 'return 77'
const EVALUATED = 'return 78'
const OWN = 'return 90'
const sha = (script: string) => createHash('sha1').update(script).digest('hex')

function createShard(compatibility: CompatibilitySpec, delayMs = 0) {
  const { nodes, replicationLinks } = buildClusterNodes({
    masters: 1,
    replicasPerMaster: 1,
    basePort: 7000,
    compatibility,
    replicaUpdateDelayMs: delayMs,
  })
  const [master, replica] = nodes.map(node => {
    const session = new ClientSession({
      server: node.state,
      executor: node.executor,
      nodeRole: node.role,
    })
    return async (...args: string[]) => {
      const [name, ...rest] = args.map(arg => Buffer.from(arg))
      return (await session.execute(name, rest)).value
    }
  })
  const known = (script: string) =>
    nodes.map(node => node.state.scriptCache.exists(sha(script)))
  return { master, replica, replicationLinks, known }
}

for (const profile of [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const) {
  const replicates = profile === 'redis-6.2'

  describe(`script cache of a replica (${profile})`, () => {
    test('SCRIPT LOAD, EVAL and SCRIPT FLUSH', async () => {
      const { master, replica, known } = createShard(profile)
      await master('SCRIPT', 'LOAD', LOADED)
      assert.deepStrictEqual(known(LOADED), [true, replicates])
      const reply = await replica('EVALSHA', sha(LOADED), '0')
      assert.strictEqual(reply.kind, replicates ? 'integer' : 'error')

      await master('EVAL', EVALUATED, '0')
      assert.deepStrictEqual(known(EVALUATED), [true, false])
      await master('SCRIPT', 'LOAD', 'return (')
      assert.deepStrictEqual(known('return ('), [false, false])

      await replica('SCRIPT', 'LOAD', OWN)
      assert.deepStrictEqual(known(OWN), [false, true])
      await master('SCRIPT', 'FLUSH')
      assert.deepStrictEqual(known(LOADED), [false, false])
      assert.deepStrictEqual(known(OWN), [false, !replicates])
    })

    test('SCRIPT LOAD in MULTI', async () => {
      const { master, known } = createShard(profile)
      await master('MULTI')
      await master('SCRIPT', 'LOAD', LOADED)
      assert.deepStrictEqual(known(LOADED), [false, false])
      await master('EXEC')
      assert.deepStrictEqual(known(LOADED), [true, replicates])
    })

    test('a resync adds the scripts of the master', async () => {
      const { master, replica, replicationLinks, known } = createShard(profile)
      await replica('SCRIPT', 'LOAD', OWN)
      replicationLinks.forEach(link => link.close())
      await master('SCRIPT', 'LOAD', LOADED)
      await master('EVAL', EVALUATED, '0')
      assert.deepStrictEqual(known(LOADED), [true, false])
      replicationLinks.forEach(link => link.reopen())
      assert.deepStrictEqual(known(LOADED), [true, replicates])
      assert.deepStrictEqual(known(EVALUATED), [true, replicates])
      assert.deepStrictEqual(known(OWN), [false, true])
    })
  })
}

test('SCRIPT LOAD reaches the replica after replicaUpdateDelayMs', async () => {
  const { master, known } = createShard('redis-6.2', 20)
  await master('SCRIPT', 'LOAD', LOADED)
  assert.deepStrictEqual(known(LOADED), [true, false])
  await sleep(60)
  assert.deepStrictEqual(known(LOADED), [true, true])
})
