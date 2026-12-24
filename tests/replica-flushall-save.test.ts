import { describe, test } from 'node:test'
import assert from 'node:assert'
import { ServerClock } from '../src/core/clock'
import { createByteCluster } from './valkey-cluster'

// #906: a replica runs the FLUSHALL of its master as its own, which saves the
// emptied dataset where the replica has save points. Captured from a real
// master and its replica: redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
// valkey 8.0.0, 9.0.0.

const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const

/** A clock a test moves on by whole seconds, as LASTSAVE counts them. */
class TestClock extends ServerClock {
  private time = 1_700_000_000_000
  override now(): number {
    return this.time
  }
  tick(): void {
    this.time += 1000
  }
}

async function openShard(
  profile: (typeof PROFILES)[number],
  save: string,
  databasesPerNode = 1,
) {
  const clock = new TestClock()
  const cluster = createByteCluster(profile, {
    replicasPerMaster: 1,
    databasesPerNode,
    enableDebugCommand: 'yes',
    clock,
  })
  const [master, replica] = cluster.nodes.map(node => cluster.connect(node))
  // Not in the MULTI of `master`.
  const observer = cluster.connect(cluster.nodes[0])
  assert.strictEqual(await master(['CONFIG', 'SET', 'save', '']), '+OK\r\n')
  assert.strictEqual(await replica(['CONFIG', 'SET', 'save', save]), '+OK\r\n')
  return {
    ...cluster,
    master,
    replica,
    /** Whether LASTSAVE moves on the master and on the replica. */
    async saves(...command: string[]): Promise<[boolean, boolean]> {
      const both = async () => [
        await observer('LASTSAVE'),
        await replica('LASTSAVE'),
      ]
      clock.tick()
      const before = await both()
      assert.doesNotMatch(await master(command), /^-/, command.join(' '))
      const after = await both()
      return [before[0] !== after[0], before[1] !== after[1]]
    },
  }
}

describe('a replicated FLUSHALL (#906)', () => {
  for (const profile of PROFILES) {
    test(`saves on a replica with save points (${profile})`, async () => {
      const shard = await openShard(profile, '3600 1')
      try {
        await shard.master('SET k v')
        const flush = "return redis.call('FLUSHALL')"
        for (const command of [
          ['FLUSHALL'],
          // Of an empty dataset too.
          ['FLUSHALL', 'ASYNC'],
          ['EVAL', flush, '0'],
        ]) {
          const saved = await shard.saves(...command)
          assert.deepStrictEqual(saved, [false, true], command.join(' '))
        }
        await shard.master('MULTI')
        await shard.master('FLUSHALL')
        assert.deepStrictEqual(await shard.saves('EXEC'), [false, true])

        await shard.master('SET k v')
        for (const command of [['FLUSHDB'], ['DEL', 'k']]) {
          const saved = await shard.saves(...command)
          assert.deepStrictEqual(saved, [false, false], command.join(' '))
        }
      } finally {
        shard.close()
      }
    })

    test(`saves nothing with save "" (${profile})`, async () => {
      const shard = await openShard(profile, '')
      try {
        assert.deepStrictEqual(await shard.saves('FLUSHALL'), [false, false])
      } finally {
        shard.close()
      }
    })

    test(`replaces the RDB file DEBUG RELOAD NOSAVE loads (${profile})`, async () => {
      for (const [flush, left] of [
        ['FLUSHDB', ':1\r\n'],
        ['FLUSHALL', ':0\r\n'],
      ] as const) {
        const { master, replica, close } = await openShard(profile, '3600 1')
        try {
          await master('SET k v')
          assert.strictEqual(await replica('SAVE'), '+OK\r\n')
          await master(flush)
          assert.strictEqual(await replica('DBSIZE'), ':0\r\n')
          assert.strictEqual(await replica('DEBUG RELOAD NOSAVE'), '+OK\r\n')
          assert.strictEqual(await replica('DBSIZE'), left, flush)
        } finally {
          close()
        }
      }
    })
  }

  test('saves once every database is empty (valkey-9.0)', async () => {
    const shard = await openShard('valkey-9.0', '3600 1', 3)
    try {
      for (const database of [0, 1, 2]) {
        await shard.master(`SELECT ${database}`)
        await shard.master('SET k v')
      }
      await shard.master('SELECT 0')
      assert.deepStrictEqual(await shard.saves('FLUSHALL'), [false, true])
      assert.strictEqual(await shard.replica('DEBUG RELOAD NOSAVE'), '+OK\r\n')
      for (const database of [0, 1, 2]) {
        await shard.replica(`SELECT ${database}`)
        assert.strictEqual(await shard.replica('DBSIZE'), ':0\r\n')
      }
    } finally {
      shard.close()
    }
  })
})
