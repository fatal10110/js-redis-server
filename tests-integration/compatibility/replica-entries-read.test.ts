import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, eventually, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { rawShard, send } from '../raw-tcp/helpers'

// #814. Before Redis 7.4 and Valkey 8.0 a delivery reaches the replicas as
// XCLAIMs alone, which carry the group's last id but not its read counter
// (redis@7.2.4 t_stream.c:1551-1584); from there on an XGROUP SETID
// ... ENTRIESREAD follows them. Checked against a master and a replica of
// redis 7.0.15, 7.2.4 and 7.4.4.

const testRunner = new TestRunner()
const claimsOnly =
  activeProfile === 'redis-7.0' || activeProfile === 'redis-7.2'

/** `entries-read`, `lag` and `last-delivered-id` of a group. */
type GroupReads = [number | null, number | null, string]

const suite = `Replica entries-read (${testRunner.getBackendName()}, ${activeProfile})`
const options = {
  skip:
    needsCluster.skip ||
    (activeProfile === 'redis-6.2' && 'entries-read is from Redis 7.0'),
}

describe(suite, options, () => {
  let ports: number[]

  before(async () => {
    ports = await testRunner.setupRawCluster({
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  after(() => testRunner.cleanup())

  /**
   * Runs `body` on a fresh stream of 1-1 to 5-1, with `run` for the master
   * and `expectReads` for what XINFO GROUPS then answers on both nodes. The
   * replica's reads are the master's unless they are given.
   */
  async function onShard(
    body: (shard: {
      key: string
      run: (...args: string[]) => Promise<void>
      expectReads: (
        key: string,
        master: GroupReads,
        replica?: GroupReads,
      ) => Promise<void>
    }) => Promise<void>,
  ): Promise<void> {
    const key = `{${randomKey()}}:x`
    const shard = await rawShard(ports, key)
    const master = await RawRedisConnection.connect('127.0.0.1', shard.master)
    const replica = await RawRedisConnection.connect(
      '127.0.0.1',
      shard.replicas[0],
    )
    const run = async (...args: string[]) => {
      master.write(commandFrame(...args))
      const reply = (await master.readRawFrame()).toString()
      assert.ok(!reply.startsWith('-'), `${args.join(' ')}: ${reply}`)
    }
    try {
      await send(replica, ['READONLY'])
      for (let id = 1; id <= 5; id++)
        await run('XADD', key, `${id}-1`, 'f', 'v')
      await body({
        key,
        run,
        async expectReads(of, onMaster, onReplica = onMaster) {
          assert.deepStrictEqual(await groupReads(master, of), onMaster)
          await run('WAIT', '1', '1000')
          await eventually(async () =>
            assert.deepStrictEqual(await groupReads(replica, of), onReplica),
          )
        },
      })
    } finally {
      await send(master, ['DEL', key, `${key}2`, `${key}3`])
      master.close()
      replica.close()
    }
  }

  test('a group of unknown reads stays unknown', () =>
    onShard(async ({ key, run, expectReads }) => {
      await run('XGROUP', 'CREATE', key, 'g', '0')
      await expectReads(key, [null, 5, '0-0'])
      await run(...readGroup(key, 3))
      await expectReads(
        key,
        [3, 2, '3-1'],
        claimsOnly ? [null, null, '3-1'] : undefined,
      )
      await run('XCLAIM', key, 'g', 'd', '0', '1-1', 'LASTID', '9-9')
      await expectReads(
        key,
        [3, 2, '9-9'],
        claimsOnly ? [null, null, '9-9'] : undefined,
      )
    }))

  test('a read from a script', () =>
    onShard(async ({ key, run, expectReads }) => {
      await run('XGROUP', 'CREATE', key, 'g', '0')
      await run(
        'EVAL',
        "return redis.call('XREADGROUP', 'GROUP', 'g', 'c', 'COUNT', 2, 'STREAMS', KEYS[1], '>')",
        '1',
        key,
      )
      await expectReads(
        key,
        [2, 3, '2-1'],
        claimsOnly ? [null, null, '2-1'] : undefined,
      )
    }))

  test('only XGROUP and a read with NOACK bring the count', () =>
    onShard(async ({ key, run, expectReads }) => {
      await run('XGROUP', 'CREATE', key, 'g', '0', 'ENTRIESREAD', '0')
      await expectReads(key, [0, 5, '0-0'])
      await run(...readGroup(key, 2))

      const stale: GroupReads | undefined = claimsOnly
        ? [0, 5, '2-1']
        : undefined
      await expectReads(key, [2, 3, '2-1'], stale)
      for (const command of [
        ['XCLAIM', key, 'g', 'd', '0', '1-1'],
        ['XAUTOCLAIM', key, 'g', 'd', '0', '0-0'],
        ['XACK', key, 'g', '1-1'],
        ['XGROUP', 'CREATECONSUMER', key, 'g', 'e'],
        ['XGROUP', 'DELCONSUMER', key, 'g', 'e'],
        ['XSETID', key, '5-1'],
      ]) {
        await run(...command)
        await expectReads(key, [2, 3, '2-1'], stale)
      }

      await run(...readGroup(key, 1, 'NOACK'))
      await expectReads(key, [3, 2, '3-1'])
      await run(...readGroup(key, 1))
      await expectReads(
        key,
        [4, 1, '4-1'],
        claimsOnly ? [3, 2, '4-1'] : undefined,
      )
      await run('XADD', key, '6-1', 'f', 'v')
      await expectReads(
        key,
        [4, 2, '4-1'],
        claimsOnly ? [3, 3, '4-1'] : undefined,
      )
      await run('XGROUP', 'SETID', key, 'g', '2-1', 'ENTRIESREAD', '2')
      await expectReads(key, [2, 4, '2-1'])
    }))

  test('an XCLAIM of nothing but a LASTID brings the count', () =>
    onShard(async ({ key, run, expectReads }) => {
      await run('XGROUP', 'CREATE', key, 'g', '0', 'ENTRIESREAD', '0')
      await run(...readGroup(key, 2))
      await run('XCLAIM', key, 'g', 'c', '0', '9-9', 'LASTID', '3-1')
      await expectReads(key, [2, 3, '3-1'])
    }))

  test('COPY and RENAME keep the count of each node, RESTORE does not', () =>
    onShard(async ({ key, run, expectReads }) => {
      const stale: GroupReads | undefined = claimsOnly
        ? [0, 5, '2-1']
        : undefined
      await run('XGROUP', 'CREATE', key, 'g', '0', 'ENTRIESREAD', '0')
      await run(...readGroup(key, 2))
      await run('COPY', key, `${key}2`)
      await expectReads(`${key}2`, [2, 3, '2-1'], stale)
      await run('RENAME', key, `${key}2`)
      await expectReads(`${key}2`, [2, 3, '2-1'], stale)
      await run(
        'EVAL',
        "return redis.call('RESTORE', KEYS[2], 0, redis.call('DUMP', KEYS[1]))",
        '2',
        `${key}2`,
        `${key}3`,
      )
      await expectReads(`${key}3`, [2, 3, '2-1'])
    }))
})

function readGroup(key: string, count: number, ...flags: string[]): string[] {
  const options = ['COUNT', String(count), ...flags]
  return ['XREADGROUP', 'GROUP', 'g', 'c', ...options, 'STREAMS', key, '>']
}

async function groupReads(
  connection: RawRedisConnection,
  key: string,
): Promise<GroupReads> {
  connection.write(commandFrame('XINFO', 'GROUPS', key))
  const groups = await connection.readFrame()
  assert.ok(Array.isArray(groups) && Array.isArray(groups[0]))
  const fields = groups[0]
  const field = (name: string) =>
    fields[fields.findIndex(item => String(item) === name) + 1]
  return [
    field('entries-read') as number | null,
    field('lag') as number | null,
    String(field('last-delivered-id')),
  ]
}
