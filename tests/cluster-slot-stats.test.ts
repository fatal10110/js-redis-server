import { afterEach, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createByteCluster, type ByteClient } from './valkey-cluster'

// #652: every reply and count was captured from real valkey 8.0.0 and 9.0.0
// clusters, which answer these the same. `foo` hashes to slot 12182, `bar` to 5061.

const LIMIT_ERROR =
  '-ERR Limit has to lie in between 1 and 16384 (maximum number of slots).\r\n'
const ORDER_ERROR = '-ERR Unrecognized sort metric for ORDERBY.\r\n'
const SLOT_ERROR = '-ERR Invalid or out of range slot\r\n'
const TWICE_ERROR = '-ERR Multiple filters of the same type are disallowed.\r\n'
const SUBCOMMAND_ERROR =
  "-ERR unknown subcommand or wrong number of arguments for 'SLOT-STATS'. Try CLUSTER HELP.\r\n"
const ARITY_ERROR =
  "-ERR wrong number of arguments for 'cluster|slot-stats' command\r\n"

const keyCount = (slot: number, keys: number) =>
  `*2\r\n:${slot}\r\n*2\r\n$9\r\nkey-count\r\n:${keys}\r\n`

for (const profile of ['valkey-8.0', 'valkey-9.0'] as const) {
  describe(`CLUSTER SLOT-STATS (${profile})`, () => {
    let cluster: ReturnType<typeof createByteCluster>
    let run: ByteClient
    beforeEach(() => {
      cluster = createByteCluster(profile)
      run = cluster.connect()
    })
    afterEach(() => cluster.close())

    const assertReplies = async (
      rows: readonly (readonly [command: string, reply: string])[],
    ) => {
      for (const [command, reply] of rows) {
        assert.strictEqual(await run(command), reply, command)
      }
    }

    test('SLOTSRANGE lists the slots in order', async () => {
      await run('MSET {foo}1 a {foo}2 b')
      await assertReplies([
        [
          'CLUSTER SLOT-STATS SLOTSRANGE 12182 12182',
          `*1\r\n${keyCount(12182, 2)}`,
        ],
        [
          'cluster slot-stats slotsrange 12181 12182',
          `*2\r\n${keyCount(12181, 0)}${keyCount(12182, 2)}`,
        ],
        ['CLUSTER SLOT-STATS SLOTSRANGE -1 0', SLOT_ERROR],
        ['CLUSTER SLOT-STATS SLOTSRANGE a 0', SLOT_ERROR],
        ['CLUSTER SLOT-STATS SLOTSRANGE 0 16384', SLOT_ERROR],
        [
          'CLUSTER SLOT-STATS SLOTSRANGE 1 0',
          '-ERR Start slot number 1 is greater than end slot number 0\r\n',
        ],
        ['CLUSTER SLOT-STATS SLOTSRANGE 0', SUBCOMMAND_ERROR],
        ['CLUSTER SLOT-STATS FOO 1 2', SUBCOMMAND_ERROR],
        ['CLUSTER SLOT-STATS SLOTSRANGE', ARITY_ERROR],
        ['CLUSTER SLOT-STATS ORDERBY', ARITY_ERROR],
        ['CLUSTER SLOT-STATS', ARITY_ERROR],
      ])
      await run('HELLO 3')
      await assertReplies([
        [
          'CLUSTER SLOT-STATS SLOTSRANGE 12182 12182',
          '*1\r\n*2\r\n:12182\r\n%1\r\n$9\r\nkey-count\r\n:2\r\n',
        ],
      ])
    })

    test('ORDERBY sorts by a metric, then by slot', async () => {
      await run('MSET {foo}1 a {foo}2 b')
      await run('SET bar 1')
      const stats = 'CLUSTER SLOT-STATS ORDERBY key-count'
      const top = `*3\r\n${keyCount(12182, 2)}${keyCount(5061, 1)}${keyCount(0, 0)}`
      await assertReplies([
        [`${stats} LIMIT 3`, top],
        [`${stats} desc limit 3`, top],
        [`${stats} LIMIT 2 ASC`, `*2\r\n${keyCount(0, 0)}${keyCount(1, 0)}`],
        ['CLUSTER SLOT-STATS ORDERBY foo LIMIT', ORDER_ERROR],
        ['CLUSTER SLOT-STATS ORDERBY cpu-usec', ORDER_ERROR],
        ['CLUSTER SLOT-STATS ORDERBY network-bytes-in', ORDER_ERROR],
        [`${stats} LIMIT 0 BAD`, LIMIT_ERROR],
        [`${stats} LIMIT 16385`, LIMIT_ERROR],
        [`${stats} LIMIT 01`, LIMIT_ERROR],
        [`${stats} LIMIT 1 LIMIT 0`, LIMIT_ERROR],
        [`${stats} ASC LIMIT`, '-ERR syntax error\r\n'],
        [`${stats} BAD`, '-ERR syntax error\r\n'],
        [`${stats} ASC DESC`, TWICE_ERROR],
        [`${stats} LIMIT 1 LIMIT 2`, TWICE_ERROR],
      ])
      assert.match(await run(stats), /^\*16384\r\n/)
    })

    test('cluster-slot-stats-enabled adds three metrics', async () => {
      await run('SET bar 1')
      await assertReplies([
        [
          'CONFIG GET cluster-slot-stats-enabled',
          '*2\r\n$26\r\ncluster-slot-stats-enabled\r\n$2\r\nno\r\n',
        ],
        ['CONFIG SET cluster-slot-stats-enabled yes', '+OK\r\n'],
        ['SET bar 2', '+OK\r\n'],
        ['GET bar', '$1\r\n2\r\n'],
      ])
      assert.match(
        await run('CLUSTER SLOT-STATS ORDERBY network-bytes-out LIMIT 1'),
        /^\*1\r\n\*2\r\n:5061\r\n\*8\r\n\$9\r\nkey-count\r\n:1\r\n\$8\r\ncpu-usec\r\n:[1-9]\d*\r\n\$16\r\nnetwork-bytes-in\r\n:51\r\n\$17\r\nnetwork-bytes-out\r\n:12\r\n$/,
      )
      // Off, they are not shown and nothing is counted; the counts stay.
      await run('CONFIG SET cluster-slot-stats-enabled no')
      await run('GET bar')
      await assertReplies([
        [
          'CLUSTER SLOT-STATS SLOTSRANGE 5061 5061',
          `*1\r\n${keyCount(5061, 1)}`,
        ],
        ['CONFIG SET cluster-slot-stats-enabled yes', '+OK\r\n'],
      ])
      assert.deepStrictEqual(usage(5061), [51, 12])
      await run('CONFIG RESETSTAT')
      assert.deepStrictEqual(usage(5061), [0, 0])
    })

    /** The bytes in and out counted for a slot. */
    const usage = (slot: number, node = 0) => {
      const { networkBytesIn, networkBytesOut } =
        cluster.nodes[node].state.slotStats.get(slot)
      return [networkBytesIn, networkBytesOut]
    }

    const GET_BAR = "return redis.call('get','bar')"
    const counted: readonly [
      name: string,
      commands: (string | string[])[],
      bytes: [bytesIn: number, bytesOut: number],
    ][] = [
      ['a wrong type', ['LPUSH bar x'], [31, 68]],
      ['a syntax error', ['SET bar 2 BAD'], [38, 19]],
      ['a wrong arity', ['GET bar x'], [0, 0]],
      ['two slots', ['MGET bar foo'], [0, 0]],
      ['a queued command', ['MULTI', 'GET bar'], [22, 0]],
      ['EXEC', ['MULTI', 'SET bar 1', 'GET bar', 'EXEC'], [80, 41]],
      ['EXEC of a keyless', ['MULTI', 'PING', 'GET bar', 'EXEC'], [51, 47]],
      ['an aborted EXEC', ['MULTI', 'GET bar', 'GET', 'EXEC'], [22, 0]],
      ['EXEC over two slots', ['MULTI', 'GET bar', 'GET foo', 'EXEC'], [22, 0]],
      ['a script', [['EVAL', GET_BAR, '0']], [0, 7]],
      ['a one-slot script', [['EVAL', `#!lua\n${GET_BAR}`, '0']], [64, 14]],
      ['a script without calls', [['EVAL', 'return 1', '1', 'bar']], [44, 4]],
      [
        'a keyless call of a script',
        [['EVAL', "redis.call('ping') return 1", '1', 'bar']],
        [0, 0],
      ],
      [
        'a script in EXEC',
        ['MULTI', 'GET bar', ['EVAL', GET_BAR, '0'], 'GET bar', 'EXEC'],
        [44, 18],
      ],
      ['SPUBLISH', ['SPUBLISH bar hello'], [38, 4]],
      ['SSUBSCRIBE', ['SSUBSCRIBE {bar}1 {bar}2'], [45, 74]],
      ['a block timed out', ['BLPOP {bar}l 0.01'], [0, 0]],
      ['no reply', ['CLIENT REPLY OFF', 'GET bar'], [22, 0]],
    ]
    for (const [name, commands, bytes] of counted) {
      test(`counts the bytes of ${name}`, async () => {
        await run('SET bar 1')
        await run('CONFIG SET cluster-slot-stats-enabled yes')
        const client = cluster.connect()
        for (const command of commands) {
          await client(command)
        }
        assert.deepStrictEqual(usage(5061), bytes)
      })
    }

    test('counts a blocked command once it is served', async () => {
      await run('CONFIG SET cluster-slot-stats-enabled yes')
      const blocked = cluster.connect()('BLPOP {bar}l 0')
      await new Promise(resolve => setImmediate(resolve))
      assert.deepStrictEqual(usage(5061), [0, 0])
      await run('RPUSH {bar}l v')
      await blocked
      assert.deepStrictEqual(usage(5061), [68, 27])
    })

    test('counts a shard message for each subscriber', async () => {
      await run('CONFIG SET cluster-slot-stats-enabled yes')
      await cluster.connect()('SSUBSCRIBE bar')
      await run('CONFIG RESETSTAT')
      await run('SPUBLISH bar hello')
      assert.deepStrictEqual(usage(5061), [38, 42])
    })

    test('a slot that is assigned starts over', async () => {
      await run('CONFIG SET cluster-slot-stats-enabled yes')
      await run('GET bar')
      const id = cluster.nodes[0].id
      await run(`CLUSTER SETSLOT 5061 NODE ${id}`)
      assert.deepStrictEqual(usage(5061), [0, 0])
    })

    test('a node lists the slots of its shard only', async () => {
      cluster.close()
      cluster = createByteCluster(profile, { masters: 2, replicasPerMaster: 1 })
      const [first, second, replica] = cluster.nodes
      const bar = 'CLUSTER SLOT-STATS SLOTSRANGE 5061 5061'
      await cluster.connect(first)('SET bar 1')
      const listed = `*1\r\n${keyCount(5061, 1)}`
      assert.strictEqual(await cluster.connect(first)(bar), listed)
      assert.strictEqual(await cluster.connect(second)(bar), '*0\r\n')

      const client = cluster.connect(replica)
      assert.strictEqual(await client(bar), listed)
      // A redirected request counts too, its reply does not.
      await client('CONFIG SET cluster-slot-stats-enabled yes')
      assert.match(await client('GET bar'), /^-MOVED 5061 /)
      assert.deepStrictEqual(usage(5061, 2), [22, 0])
      await client('READONLY')
      await client('GET bar')
      assert.deepStrictEqual(usage(5061, 2), [44, 7])
    })

    test('counts a request answered ASK', async () => {
      cluster.close()
      cluster = createByteCluster(profile, { masters: 2 })
      const client = cluster.connect()
      await client('CONFIG SET cluster-slot-stats-enabled yes')
      await client(`CLUSTER SETSLOT 5061 MIGRATING ${cluster.nodes[1].id}`)
      assert.match(await client('GET bar'), /^-ASK 5061 /)
      assert.deepStrictEqual(usage(5061), [22, 0])
    })
  })
}

test('Redis 8.0 has neither SLOT-STATS nor its parameter', async () => {
  const cluster = createByteCluster('redis-8.0')
  const run = cluster.connect()
  assert.strictEqual(
    await run('CLUSTER SLOT-STATS SLOTSRANGE 0 1'),
    "-ERR unknown subcommand 'SLOT-STATS'. Try CLUSTER HELP.\r\n",
  )
  assert.strictEqual(
    await run('CONFIG GET cluster-slot-stats-enabled'),
    '*0\r\n',
  )
  cluster.close()
})
