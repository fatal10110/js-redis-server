import { after, before, describe, test } from 'node:test'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { connectToRawSlotOwner, expectReply } from './helpers'
import type { RawRedisConnection } from './raw-connection'

/**
 * COPY ... DB on a cluster node (#891). A 6.2 or 7.0 node keeps the 16
 * `databases` of its config, so COPY reads the index and then refuses the other
 * database (redis@7.0.15 db.c:1267). From 7.2 a node has the one database
 * (redis@7.2.0 config.c:622), so the index is out of range. Probed on cluster
 * nodes of redis 6.2.14, 7.0.15 and 7.2.4.
 */
const testRunner = new TestRunner()
const refuses = ['redis-6.2', 'redis-7.0'].includes(activeProfile)

const OUT_OF_RANGE = '-ERR DB index is out of range\r\n'
const OTHER_DATABASE = refuses
  ? '-ERR Copying to another database is not allowed in cluster mode\r\n'
  : OUT_OF_RANGE
const SYNTAX = '-ERR syntax error\r\n'

describe(
  `Raw TCP COPY to another database in a cluster (${testRunner.getBackendName()}, ${activeProfile})`,
  needsCluster,
  () => {
    const tag = `{copy-db:${randomKey()}}`
    const source = `${tag}source`
    const target = `${tag}target`
    let node: RawRedisConnection

    before(async () => {
      const ports = await testRunner.setupRawCluster({
        masters: 3,
        replicasPerMaster: 1,
      })
      node = await connectToRawSlotOwner(ports, tag)
      await expectReply(node, ['SET', source, 'v'], '+OK\r\n')
    })

    after(async () => {
      node?.close()
      await testRunner.cleanup()
    })

    test('is refused after the options are read', async () => {
      const rows: [string[], string][] = [
        [[source, target, 'DB', '1'], OTHER_DATABASE],
        [[source, target, 'DB', '15', 'REPLACE'], OTHER_DATABASE],
        [[source, target, 'DB', '0', 'DB', '1'], OTHER_DATABASE],
        // Ahead of the same-object check and of the lookup.
        [[source, source, 'DB', '1'], OTHER_DATABASE],
        [[`${tag}missing`, target, 'DB', '1'], OTHER_DATABASE],
        [[source, target, 'DB', '1', 'NOPE'], refuses ? SYNTAX : OUT_OF_RANGE],
        [[source, target, 'DB', '16'], OUT_OF_RANGE],
        [[source, target, 'DB', '-1'], OUT_OF_RANGE],
        [
          [source, target, 'DB', 'x'],
          '-ERR value is not an integer or out of range\r\n',
        ],
        [
          [source, source, 'DB', '0'],
          '-ERR source and destination objects are the same\r\n',
        ],
        [[source, target, 'DB', '0'], ':1\r\n'],
        // The last DB counts.
        [
          [source, target, 'DB', '1', 'DB', '0'],
          refuses ? ':0\r\n' : OUT_OF_RANGE,
        ],
      ]
      for (const [args, reply] of rows) {
        await expectReply(node, ['COPY', ...args], reply)
      }
    })

    test('is refused by EXEC and in a script', async () => {
      await expectReply(node, ['MULTI'], '+OK\r\n')
      await expectReply(
        node,
        ['COPY', source, target, 'DB', '1'],
        '+QUEUED\r\n',
      )
      await expectReply(node, ['EXEC'], `*1\r\n${OTHER_DATABASE}`)
      await expectReply(
        node,
        [
          'EVAL',
          "return redis.pcall('COPY', KEYS[1], KEYS[2], 'DB', '1')",
          '2',
          source,
          target,
        ],
        OTHER_DATABASE,
      )
    })
  },
)
