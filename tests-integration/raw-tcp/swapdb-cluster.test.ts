import { after, before, describe, test } from 'node:test'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * SWAPDB on a cluster node (#339): refused when it runs, so ahead of its
 * arguments' errors, and in its EXEC slot inside MULTI. Also on Valkey 9.0,
 * whose clusters have databases.
 */
const testRunner = new TestRunner()
const REFUSED = '-ERR SWAPDB is not allowed in cluster mode\r\n'

describe(
  `Raw TCP SWAPDB in a cluster (${testRunner.getBackendName()}, ${activeProfile})`,
  needsCluster,
  () => {
    let node: RawRedisConnection

    before(async () => {
      const [port] = await testRunner.setupRawCluster({
        masters: 3,
        replicasPerMaster: 1,
      })
      node = await RawRedisConnection.connect('127.0.0.1', port)
    })

    after(async () => {
      node?.close()
      await testRunner.cleanup()
    })

    test('is refused, whatever its arguments', async () => {
      await expectReply(node, ['SWAPDB', '0', '1'], REFUSED)
      await expectReply(node, ['SWAPDB', '0', '0'], REFUSED)
      await expectReply(node, ['SWAPDB', 'a', 'b'], REFUSED)
      await expectReply(
        node,
        ['SWAPDB', '0'],
        "-ERR wrong number of arguments for 'swapdb' command\r\n",
      )
    })

    test('is refused by EXEC and in a script', async () => {
      await expectReply(node, ['MULTI'], '+OK\r\n')
      await expectReply(node, ['SWAPDB', '0', '1'], '+QUEUED\r\n')
      await expectReply(node, ['EXEC'], `*1\r\n${REFUSED}`)
      await expectReply(
        node,
        ['EVAL', "return redis.pcall('SWAPDB', '0', '1')", '0'],
        REFUSED,
      )
    })
  },
)
