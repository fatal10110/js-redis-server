import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

// #962. Redis 6.2 has no CLUSTER SHARDS, and answers an extra argument to the
// subcommands that take none like an unknown subcommand, with the name as sent.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'

const refused = (sent: string) =>
  legacy
    ? `-ERR Unknown subcommand or wrong number of arguments for '${sent}'. Try CLUSTER HELP.\r\n`
    : `-ERR wrong number of arguments for 'cluster|${sent.toLowerCase()}' command\r\n`

const suite = `Raw TCP CLUSTER SHARDS and arity (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let connection: RawRedisConnection

  before(async () => {
    const [port] = await testRunner.setupRawCluster()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  test('SHARDS is there from 7.0', async () => {
    if (legacy) {
      await expectReply(connection, ['CLUSTER', 'shards'], refused('shards'))
      return
    }
    connection.write(commandFrame('CLUSTER', 'SHARDS'))
    assert.match((await connection.readRawFrame()).toString(), /^\*[1-9]/)
  })

  test('an extra argument is refused', async () => {
    for (const name of ['SHARDS', 'slots', 'NODES', 'Info', 'myid']) {
      await expectReply(connection, ['CLUSTER', name, 'x'], refused(name))
    }
  })
})
