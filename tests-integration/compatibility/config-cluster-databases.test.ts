import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { connectToRawSlotOwner } from '../raw-tcp/helpers'

/**
 * CONFIG GET / SET of `databases` and `cluster-databases` (valkey 9.0), on a
 * standalone server and on a cluster node (#952). Probed on redis 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0. Nothing here changes a
 * value: both are set at startup only.
 */
const testRunner = new TestRunner()
const hasClusterDatabases = activeProfile === 'valkey-9.0'

const clusterDatabases = '$17\r\ncluster-databases\r\n$1\r\n1\r\n'
const sixteen = '$9\r\ndatabases\r\n$2\r\n16\r\n'
const one = '$9\r\ndatabases\r\n$1\r\n1\r\n'

function refused(name: string): string {
  if (activeProfile === 'redis-6.2') {
    return `-ERR Unsupported CONFIG parameter: ${name}\r\n`
  }
  return hasClusterDatabases
    ? `-ERR CONFIG SET failed (possibly related to argument '${name}') - can't set immutable config\r\n`
    : `-ERR Unknown option or number of arguments for CONFIG SET - '${name}'\r\n`
}

async function assertReplies(
  connection: RawRedisConnection,
  rows: ReadonlyArray<readonly [string, string]>,
): Promise<void> {
  for (const [command, expected] of rows) {
    connection.write(commandFrame(...command.split(' ')))
    const reply = (await connection.readRawFrame()).toString()
    assert.strictEqual(reply, expected, command)
  }
}

describe(`CONFIG cluster-databases, standalone (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  test('CONFIG GET', async () => {
    await assertReplies(connection, [
      ['CONFIG GET databases', `*2\r\n${sixteen}`],
      [
        'CONFIG GET cluster-databases',
        hasClusterDatabases ? `*2\r\n${clusterDatabases}` : '*0\r\n',
      ],
      [
        'CONFIG GET *databases*',
        hasClusterDatabases
          ? `*4\r\n${clusterDatabases}${sixteen}`
          : `*2\r\n${sixteen}`,
      ],
    ])
  })

  test('CONFIG SET refuses it before it reads the value', async () => {
    await assertReplies(connection, [
      ['CONFIG SET cluster-databases 4', refused('cluster-databases')],
      ['CONFIG SET cluster-databases abc', refused('cluster-databases')],
      ['CONFIG SET Cluster-Databases 0', refused('Cluster-Databases')],
    ])
  })
})

const clusterSuite = `CONFIG cluster-databases, cluster node (${testRunner.getBackendName()}, ${activeProfile})`
describe(clusterSuite, needsCluster, () => {
  let connection: RawRedisConnection

  before(async () => {
    const ports = await testRunner.setupRawCluster()
    connection = await connectToRawSlotOwner(ports, `config:${randomKey()}`)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  test('CONFIG GET', async () => {
    const keepsDatabases =
      hasClusterDatabases || /^redis-(6\.2|7\.0)$/.test(activeProfile)
    await assertReplies(connection, [
      ['CONFIG GET databases', `*2\r\n${keepsDatabases ? sixteen : one}`],
      [
        'CONFIG GET cluster-databases',
        hasClusterDatabases ? `*2\r\n${clusterDatabases}` : '*0\r\n',
      ],
    ])
  })
})
