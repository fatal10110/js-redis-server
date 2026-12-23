import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { after, before, describe, test } from 'node:test'

import {
  gateSatisfied,
  resolveCompatibilityProfile,
} from '../../src/core/compatibility'
import { containerSubcommandGates } from '../../src/core/compatibility/subcommand-gates'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import type { ProfileName } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * Asks the server itself (`COMMAND INFO`) about the root commands of
 * docs/COMPATIBILITY-MATRIX.md and about every entry of the container
 * subcommand table, ungated ones included, so CI's real servers check both.
 * The replies of the second group were probed on redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

function omitted(container: string, subcommands: string): string[] {
  return subcommands.split(' ').map(name => `${container}|${name}`)
}

/**
 * Entries the mock's COMMAND INFO leaves out although the profile has them,
 * because this package does not implement the subcommand (#864).
 */
const MOCK_OMITS = new Set([
  ...omitted(
    'acl',
    'cat deluser genpass getuser list load log save setuser users',
  ),
  ...omitted('client', 'capa import-source'),
  ...omitted(
    'cluster',
    'addslots addslotsrange bumpepoch cancelslotmigrations count-failure-reports delslots delslotsrange failover flushslots forget getslotmigrations help links meet migrateslots myshardid replicas reset saveconfig set-config-epoch slaves syncslots',
  ),
])
const real = testRunner.getBackendName() === 'Real Redis Server'

const matrix = readFileSync(
  path.join(__dirname, '../../docs/COMPATIBILITY-MATRIX.md'),
  'utf8',
)

/** Row name and whether the active profile has it, for one matrix section. */
function rows(title: string): Array<[string, boolean]> {
  const section = matrix.split(`\n## ${title}\n`)[1]?.split('\n## ')[0] ?? ''
  const [header, , ...body] = section
    .split('\n')
    .filter(line => line.startsWith('|'))
    .map(line => line.split('|').map(cell => cell.trim().replaceAll('`', '')))
  const column = header.indexOf(activeProfile)
  assert.ok(column > 0, `${title} has no ${activeProfile} column`)
  return body.map(row => [row[1], row[column] === 'yes'])
}

function byProfile(
  redis62: string,
  redis70: string,
  later: string,
): Record<ProfileName, string> {
  return {
    'redis-6.2': redis62,
    'redis-7.0': redis70,
    'redis-7.2': later,
    'redis-7.4': later,
    'redis-8.0': later,
    'valkey-8.0': later,
    'valkey-9.0': later,
  }
}

describe(`command availability (${activeProfile}, ${testRunner.getBackendName()})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  /** The names `COMMAND INFO` knows, in the order given. */
  async function expectKnown(
    expected: Array<[string, boolean]>,
  ): Promise<void> {
    assert.ok(expected.length > 0)
    const known: Array<[string, boolean]> = []
    for (const [name] of expected) {
      connection.write(commandFrame('COMMAND', 'INFO', name))
      const reply = await connection.readFrame()
      assert.ok(Array.isArray(reply), `COMMAND INFO ${name}`)
      known.push([name, reply[0] !== null])
    }
    assert.deepStrictEqual(
      known,
      expected.map(([name, has]) => [
        name,
        has && (real || !MOCK_OMITS.has(name)),
      ]),
    )
  }

  test('Root commands of the matrix', async () => {
    await expectKnown(rows('Root commands'))
  })

  test('every container subcommand of the table', async () => {
    const profile = resolveCompatibilityProfile(activeProfile)
    await expectKnown(
      containerSubcommandGates().map(([container, name, gate]) => [
        `${container}|${name}`,
        gateSatisfied(gate, profile),
      ]),
    )
  })

  test('parser and subcommand deltas', async () => {
    const key = `availability:${randomKey()}`
    await expectReply(
      connection,
      ['SET', key, 'v', 'NX', 'GET'],
      byProfile('-ERR syntax error\r\n', '$-1\r\n', '$-1\r\n')[activeProfile],
    )
    await expectReply(
      connection,
      ['CLIENT', 'SETINFO', 'lib-name', 'x'],
      byProfile(
        "-ERR Unknown subcommand or wrong number of arguments for 'SETINFO'. Try CLIENT HELP.\r\n",
        "-ERR unknown subcommand 'SETINFO'. Try CLIENT HELP.\r\n",
        '+OK\r\n',
      )[activeProfile],
    )
    await expectReply(
      connection,
      ['PUBSUB', 'SHARDCHANNELS', `nomatch:${key}`],
      byProfile(
        "-ERR Unknown subcommand or wrong number of arguments for 'SHARDCHANNELS'. Try PUBSUB HELP.\r\n",
        '*0\r\n',
        '*0\r\n',
      )[activeProfile],
    )
  })
})
