import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import type { ProfileName } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * The command and subcommand tables of docs/COMPATIBILITY-MATRIX.md, asked of
 * the server itself (`COMMAND INFO`), so CI's real servers check the matrix.
 * The replies of the second group were probed on redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

/**
 * Entries the mock's COMMAND INFO leaves out although the profile has them,
 * because this package does not implement the subcommand (#864).
 */
const MOCK_OMITS = new Set([
  'client capa',
  'client import-source',
  'cluster cancelslotmigrations',
  'cluster getslotmigrations',
  'cluster migrateslots',
  'cluster myshardid',
  'cluster syncslots',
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

  for (const [title, separator] of [
    ['Root commands', ' '],
    ['Container subcommands', '|'],
  ]) {
    test(`${title} of the matrix`, async () => {
      const expected = rows(title)
      assert.ok(expected.length > 0)
      const known: Array<[string, boolean]> = []
      for (const [name] of expected) {
        connection.write(
          commandFrame('COMMAND', 'INFO', name.replace(' ', separator)),
        )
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
    })
  }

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
