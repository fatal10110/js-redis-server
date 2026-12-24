import { describe, test } from 'node:test'
import assert from 'node:assert'
import DOCS from './fixtures/command-docs-uncaptured.json'
import { createByteCluster } from './valkey-cluster'

// #864: subcommands of versions between or after the captured command tables,
// for custom profiles. Captured from redis-server 8.2.3, 8.4.0 and
// valkey-server 8.1.0.

const MIGRATION =
  '*3\r\n+admin\r\n+stale\r\n+no_async_loading\r\n:0\r\n:0\r\n:0\r\n*3\r\n+@admin\r\n+@slow\r\n+@dangerous\r\n'
const NONDETERMINISTIC = '$23\r\nnondeterministic_output\r\n'
const SLOT_STATS = `*1\r\n*10\r\n$18\r\ncluster|slot-stats\r\n:-4\r\n*2\r\n+loading\r\n+stale\r\n:0\r\n:0\r\n:0\r\n*1\r\n+@slow\r\n*2\r\n${NONDETERMINISTIC}$25\r\nrequest_policy:all_shards\r\n*0\r\n*0\r\n`
const UNKNOWN = '*1\r\n$-1\r\n'

const ROWS = [
  ['redis', '8.2.3', 'cluster|slot-stats', SLOT_STATS],
  ['redis', '8.2.3', 'cluster|syncslots', UNKNOWN],
  ['redis', '8.2.3', 'cluster|migration', UNKNOWN],
  ['redis', '8.4.0', 'cluster|slot-stats', SLOT_STATS],
  [
    'redis',
    '8.4.0',
    'cluster|syncslots',
    `*1\r\n*10\r\n$17\r\ncluster|syncslots\r\n:-3\r\n${MIGRATION}*1\r\n${NONDETERMINISTIC}*0\r\n*0\r\n`,
  ],
  [
    'redis',
    '8.4.0',
    'cluster|migration',
    `*1\r\n*10\r\n$17\r\ncluster|migration\r\n:-4\r\n${MIGRATION}*0\r\n*0\r\n*0\r\n`,
  ],
  ['redis', '8.4.0', 'client|import-source', UNKNOWN],
  [
    'valkey',
    '8.1.0',
    'client|import-source',
    '*1\r\n*10\r\n$20\r\nclient|import-source\r\n:3\r\n*3\r\n+noscript\r\n+loading\r\n+stale\r\n:0\r\n:0\r\n:0\r\n*2\r\n+@slow\r\n+@connection\r\n*0\r\n*0\r\n*0\r\n',
  ],
  ['valkey', '8.1.0', 'cluster|syncslots', UNKNOWN],
] as const

describe('COMMAND INFO of subcommands without a captured entry', () => {
  for (const [flavor, version, name, reply] of ROWS) {
    test(`${name} on ${flavor} ${version}`, async t => {
      const cluster = createByteCluster({ flavor, version })
      t.after(() => cluster.close())
      assert.strictEqual(
        await cluster.connect()(['COMMAND', 'INFO', name]),
        reply,
      )
    })
  }
})

// tests/fixtures/command-docs-uncaptured.json: the replies of the same servers.
// Valkey 8.1 documents SLOT-STATS as its captured 8.0 does, not as Redis 8.2.
describe('COMMAND DOCS of subcommands without a captured entry', () => {
  for (const { flavor, version, name, reply } of DOCS) {
    test(`${name} on ${flavor} ${version}`, async t => {
      const cluster = createByteCluster({
        flavor: flavor as 'redis' | 'valkey',
        version,
      })
      t.after(() => cluster.close())
      const send = cluster.connect()
      assert.strictEqual(await send(['COMMAND', 'DOCS', name]), reply)

      // The container nests the same entry.
      const nested = await send(['COMMAND', 'DOCS', name.split('|')[0]])
      const entry = reply.slice(reply.indexOf('\r\n') + 2)
      assert.ok(entry === '' ? !nested.includes(name) : nested.includes(entry))
    })
  }
})
