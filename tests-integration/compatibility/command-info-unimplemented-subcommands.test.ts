import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import type { ProfileName } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * The COMMAND entries of CLIENT IMPORT-SOURCE and of the CLUSTER subcommands,
 * most of which this package lists without implementing them (#864). Probed on
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const valkey = activeProfile.startsWith('valkey-')

const extended: ProfileName[] = [
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
]
const since72 = extended.filter(name => name !== 'redis-7.0')
const valkey90: ProfileName[] = ['valkey-9.0']

const ADMIN = ['admin', 'stale', 'no_async_loading']
const DANGEROUS = ['@admin', '@slow', '@dangerous']
const NONDETERMINISTIC = ['nondeterministic_output']

type Row = [
  name: string,
  arity: number,
  flags: string[],
  categories: string[],
  tips: string[],
  profiles: ProfileName[],
]

const ROWS: Row[] = [
  ['cluster|addslots', -3, ADMIN, DANGEROUS, [], extended],
  ['cluster|addslotsrange', -4, ADMIN, DANGEROUS, [], extended],
  ['cluster|bumpepoch', 2, ADMIN, DANGEROUS, NONDETERMINISTIC, extended],
  ['cluster|cancelslotmigrations', 2, ADMIN, DANGEROUS, [], valkey90],
  [
    'cluster|count-failure-reports',
    3,
    ['admin', 'stale'],
    DANGEROUS,
    NONDETERMINISTIC,
    extended,
  ],
  ['cluster|delslots', -3, ADMIN, DANGEROUS, [], extended],
  ['cluster|delslotsrange', -4, ADMIN, DANGEROUS, [], extended],
  ['cluster|failover', -2, ADMIN, DANGEROUS, [], extended],
  ['cluster|flushslots', 2, ADMIN, DANGEROUS, [], extended],
  ['cluster|forget', 3, ADMIN, DANGEROUS, [], extended],
  ['cluster|getslotmigrations', 2, ADMIN, DANGEROUS, [], valkey90],
  ['cluster|help', 2, ['loading', 'stale'], ['@slow'], [], extended],
  ['cluster|links', 2, ['stale'], ['@slow'], NONDETERMINISTIC, extended],
  ['cluster|meet', -4, ADMIN, DANGEROUS, [], extended],
  ['cluster|migrateslots', -4, ADMIN, DANGEROUS, [], valkey90],
  [
    'cluster|myshardid',
    2,
    valkey ? ['loading', 'stale'] : ['stale'],
    ['@slow'],
    NONDETERMINISTIC,
    since72,
  ],
  [
    'cluster|replicas',
    3,
    ['admin', 'stale'],
    DANGEROUS,
    NONDETERMINISTIC,
    extended,
  ],
  [
    'cluster|reset',
    -2,
    ['admin', 'noscript', 'stale'],
    DANGEROUS,
    [],
    extended,
  ],
  ['cluster|saveconfig', 2, ADMIN, DANGEROUS, [], extended],
  ['cluster|set-config-epoch', 3, ADMIN, DANGEROUS, [], extended],
  [
    'cluster|slaves',
    3,
    ['admin', 'stale'],
    DANGEROUS,
    NONDETERMINISTIC,
    extended,
  ],
  ['cluster|syncslots', -3, ADMIN, DANGEROUS, [], valkey90],
  [
    'client|import-source',
    3,
    ['noscript', 'loading', 'stale'],
    ['@slow', '@connection'],
    [],
    valkey90,
  ],
]

const statuses = (items: string[]) =>
  `*${items.length}\r\n${items.map(item => `+${item}\r\n`).join('')}`
const bulks = (items: string[]) =>
  `*${items.length}\r\n${items.map(item => `$${item.length}\r\n${item}\r\n`).join('')}`

describe(`COMMAND entries of unimplemented subcommands (${activeProfile}, ${testRunner.getBackendName()})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  for (const [name, arity, flags, categories, tips, profiles] of ROWS) {
    test(`COMMAND INFO ${name}`, async () => {
      await expectReply(
        connection,
        ['COMMAND', 'INFO', name],
        profiles.includes(activeProfile)
          ? `*1\r\n*10\r\n$${name.length}\r\n${name}\r\n:${arity}\r\n${statuses(flags)}:0\r\n:0\r\n:0\r\n${statuses(categories)}${bulks(tips)}*0\r\n*0\r\n`
          : '*1\r\n$-1\r\n',
      )
    })
  }

  test('COMMAND LIST FILTERBY PATTERN', { skip: legacy }, async () => {
    const list = async (pattern: string) => {
      connection.write(
        commandFrame('COMMAND', 'LIST', 'FILTERBY', 'PATTERN', pattern),
      )
      const names = await connection.readFrame()
      assert.ok(Array.isArray(names))
      return names.map(String).sort()
    }
    assert.deepStrictEqual(
      await list('cluster|my*'),
      since72.includes(activeProfile)
        ? ['cluster|myid', 'cluster|myshardid']
        : ['cluster|myid'],
    )
    assert.deepStrictEqual(
      await list('client|i*'),
      activeProfile === 'valkey-9.0'
        ? ['client|id', 'client|import-source', 'client|info']
        : ['client|id', 'client|info'],
    )
  })

  test('COMMAND DOCS cluster|myshardid', { skip: legacy }, async () => {
    await expectReply(
      connection,
      ['COMMAND', 'DOCS', 'cluster|myshardid'],
      since72.includes(activeProfile)
        ? '*2\r\n$17\r\ncluster|myshardid\r\n*8\r\n$7\r\nsummary\r\n$31\r\nReturns the shard ID of a node.\r\n$5\r\nsince\r\n$5\r\n7.2.0\r\n$5\r\ngroup\r\n$7\r\ncluster\r\n$10\r\ncomplexity\r\n$4\r\nO(1)\r\n'
        : '*0\r\n',
    )
  })

  test('a script may not call CLUSTER RESET from 7.0', async () => {
    await expectReply(
      connection,
      ['EVAL', "return redis.pcall('cluster', 'reset')", '0'],
      legacy
        ? '-ERR This instance has cluster support disabled\r\n'
        : `-ERR This ${activeProfile === 'valkey-9.0' ? 'Valkey' : 'Redis'} command is not allowed from script\r\n`,
    )
  })
})
