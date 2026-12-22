import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * Which sections INFO prints, and in which order, per profile (#714):
 * `genRedisInfoString` emits them in one fixed order, whatever the order of
 * the arguments. Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
 * and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'
const redis8 = activeProfile === 'redis-8.0'

const DEFAULT_SECTIONS = [
  'Server',
  'Clients',
  'Memory',
  'Persistence',
  ...(redis8 ? ['Threads'] : []),
  'Stats',
  'Replication',
  'CPU',
  'Modules',
  'Errorstats',
  'Cluster',
  'Keyspace',
  ...(redis8 ? ['Keysizes'] : []),
]
const ALL_SECTIONS = DEFAULT_SECTIONS.flatMap(section => {
  if (section !== 'Errorstats') return [section]
  return v7
    ? ['Commandstats', 'Errorstats', 'Latencystats']
    : ['Commandstats', 'Errorstats']
})

describe(`Raw TCP INFO sections (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let connection: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  async function reply(...args: string[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  /** The section titles, without those of the modules in the redis 8.0 image. */
  async function sections(...args: string[]): Promise<string[]> {
    const text = await reply('INFO', ...args)
    return [...text.matchAll(/^# (.+)\r$/gm)]
      .map(match => match[1])
      .filter(title => !title.startsWith('search_'))
  }

  async function field(section: string, name: string): Promise<string> {
    const text = await reply('INFO', section)
    const match = new RegExp(`^${name}:(.*)\r$`, 'm').exec(text)
    assert.ok(match, `no ${name} in ${text}`)
    return match[1]
  }

  test('the default, all and everything selections', async () => {
    assert.deepStrictEqual(await sections(), DEFAULT_SECTIONS)
    assert.deepStrictEqual(await sections('default'), DEFAULT_SECTIONS)
    assert.deepStrictEqual(await sections('all'), ALL_SECTIONS)
    assert.deepStrictEqual(await sections('EVERYTHING'), ALL_SECTIONS)
  })

  test('single sections, known or not to the version', async () => {
    assert.deepStrictEqual(await sections('commandstats'), ['Commandstats'])
    assert.deepStrictEqual(await sections('modules'), ['Modules'])
    const gated: Array<[string, string, boolean]> = [
      ['latencystats', 'Latencystats', v7],
      ['module_list', 'Modules', v7],
      ['threads', 'Threads', redis8],
      ['keysizes', 'Keysizes', redis8],
    ]
    for (const [name, title, known] of gated) {
      if (known) {
        assert.deepStrictEqual(await sections(name), [title], name)
      } else {
        assert.strictEqual(await reply('INFO', name), '$0\r\n\r\n', name)
      }
    }
    for (const name of ['sentinel', 'constructor']) {
      assert.strictEqual(await reply('INFO', name), '$0\r\n\r\n', name)
    }
  })

  test('several sections come once each, in the fixed order', async t => {
    if (!v7) {
      t.skip('Redis 6.2 takes one section')
      return
    }
    assert.deepStrictEqual(
      await sections('memory', 'server', 'MEMORY', 'bogus'),
      ['Server', 'Memory'],
    )
    assert.deepStrictEqual(
      await sections('commandstats', 'default'),
      ALL_SECTIONS.filter(section => section !== 'Latencystats'),
    )
  })

  test('the fields that follow the server and its configuration', async () => {
    assert.strictEqual(
      await reply('CONFIG', 'GET', 'port'),
      await field('server', 'tcp_port').then(
        value => `*2\r\n$4\r\nport\r\n$${value.length}\r\n${value}\r\n`,
      ),
    )
    const pid = await field('server', 'process_id')
    if (testRunner.getBackendName().startsWith('Mock')) {
      assert.strictEqual(await field('server', 'tcp_port'), String(port))
      assert.strictEqual(pid, String(process.pid))
    } else {
      assert.match(pid, /^\d+$/)
    }

    assert.strictEqual(await field('clients', 'maxclients'), '10000')
    assert.strictEqual(await field('memory', 'maxmemory'), '0')
    assert.strictEqual(await field('memory', 'maxmemory_human'), '0B')
    assert.strictEqual(await field('memory', 'maxmemory_policy'), 'noeviction')
  })

  test('connected_clients counts the open connections', async () => {
    const other = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      other.write(commandFrame('PING'))
      await other.readRawFrame()

      // Other clients come and go on a shared server: take both counts in one
      // transaction.
      connection.write(
        Buffer.concat([
          commandFrame('MULTI'),
          commandFrame('INFO', 'clients'),
          commandFrame('CLIENT', 'LIST'),
          commandFrame('EXEC'),
        ]),
      )
      for (const expected of ['+OK\r\n', '+QUEUED\r\n', '+QUEUED\r\n']) {
        const frame = await connection.readRawFrame()
        assert.strictEqual(frame.toString(), expected)
      }
      const exec = (await connection.readRawFrame()).toString()
      const listed = exec.match(/^id=\d+ /gm)?.length ?? 0
      assert.ok(listed >= 2, exec)
      assert.strictEqual(
        /^connected_clients:(\d+)\r$/m.exec(exec)?.[1],
        String(listed),
      )
    } finally {
      other.close()
    }
  })
})
