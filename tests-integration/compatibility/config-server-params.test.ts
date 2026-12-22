import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * CONFIG GET / SET of `port`, `bind`, `appendfsync` and `cluster-enabled`, and
 * COMMAND LIST FILTERBY ACLCAT, per profile (#714). The real containers are
 * shared and keep CONFIG state: nothing here changes a value for good.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'

function failed(name: string, value: string, detail: string): string {
  return v7
    ? `-ERR CONFIG SET failed (possibly related to argument '${name}') - ${detail}\r\n`
    : `-ERR Invalid argument '${value}' for CONFIG SET '${name}' - ${detail}\r\n`
}

describe(`CONFIG server parameters and COMMAND LIST ACLCAT (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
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

  /** The bulk strings of a RESP2 array of them (none of ours has a CRLF). */
  async function strings(...args: string[]): Promise<string[]> {
    const text = await reply(...args)
    assert.match(text, /^\*\d+\r\n/)
    return [...text.matchAll(/^\$\d+\r\n(.*)\r$/gm)].map(match => match[1])
  }

  test('CONFIG GET knows them', async () => {
    assert.deepStrictEqual(await strings('CONFIG', 'GET', 'appendfsync'), [
      'appendfsync',
      'everysec',
    ])
    assert.deepStrictEqual(await strings('CONFIG', 'GET', 'cluster-enabled'), [
      'cluster-enabled',
      'no',
    ])
    assert.match((await strings('CONFIG', 'GET', 'port'))[1], /^\d+$/)
    const bind = await strings('CONFIG', 'GET', 'bind')
    if (testRunner.getBackendName().startsWith('Mock')) {
      // The mock listens on loopback only, unless told otherwise.
      assert.deepStrictEqual(bind, ['bind', '127.0.0.1'])
    } else {
      assert.deepStrictEqual(bind, ['bind', v7 ? '* -::*' : ''])
    }
  })

  test('CONFIG SET validates them', async () => {
    const fsyncDetail = `${v7 ? 'argument(s)' : 'argument'} must be one of the following: everysec, always, no`
    const rows: Array<[string, string, string]> = [
      [
        'port',
        'abc',
        failed('port', 'abc', "argument couldn't be parsed into an integer"),
      ],
      [
        'port',
        '65536',
        failed(
          'port',
          '65536',
          'argument must be between 0 and 65535 inclusive',
        ),
      ],
      // An address of no local interface: a real server cannot bind it either.
      [
        'bind',
        '192.0.2.1',
        v7
          ? failed('bind', '', 'Failed to bind to specified addresses.')
          : '-ERR Failed to bind to specified addresses.\r\n',
      ],
      ['appendfsync', 'bogus', failed('appendfsync', 'bogus', fsyncDetail)],
      ['appendfsync', 'EVERYSEC', '+OK\r\n'],
      [
        'cluster-enabled',
        'yes',
        v7
          ? failed('cluster-enabled', '', "can't set immutable config")
          : '-ERR Unsupported CONFIG parameter: cluster-enabled\r\n',
      ],
    ]
    for (const [name, value, expected] of rows) {
      assert.strictEqual(
        await reply('CONFIG', 'SET', name, value),
        expected,
        `${name} ${value}`,
      )
    }

    const [, port] = await strings('CONFIG', 'GET', 'port')
    assert.strictEqual(await reply('CONFIG', 'SET', 'port', port), '+OK\r\n')
  })

  test('COMMAND LIST FILTERBY ACLCAT', async t => {
    if (!v7) {
      t.skip('Redis 6.2 has no COMMAND LIST')
      return
    }
    const byCategory = (category: string) =>
      strings('COMMAND', 'LIST', 'FILTERBY', 'ACLCAT', category)

    const names = await byCategory('HyperLogLog')
    for (const name of ['pfadd', 'pfcount', 'pfmerge']) {
      assert.ok(names.includes(name), name)
    }
    assert.ok(names.every(name => name.startsWith('pf')))

    // Subcommands are filtered by their own categories.
    const connectionNames = await byCategory('connection')
    assert.ok(connectionNames.includes('client|list'))
    assert.ok(!connectionNames.includes('get'))

    for (const none of ['bogus', '@read', '']) {
      assert.deepStrictEqual(await byCategory(none), [], none)
    }
    assert.strictEqual(
      await reply('COMMAND', 'LIST', 'FILTERBY', 'ACLCAT'),
      '-ERR syntax error\r\n',
    )
    assert.strictEqual(
      await reply('COMMAND', 'LIST', 'FILTERBY', 'bogus', 'read'),
      '-ERR syntax error\r\n',
    )
  })
})
