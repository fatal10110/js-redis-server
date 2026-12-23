import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * CONFIG `protected-mode` (#728), `io-threads` / `io-threads-do-reads` (#648)
 * and `availability-zone`, with its HELLO field (#653), per profile. The real
 * containers are shared and keep CONFIG state: a changed value is put back, and
 * `protected-mode` only ever set to the value it has, as `yes` would lock the
 * other clients out. Moving `port` is in tests/config-set-port.test.ts.
 */
const testRunner = new TestRunner()
const isMock = testRunner.getBackendName().startsWith('Mock')
const v7 = activeProfile !== 'redis-6.2'
const valkey = activeProfile.startsWith('valkey')
const dynamicThreads = activeProfile === 'valkey-9.0'
const zoneInHello = activeProfile === 'valkey-9.0'
const doReads: string | undefined = {
  'redis-6.2': 'no',
  'redis-7.0': 'no',
  'redis-7.2': 'no',
  'redis-7.4': 'no',
  'valkey-8.0': 'yes',
}[activeProfile as string]

const OK = '+OK\r\n'
const BOOLEAN = "argument must be 'yes' or 'no'"

function failed(name: string, value: string, detail: string): string {
  return v7
    ? `-ERR CONFIG SET failed (possibly related to argument '${name}') - ${detail}\r\n`
    : `-ERR Invalid argument '${value}' for CONFIG SET '${name}' - ${detail}\r\n`
}

function unknownParameter(name: string): string {
  return v7
    ? `-ERR Unknown option or number of arguments for CONFIG SET - '${name}'\r\n`
    : `-ERR Unsupported CONFIG parameter: ${name}\r\n`
}

function immutable(name: string): string {
  return v7
    ? failed(name, '', "can't set immutable config")
    : unknownParameter(name)
}

function bulk(text: string): string {
  return `$${Buffer.byteLength(text)}\r\n${text}\r\n`
}

function pair(name: string, value: string): string {
  return `*2\r\n${bulk(name)}${bulk(value)}`
}

describe(`CONFIG network, thread and zone parameters (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  test('protected-mode', async () => {
    // The server's own default is yes; the docker images turn it off.
    const value = isMock ? 'yes' : 'no'
    const get = () => reply('CONFIG', 'GET', 'protected-mode')
    assert.strictEqual(await get(), pair('protected-mode', value))
    assert.strictEqual(
      await reply('CONFIG', 'SET', 'protected-mode', 'maybe'),
      failed('protected-mode', 'maybe', BOOLEAN),
    )
    assert.strictEqual(
      await reply('CONFIG', 'SET', 'protected-mode', value.toUpperCase()),
      OK,
    )
    assert.strictEqual(await get(), pair('protected-mode', value))
  })

  test('CONFIG GET * lists the ones the profile has', async () => {
    const all = await reply('CONFIG', 'GET', '*')
    const listed: Array<[string, boolean]> = [
      ['port', true],
      ['bind', true],
      ['protected-mode', true],
      ['io-threads', true],
      ['io-threads-do-reads', doReads !== undefined],
      ['availability-zone', valkey],
    ]
    for (const [name, expected] of listed) {
      assert.strictEqual(all.includes(`\r\n${bulk(name)}`), expected, name)
    }
  })

  test('io-threads', async () => {
    const get = () => reply('CONFIG', 'GET', 'io-threads')
    const set = (value: string) => reply('CONFIG', 'SET', 'io-threads', value)
    assert.strictEqual(await get(), pair('io-threads', '1'))
    if (!dynamicThreads) {
      for (const value of ['1', '2', '0', 'abc']) {
        assert.strictEqual(await set(value), immutable('io-threads'), value)
      }
      return
    }

    const range = 'argument must be between 1 and 256 inclusive'
    const rows: Array<[string, string]> = [
      ['abc', "argument couldn't be parsed into an integer"],
      ['0', range],
      ['257', range],
    ]
    for (const [value, detail] of rows) {
      assert.strictEqual(
        await set(value),
        failed('io-threads', value, detail),
        value,
      )
    }
    try {
      assert.strictEqual(await set('2'), OK)
      assert.strictEqual(await get(), pair('io-threads', '2'))
    } finally {
      assert.strictEqual(await set('1'), OK)
    }
  })

  test('io-threads-do-reads', async () => {
    const name = 'io-threads-do-reads'
    assert.strictEqual(
      await reply('CONFIG', 'GET', name),
      doReads === undefined ? '*0\r\n' : pair(name, doReads),
    )
    assert.strictEqual(
      await reply('CONFIG', 'SET', name, 'yes'),
      doReads === undefined ? unknownParameter(name) : immutable(name),
    )
    // Only 6.2 has a fixed order: 7.0+ replies in that of a seeded dict.
    if (!v7) {
      assert.strictEqual(
        await reply('CONFIG', 'GET', 'io-threads*'),
        `*4\r\n${bulk(name)}${bulk('no')}${bulk('io-threads')}${bulk('1')}`,
      )
    }
  })

  test('availability-zone, which HELLO reports once it is set', async () => {
    const name = 'availability-zone'
    const set = (value: string) => reply('CONFIG', 'SET', name, value)
    if (!valkey) {
      assert.strictEqual(await reply('CONFIG', 'GET', name), '*0\r\n')
      assert.strictEqual(await set('az1'), unknownParameter(name))
      return
    }

    const modules = `${bulk('modules')}*0\r\n`
    const field = zoneInHello
      ? `${bulk('availability_zone')}${bulk('az1')}`
      : ''
    assert.strictEqual(await reply('CONFIG', 'GET', name), pair(name, ''))
    try {
      assert.strictEqual(await set('az1'), OK)
      assert.strictEqual(await reply('CONFIG', 'GET', name), pair(name, 'az1'))

      const map = await reply('HELLO', '3')
      assert.ok(map.startsWith(zoneInHello ? '%8\r\n' : '%7\r\n'), map)
      assert.ok(map.endsWith(`${modules}${field}`), map)
      const flat = await reply('HELLO', '2')
      assert.ok(flat.startsWith(zoneInHello ? '*16\r\n' : '*14\r\n'), flat)
      assert.ok(flat.endsWith(`${modules}${field}`), flat)
    } finally {
      await reply('HELLO', '2')
      assert.strictEqual(await set(''), OK)
    }
    const unset = await reply('HELLO', '2')
    assert.ok(unset.startsWith('*14\r\n'), unset)
    assert.ok(unset.endsWith(modules), unset)
  })
})
