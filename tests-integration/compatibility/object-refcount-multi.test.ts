import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * OBJECT REFCOUNT inside MULTI (#875): the queue of an EXEC still holds the
 * argument a command stored, so its value has a second reference until the
 * EXEC ends.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0, so the
 * file runs unchanged against a real server of every profile.
 */
const testRunner = new TestRunner()
const profile = activeProfile

/** Valkey 8.1+ embeds the key in the value's object, and shares none. */
const embedsKey = profile === 'valkey-9.0'
const SHARED = embedsKey ? 1 : 2147483647
/** Where the object is made anew for another key or a first deadline. */
const REMADE = embedsKey ? 1 : 2

const LATER = String(Math.floor(Date.now() / 1000) + 1000)

/** `k`, `k2` and `long` stand for fresh keys, `empty` for no bytes. */
type Case = [commands: string, refcount: number]

describe(`OBJECT REFCOUNT in MULTI (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  /**
   * Runs `commands` (`;` between them) and OBJECT REFCOUNT of `key` in one
   * transaction, after `setup` outside it.
   */
  async function refcount(
    commands: string,
    { setup = '', key = 'k' } = {},
  ): Promise<number> {
    const run = randomKey()
    const names: Record<string, string> = {
      k: run,
      k2: `${run}2`,
      long: run.padEnd(60, 'x'),
      empty: '',
    }
    const split = (list: string) =>
      list
        .split(';')
        .filter(Boolean)
        .map(command =>
          command
            .trim()
            .split(' ')
            .map(arg => names[arg] ?? arg),
        )

    for (const command of split(setup)) {
      const reply = await send(...command)
      assert.ok(!reply.startsWith('-'), reply)
    }
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    for (const command of split(`${commands};OBJECT REFCOUNT ${key}`)) {
      assert.strictEqual(await send(...command), '+QUEUED\r\n')
    }
    const reply = await send('EXEC')
    const match = /:(\d+)\r\n$/.exec(reply)
    assert.ok(match && !reply.includes('\r\n-'), `${commands}: ${reply}`)
    return Number(match[1])
  }

  async function expectAll(cases: Case[], options = {}): Promise<void> {
    for (const [commands, expected] of cases) {
      assert.strictEqual(await refcount(commands, options), expected, commands)
    }
  }

  test('a stored argument has the reference of the queue too', async () => {
    await expectAll([
      ['SET k v', 2],
      [`SET k ${'x'.repeat(80)}`, 2],
      ['SET k 12345', 2],
      ['SET k v EX 100', 2],
      [`SET k v EXAT ${LATER}`, 2],
      ['SET k v;SET k w KEEPTTL', 2],
      ['SET k v;SET k w NX', 2],
      ['SETNX k v', 2],
      ['SETEX k 100 v', 2],
      ['PSETEX k 100000 v', 2],
      ['GETSET k v', 2],
      ['MSET k v k2 w', 2],
      ['MSET k v k w', 2],
      ['MSETNX k v k2 w', 2],
      ['APPEND k v', 2],
      ['INCRBYFLOAT k 1.5', 2],
    ])
    assert.strictEqual(await refcount('SET k w', { setup: 'SET k v' }), 2)
  })

  test('a value of its own has one reference', async () => {
    await expectAll([
      ['SET k v;APPEND k w', 1],
      ['SET k v;SETRANGE k 0 w', 1],
      ['SET k v;SETBIT k 1 1', 1],
      ['SET k 20000;INCR k', 1],
      ['SET k2 v;COPY k2 k', 1],
      ['SET k v;DEL k;RPUSH k v', 1],
      ['PFADD k v', 1],
      ['SET k2 v;BITOP NOT k k2', 1],
    ])
    assert.strictEqual(await refcount('SET k v;COPY k k2'), 2)
    assert.strictEqual(await refcount('SET k v;SETRANGE k 0 empty'), 2)
  })

  test('only a write of the same transaction counts', async () => {
    await expectAll(
      [
        ['GET k', 1],
        ['SET k w NX', 1],
        ['SETNX k w', 1],
        ['MSETNX k w k2 w', 1],
      ],
      { setup: 'SET k v' },
    )
    const setup = 'MULTI;SET k v;EXEC'
    assert.strictEqual(await refcount('GET k', { setup }), 1)

    const key = randomKey()
    await send('MULTI')
    await send('SET', key, 'v')
    await send('OBJECT', 'REFCOUNT', key)
    assert.strictEqual(await send('EXEC'), '*2\r\n+OK\r\n:2\r\n')
    assert.strictEqual(await send('OBJECT', 'REFCOUNT', key), ':1\r\n')
  })

  test('a shared integer', async () => {
    assert.strictEqual(await refcount('SET k 10'), embedsKey ? 2 : SHARED)
    assert.strictEqual(await refcount('MSET k 10'), embedsKey ? 2 : SHARED)
    assert.strictEqual(await refcount('SET k 10;INCR k'), SHARED)
  })

  test('a value that moves to another key', async () => {
    const key = 'k2'
    assert.strictEqual(await refcount('SET k v;RENAME k k2', { key }), REMADE)
    assert.strictEqual(await refcount('SET k v;RENAMENX k k2', { key }), REMADE)
    assert.strictEqual(
      await refcount('SET k v;RENAME k k2;RENAME k2 k'),
      REMADE,
    )
    assert.strictEqual(await refcount('SET k v;MOVE k 1;SELECT 1'), REMADE)
    await send('SELECT', '0')
  })

  test('a value that gets a deadline', async () => {
    await expectAll([
      ['SET k v;EXPIRE k 100', REMADE],
      ['SET k 12345;EXPIRE k 100', REMADE],
      ['SET k v;EXPIRE k 100;PERSIST k', REMADE],
      ['SET k v;GETEX k EX 100', REMADE],
      // The object has room for a deadline once the key had one.
      ['SET k v EX 100;EXPIRE k 200', 2],
      ['SET k v EX 100;PERSIST k;EXPIRE k 100', 2],
      ['SET k v EX 100;SET k w;EXPIRE k 100', 2],
    ])
    // So has the object of a long key, by the size it is allocated in.
    const key = 'long'
    assert.strictEqual(await refcount('SET long v;EXPIRE long 9', { key }), 2)
  })

  test('scripts', async () => {
    const refcountOf = `return redis.call('OBJECT','REFCOUNT',KEYS[1])`
    const inScript = async (...queued: string[][]) => {
      await send('MULTI')
      for (const command of queued) await send(...command)
      return send('EXEC')
    }
    const key = randomKey()
    // The queue holds the script's arguments, not the ones of its commands.
    const write = `redis.call('SET',KEYS[1],ARGV[1]) ${refcountOf}`
    assert.strictEqual(
      await inScript(
        ['EVAL', write, '1', key, 'v'],
        ['OBJECT', 'REFCOUNT', key],
      ),
      '*2\r\n:1\r\n:1\r\n',
    )
    assert.strictEqual(
      await inScript(['SET', key, 'v'], ['EVAL', refcountOf, '1', key]),
      '*2\r\n+OK\r\n:2\r\n',
    )
  })
})
