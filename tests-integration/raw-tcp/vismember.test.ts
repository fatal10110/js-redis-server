import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * VISMEMBER (#853), captured from redis-server 8.0.0, the only profile that has
 * it. That the others do not is in compatibility/vector-set.test.ts.
 */
const testRunner = new TestRunner()

const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const ARITY = "-ERR wrong number of arguments for 'VISMEMBER' command\r\n"

describe(
  `VISMEMBER (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile !== 'redis-8.0' && 'Redis 8.0 only' },
  () => {
    let conn: RawRedisConnection
    let resp3: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      conn = await RawRedisConnection.connect('127.0.0.1', port)
      resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      await reply3('HELLO', '3')
    })

    after(async () => {
      conn?.close()
      resp3?.close()
      await testRunner.cleanup()
    })

    async function exchange(
      on: RawRedisConnection,
      args: string[],
    ): Promise<string> {
      on.write(commandFrame(...args))
      return (await on.readRawFrame()).toString('latin1')
    }
    const reply = (...args: string[]) => exchange(conn, args)
    const reply3 = (...args: string[]) => exchange(resp3, args)

    const fresh = () => `vismember:${randomKey()}`

    /** A new set with element `a`. */
    async function sample(): Promise<string> {
      const key = fresh()
      const add = ['VADD', key, 'VALUES', '2', '1', '0', 'a']
      assert.strictEqual(await reply(...add), ':1\r\n')
      return key
    }

    async function string(): Promise<string> {
      const key = fresh()
      assert.strictEqual(await reply('SET', key, 'x'), '+OK\r\n')
      return key
    }

    test('replies whether the element is in the set, a boolean on RESP3', async () => {
      const key = await sample()
      assert.strictEqual(await reply('VISMEMBER', key, 'a'), ':1\r\n')
      assert.strictEqual(await reply3('vismember', key, 'a'), '#t\r\n')
      // Element names are case-sensitive.
      for (const args of [
        [key, 'A'],
        [key, ''],
        [fresh(), 'a'],
      ]) {
        assert.strictEqual(await reply('VISMEMBER', ...args), ':0\r\n')
        assert.strictEqual(await reply3('VISMEMBER', ...args), '#f\r\n')
      }
    })

    test('a removed element is no member', async () => {
      const key = await sample()
      assert.strictEqual(await reply('VREM', key, 'a'), ':1\r\n')
      assert.strictEqual(await reply('VISMEMBER', key, 'a'), ':0\r\n')
      assert.strictEqual(await reply('EXISTS', key), ':0\r\n')
    })

    test('checks the number of arguments before the type of the key', async () => {
      const key = await string()
      for (const args of [[], [key], [key, 'a', 'b']]) {
        assert.strictEqual(await reply('vismember', ...args), ARITY)
      }
      assert.strictEqual(await reply('VISMEMBER', key, 'a'), WRONG_TYPE)
      assert.strictEqual(await reply3('VISMEMBER', key, 'a'), WRONG_TYPE)
    })

    test('MULTI queues it, whatever its arguments', async () => {
      const key = await sample()
      const other = await string()
      await reply('MULTI')
      for (const args of [[key, 'a'], [other, 'a'], [key]]) {
        assert.strictEqual(await reply('VISMEMBER', ...args), '+QUEUED\r\n')
      }
      assert.strictEqual(
        await reply('EXEC'),
        `*3\r\n:1\r\n${WRONG_TYPE}${ARITY}`,
      )
    })

    test('from a script, a read-only one too', async () => {
      const key = await sample()
      const call = "redis.pcall('VISMEMBER', KEYS[1], ARGV[1])"
      const run = (script: string, target: string, element: string) =>
        reply('EVAL', script, '1', target, element)

      assert.strictEqual(await run(`return ${call}`, key, 'a'), ':1\r\n')
      assert.strictEqual(await run(`return ${call}`, key, 'x'), ':0\r\n')
      assert.strictEqual(
        await run(`return ${call}`, await string(), 'a'),
        WRONG_TYPE,
      )
      assert.strictEqual(
        await reply('EVAL', "return redis.pcall('VISMEMBER')", '0'),
        ARITY,
      )
      assert.strictEqual(
        await reply('EVAL_RO', `return ${call}`, '1', key, 'a'),
        ':1\r\n',
      )

      const type = `return type(${call})`
      assert.strictEqual(await run(type, key, 'a'), '$6\r\nnumber\r\n')
      assert.strictEqual(
        await run(`redis.setresp(3); ${type}`, key, 'a'),
        '$7\r\nboolean\r\n',
      )
      const script = `redis.setresp(3); return ${call}`
      assert.strictEqual(await reply3('EVAL', script, '1', key, 'a'), '#t\r\n')
    })

    test('introspection', async () => {
      const key = fresh()
      assert.strictEqual(
        await reply('COMMAND', 'INFO', 'vismember'),
        '*1\r\n*10\r\n$9\r\nVISMEMBER\r\n:-1\r\n*2\r\n+readonly\r\n+module\r\n' +
          ':1\r\n:1\r\n:1\r\n*0\r\n*0\r\n*1\r\n*6\r\n' +
          '$5\r\nflags\r\n*3\r\n+RW\r\n+access\r\n+update\r\n' +
          '$12\r\nbegin_search\r\n*4\r\n$4\r\ntype\r\n$5\r\nindex\r\n' +
          '$4\r\nspec\r\n*2\r\n$5\r\nindex\r\n:1\r\n' +
          '$9\r\nfind_keys\r\n*4\r\n$4\r\ntype\r\n$5\r\nrange\r\n' +
          '$4\r\nspec\r\n*6\r\n$7\r\nlastkey\r\n:0\r\n$7\r\nkeystep\r\n:1\r\n' +
          '$5\r\nlimit\r\n:0\r\n*0\r\n',
      )
      assert.strictEqual(
        await reply('COMMAND', 'DOCS', 'vismember'),
        '*2\r\n$9\r\nVISMEMBER\r\n*4\r\n$5\r\ngroup\r\n$6\r\nmodule\r\n' +
          '$6\r\nmodule\r\n$9\r\nvectorset\r\n',
      )
      const bulk = `$${key.length}\r\n${key}\r\n`
      assert.strictEqual(
        await reply('COMMAND', 'GETKEYS', 'vismember', key, 'e'),
        `*1\r\n${bulk}`,
      )
      assert.strictEqual(
        await reply('COMMAND', 'GETKEYSANDFLAGS', 'vismember', key, 'e'),
        `*1\r\n*2\r\n${bulk}*3\r\n+RW\r\n+access\r\n+update\r\n`,
      )
    })
  },
)
