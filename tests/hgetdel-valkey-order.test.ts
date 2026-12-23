import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
  type CompatibilitySpec,
} from '../src/internal'

const COUNT_ERROR =
  '-ERR numfields should be greater than 0 and match the provided number of fields\r\n'
const INTEGER_ERROR = '-ERR value is not an integer or out of range\r\n'
const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

async function createRunner(compatibility: CompatibilitySpec) {
  const server = new RedisServerState({ compatibility })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const session = new ClientSession({ server, executor })
  const run = async (command: string): Promise<string> => {
    const [name, ...args] = command.split(' ')
    const result = await session.execute(
      name,
      args.map(arg => Buffer.from(arg)),
    )
    return encodeRedisValue(result.value, { version: 2 }).toString('latin1')
  }
  await run('SET s x')
  await run('HSET h a 1 b 2')
  return run
}

/**
 * Valkey has HGETDEL from 9.1.0, newer than every preset, so no integration
 * test reaches it. Replies probed on valkey-server 9.1.0 and redis-server
 * 8.0.0 (#868).
 */
describe('HGETDEL argument order', () => {
  test('Valkey 9.1.0 checks the count before the type, and no keyword', async () => {
    const run = await createRunner({ flavor: 'valkey', version: '9.1.0' })
    for (const [command, reply] of [
      ['HGETDEL s FIELDS 2 a', COUNT_ERROR],
      ['HGETDEL s FIELDS 0 a', COUNT_ERROR],
      ['HGETDEL s FIELDS -1 a', COUNT_ERROR],
      ['HGETDEL s FIELDS 01 a', INTEGER_ERROR],
      ['HGETDEL s FIELDS x a', INTEGER_ERROR],
      ['HGETDEL s FIELDS 1 a', WRONG_TYPE],
      ['HGETDEL s FOO 1 a', WRONG_TYPE],
      ['HGETDEL none FIELDS 2 a', COUNT_ERROR],
      ['HGETDEL none FIELDS 1 a', '*1\r\n$-1\r\n'],
      ['HGETDEL h FIELDS 2 a', COUNT_ERROR],
      ['HGETDEL h FOO 1 a', '*1\r\n$1\r\n1\r\n'],
      [
        'HGETDEL h FIELDS 1',
        "-ERR wrong number of arguments for 'hgetdel' command\r\n",
      ],
    ]) {
      assert.strictEqual(await run(command), reply, command)
    }
  })

  test('Redis checks the type before the count and the keyword', async () => {
    const run = await createRunner('redis-8.0')
    for (const command of [
      'HGETDEL s FIELDS 2 a',
      'HGETDEL s FIELDS 01 a',
      'HGETDEL s FOO 1 a',
    ]) {
      assert.strictEqual(await run(command), WRONG_TYPE, command)
    }
  })
})
