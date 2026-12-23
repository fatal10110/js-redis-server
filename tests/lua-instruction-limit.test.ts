import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRedisMock, createRedisServer } from '../src'
import { connectLineClient } from './tcp-line-client'

// The `luaInstructionLimit` option (#725, #698): mock-only, as a real server
// never ends a slow script by itself.

const KILLED = /^-ERR .*Script killed by fuel limit/
const loop = (rounds: number) =>
  `local t=0 for i=1,${rounds} do t=t+i end return t`

describe('luaInstructionLimit option', () => {
  const cleanups: (() => unknown)[] = []

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
  })

  async function evalOn(port: number, script: string): Promise<string> {
    const client = await connectLineClient(port)
    try {
      return await client.send('EVAL', script, '0')
    } finally {
      client.close()
    }
  }

  test('the default runs ten million rounds, and still ends a script that never does', async () => {
    const mock = await createRedisMock()
    cleanups.push(() => mock.close())

    assert.strictEqual(
      await evalOn(mock.port, loop(10_000_000)),
      ':50000005000000\r\n',
    )
    assert.match(await evalOn(mock.port, 'while true do end'), KILLED)
  })

  test('a smaller limit ends a script sooner', async () => {
    const server = await createRedisServer({ luaInstructionLimit: 100_000 })
    cleanups.push(() => server.close())

    assert.strictEqual(await evalOn(server.port, loop(1000)), ':500500\r\n')
    assert.match(await evalOn(server.port, loop(1_000_000)), KILLED)
  })

  test('every node of a cluster gets it', async () => {
    const mock = await createRedisMock({
      cluster: { masters: 2 },
      luaInstructionLimit: 100_000,
    })
    cleanups.push(() => mock.close())

    for (const { port } of mock.addresses()) {
      assert.match(await evalOn(port, loop(1_000_000)), KILLED)
    }
  })

  test('refuses what the engine cannot count to', async () => {
    for (const luaInstructionLimit of [0, -1, 1.5, NaN, 2 ** 32]) {
      await assert.rejects(
        createRedisServer({ luaInstructionLimit }),
        /Invalid luaInstructionLimit/,
        String(luaInstructionLimit),
      )
    }
  })
})
