import assert from 'node:assert'
import { connect } from 'node:net'
import { once } from 'node:events'
import { describe, test } from 'node:test'
import { parseArgs } from '../src/cli'
import {
  createRedisMock,
  createRedisServer,
  type CreateRedisMockOptions,
} from '../src/mock'
import { commandFrame } from './shared-test-helpers'

/**
 * The startup value of Valkey's `availability-zone` (#653). HELLO's field was
 * probed on valkey-server 8.0.0 (none), 8.1.0 and 9.0.0 started with
 * `--availability-zone az1`.
 */
describe('availabilityZone option', () => {
  const FIELD = '$17\r\navailability_zone\r\n$3\r\naz1\r\n'

  async function ask(port: number, ...args: string[]): Promise<string> {
    const socket = connect(port, '127.0.0.1')
    try {
      await once(socket, 'connect')
      socket.write(commandFrame(...args))
      const [chunk] = await once(socket, 'data')
      return chunk.toString()
    } finally {
      socket.destroy()
    }
  }

  test('HELLO reports it from Valkey 8.1', async t => {
    const rows = [
      ['8.0.0', false],
      ['8.1.0', true],
      ['9.0.0', true],
    ] as const
    for (const [version, reported] of rows) {
      const mock = await createRedisMock({
        compatibility: { flavor: 'valkey', version },
        availabilityZone: 'az1',
      })
      t.after(() => mock.close())
      const hello = await ask(mock.port, 'HELLO', '3')
      assert.strictEqual(hello.endsWith(FIELD), reported, version)
    }
  })

  test('reset() returns to it', async t => {
    const mock = await createRedisMock({
      compatibility: 'valkey-9.0',
      availabilityZone: 'az1',
    })
    t.after(() => mock.close())
    await ask(mock.port, 'CONFIG', 'SET', 'availability-zone', '')
    const unset = await ask(mock.port, 'HELLO', '3')
    assert.ok(!unset.includes('availability_zone'))
    await mock.reset()
    assert.ok((await ask(mock.port, 'HELLO', '3')).endsWith(FIELD))
  })

  test('every node of a cluster gets it', async t => {
    const options: CreateRedisMockOptions = {
      cluster: { masters: 2 },
      compatibility: 'valkey-9.0',
      availabilityZone: 'az1',
    }
    const mock = await createRedisMock(options)
    t.after(() => mock.close())
    for (const { port } of mock.addresses()) {
      assert.ok((await ask(port, 'HELLO', '3')).endsWith(FIELD))
    }
  })

  test('a profile without the parameter refuses it, as its server would', async () => {
    await assert.rejects(
      createRedisServer({
        compatibility: 'redis-8.0',
        availabilityZone: 'az1',
      }),
      { message: 'redis 8.0.0 has no availability-zone (Valkey 8.0+)' },
    )
  })

  test('--availability-zone sets it', () => {
    const args = ['--availability-zone', 'az1']
    assert.strictEqual(parseArgs(args).availabilityZone, 'az1')
    assert.throws(
      () => parseArgs(['--availability-zone']),
      /Missing value for --availability-zone/,
    )
  })
})
