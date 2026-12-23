import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRedisMock } from '../src'
import type { CompatibilityProfile } from '../src/core/compatibility'
import { resolveCompatibilityProfile } from '../src/core/compatibility'
import { AclLog, type AclLogEvent } from '../src/state/acl-log'
import { connectLineClient } from './tcp-line-client'

// `ACL LOG RESET`, `acllog-max-len` and the grouping of events: what the
// shared real server of tests-integration/compatibility/acl-log-file.test.ts
// must be spared, or takes a minute there (#343). Probed on redis-server
// 6.2.14, 7.0.15, 7.4.4 (`--acllog-max-len 0` included).

const OK = '+OK\r\n'

describe('ACL LOG of the mock', () => {
  const cleanups: (() => unknown)[] = []

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
  })

  async function start(compatibility?: 'redis-7.2') {
    const mock = await createRedisMock({ compatibility })
    cleanups.push(() => mock.close())
    const connect = async () => {
      const client = await connectLineClient(mock.port)
      cleanups.push(() => client.close())
      return client.send
    }
    return { mock, connect }
  }

  test('RESET empties the log, and the ids go on', async () => {
    const { connect } = await start()
    const send = await connect()
    await send('AUTH', 'one', 'x')
    assert.match(await send('ACL', 'LOG'), /^\*1\r\n.*entry-id\r\n:0\r\n/s)
    assert.strictEqual(await send('ACL', 'LOG', 'ReSet'), OK)
    assert.strictEqual(await send('ACL', 'LOG'), '*0\r\n')
    await send('AUTH', 'two', 'x')
    assert.match(await send('ACL', 'LOG'), /^\*1\r\n.*entry-id\r\n:1\r\n/s)
  })

  test('ACL LOG lists ten entries unless told otherwise', async () => {
    const { connect } = await start()
    const send = await connect()
    for (let i = 0; i < 12; i++) await send('AUTH', `user${i}`, 'x')
    assert.match(await send('ACL', 'LOG'), /^\*10\r\n/)
    assert.match(await send('ACL', 'LOG', '100'), /^\*12\r\n/)
  })

  test('acllog-max-len trims the log as an entry is added', async () => {
    const { connect } = await start()
    const send = await connect()
    for (let i = 0; i < 3; i++) await send('AUTH', `user${i}`, 'x')
    assert.strictEqual(await send('CONFIG', 'SET', 'acllog-max-len', '2'), OK)
    assert.match(await send('ACL', 'LOG'), /^\*3\r\n/)
    await send('AUTH', 'user3', 'x')
    assert.match(await send('ACL', 'LOG'), /^\*2\r\n/)
    assert.match(
      await send('CONFIG', 'SET', 'acllog-max-len', '-1'),
      /argument must be between 0 and 9223372036854775807 inclusive\r\n$/,
    )
  })

  test('mock.reset() forgets the log and its length', async () => {
    const { mock, connect } = await start()
    const send = await connect()
    await send('CONFIG', 'SET', 'acllog-max-len', '1')
    await send('AUTH', 'one', 'x')
    await mock.reset()
    const next = await connect()
    assert.strictEqual(await next('ACL', 'LOG'), '*0\r\n')
    assert.strictEqual(
      await next('CONFIG', 'GET', 'acllog-max-len'),
      '*2\r\n$14\r\nacllog-max-len\r\n$3\r\n128\r\n',
    )
    await next('AUTH', 'two', 'x')
    assert.match(await next('ACL', 'LOG'), /entry-id\r\n:0\r\n/)
  })
})

describe('AclLog', () => {
  const event = (object: string): AclLogEvent => ({
    reason: 'command',
    context: 'toplevel',
    object: Buffer.from(object),
    username: Buffer.from('alice'),
    clientInfo: 'id=1',
  })
  const profile = (
    spec: Parameters<typeof resolveCompatibilityProfile>[0],
  ): CompatibilityProfile => resolveCompatibilityProfile(spec)
  const counts = (log: AclLog) =>
    log.list().map(({ object, count }) => `${object} ${count}`)

  test('groups an event with one like it of the last minute', () => {
    const log = new AclLog(profile('redis-8.0'))
    log.record(event('get'), 1_000)
    log.record(event('set'), 2_000)
    log.record({ ...event('get'), clientInfo: 'id=2' }, 61_000)
    assert.deepStrictEqual(counts(log), ['get 2', 'set 1'])
    const [entry] = log.list()
    assert.strictEqual(entry.clientInfo, 'id=2')
    assert.strictEqual(entry.createdAtMs, 1_000)
    assert.strictEqual(entry.updatedAtMs, 61_000)

    log.record(event('get'), 121_001)
    assert.deepStrictEqual(counts(log), ['get 1', 'get 2', 'set 1'])
  })

  test('searches the ten newest entries only', () => {
    const log = new AclLog(profile('redis-8.0'))
    for (let i = 0; i < 11; i++) log.record(event(`cmd${i}`), 0)
    log.record(event('cmd1'), 0)
    log.record(event('cmd0'), 0)
    assert.deepStrictEqual(counts(log).slice(0, 2), ['cmd0 1', 'cmd1 2'])
    assert.strictEqual(log.list().length, 12)
  })

  test('acllog-max-len 0 still counts on an old entry before 7.4', () => {
    for (const [spec, listed] of [
      ['redis-7.2', ['get 2']],
      ['redis-7.4', []],
      ['valkey-8.0', []],
    ] as const) {
      const log = new AclLog(profile(spec))
      log.record(event('get'), 0)
      log.maxLength = 0n
      log.record(event('get'), 0)
      assert.deepStrictEqual(counts(log), listed)
      log.record(event('set'), 0)
      assert.deepStrictEqual(counts(log), [])
    }
  })
})
