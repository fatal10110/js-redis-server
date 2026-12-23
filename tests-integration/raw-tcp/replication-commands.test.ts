import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * WAIT, WAITAOF, ROLE, REPLICAOF / SLAVEOF and FAILOVER on a standalone server
 * without replicas (#120, #340, #616), and its INFO replication. Checked
 * against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 *
 * REPLICAOF never gets an address it accepts here: that would turn the real
 * server, which other suites share, into a replica.
 */
const testRunner = new TestRunner()

const legacy = activeProfile === 'redis-6.2'
const before72 = legacy || activeProfile === 'redis-7.0'
const valkey = activeProfile.startsWith('valkey')

const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_POSITIVE = '-ERR value is out of range, must be positive\r\n'
const NOT_0_OR_1 = '-ERR value is out of range, value must between 0 and 1\r\n'
const TIMEOUT_NOT_INTEGER = '-ERR timeout is not an integer or out of range\r\n'
const TIMEOUT_NEGATIVE = '-ERR timeout is negative\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NO_REPLICAS = '-ERR FAILOVER requires connected replicas.\r\n'
const BAD_PORT = legacy ? NOT_INTEGER : '-ERR Invalid master port\r\n'

const wrongArity = (name: string) =>
  `-ERR wrong number of arguments for '${name}' command\r\n`

describe(`Raw TCP replication commands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let conn: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await connect()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function expectRows(rows: Array<[string, string]>): Promise<void> {
    for (const [command, expected] of rows) {
      await expectReply(conn, command.split(' '), expected)
    }
  }

  async function text(...args: string[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  test('WAIT counts no replica and checks its arguments', async () => {
    await expectRows([
      ['WAIT 0 0', ':0\r\n'],
      ['WAIT -1 0', ':0\r\n'],
      ['WAIT a b', NOT_INTEGER],
      ['WAIT 9223372036854775808 0', NOT_INTEGER],
      ['WAIT 0 a', TIMEOUT_NOT_INTEGER],
      ['WAIT 0 -1', TIMEOUT_NEGATIVE],
      [
        'WAIT 0 9223372036854775807',
        before72 ? ':0\r\n' : '-ERR timeout is out of range\r\n',
      ],
      ['WAIT 0', wrongArity('wait')],
      ['WAIT 0 0 0', wrongArity('wait')],
    ])
  })

  test('WAIT for a replica waits out its timeout', async () => {
    const start = Date.now()
    await expectReply(conn, ['WAIT', '1', '100'], ':0\r\n')
    assert.ok(Date.now() - start >= 90)
  })

  test('WAIT does not block inside MULTI', async () => {
    await expectRows([
      ['MULTI', '+OK\r\n'],
      ['WAIT 1 0', '+QUEUED\r\n'],
      ['WAIT a 0', '+QUEUED\r\n'],
      ['EXEC', `*2\r\n:0\r\n${NOT_INTEGER}`],
    ])
  })

  test('CLIENT UNBLOCK ends a WAIT', async () => {
    const waiter = await connect()
    waiter.write(commandFrame('CLIENT', 'ID'))
    const id = String(await waiter.readFrame())
    const blocked = new RegExp(`^id=${id} .* flags=b .* cmd=wait`, 'm')

    for (const [reason, expected] of [
      ['TIMEOUT', ':0\r\n'],
      ['ERROR', '-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n'],
    ]) {
      waiter.write(commandFrame('WAIT', '1', '0'))
      const deadline = Date.now() + 5000
      while (!blocked.test(await text('CLIENT', 'LIST'))) {
        assert.ok(Date.now() < deadline, 'WAIT never blocked')
        await delay(10)
      }
      await expectReply(conn, ['CLIENT', 'UNBLOCK', id, reason], ':1\r\n')
      assert.strictEqual((await waiter.readRawFrame()).toString(), expected)
    }
  })

  test('WAITAOF', async () => {
    if (before72) {
      assert.match(
        await text('WAITAOF', '0', '0', '0'),
        /^-ERR unknown command ['`]WAITAOF['`]/,
      )
      return
    }
    await expectRows([
      ['WAITAOF 0 0 0', '*2\r\n:0\r\n:0\r\n'],
      ['WAITAOF 0 1 10', '*2\r\n:0\r\n:0\r\n'],
      [
        'WAITAOF 1 0 0',
        '-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.\r\n',
      ],
      ['WAITAOF 2 a a', NOT_0_OR_1],
      ['WAITAOF -1 0 0', NOT_0_OR_1],
      ['WAITAOF a 0 0', NOT_INTEGER],
      ['WAITAOF 1 -1 a', NOT_POSITIVE],
      ['WAITAOF 0 a 0', NOT_POSITIVE],
      ['WAITAOF 1 0 -1', TIMEOUT_NEGATIVE],
      ['WAITAOF 0 0 a', TIMEOUT_NOT_INTEGER],
      ['WAITAOF 0 0', wrongArity('waitaof')],
      ['MULTI', '+OK\r\n'],
      ['WAITAOF 0 1 0', '+QUEUED\r\n'],
      ['EXEC', '*1\r\n*2\r\n:0\r\n:0\r\n'],
    ])
  })

  test('ROLE is a master without replicas', async () => {
    assert.match(
      await text('ROLE'),
      /^\*3\r\n\$6\r\nmaster\r\n:\d+\r\n\*0\r\n$/,
    )
    await expectReply(conn, ['ROLE', 'x'], wrongArity('role'))
  })

  test('REPLICAOF and SLAVEOF NO ONE, and a bad port', async () => {
    for (const name of ['replicaof', 'slaveof']) {
      await expectRows([
        [`${name} NO ONE`, '+OK\r\n'],
        [`${name} no one`, '+OK\r\n'],
        [`${name} localhost b`, BAD_PORT],
        [`${name} no two`, BAD_PORT],
        [name, wrongArity(name)],
        [`${name} localhost`, wrongArity(name)],
      ])
      // 6.2 takes any integer, and becomes a replica.
      if (!legacy) {
        await expectReply(conn, [name, 'localhost', '65536'], BAD_PORT)
        await expectReply(conn, [name, 'localhost', '-1'], BAD_PORT)
      }
    }
  })

  test('FAILOVER has no replica to go to', async () => {
    await expectRows([
      ['FAILOVER', NO_REPLICAS],
      ['FAILOVER FORCE', NO_REPLICAS],
      ['FAILOVER TIMEOUT 5', NO_REPLICAS],
      ['FAILOVER to localhost 1 force timeout 5', NO_REPLICAS],
      ['FAILOVER ABORT', '-ERR No failover in progress.\r\n'],
      ['FAILOVER TIMEOUT 5 ABORT', SYNTAX],
      ['FAILOVER BOGUS', SYNTAX],
      ['FAILOVER TO localhost', SYNTAX],
      ['FAILOVER TIMEOUT', SYNTAX],
      ['FAILOVER FORCE FORCE', SYNTAX],
      ['FAILOVER TO localhost 1 TO localhost 1', SYNTAX],
      ['FAILOVER TO localhost a', NOT_INTEGER],
      ['FAILOVER TIMEOUT a', NOT_INTEGER],
      [
        'FAILOVER TIMEOUT 0',
        '-ERR FAILOVER timeout must be greater than 0\r\n',
      ],
    ])
  })

  test('from a script', async () => {
    const refused = legacy
      ? '-@user_script: 1: This Redis command is not allowed from scripts\r\n'
      : activeProfile === 'valkey-9.0'
        ? '-ERR This Valkey command is not allowed from script\r\n'
        : '-ERR This Redis command is not allowed from script\r\n'
    const call = (args: string) => ['EVAL', `return redis.pcall(${args})`, '0']

    await expectReply(conn, call("'role'"), refused)
    await expectReply(conn, call("'replicaof', 'no', 'one'"), refused)
    await expectReply(conn, call("'failover'"), refused)
    await expectReply(
      conn,
      call("'wait', '1', '0'"),
      before72 ? refused : ':0\r\n',
    )
    if (!before72) {
      await expectReply(
        conn,
        call("'waitaof', '0', '1', '0'"),
        activeProfile === 'redis-7.2' ? refused : '*2\r\n:0\r\n:0\r\n',
      )
    }
  })

  test('INFO replication', async () => {
    const lines = (await text('INFO', 'replication')).split('\r\n').slice(1, -2)
    const expected = [
      /^# Replication$/,
      /^role:master$/,
      /^connected_slaves:0$/,
      ...(valkey ? [/^replicas_waiting_psync:0$/] : []),
      /^master_failover_state:no-failover$/,
      /^master_replid:[0-9a-f]{40}$/,
      /^master_replid2:[0-9a-f]{40}$/,
      /^master_repl_offset:\d+$/,
      /^second_repl_offset:-?\d+$/,
      /^repl_backlog_active:[01]$/,
      valkey ? /^repl_backlog_size:10485760$/ : /^repl_backlog_size:1048576$/,
      /^repl_backlog_first_byte_offset:\d+$/,
      /^repl_backlog_histlen:\d+$/,
    ]
    assert.strictEqual(lines.length, expected.length, lines.join('\n'))
    expected.forEach((line, i) => assert.match(lines[i], line))
  })
})
