import assert from 'node:assert'
import { after, afterEach, before, beforeEach, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import {
  activeProfile,
  commandFrame,
  eventually,
  randomKey,
  scriptCallRejection,
} from '../utils'
import { expectReply, send } from './helpers'
import { RawRedisConnection, respText } from './raw-connection'

/**
 * `min-replicas-to-write` on a standalone server without replicas (#978): it
 * refuses every write, byte for byte as redis-server 6.2.14, 7.0.15, 7.2.4,
 * 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0. The settings are the server's,
 * so every test puts the defaults back.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const from70 = { skip: legacy && 'From Redis 7.0' }
const reexecutesOnWake = !legacy && activeProfile !== 'redis-7.0'

const OK = '+OK\r\n'
const QUEUED = '+QUEUED\r\n'
const REASON = 'NOREPLICAS Not enough good replicas to write.'
const NOREPLICAS = `-${REASON}\r\n`
const EXECABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'
const EXECABORT_NOREPLICAS = `-EXECABORT Transaction discarded because of: ${REASON}\r\n`

describe(`Raw TCP min-replicas-to-write (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  const key = `min-replicas:${randomKey()}`
  let port: number
  let conn: RawRedisConnection
  let admin: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(() => testRunner.cleanup())

  beforeEach(async () => {
    admin = await connect()
    conn = await connect()
  })

  afterEach(async () => {
    await configSet('min-replicas-to-write', '0')
    await configSet('min-replicas-max-lag', '10')
    await expectReply(admin, ['CLIENT', 'UNPAUSE'], OK)
    await send(admin, ['DEL', key, `${key}:list`])
    for (const connection of connections.splice(0)) connection.close()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function configSet(name: string, value: string): Promise<void> {
    await expectReply(admin, ['CONFIG', 'SET', name, value], OK)
  }

  const requireReplica = () => configSet('min-replicas-to-write', '1')

  /** The pairs CONFIG GET answers, whose order is not defined. */
  async function configGet(pattern: string): Promise<Record<string, string>> {
    conn.write(commandFrame('CONFIG', 'GET', pattern))
    const flat = (await conn.readFrame()) as unknown[]
    assert.strictEqual(flat.length % 2, 0)
    const pairs: Record<string, string> = {}
    for (let i = 0; i < flat.length; i += 2) {
      pairs[respText(flat[i])] = respText(flat[i + 1])
    }
    return pairs
  }

  async function infoReplication(): Promise<string[]> {
    conn.write(commandFrame('INFO', 'replication'))
    return respText(await conn.readFrame()).split('\r\n')
  }

  /** Waits until CLIENT LIST shows `field` for the connection. */
  async function untilListed(id: string, field: string): Promise<void> {
    await eventually(async () => {
      admin.write(commandFrame('CLIENT', 'LIST', 'ID', id))
      assert.match(respText(await admin.readFrame()), new RegExp(` ${field} `))
    })
  }

  async function clientId(connection: RawRedisConnection): Promise<string> {
    connection.write(commandFrame('CLIENT', 'ID'))
    return String(await connection.readFrame())
  }

  test('CONFIG knows both settings under both names', async () => {
    assert.deepStrictEqual(await configGet('min-replicas-*'), {
      'min-replicas-to-write': '0',
      'min-replicas-max-lag': '10',
    })
    await configSet('min-slaves-to-write', '2')
    await configSet('min-slaves-max-lag', '3')
    assert.deepStrictEqual(await configGet('min-*'), {
      'min-replicas-to-write': '2',
      'min-replicas-max-lag': '3',
      'min-slaves-to-write': '2',
      'min-slaves-max-lag': '3',
    })
    assert.deepStrictEqual(await configGet('min-slaves-to-write'), {
      'min-slaves-to-write': '2',
    })
    await configSet('min-replicas-to-write', '2147483647')
  })

  test('CONFIG SET refuses a value that is no int from 0 up', async () => {
    const refused = (name: string, value: string, detail: string) =>
      expectReply(
        conn,
        ['CONFIG', 'SET', name, value],
        legacy
          ? `-ERR Invalid argument '${value}' for CONFIG SET '${name}' - ${detail}\r\n`
          : `-ERR CONFIG SET failed (possibly related to argument '${name}') - ${detail}\r\n`,
      )
    const range = 'argument must be between 0 and 2147483647 inclusive'
    const integer = "argument couldn't be parsed into an integer"
    for (const name of [
      'min-replicas-to-write',
      'min-replicas-max-lag',
      'min-slaves-to-write',
      'min-slaves-max-lag',
    ]) {
      await refused(name, '-1', range)
      await refused(name, '2147483648', range)
      await refused(name, 'abc', integer)
      await refused(name, '1.5', integer)
    }
  })

  test('refuses writes and nothing else', async () => {
    const list = `${key}:list`
    await expectReply(conn, ['SET', key, 'v'], OK)
    await requireReplica()

    const writes = [
      ['SET', key, 'x'],
      ['DEL', key],
      ['EXPIRE', key, '100'],
      ['GETEX', key],
      ['XADD', list, '*', 'f', 'v'],
      ['LPUSH', list, 'a'],
      ['BLPOP', list, '0'],
      ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', list, '>'],
      ['MOVE', key, '1'],
      ['SWAPDB', '0', '1'],
      ['SORT', list],
      ['BITFIELD', key, 'GET', 'u8', '0'],
      ['GEORADIUS', list, '0', '0', '1', 'm'],
      ['FLUSHALL', 'BAD'],
      // Before the command looks at its options.
      ['SET', key, 'x', 'BADOPT'],
      ...(legacy ? [] : [['FUNCTION', 'DELETE', key]]),
    ]
    for (const write of writes) await expectReply(conn, write, NOREPLICAS)

    await expectReply(conn, ['GET', key], '$1\r\nv\r\n')
    await expectReply(conn, ['TTL', key], ':-1\r\n')
    await expectReply(conn, ['EXISTS', list], ':0\r\n')
    await expectReply(conn, ['PFCOUNT', list], ':0\r\n')
    await expectReply(conn, ['PUBLISH', list, 'm'], ':0\r\n')
    await expectReply(conn, ['XREAD', 'STREAMS', list, '0'], '*-1\r\n')
    await expectReply(conn, ['WAIT', '0', '1'], ':0\r\n')
    await expectReply(
      conn,
      ['SCRIPT', 'LOAD', 'return 1'],
      '$40\r\ne0e1f9fabfc9d4800c877a703b823ac0578ff8db\r\n',
    )
  })

  test('takes effect at once, and not without a maximum lag', async () => {
    await requireReplica()
    await expectReply(conn, ['SET', key, 'v'], NOREPLICAS)
    await configSet('min-replicas-max-lag', '0')
    await expectReply(conn, ['SET', key, 'v'], OK)
    await configSet('min-replicas-max-lag', '1')
    await expectReply(conn, ['SET', key, 'v'], NOREPLICAS)
    await configSet('min-replicas-to-write', '0')
    await expectReply(conn, ['SET', key, 'v'], OK)
  })

  test('INFO counts the good replicas while the check is on', async () => {
    const count = 'min_slaves_good_slaves:0'
    assert.ok(!(await infoReplication()).includes(count))
    await requireReplica()
    const lines = await infoReplication()
    assert.strictEqual(
      lines.indexOf(count),
      lines.indexOf('connected_slaves:0') + 1,
    )
    await configSet('min-replicas-max-lag', '0')
    assert.ok(!(await infoReplication()).includes(count))
  })

  test('comes after the lookup, the arity and the ACL', async () => {
    const user = `min-replicas-${randomKey()}`
    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'on', 'nopass', '~other', '+@all'],
      OK,
    )
    try {
      await requireReplica()
      await expectReply(
        conn,
        ['SET', key],
        "-ERR wrong number of arguments for 'set' command\r\n",
      )
      await expectReply(conn, ['AUTH', user, 'any'], OK)
      conn.write(commandFrame('SET', key, 'v'))
      assert.match((await conn.readRawFrame()).toString(), /^-NOPERM /)
      await expectReply(conn, ['SET', 'other', 'v'], NOREPLICAS)
    } finally {
      await send(admin, ['ACL', 'DELUSER', user])
    }
  })

  test('comes before the refusal of a subscribed connection', async () => {
    await requireReplica()
    await send(conn, ['SUBSCRIBE', key])
    await expectReply(conn, ['SET', key, 'v'], NOREPLICAS)
  })

  test('a write refused in MULTI aborts the transaction', async () => {
    await requireReplica()
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['SET', key, 'v'], NOREPLICAS)
    await expectReply(conn, ['EXEC'], EXECABORT)
    await expectReply(conn, ['EXISTS', key], ':0\r\n')
  })

  test('EXEC is refused when its queue has a write', async () => {
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['GET', key], QUEUED)
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await requireReplica()
    await expectReply(conn, ['EXEC'], EXECABORT_NOREPLICAS)
    await expectReply(conn, ['EXEC'], '-ERR EXEC without MULTI\r\n')
    await expectReply(conn, ['EXISTS', key], ':0\r\n')

    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['GET', key], QUEUED)
    await expectReply(conn, ['EXEC'], '*1\r\n$-1\r\n')
  })

  test('EXEC of an aborted transaction with a write', async () => {
    // Valkey 8.0 and later drop the queue when they refuse a command.
    const emptied = activeProfile.startsWith('valkey')
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await send(conn, ['NOSUCHCOMMAND'])
    await requireReplica()
    await expectReply(
      conn,
      ['EXEC'],
      emptied ? EXECABORT : EXECABORT_NOREPLICAS,
    )

    // No write is queued after a refused command.
    await configSet('min-replicas-to-write', '0')
    await expectReply(conn, ['MULTI'], OK)
    await send(conn, ['NOSUCHCOMMAND'])
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await requireReplica()
    await expectReply(conn, ['EXEC'], EXECABORT)
  })

  test('EXEC after a watched key changed', async () => {
    const changeAfter = async (...queue: string[][]) => {
      await configSet('min-replicas-to-write', '0')
      await expectReply(conn, ['WATCH', key], OK)
      await expectReply(conn, ['MULTI'], OK)
      for (const command of queue) await expectReply(conn, command, QUEUED)
      await expectReply(admin, ['SET', key, randomKey()], OK)
    }
    const emptied = activeProfile.startsWith('valkey')

    await changeAfter(['SET', key, 'v'])
    await requireReplica()
    await expectReply(
      conn,
      ['EXEC'],
      emptied ? '*-1\r\n' : EXECABORT_NOREPLICAS,
    )

    // From 7.0 nothing is queued once the key changed.
    await changeAfter()
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await requireReplica()
    await expectReply(conn, ['EXEC'], legacy ? EXECABORT_NOREPLICAS : '*-1\r\n')
  })

  test('EXEC runs a queue that turns the check on itself', async () => {
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(
      conn,
      ['CONFIG', 'SET', 'min-replicas-to-write', '1'],
      QUEUED,
    )
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('set', KEYS[1], 'x')", '1', key],
      QUEUED,
    )
    await expectReply(
      conn,
      ['EXEC'],
      `*3\r\n+OK\r\n+OK\r\n${legacy ? '-@user_script: 1: ' : ''}${NOREPLICAS}`,
    )
    await expectReply(conn, ['GET', key], '$1\r\nv\r\n')
  })

  test('a script without flags runs until it writes', async () => {
    await requireReplica()
    await expectReply(
      conn,
      ['EVAL', "return redis.call('exists', KEYS[1])", '1', key],
      ':0\r\n',
    )
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('set', KEYS[1], 'v')", '1', key],
      legacy ? `-@user_script: 1: ${NOREPLICAS}` : NOREPLICAS,
    )
    const script = "return redis.call('set', KEYS[1], 'v')"
    await expectReply(
      conn,
      ['EVAL', script, '1', key],
      `-${scriptCallRejection(script, legacy ? `-${REASON}` : REASON)}\r\n`,
    )
    await expectReply(conn, ['EXISTS', key], ':0\r\n')
  })

  test('the error a script reads keeps its line end on 6.2', async () => {
    await requireReplica()
    const text = legacy ? `@user_script: 1: -${REASON}\r\n` : REASON
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('set', KEYS[1], 'v').err", '1', key],
      `$${text.length}\r\n${text}\r\n`,
    )
  })

  test('a read-only script names its own reason', from70, async () => {
    await requireReplica()
    const script = "return redis.call('set', KEYS[1], 'v')"
    await expectReply(
      conn,
      ['EVAL_RO', script, '1', key],
      `-${scriptCallRejection(script, 'ERR Write commands are not allowed from read-only scripts.')}\r\n`,
    )
  })

  test('a script or function that may write is refused', from70, async () => {
    const id = randomKey().replace(/[^a-z0-9]/gi, '')
    const load = [
      `#!lua name=lib${id}`,
      `redis.register_function('w${id}', function() return 1 end)`,
      `redis.register_function{function_name='r${id}',`,
      `callback=function() return 2 end, flags={'no-writes'}}`,
    ].join('\n')
    await expectReply(
      admin,
      ['FUNCTION', 'LOAD', load],
      `$${id.length + 3}\r\nlib${id}\r\n`,
    )
    try {
      const mayWrite = `#!lua\nreturn '${id}'`
      await requireReplica()
      await expectReply(conn, ['EVAL', mayWrite, '0'], NOREPLICAS)
      await expectReply(conn, ['EVAL_RO', mayWrite, '0'], NOREPLICAS)
      await expectReply(conn, ['FCALL', `w${id}`, '0'], NOREPLICAS)
      await expectReply(conn, ['FCALL_RO', `w${id}`, '0'], NOREPLICAS)
      await expectReply(conn, ['MULTI'], OK)
      await expectReply(conn, ['EVAL', mayWrite, '0'], NOREPLICAS)
      await expectReply(conn, ['EXEC'], EXECABORT)
      // Refused before it was compiled, so it is not cached.
      const sha = scriptCallRejection(mayWrite, '').match(/[0-9a-f]{40}/)![0]
      await expectReply(conn, ['SCRIPT', 'EXISTS', sha], '*1\r\n:0\r\n')

      await expectReply(
        conn,
        ['EVAL', '#!lua flags=no-writes\nreturn 1', '0'],
        ':1\r\n',
      )
      await expectReply(conn, ['FCALL', `r${id}`, '0'], ':2\r\n')

      // Queued before the check was on: it makes the queue a writing one.
      await configSet('min-replicas-to-write', '0')
      await expectReply(conn, ['MULTI'], OK)
      await expectReply(conn, ['EVAL', mayWrite, '0'], QUEUED)
      await requireReplica()
      await expectReply(conn, ['EXEC'], EXECABORT_NOREPLICAS)

      // Turned on in the queue: the script checks for itself.
      await configSet('min-replicas-to-write', '0')
      await expectReply(conn, ['MULTI'], OK)
      await expectReply(
        conn,
        ['CONFIG', 'SET', 'min-replicas-to-write', '1'],
        QUEUED,
      )
      await expectReply(conn, ['EVAL', mayWrite, '0'], QUEUED)
      await expectReply(conn, ['EVAL_RO', mayWrite, '0'], QUEUED)
      await expectReply(conn, ['FCALL', `w${id}`, '0'], QUEUED)
      await expectReply(conn, ['SCRIPT', 'EXISTS', sha], QUEUED)
      await expectReply(
        conn,
        ['EXEC'],
        `*5\r\n+OK\r\n${NOREPLICAS}` +
          '-ERR Can not execute a script with write flag using *_ro command.\r\n' +
          `${NOREPLICAS}*1\r\n:1\r\n`,
      )
    } finally {
      await configSet('min-replicas-to-write', '0')
      await send(admin, ['FUNCTION', 'DELETE', `lib${id}`])
    }
  })

  test('a blocked client that a key wakes', async () => {
    const list = `${key}:list`
    const id = await clientId(conn)
    conn.write(commandFrame('BLPOP', list, '0'))
    await untilListed(id, 'flags=b')

    await expectReply(admin, ['MULTI'], OK)
    await expectReply(admin, ['LPUSH', list, 'v'], QUEUED)
    await expectReply(
      admin,
      ['CONFIG', 'SET', 'min-replicas-to-write', '1'],
      QUEUED,
    )
    await expectReply(admin, ['EXEC'], '*2\r\n:1\r\n+OK\r\n')

    // From 7.2 the command is processed again from the start.
    assert.strictEqual(
      (await conn.readRawFrame()).toString(),
      reexecutesOnWake
        ? NOREPLICAS
        : `*2\r\n$${list.length}\r\n${list}\r\n$1\r\nv\r\n`,
    )
    await expectReply(
      conn,
      ['LLEN', list],
      reexecutesOnWake ? ':1\r\n' : ':0\r\n',
    )
  })

  test('commands a CLIENT PAUSE held back', async () => {
    const writer = await connect()
    const ids = [await clientId(conn), await clientId(writer)]
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['SET', key, 'v'], QUEUED)
    await expectReply(admin, ['CLIENT', 'PAUSE', '60000', 'WRITE'], OK)
    conn.write(commandFrame('EXEC'))
    writer.write(commandFrame('SET', key, 'v'))
    await untilListed(ids[0], 'cmd=exec')
    await untilListed(ids[1], 'cmd=set')
    await requireReplica()
    await expectReply(admin, ['CLIENT', 'UNPAUSE'], OK)
    assert.strictEqual((await writer.readRawFrame()).toString(), NOREPLICAS)
    assert.strictEqual(
      (await conn.readRawFrame()).toString(),
      EXECABORT_NOREPLICAS,
    )
  })
})
