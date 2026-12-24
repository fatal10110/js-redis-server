import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createByteCluster, masterIds } from './valkey-cluster'

// #807: valkey 9.0 refuses MOVE, and COPY to another database, while the slot
// is open for resharding, whether or not the key exists (valkey@9.0.0
// cluster.c:1192-1210). Captured from real clusters of valkey 9.0.0 (one and
// four databases), 8.0.0 and redis 8.0.0. `k` hashes to slot 7629 (A),
// `{k}...` too.

const [A, B] = masterIds
const tryAgain = '-TRYAGAIN Multiple keys request during rehashing of slot\r\n'
const ask = '-ASK 7629 127.0.0.1:7001\r\n'
const movedToA = '-MOVED 7629 127.0.0.1:7000\r\n'
const notAllowed = '-ERR MOVE is not allowed in cluster mode\r\n'
const execAbort =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'
const undeclared = (name: string) =>
  `-ERR Unable to execute command '${name}' in script because undeclared keys were accessed during rehashing of the slot\r\n`

const open: { close(): void }[] = []

afterEach(() => {
  while (open.length > 0) open.pop()?.close()
})

async function createResharding(
  profile: 'redis-8.0' | 'valkey-8.0' | 'valkey-9.0',
  databasesPerNode?: number,
) {
  const cluster = createByteCluster(profile, { masters: 2, databasesPerNode })
  open.push(cluster)
  const [a, b] = cluster.nodes
  const onA = cluster.connect(a)
  const onB = cluster.connect(b)
  await onA('SET k v')
  const start = async () => {
    await onB(`CLUSTER SETSLOT 7629 IMPORTING ${A}`)
    await onA(`CLUSTER SETSLOT 7629 MIGRATING ${B}`)
  }
  return { onA, onB, start, connectA: () => cluster.connect(a) }
}

async function assertReplies(
  client: (command: string | string[]) => Promise<string>,
  rows: ReadonlyArray<readonly [string | string[], string]>,
): Promise<void> {
  for (const [command, expected] of rows) {
    assert.strictEqual(await client(command), expected, String(command))
  }
}

const script = (call: string) => [
  'EVAL',
  `return redis.pcall(${call})`,
  '1',
  'k',
]

describe('MOVE and COPY between databases on an open slot (#807)', () => {
  for (const databases of [1, 4]) {
    test(`valkey-9.0 with ${databases} databases`, async () => {
      const { onA, onB, start } = await createResharding(
        'valkey-9.0',
        databases,
      )
      await start()
      const crossDb = [
        'MOVE k 1',
        'MOVE k 0',
        'MOVE k x',
        'MOVE {k}missing 1',
        'COPY k {k}b DB 1',
        'copy k k db 1',
        'COPY k k DB x',
        'COPY {k}missing {k}b DB 1',
      ].map(command => [command, tryAgain] as const)
      await assertReplies(onA, [
        ...crossDb,
        ['MOVE k', "-ERR wrong number of arguments for 'move' command\r\n"],
        ['COPY {k}missing {k}b', ask],
        ['COPY {k}missing {k}b DB 0', ask],
        ['COPY k {k}b', tryAgain],
        // `DB` is looked for right behind the keys only.
        ['COPY k k REPLACE DB 9', '-ERR DB index is out of range\r\n'],
        [
          'COPY k k DB 0',
          '-ERR source and destination objects are the same\r\n',
        ],
        [script("'MOVE',KEYS[1],'1'"), undeclared('move')],
        [script("'COPY',KEYS[1],KEYS[1],'DB','1'"), undeclared('copy')],
      ])
      // Without ASKING too, ahead of the redirection.
      await assertReplies(onB, [...crossDb, ['COPY k k DB 0', movedToA]])
      for (const [command, expected] of crossDb) {
        await onB('ASKING')
        assert.strictEqual(await onB(command), expected, command)
      }
    })
  }

  test('valkey-9.0: refused as it is queued', async () => {
    const { onA, onB, start } = await createResharding('valkey-9.0', 4)
    await start()
    for (const client of [onA, onB]) {
      await assertReplies(client, [
        ['MULTI', '+OK\r\n'],
        ['MOVE k 1', tryAgain],
        ['EXEC', execAbort],
        // The database selected as it is queued counts, not the queue's.
        ['MULTI', '+OK\r\n'],
        ['SELECT 1', '+QUEUED\r\n'],
        ['COPY k k DB 1', tryAgain],
        ['EXEC', execAbort],
      ])
    }
  })

  test('valkey-9.0: EXEC follows the SELECTs of its queue', async () => {
    const { onA, start } = await createResharding('valkey-9.0', 4)
    await start()
    const same = '-ERR source and destination objects are the same\r\n'
    await assertReplies(onA, [
      ['MULTI', '+OK\r\n'],
      ['SELECT 1', '+QUEUED\r\n'],
      ['COPY k k DB 0', '+QUEUED\r\n'],
      ['EXEC', tryAgain],
      ['MULTI', '+OK\r\n'],
      ['SELECT 1', '+QUEUED\r\n'],
      ['SELECT 0', '+QUEUED\r\n'],
      ['COPY k k DB 0', '+QUEUED\r\n'],
      ['EXEC', `*3\r\n+OK\r\n+OK\r\n${same}`],
      // The keys are looked up in the database selected.
      ['MULTI', '+OK\r\n'],
      ['SELECT 1', '+QUEUED\r\n'],
      ['GET k', '+QUEUED\r\n'],
      ['EXEC', ask],
      ['MULTI', '+OK\r\n'],
      ['GET k', '+QUEUED\r\n'],
      ['SELECT 1', '+QUEUED\r\n'],
      ['GET k', '+QUEUED\r\n'],
      ['EXEC', tryAgain],
      // One that fails selects nothing.
      ['MULTI', '+OK\r\n'],
      ['SELECT 99', '+QUEUED\r\n'],
      ['COPY k k DB 0', '+QUEUED\r\n'],
      ['EXEC', `*2\r\n-ERR DB index is out of range\r\n${same}`],
    ])
  })

  test('valkey-9.0: EXEC refuses what was queued before the slot opened', async () => {
    const { connectA, start } = await createResharding('valkey-9.0', 4)
    const queues = ['MOVE k 1', 'COPY k k DB 1', 'COPY k k DB 0']
    const clients = []
    for (const command of queues) {
      const client = connectA()
      await assertReplies(client, [
        ['MULTI', '+OK\r\n'],
        ['PUBLISH c m', '+QUEUED\r\n'],
        [command, '+QUEUED\r\n'],
      ])
      clients.push(client)
    }
    await start()
    assert.strictEqual(await clients[0]('EXEC'), tryAgain)
    assert.strictEqual(await clients[1]('EXEC'), tryAgain)
    assert.match(await clients[2]('EXEC'), /^\*2\r\n:0\r\n-ERR source/)
  })

  test('valkey-9.0: a stable slot serves them', async () => {
    const { onA } = await createResharding('valkey-9.0', 4)
    await assertReplies(onA, [
      ['COPY k k DB 1', ':1\r\n'],
      ['MOVE k 2', ':1\r\n'],
    ])
  })

  for (const profile of ['redis-8.0', 'valkey-8.0'] as const) {
    test(`${profile}: routed like any other command`, async () => {
      const { onA, onB, start } = await createResharding(profile)
      await start()
      await assertReplies(onA, [
        ['MOVE k 1', notAllowed],
        ['MOVE {k}missing 1', ask],
        ['COPY k {k}b DB 1', tryAgain],
        ['COPY {k}missing {k}b DB 1', ask],
        ['MULTI', '+OK\r\n'],
        ['MOVE k 1', '+QUEUED\r\n'],
        ['EXEC', `*1\r\n${notAllowed}`],
      ])
      await assertReplies(onB, [
        ['MOVE k 1', movedToA],
        ['COPY k {k}b DB 1', movedToA],
      ])
    })
  }
})
