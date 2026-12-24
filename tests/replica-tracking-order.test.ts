import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { ClientSession, type RedisResult } from '../src/internal'
import { encodeRedisResult } from '../src/core/resp-encoder'
import { buildClusterNodes } from '../src/cluster'

// #927: when a client that tracks a key on a replica gets its invalidation,
// relative to the keyspace events of the change its master sent. Every row was
// captured from a real master and its replica: redis 7.2.4, 8.0.0 and valkey
// 9.0.0.

type Profile = 'redis-7.2' | 'redis-8.0' | 'valkey-9.0'

/** `>a` is the invalidation of `a`, `set a` its `set` event. */
type Row = readonly [setup: string, command: string, expected: string]

const EVERYWHERE: readonly Row[] = [
  ['SET a 1', 'SET a 2 EX 100', '>a, set a, expire a'],
  ['SET a 1', 'INCRBYFLOAT a 1.5', '>a, set a'],
  ['SET a 1', 'RENAME a b', '>a, >b, rename_from a, rename_to b'],
  ['RPUSH a 1 2', 'LPOP a', 'lpop a, >a'],
  ['RPUSH a 1', 'LPOP a', 'lpop a, del a, >a'],
  ['RPUSH a 1', 'LMOVE a b LEFT RIGHT', '>b, rpush b, lpop a, del a, >a'],
  ['SADD a 1', 'SMOVE a b 1', 'srem a, del a, >a, >b, sadd b'],
  // Replicated as SREM, or as DEL for the whole set, which signal first.
  ['SADD a 1 2', 'SPOP a', '>a, srem a'],
  ['SADD a 1', 'SPOP a', '>a, srem a, del a'],
  ['SADD a 1 2', 'SPOP a 9', '>a, del a'],
  // Replicated as DEL.
  ['SET a 1 PX 30', '', '>a, del a'],
]

const EVENTS_FIRST: readonly Row[] = [
  ['ZADD a 1 x', 'ZPOPMIN a', 'zpopmin a, del a, >a'],
  ['RPUSH a 1', 'LREM a 0 1', 'lrem a, del a, >a'],
  ['XADD a 1-1 f v', 'XADD a MAXLEN 1 2-1 f v', 'xadd a, xtrim a, >a'],
]

const ROWS: Readonly<Record<Profile, readonly Row[]>> = {
  'redis-7.2': [
    ['ZADD a 1 x', 'ZPOPMIN a', 'zpopmin a, >a, del a'],
    ['RPUSH a 1', 'LREM a 0 1', '>a, lrem a, del a'],
    ['XADD a 1-1 f v', 'XADD a MAXLEN 1 2-1 f v', '>a, xadd a, xtrim a'],
  ],
  'redis-8.0': [
    ...EVENTS_FIRST,
    ['HSET a f 1', 'HEXPIRE a 0 FIELDS 1 f', '>a, hdel a, del a'],
    ['HSET a f 1', 'HSETEX a EX 9 FIELDS 1 f 2', '>a, hset a, hexpire a'],
  ],
  'valkey-9.0': [
    ...EVENTS_FIRST,
    ['HSET a f 1', 'HEXPIRE a 0 FIELDS 1 f', '>a, hdel a, del a'],
    ['HSET a f 1', 'HSETEX a EX 9 FIELDS 1 f 2', 'hset a, hexpire a, >a'],
  ],
}

describe('invalidations of a client on a replica (#927)', () => {
  for (const [profile, own] of Object.entries(ROWS)) {
    test(profile, async () => {
      const { nodes, replicationLinks } = buildClusterNodes({
        masters: 1,
        replicasPerMaster: 1,
        basePort: 7000,
        compatibility: profile as Profile,
        replicaUpdateDelayMs: 0,
      })
      const [master, replica] = nodes.map(
        ({ state: server, executor }) =>
          new ClientSession({ server, executor }),
      )
      const run = async (session: ClientSession, line: string) => {
        const [name, ...args] = line
          .split(' ')
          .map(arg => Buffer.from(/^[ab]$/.test(arg) ? `{r}${arg}` : arg))
        const { value, options } = await session.execute(name, args)
        assert.notStrictEqual(value.kind, 'error', line)
        // The connection's own pushes are held until its reply is written.
        options?.afterReply?.()
      }
      try {
        await run(replica, 'CONFIG SET notify-keyspace-events KEA')
        await run(replica, 'HELLO 3')
        await run(replica, 'READONLY')
        await run(replica, 'CLIENT TRACKING ON')
        await run(replica, 'PSUBSCRIBE __keyspace@0__:*')
        for (const [setup, command, expected] of [...EVERYWHERE, ...own]) {
          await run(master, 'DEL a b')
          await run(master, setup)
          await run(replica, 'EXISTS a b')
          replica.takePushes()
          if (command) await run(master, command)
          else await expired(() => run(master, 'EXISTS a'))
          assert.strictEqual(
            replica.takePushes().map(describePush).join(', '),
            expected,
            `${setup}; ${command}`,
          )
        }
      } finally {
        for (const link of replicationLinks) link.close()
        for (const node of nodes) node.state.close()
      }
    })
  }
})

async function expired(access: () => Promise<void>): Promise<void> {
  await sleep(50)
  await access()
}

function describePush(push: RedisResult): string {
  const lines = encodeRedisResult(push, { version: 3 })
    .toString('latin1')
    .split('\r\n')
  const key = (line: string) => line.slice(line.indexOf('{r}') + 3)
  // `invalidate` + the array of its one key, or `pmessage` + pattern, channel
  // and event.
  if (lines[2] === 'invalidate') return `>${key(lines[5])}`
  return `${lines[8]} ${key(lines[6])}`
}
