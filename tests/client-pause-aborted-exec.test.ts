import assert from 'node:assert'
import { describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  type CompatibilitySpec,
} from '../src/internal'

/** `touch` is a write to the key by another client. */
const sequences = {
  'touch, MULTI, SET': [['WATCH', 'k'], 'touch', ['MULTI'], ['SET', 'k', '2']],
  'MULTI, SET, touch': [['WATCH', 'k'], ['MULTI'], ['SET', 'k', '2'], 'touch'],
  'MULTI, NOSUCH, SET': [['MULTI'], ['NOSUCH'], ['SET', 'k', '2']],
  'MULTI, SET, NOSUCH': [['MULTI'], ['SET', 'k', '2'], ['NOSUCH']],
  'MULTI, SET': [['MULTI'], ['SET', 'k', '2']],
} as const

type Sequence = keyof typeof sequences

const redis70: Sequence[] = [
  'MULTI, SET, touch',
  'MULTI, SET, NOSUCH',
  'MULTI, SET',
]

/** The sequences whose EXEC a WRITE pause holds back, as real servers do. */
const heldBack: [CompatibilitySpec, Sequence[]][] = [
  ['redis-6.2', ['touch, MULTI, SET', ...redis70]],
  ['redis-7.0', redis70],
  ['redis-7.2', redis70],
  ['redis-7.4', redis70],
  ['redis-8.0', redis70],
  ['valkey-8.0', ['MULTI, SET']],
  ['valkey-9.0', ['MULTI, SET']],
]

describe('CLIENT PAUSE WRITE and the EXEC of an aborted transaction (#823)', () => {
  for (const [compatibility, expected] of heldBack) {
    test(String(compatibility), async () => {
      const postponed: Sequence[] = []
      for (const name of Object.keys(sequences) as Sequence[]) {
        const server = new RedisServerState({
          compatibility,
          databaseCount: 16,
        })
        const executor = createRedisCommandExecutor({
          compatibility: server.profile,
        })
        const client = new ClientSession({ server, executor })
        const other = new ClientSession({ server, executor })
        const run = (session: ClientSession, argv: readonly string[]) =>
          session.execute(
            argv[0],
            argv.slice(1).map(arg => Buffer.from(arg)),
          )

        for (const step of sequences[name]) {
          await (step === 'touch'
            ? run(other, ['SET', 'k', 'touched'])
            : run(client, step))
        }
        await run(other, ['CLIENT', 'PAUSE', '10000', 'WRITE'])
        const exec = run(client, ['EXEC'])
        const pending = await Promise.race([
          exec.then(() => false),
          delay(30, true),
        ])
        if (pending) postponed.push(name)
        await run(other, ['CLIENT', 'UNPAUSE'])
        await exec
      }
      assert.deepStrictEqual(postponed.sort(), [...expected].sort())
    })
  }
})
