import { describe, test } from 'node:test'
import assert from 'node:assert'
import { LuaEngine } from 'lua-redis-wasm'
import { createInMemoryClient } from '../src'
import type { CompatibilitySpec } from '../src/internal'
import { LuaRandomState } from '../src/core/lua-random-state'

const ROLL = 'return {math.random(1000),math.random(1000),math.random(1000)}'

describe('LuaRandomState', () => {
  // Fails when a lua-redis-wasm upgrade moves the state out of reach.
  test('reads and writes the state of the engine', async () => {
    const engine = await LuaEngine.createStandalone()
    const other = await LuaEngine.createStandalone()
    try {
      const state = LuaRandomState.of(engine)
      assert.ok(state)
      // Looking for the state leaves the sequence as it was.
      assert.deepStrictEqual(engine.eval(ROLL), other.eval(ROLL))

      const words = state.read()
      assert.ok(words)
      const next = engine.eval(ROLL)
      assert.notDeepStrictEqual(engine.eval(ROLL), next)
      state.write(words)
      assert.deepStrictEqual(engine.eval(ROLL), next)

      for (const seed of [0, 5, 0x7fffffff]) {
        state.seed(seed)
        other.eval(`math.randomseed(${seed})`)
        assert.deepStrictEqual(engine.eval(ROLL), other.eval(ROLL))
      }
    } finally {
      engine.dispose()
      other.dispose()
    }
  })

  test('is null for an engine that does not show its memory', () => {
    const engine = { eval: () => null } as unknown as LuaEngine
    assert.strictEqual(LuaRandomState.of(engine), null)
  })
})

describe('math.random with randomSeed', () => {
  async function replies(
    compatibility: CompatibilitySpec,
    randomSeed: number | undefined,
    commands: readonly string[][],
  ): Promise<unknown[]> {
    const client = await createInMemoryClient({ compatibility, randomSeed })
    try {
      const all: unknown[] = []
      for (const [name, ...args] of commands) {
        all.push(await client.command(name, ...args))
      }
      return all
    } finally {
      client.close()
    }
  }

  test('repeats after redis.replicate_commands() on redis-6.2', async () => {
    const reseeded = `redis.replicate_commands() ${ROLL}`
    const run = (randomSeed?: number) =>
      replies('redis-6.2', randomSeed, [
        ['EVAL', reseeded, '0'],
        ['EVAL', reseeded, '0'],
        ['EVAL', ROLL, '0'],
      ])
    const seeded = await run(42)
    assert.deepStrictEqual(await run(42), seeded)
    assert.notDeepStrictEqual((await run(43))[0], seeded[0])
    assert.notDeepStrictEqual(seeded[1], seeded[0])
    assert.notDeepStrictEqual((await run())[0], (await run())[0])
  })

  for (const compatibility of ['redis-7.0', 'valkey-9.0'] as const) {
    test(`goes on from scripts to functions on ${compatibility}`, async () => {
      const library = `#!lua name=lib\nredis.register_function('roll', function() ${ROLL} end)`
      const load = ['FUNCTION', 'LOAD', library]
      const script = ['EVAL', ROLL, '0']
      const fn = ['FCALL', 'roll', '0']
      for (const seed of [undefined, 42]) {
        const expected = await replies(compatibility, seed, [
          load,
          script,
          script,
          script,
        ])
        for (const calls of [
          [load, script, fn, script],
          [load, fn, script, fn],
        ]) {
          assert.deepStrictEqual(
            await replies(compatibility, seed, calls),
            expected,
          )
        }
      }
    })
  }
})
