import type { LuaEngine } from 'lua-redis-wasm'

/** The generator's state: three 16-bit words, the lowest first. */
type RandomWords = Uint32Array

/**
 * Where `math.random` goes on, for the engines of one server. Redis has one
 * generator for the whole process, but every engine has its own.
 */
export type LuaRandomSequence = { words?: RandomWords }

/** What `math.randomseed()` leaves (`redisSrand48`, redis@6.2.14:src/rand.c). */
const seedWords = (seed: number): RandomWords =>
  Uint32Array.of(0x330e, seed & 0xffff, seed >>> 16)

/** The seed whose state a new engine starts with (`X1` and `X2` there). */
const INITIAL_SEED = 0x1234abcd
/** Any other seed, whose state is rare enough to look for in the memory. */
const PROBE_SEED = 0x5a3c71e9

/**
 * The state of an engine's `math.random` generator.
 *
 * The engine (lua-redis-wasm 2.2.0) has no way to read or set it but
 * `math.randomseed`, which cannot run while a script does: that is when
 * `redis.replicate_commands()` picks a new seed on 6.2. So this finds the state
 * in the engine's memory, which only a private field gives access to.
 */
export class LuaRandomState {
  private constructor(
    private readonly engine: LuaEngine,
    private readonly address: number,
  ) {}

  /**
   * The state of a new engine, which stays as it is; `null` when the engine
   * does not show its memory. `math.random` then works, but cannot be reseeded
   * during a script or shared with another engine.
   */
  static of(engine: LuaEngine): LuaRandomState | null {
    const memory = engineMemory(engine)
    if (!memory) return null
    const bytes = Buffer.from(
      memory.buffer,
      memory.byteOffset,
      memory.byteLength,
    )
    const seeded = (seed: number): Buffer => {
      engine.eval(`math.randomseed(${seed})`)
      return Buffer.from(seedWords(seed).buffer)
    }
    // The state is what follows both seeds; the second one puts it back.
    let address = -1
    let initial: Buffer
    do {
      address = bytes.indexOf(seeded(PROBE_SEED), address + 1)
      initial = seeded(INITIAL_SEED)
      if (address === -1) return null
    } while (!bytes.subarray(address, address + initial.length).equals(initial))
    return new LuaRandomState(engine, address)
  }

  read(): RandomWords | undefined {
    return this.view()?.slice()
  }

  write(words: RandomWords): void {
    this.view()?.set(words)
  }

  /** `math.randomseed(seed)`, also while a script runs. */
  seed(seed: number): void {
    this.write(seedWords(seed))
  }

  /** The words themselves; none once the engine is disposed. */
  private view(): RandomWords | undefined {
    const memory = engineMemory(this.engine)
    return (
      memory &&
      new Uint32Array(memory.buffer, memory.byteOffset + this.address, 3)
    )
  }
}

function engineMemory(engine: LuaEngine): Uint8Array | undefined {
  const { instance } = engine as unknown as {
    instance?: { HEAPU8?: Uint8Array } | null
  }
  return instance?.HEAPU8
}
