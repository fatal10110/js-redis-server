/* eslint-disable no-restricted-properties -- the one reader of Math.random() */

const UINT32_RANGE = 2 ** 32

/**
 * The random numbers of a server: `Math.random()`, or with a seed (the
 * `randomSeed` option) a sequence that is the same for the same seed. Whatever
 * a command draws comes from here, so that a seeded server repeats its answers.
 */
export class RandomSource {
  private state: number | undefined

  constructor(seed?: number) {
    if (
      seed !== undefined &&
      !(Number.isInteger(seed) && seed >= 0 && seed < UINT32_RANGE)
    ) {
      throw new Error(
        `Invalid randomSeed ${seed}: expected an integer from 0 to ${UINT32_RANGE - 1}`,
      )
    }
    this.state = seed
  }

  /** A number from 0 up to, but not including, 1. */
  next(): number {
    return this.state === undefined
      ? Math.random()
      : this.nextUint32(this.state) / UINT32_RANGE
  }

  /** An index into `size` elements. */
  index(size: number): number {
    return Math.floor(this.next() * size)
  }

  /**
   * A source of its own for draws that must not shift the others, as those made
   * after the command has run: this source gives one number for all of them.
   */
  fork(): RandomSource {
    return this.state === undefined
      ? this
      : new RandomSource(this.nextUint32(this.state))
  }

  /** mulberry32: 32 bits of state, a full period, any seed. */
  private nextUint32(state: number): number {
    this.state = (state + 0x6d2b79f5) >>> 0
    let mixed = this.state
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1)
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61)
    return (mixed ^ (mixed >>> 14)) >>> 0
  }
}
