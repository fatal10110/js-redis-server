import { ServerClock } from './core/clock'

/**
 * The time socketless mocks go by, for a test to move instead of sleeping. Pass
 * it as `clock` to `createInMemoryClient`, `createInMemoryRedis`,
 * `createIoredisMock` or `createNodeRedisMock`: the clients they return have
 * only the methods of the real ones. Mocks given the same clock share its time;
 * one built after a move starts at the moved time.
 *
 * It does what `RedisMock.advanceTime` and `setTime` do for `createRedisMock()`.
 */
export class MockClock {
  /** @internal */
  readonly serverClock = new ServerClock()

  /**
   * Move `ms` milliseconds ahead. Keys and hash fields expire, blocked commands
   * and `CLIENT PAUSE` time out; time goes on from there. Resolves once what is
   * due has expired.
   */
  async advanceTime(ms: number): Promise<void> {
    this.serverClock.advance(ms)
    await this.serverClock.sweep()
  }

  /**
   * Move to a Unix time in milliseconds, or a `Date`, as {@link advanceTime}
   * does. Back works too: deadlines keep their absolute time.
   */
  async setTime(time: number | Date): Promise<void> {
    this.serverClock.setTime(time)
    await this.serverClock.sweep()
  }
}
