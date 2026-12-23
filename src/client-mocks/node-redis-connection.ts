/** node-redis' `socket.reconnectStrategy`; `retries` is always 0 here. */
export type NodeRedisReconnectStrategy =
  false | number | ((retries: number, cause: Error) => false | Error | number)

/**
 * One connection of a node-redis facade client, as far as its commands are
 * concerned: open, or closed by the server (`QUIT`, `CLIENT KILL`, `POST`, ...).
 *
 * A socket tells its client about the close a little after the last reply. What
 * the client issues in between is written to a connection nobody reads, so it
 * never runs and rejects once the close is seen.
 */
export class FacadeConnection {
  private lost?: { error: Error; seen: Promise<void> }

  /**
   * The server closed the connection. `onSeen` runs once the client can see it,
   * after the reply of the closing command was handed over and before anything
   * lost rejects with `error`, or with the one `onSeen` returns instead. Only
   * the first call counts.
   */
  close(error: Error, onSeen: () => Error | void): void {
    if (this.lost) {
      return
    }
    const lost = { error, seen: Promise.resolve() }
    this.lost = lost
    lost.seen = new Promise(resolve => {
      setImmediate(() => {
        try {
          lost.error = onSeen() ?? error
        } finally {
          resolve()
        }
      })
    })
  }

  /**
   * Run `work` on the connection. A result obtained before the close stands;
   * work the close left without one, or that came after it, rejects.
   */
  async run<T>(work: () => Promise<T>): Promise<T> {
    if (!this.lost) {
      try {
        return await work()
      } catch (err) {
        if (!this.lost) {
          throw err
        }
      }
    }
    await this.lost.seen
    throw this.lost.error
  }
}

/**
 * node-redis' decision on a lost connection (`#shouldReconnect` in its
 * `client/socket.js`). The delay a strategy asks for does not matter: the first
 * attempt is made at once, and against an in-memory server it succeeds. A
 * strategy that throws, or answers something else, is reported and the default
 * one, which always reconnects, takes over.
 */
export function shouldReconnect(
  strategy: NodeRedisReconnectStrategy | undefined,
  cause: Error,
  report: (err: unknown) => void,
): boolean {
  if (typeof strategy !== 'function') {
    return strategy !== false
  }
  try {
    const retryIn: unknown = strategy(0, cause)
    if (retryIn === false || retryIn instanceof Error) {
      return false
    }
    if (typeof retryIn !== 'number') {
      throw new TypeError(
        `Reconnect strategy should return \`false | Error | number\`, got ${String(retryIn)} instead`,
      )
    }
  } catch (err) {
    report(err)
  }
  return true
}
