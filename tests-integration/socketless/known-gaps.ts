/**
 * Known divergences of the socketless client mocks (#412), applied by
 * `register.ts` when the suites run with `TEST_BACKEND=socketless`
 * (`npm run test:integration:socketless`).
 *
 * Every entry is a case the socketless backend cannot pass *today*. It is a
 * finding, not a waiver: fix the mock in `src/`, then delete the entry.
 * `register.ts` holds the list to that — see its header for the rules (a
 * listed test that passes, fails differently from its `error` pattern, or
 * matches nothing fails the file).
 *
 * No test is listed as failing: `ioredis/**` runs on the real ioredis client
 * over a virtual socket, and the node-redis facade (`createNodeRedisMock`)
 * passes every `node-redis/**` suite it can be set up for. What is left are
 * files that need a TCP port of their own.
 */

export type KnownGap = {
  /** Test file, relative to `tests-integration/` (e.g. `ioredis/multi.test.ts`). */
  file: string
  /**
   * Titles of the listed tests — the test's own title, or its full
   * `Suite > … > title` path when the title alone is ambiguous. Omitted only by
   * a `skip` entry covering the whole file.
   */
  test?: readonly string[]
  /** Why it diverges on the socketless backend. */
  reason: string
  /**
   * `todo` entries: the failure every listed test must fail with — a pattern
   * over the error's message, or a predicate over the error itself. A listed
   * test failing with anything else fails the file.
   */
  error?: RegExp | ((err: unknown) => boolean)
  /**
   * `todo` (default): the test still runs; a matching failure is reported but
   * does not fail the run. `skip`: not run at all — for files (or tests) whose
   * setup the backend cannot provide.
   */
  mode?: 'todo' | 'skip'
}

/** Skip reasons: setups the backend cannot provide at all. */
const SKIP = {
  tcpClients:
    'before() opens real node-redis clients (`createClient({ url, RESP })`) on a `setupRawStandalone()` TCP port, which the socketless backend has no way to provide',
} as const

function skip(file: string, reason: string): KnownGap {
  return { file, reason, mode: 'skip' }
}

export const SOCKETLESS_KNOWN_GAPS: readonly KnownGap[] = [
  skip('node-redis/client-side-cache.test.ts', SKIP.tcpClients),
  skip('node-redis/scripts-typed-replies.test.ts', SKIP.tcpClients),
]
