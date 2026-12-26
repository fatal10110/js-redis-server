import type { RedisExecutionContext } from '../../core/redis-context'
import type { RedisResult } from '../../core/redis-result'
import type { RedisMutationEvent } from '../../state/mutation-events'
import { blockOrTimeOut } from '../blocking'

/**
 * Whether real Redis signals the key as ready for a change to it
 * (`signalKeyAsReady`), on every version: when the key is created, overwritten
 * or deleted and on XADD, but not when XDEL or XTRIM drops entries or its TTL
 * changes.
 */
export function signalsReadyStream(event: RedisMutationEvent): boolean {
  if (event.type === 'expire' || event.type === 'persist') return false
  return !(
    event.type === 'write' &&
    (event.command === 'xdel' || event.command === 'xtrim')
  )
}

/**
 * Block XREAD / XREADGROUP as real Redis does before 7.2: the command is not
 * re-executed on a wake. The keys signalled ready are looked at one by one, and
 * the first `serve` that answers is the whole reply
 * (redis@7.0.15:src/blocked.c handleClientsBlockedOnKeys).
 */
export function blockOnReadyStreams(
  ctx: RedisExecutionContext,
  keys: readonly Buffer[],
  timeoutMs: number | undefined,
  serve: (key: Buffer) => RedisResult | null,
  timedOut: () => RedisResult,
  reads = false,
): RedisResult | Promise<RedisResult> {
  return blockOrTimeOut(
    ctx,
    {
      keys,
      reads,
      wakesOn: signalsReadyStream,
      timeoutMs,
      attempt: ([readyKey]) => serve(readyKey),
    },
    timedOut,
  )
}
