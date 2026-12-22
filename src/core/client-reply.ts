import type { RedisClientSession } from './redis-context'
import { RedisResult } from './redis-result'

/**
 * CLIENT REPLY state of one connection, as real Redis' client flags:
 * `CLIENT_REPLY_OFF`, `CLIENT_REPLY_SKIP` (this command's reply is dropped)
 * and `CLIENT_REPLY_SKIP_NEXT` (set by CLIENT REPLY SKIP, armed for the next
 * command when this one is done).
 */
type ReplyState = { off: boolean; skip: boolean; skipNext: boolean }

const replyStates = new WeakMap<RedisClientSession, ReplyState>()

function stateOf(session: RedisClientSession): ReplyState {
  let state = replyStates.get(session)
  if (!state) {
    state = { off: false, skip: false, skipNext: false }
    replyStates.set(session, state)
  }
  return state
}

/**
 * `CLIENT REPLY ON|OFF|SKIP` (networking.c `clientCommand`). ON clears OFF
 * and the pending skip before it answers; SKIP does nothing while OFF.
 */
export function setClientReplyMode(
  session: RedisClientSession,
  mode: 'on' | 'off' | 'skip',
): void {
  const state = stateOf(session)
  if (mode === 'on') {
    state.off = false
    state.skip = false
  } else if (mode === 'off') {
    state.off = true
  } else if (!state.off) {
    state.skipNext = true
  }
}

/**
 * RESET (`clearClientConnectionState`) clears OFF and a SKIP still to be
 * armed, but not the skip of the command running now: a RESET right after
 * CLIENT REPLY SKIP is not answered.
 */
export function resetClientReplyMode(session: RedisClientSession): void {
  const state = replyStates.get(session)
  if (state) {
    state.off = false
    state.skipNext = false
  }
}

/** Whether the reply of the command about to run is dropped (OFF or a skip). */
export function dropsReply(session: RedisClientSession): boolean {
  const state = replyStates.get(session)
  return state !== undefined && (state.off || state.skip)
}

/**
 * Called once per processed command with its result (`resetClient` after
 * every command): drops the reply while OFF or skipping, then arms a skip
 * CLIENT REPLY SKIP asked for. Pushes are delivered regardless
 * (`CLIENT_PUSHING`): the (un)subscribe confirmations, marked `push`, still
 * use up a skip; the others never come through here.
 *
 * A command that closes the connection once it is answered (QUIT, CLIENT KILL
 * of itself) then leaves it open ({@link RedisResultOptions.closePending}),
 * if `droppedFromStart` ({@link dropsReply}, before it ran). An EXEC whose
 * queue turned replies off has sent its array header by then, and closes. So
 * do SHUTDOWN and the cross-protocol guard, which omit the reply themselves.
 */
export function applyClientReplyMode(
  session: RedisClientSession,
  result: RedisResult,
  droppedFromStart: boolean,
): RedisResult {
  const state = replyStates.get(session)
  if (!state) {
    return result
  }

  const suppress = state.off || state.skip
  state.skip = state.skipNext
  state.skipNext = false
  if (!suppress || result.options?.omitReply || result.options?.push) {
    return result
  }
  const { close, disconnect, ...options } = result.options ?? {}
  const closes = Boolean(close || disconnect)
  return new RedisResult(
    result.value,
    closes && droppedFromStart
      ? { ...options, omitReply: true, closePending: true }
      : { ...result.options, omitReply: true },
    result.encoded,
  )
}
