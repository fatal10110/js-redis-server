import { errorReplyBody, type RedisCommandError } from './redis-error'
import { RedisValue } from './redis-value'

export type RedisResultOptions = {
  close?: boolean
  disconnect?: boolean
  omitReply?: boolean
  /**
   * With `disconnect`: close as Redis's `freeClientAsync` does, dropping the
   * replies of the same batch that are not written yet.
   */
  dropOutput?: boolean
  /**
   * SHUTDOWN: the server process is gone, so nothing queued after it in a
   * MULTI runs. See {@link RedisResult.serverExit}.
   */
  exit?: boolean
  /**
   * In place of `close` / `disconnect` when CLIENT REPLY dropped the reply of
   * the closing command: real Redis closes once that reply is written
   * (`CLIENT_CLOSE_AFTER_REPLY`), so with none the connection stays open, its
   * input ignored.
   */
  closePending?: boolean
  /**
   * An EXEC array cut short by a CLIENT KILL of its own connection: the header
   * counts more items than follow, so no client gets this reply.
   */
  incomplete?: boolean
  afterReply?: () => void
  /**
   * Frames `encoded` already carries after `value` — the 2nd..Nth confirmation
   * of a multi-target SUBSCRIBE. The wire path writes them with the reply; a
   * front end that reads `value` instead of bytes delivers them as pushes.
   */
  trailingFrames?: readonly RedisValue[]
  /**
   * Written as a push (`CLIENT_PUSHING`): the (un)subscribe confirmations,
   * which CLIENT REPLY OFF / SKIP never drop.
   */
  push?: boolean
}

export class RedisResult {
  constructor(
    public readonly value: RedisValue,
    public readonly options?: RedisResultOptions,
    public readonly encoded?: Buffer,
  ) {}

  static create(value: RedisValue, options?: RedisResultOptions): RedisResult {
    return new RedisResult(value, options)
  }

  static preEncoded(
    value: RedisValue,
    encoded: Buffer,
    options?: RedisResultOptions,
  ): RedisResult {
    return new RedisResult(value, options, Buffer.from(encoded))
  }

  static nil(): RedisResult {
    return new RedisResult(RedisValue.null())
  }

  static ok(): RedisResult {
    return new RedisResult(RedisValue.simpleString('OK'))
  }

  /**
   * Drop the connection without a word, as Redis's cross-protocol guard does
   * (`securityWarningCommand`, for `POST` and `Host:`): no reply, and those
   * of earlier commands still buffered are lost.
   */
  static dropConnection(): RedisResult {
    return new RedisResult(RedisValue.null(), {
      disconnect: true,
      omitReply: true,
      dropOutput: true,
    })
  }

  /**
   * SHUTDOWN's `exit(0)`: no reply, and those of earlier commands still
   * buffered are lost with the process. Only the caller's connection closes.
   */
  static serverExit(): RedisResult {
    return new RedisResult(RedisValue.null(), {
      close: true,
      omitReply: true,
      dropOutput: true,
      exit: true,
    })
  }

  static error(message: string | Buffer, code?: string): RedisResult {
    return new RedisResult(RedisValue.error(message, code))
  }

  /**
   * The reply for a caught {@link RedisCommandError}. Prefer this over
   * `RedisResult.error(err.message, err.code)`: `Error.message` is a `string`,
   * so that form silently drops the byte-exact body of an error that echoes
   * raw client bytes.
   */
  static fromError(error: RedisCommandError): RedisResult {
    return new RedisResult(
      RedisValue.error(errorReplyBody(error), error.code),
      error.closesConnection ? { close: true } : undefined,
    )
  }
}
