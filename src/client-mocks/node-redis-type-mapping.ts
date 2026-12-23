import { encodeRedisValue, type RespEncodeOptions } from '../core/resp-encoder'
import type { RedisValue } from '../core/redis-value'

/**
 * node-redis' `TypeMapping`: a `RESP_TYPES` code to the JS type its replies
 * decode to, e.g. `{ [RESP_TYPES.BLOB_STRING]: Buffer }`.
 */
export type NodeRedisTypeMapping = Readonly<Record<number, unknown>>

/**
 * node-redis' `CommandOptions`, as far as they mean anything here: `timeout`
 * and `asap` are about commands waiting to be written, which the facade never
 * keeps waiting, so they are accepted and change nothing.
 */
export type NodeRedisCommandOptions = {
  typeMapping?: NodeRedisTypeMapping
  abortSignal?: AbortSignal
  timeout?: number
  asap?: boolean
}

/** node-redis' RESP `Decoder` (`@redis/client`'s `RESP/decoder.js`). */
export type NodeRedisDecoder = new (config: {
  onReply(reply: unknown): void
  onErrorReply(error: Error): void
  onPush(push: unknown): void
  getTypeMapping(): NodeRedisTypeMapping
}) => { write(chunk: Buffer): void }

/**
 * Decode a reply under a type mapping by handing its wire bytes to node-redis'
 * own decoder, so every type, nested ones included, maps as it does there. A
 * top-level error reply throws.
 */
export function decodeWithTypeMapping(
  Decoder: NodeRedisDecoder | undefined,
  value: RedisValue,
  options: RespEncodeOptions,
  typeMapping: NodeRedisTypeMapping,
): unknown {
  if (!Decoder) {
    throw new TypeError('A type mapping needs node-redis 5 or later')
  }
  let decoded: unknown
  const onReply = (reply: unknown) => {
    decoded = reply
  }
  new Decoder({
    onReply,
    onPush: onReply,
    onErrorReply: error => {
      throw error
    },
    getTypeMapping: () => typeMapping,
  }).write(encodeRedisValue(value, options))
  return decoded
}
