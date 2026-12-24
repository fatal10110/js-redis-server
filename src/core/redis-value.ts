import { textOrBytes } from './byte-text'
import { RandomSource } from './random-source'

// `valueBytes`, `formatBytes` and `messageBytes` are set only when the text
// must reach the wire byte for byte and its readable form would not: a status,
// big number or verbatim format a script built from raw bytes, an error that
// echoes a token the client sent (see `unknownSubcommandError` in
// src/core/subcommand-errors.ts). Encode through the helpers at the end of
// this file.
export type RedisValue =
  | { kind: 'simple-string'; value: string; valueBytes?: Buffer }
  | { kind: 'bulk-string'; value: Buffer | null }
  | { kind: 'integer'; value: number | bigint }
  /**
   * `text`, when set, is the reply's exact spelling (a command whose Redis
   * reply is not `addReplyDouble()`, e.g. GEO coordinates); otherwise the
   * encoder spells `value` per profile with `formatRedisDouble`.
   */
  | { kind: 'double'; value: number; text?: string }
  | { kind: 'boolean'; value: boolean }
  /**
   * Redis does not check that a script's `{big_number=...}` is a number.
   * `valueBytes` is then the text it sends, and `value` what node-redis reads
   * from it.
   */
  | { kind: 'big-number'; value: bigint; valueBytes?: Buffer }
  | { kind: 'verbatim'; format: string; formatBytes?: Buffer; value: Buffer }
  /** `length`, when set, is the count the header announces: see `shortArray`. */
  | {
      kind: 'array'
      items: RedisValue[]
      picks?: RandomPicks<RedisValue>
      length?: number
    }
  | { kind: 'set'; items: RedisValue[] }
  | { kind: 'map'; entries: [RedisValue, RedisValue][] }
  | { kind: 'map-pairs'; entries: [RedisValue, RedisValue][] }
  | {
      kind: 'flat-pairs'
      entries: [RedisValue, RedisValue][]
      picks?: RandomPicks<[RedisValue, RedisValue]>
    }
  | { kind: 'push'; name: string; items: RedisValue[] }
  | { kind: 'null' }
  | { kind: 'null-array' }
  // `message` is always the readable form of the same body as `messageBytes`.
  | {
      kind: 'error'
      message: string
      messageBytes?: Buffer
      code?: string
    }

/**
 * What an array of random picks is drawn from: `count` elements of `choices`,
 * repeats included. Redis takes any count (#706), so the encoder draws the
 * picks while it writes them. `items` / `entries` of such a reply hold them all
 * at once and are built when first read, for a reader that is not the wire.
 *
 * `random` is the reply's own: the picks may be drawn while other commands run.
 */
export type RandomPicks<T> = {
  readonly count: number
  readonly choices: readonly T[]
  readonly random: RandomSource
}

export const RedisValue = {
  simpleString: (value: string | Buffer): RedisValue => {
    const text = typeof value === 'string' ? value : textOrBytes(value)
    return typeof text === 'string'
      ? { kind: 'simple-string', value: text }
      : { kind: 'simple-string', value: text.toString(), valueBytes: text }
  },
  bulkString: (value: Buffer | null): RedisValue => ({
    kind: 'bulk-string',
    value,
  }),
  integer: (value: number | bigint): RedisValue => ({ kind: 'integer', value }),
  double: (value: number, text?: string): RedisValue =>
    text === undefined
      ? { kind: 'double', value }
      : { kind: 'double', value, text },
  boolean: (value: boolean): RedisValue => ({ kind: 'boolean', value }),
  bigNumber: (value: bigint | Buffer): RedisValue => {
    if (typeof value === 'bigint') {
      return { kind: 'big-number', value }
    }
    const parsed = readBigNumber(value)
    return value.equals(Buffer.from(parsed.toString()))
      ? { kind: 'big-number', value: parsed }
      : { kind: 'big-number', value: parsed, valueBytes: value }
  },
  verbatim: (format: string | Buffer, value: Buffer): RedisValue => {
    const text = typeof format === 'string' ? format : textOrBytes(format)
    return typeof text === 'string'
      ? { kind: 'verbatim', format: text, value }
      : { kind: 'verbatim', format: text.toString(), formatBytes: text, value }
  },
  array: (items: RedisValue[]): RedisValue => ({ kind: 'array', items }),
  /**
   * An array whose header announces `length` elements while fewer follow: a
   * command that fails after it started its reply (HPERSIST on Valkey).
   */
  shortArray: (items: RedisValue[], length: number): RedisValue => ({
    kind: 'array',
    items,
    length,
  }),
  set: (items: RedisValue[]): RedisValue => ({ kind: 'set', items }),
  map: (entries: [RedisValue, RedisValue][]): RedisValue => ({
    kind: 'map',
    entries,
  }),
  mapPairs: (entries: [RedisValue, RedisValue][]): RedisValue => ({
    kind: 'map-pairs',
    entries,
  }),
  // Like map-pairs in RESP3 (an array of [k, v] pairs), but a *flat* array
  // [k, v, k, v, ...] in RESP2 — the shape sorted-set WITHSCORES /
  // HRANDFIELD WITHVALUES replies use (flat on RESP2, nested pairs on RESP3).
  flatPairs: (entries: [RedisValue, RedisValue][]): RedisValue => ({
    kind: 'flat-pairs',
    entries,
  }),
  /** An `array` of `count` random picks from `choices`, see {@link RandomPicks}. */
  randomPicks: (
    choices: readonly RedisValue[],
    count: number,
    random = new RandomSource(),
  ): RedisValue => {
    const picks = { count, choices, random: random.fork() }
    let items: RedisValue[] | undefined
    return {
      kind: 'array',
      picks,
      get items() {
        return (items ??= drawPicks(picks))
      },
    }
  },
  /** `flatPairs` of `count` random picks from `choices`, see {@link RandomPicks}. */
  randomPairs: (
    choices: readonly [RedisValue, RedisValue][],
    count: number,
    random = new RandomSource(),
  ): RedisValue => {
    const picks = { count, choices, random: random.fork() }
    let entries: [RedisValue, RedisValue][] | undefined
    return {
      kind: 'flat-pairs',
      picks,
      get entries() {
        return (entries ??= drawPicks(picks))
      },
    }
  },
  push: (name: string, items: RedisValue[]): RedisValue => ({
    kind: 'push',
    name,
    items,
  }),
  null: (): RedisValue => ({ kind: 'null' }),
  nullArray: (): RedisValue => ({ kind: 'null-array' }),
  error: (message: string | Buffer, code?: string): RedisValue =>
    typeof message === 'string'
      ? { kind: 'error', message, code }
      : {
          kind: 'error',
          message: message.toString(),
          messageBytes: message,
          code,
        },
}

function drawPicks<T>({ count, choices, random }: RandomPicks<T>): T[] {
  return Array.from(
    { length: count },
    () => choices[random.index(choices.length)],
  )
}

type ValueOf<K extends RedisValue['kind']> = Extract<RedisValue, { kind: K }>

export function simpleStringBytes(value: ValueOf<'simple-string'>): Buffer {
  return value.valueBytes ?? Buffer.from(value.value)
}

export function bigNumberBytes(value: ValueOf<'big-number'>): Buffer {
  return value.valueBytes ?? Buffer.from(value.value.toString())
}

export function verbatimFormatBytes(value: ValueOf<'verbatim'>): Buffer {
  return value.formatBytes ?? Buffer.from(value.format)
}

/**
 * The bigint node-redis' RESP3 decoder reads from a `(` reply: an optional
 * sign, then every byte taken as a digit without a check, so a text that is
 * not a number still gives one (`''` is `0n`).
 */
function readBigNumber(text: Buffer): bigint {
  const signed = text[0] === 0x2b || text[0] === 0x2d
  let value = 0n
  for (const byte of signed ? text.subarray(1) : text) {
    value = value * 10n + BigInt(byte - 0x30)
  }
  return text[0] === 0x2d ? -value : value
}
