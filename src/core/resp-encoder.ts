import { RedisResult } from './redis-result'
import {
  RedisValue,
  bigNumberBytes,
  simpleStringBytes,
  verbatimFormatBytes,
} from './redis-value'
import { formatRedisDouble, type DoubleFormatProfile } from './double-format'

export type RespVersion = 2 | 3

/** The size random picks are encoded in, see {@link encodeRedisResultChunks}. */
const PICKS_CHUNK_BYTES = 64 * 1024

export type RespEncodeOptions = {
  version?: RespVersion
  /**
   * The server's compatibility profile. Decides how a `double` is spelled
   * (`%.17g` before Redis 7.2, `d2string()` after — see
   * {@link formatRedisDouble}); the default profile's spelling without it.
   */
  profile?: DoubleFormatProfile
}

export function encodeRedisResult(
  result: RedisResult,
  options?: RespEncodeOptions,
): Buffer {
  if (result.encoded) {
    return Buffer.from(result.encoded)
  }

  return encodeRedisValue(result.value, options)
}

/**
 * The bytes of {@link encodeRedisResult} in parts, each encoded when it is
 * asked for. Only random picks come in more than one part, on their own or as
 * replies inside EXEC's: their count has no limit (#706), so a writer that
 * sends each part before it takes the next never holds the whole reply.
 */
export function* encodeRedisResultChunks(
  result: RedisResult,
  options?: RespEncodeOptions,
): Generator<Buffer, void, undefined> {
  const { value } = result
  if (result.encoded || !(isRandomPicks(value) || holdsRandomPicks(value))) {
    yield encodeRedisResult(result, options)
    return
  }

  if (isRandomPicks(value)) {
    yield* encodeRandomPicks(value, options)
    return
  }

  yield Buffer.from(`*${value.items.length}\r\n`)
  for (const item of value.items) {
    yield* encodeRedisResultChunks(RedisResult.create(item), options)
  }
}

export function encodeRedisValue(
  value: RedisValue,
  options?: RespEncodeOptions,
): Buffer {
  if (isRandomPicks(value)) {
    return Buffer.concat([...encodeRandomPicks(value, options)])
  }

  const version = options?.version ?? 2
  if (version === 3) {
    return encodeResp3(value, options?.profile)
  }

  return encodeResp2(value, options?.profile)
}

type RandomPicksValue = Extract<
  RedisValue,
  { kind: 'array' | 'flat-pairs' }
> & {
  picks: object
}

function isRandomPicks(value: RedisValue): value is RandomPicksValue {
  return (
    (value.kind === 'array' || value.kind === 'flat-pairs') &&
    value.picks !== undefined
  )
}

function holdsRandomPicks(
  value: RedisValue,
): value is Extract<RedisValue, { kind: 'array' }> {
  return value.kind === 'array' && value.items.some(isRandomPicks)
}

/** Draws the picks as it goes, and encodes each distinct choice once. */
function* encodeRandomPicks(
  value: RandomPicksValue,
  options: RespEncodeOptions | undefined,
): Generator<Buffer, void, undefined> {
  const { count, choices, random } = value.picks
  // RESP2 has no pairs: a picked pair is two elements of the array there.
  const flat = value.kind === 'flat-pairs' && (options?.version ?? 2) === 2
  yield Buffer.from(`*${flat ? count * 2 : count}\r\n`)

  const encodeChoice = (choice: (typeof choices)[number]): Buffer => {
    if (!Array.isArray(choice)) return encodeRedisValue(choice, options)
    if (!flat) return encodeRedisValue(RedisValue.array(choice), options)
    return Buffer.concat(choice.map(item => encodeRedisValue(item, options)))
  }

  const encoded: Buffer[] = []
  let frames: Buffer[] = []
  let bytes = 0
  for (let i = 0; i < count; i++) {
    const index = random.index(choices.length)
    const frame = (encoded[index] ??= encodeChoice(choices[index]))
    frames.push(frame)
    bytes += frame.length
    if (bytes >= PICKS_CHUNK_BYTES) {
      yield Buffer.concat(frames)
      frames = []
      bytes = 0
    }
  }
  if (frames.length > 0) yield Buffer.concat(frames)
}

function encodeResp2(
  value: RedisValue,
  profile: DoubleFormatProfile | undefined,
): Buffer {
  switch (value.kind) {
    case 'simple-string':
      return encodeLine('+', simpleStringBytes(value))
    case 'bulk-string':
      return encodeBulkString(value.value)
    case 'integer':
      return Buffer.from(`:${value.value.toString()}\r\n`)
    case 'double':
      return encodeBulkString(
        Buffer.from(value.text ?? formatRedisDouble(value.value, profile)),
      )
    case 'boolean':
      return Buffer.from(`:${value.value ? 1 : 0}\r\n`)
    case 'big-number':
      return encodeBulkString(bigNumberBytes(value))
    case 'verbatim':
      return encodeBulkString(value.value)
    case 'array':
      return encodeArray(value.items, profile, value.length)
    case 'set':
      return encodeArray(value.items, profile)
    case 'map':
      return encodeArray(
        value.entries.flatMap(([key, entryValue]) => [key, entryValue]),
        profile,
      )
    case 'map-pairs':
      return encodeArray(
        value.entries.map(([key, entryValue]) =>
          RedisValue.array([key, entryValue]),
        ),
        profile,
      )
    case 'flat-pairs':
      return encodeArray(
        value.entries.flatMap(([key, entryValue]) => [key, entryValue]),
        profile,
      )
    case 'push':
      return encodeArray(
        [
          { kind: 'bulk-string', value: Buffer.from(value.name) },
          ...value.items,
        ],
        profile,
      )
    case 'null':
      return encodeBulkString(null)
    case 'null-array':
      return Buffer.from('*-1\r\n')
    case 'error':
      return encodeError(value)
  }
}

function encodeResp3(
  value: RedisValue,
  profile: DoubleFormatProfile | undefined,
): Buffer {
  switch (value.kind) {
    case 'simple-string':
      return encodeLine('+', simpleStringBytes(value))
    case 'bulk-string':
      return encodeResp3BlobString(value.value)
    case 'integer':
      return Buffer.from(`:${value.value.toString()}\r\n`)
    case 'double':
      return Buffer.from(
        `,${value.text ?? formatRedisDouble(value.value, profile)}\r\n`,
      )
    case 'boolean':
      return Buffer.from(value.value ? '#t\r\n' : '#f\r\n')
    case 'big-number':
      return encodeLine('(', bigNumberBytes(value))
    case 'verbatim':
      return encodeResp3VerbatimString(verbatimFormatBytes(value), value.value)
    case 'array':
      return encodeResp3Array(value.items, profile, value.length)
    case 'set':
      return encodeResp3Set(value.items, profile)
    case 'map':
      return encodeResp3Map(value.entries, profile)
    case 'map-pairs':
      return encodeResp3Map(value.entries, profile)
    case 'flat-pairs':
      return encodeResp3Array(
        value.entries.map(([key, entryValue]) =>
          RedisValue.array([key, entryValue]),
        ),
        profile,
      )
    case 'push':
      return encodeResp3Push(value.name, value.items, profile)
    case 'null':
    case 'null-array':
      return Buffer.from('_\r\n')
    case 'error':
      return encodeError(value)
  }
}

function encodeArray(
  items: readonly RedisValue[],
  profile: DoubleFormatProfile | undefined,
  length = items.length,
): Buffer {
  return Buffer.concat([
    Buffer.from(`*${length}\r\n`),
    ...items.map(item => encodeResp2(item, profile)),
  ])
}

function encodeResp3Array(
  items: readonly RedisValue[],
  profile: DoubleFormatProfile | undefined,
  length = items.length,
): Buffer {
  return Buffer.concat([
    Buffer.from(`*${length}\r\n`),
    ...items.map(item => encodeResp3(item, profile)),
  ])
}

function encodeResp3Set(
  items: readonly RedisValue[],
  profile: DoubleFormatProfile | undefined,
): Buffer {
  return Buffer.concat([
    Buffer.from(`~${items.length}\r\n`),
    ...items.map(item => encodeResp3(item, profile)),
  ])
}

function encodeResp3Map(
  entries: readonly [RedisValue, RedisValue][],
  profile: DoubleFormatProfile | undefined,
): Buffer {
  const frames: Buffer[] = [Buffer.from(`%${entries.length}\r\n`)]
  for (const [key, value] of entries) {
    frames.push(encodeResp3(key, profile), encodeResp3(value, profile))
  }
  return Buffer.concat(frames)
}

function encodeResp3Push(
  name: string,
  items: readonly RedisValue[],
  profile: DoubleFormatProfile | undefined,
): Buffer {
  return Buffer.concat([
    Buffer.from(`>${items.length + 1}\r\n`),
    encodeResp3BlobString(Buffer.from(name)),
    ...items.map(item => encodeResp3(item, profile)),
  ])
}

/** A one-line frame: its type byte, the text, CRLF. */
function encodeLine(type: string, text: Buffer): Buffer {
  return Buffer.concat([Buffer.from(type), text, Buffer.from('\r\n')])
}

function encodeBulkString(value: Buffer | null): Buffer {
  if (value === null) {
    return Buffer.from('$-1\r\n')
  }

  return Buffer.concat([
    Buffer.from(`$${value.length}\r\n`),
    value,
    Buffer.from('\r\n'),
  ])
}

function encodeResp3BlobString(value: Buffer | null): Buffer {
  if (value === null) {
    return Buffer.from('_\r\n')
  }

  return encodeBulkString(value)
}

function encodeResp3VerbatimString(format: Buffer, value: Buffer): Buffer {
  if (format.length !== 3) {
    throw new Error(
      `RESP3 verbatim string format must be exactly 3 bytes, got ${JSON.stringify(format.toString())}`,
    )
  }

  const payload = Buffer.concat([format, Buffer.from(':'), value])
  return Buffer.concat([
    Buffer.from(`=${payload.length}\r\n`),
    payload,
    Buffer.from('\r\n'),
  ])
}

/**
 * Build a `-ERR ...` frame. The body is assembled as *bytes* rather than a
 * string so an error that echoes a token the client sent (an unknown
 * subcommand, say) reaches the wire byte for byte — real Redis echoes whatever
 * the client wrote, which need not be valid UTF-8, and a `toString()` round
 * trip would replace those bytes with U+FFFD.
 */
function encodeError(value: Extract<RedisValue, { kind: 'error' }>): Buffer {
  const body = value.messageBytes ?? Buffer.from(value.message)
  return encodeLine(
    '-',
    sanitizeErrorBytes(
      value.code ? Buffer.concat([Buffer.from(`${value.code} `), body]) : body,
    ),
  )
}

/**
 * Replace the two bytes that would end an error frame early. Real Redis uses
 * `sdsmapchars(s, "\r\n", "  ", 2)`, a 1:1 character map — so a `\r\n` run
 * becomes *two* spaces, not one. Collapsing runs is protocol-safe but changes
 * the byte count of every error reply that carries a newline (#388).
 *
 * Done on bytes rather than characters: `\r` and `\n` are single-byte, so the
 * result is the same for UTF-8 text, and it also works on a body that is not
 * valid UTF-8 at all.
 */
function sanitizeErrorBytes(value: Buffer): Buffer {
  const CR = 0x0d
  const LF = 0x0a
  const SPACE = 0x20
  let sanitized: Buffer | null = null
  for (let i = 0; i < value.length; i++) {
    if (value[i] !== CR && value[i] !== LF) {
      continue
    }
    sanitized ??= Buffer.from(value)
    sanitized[i] = SPACE
  }

  return sanitized ?? value
}
