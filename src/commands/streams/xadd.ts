import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import type { StreamId } from '../../state/data-types'
import { bulk } from '../helpers'
import {
  compareStreamId,
  formatStreamId,
  MAX_ID,
  MAX_ID_LENGTH,
  MAX_UINT64,
  parseExactId,
  parseUint64,
} from './ids'
import { applyTrim, parseStreamTrimOptions, type TrimSpec } from './trim'

// XADD id: "*", "<ms>-*" (seq null; 7.0+), "<ms>-<seq>", or "<ms>" (seq is 0).
type XaddId = '*' | { ms: bigint; seq: bigint | null }

function parseXaddId(spec: string, ctx: ParseContext): XaddId {
  if (spec === '*') return '*'

  const dash = spec.indexOf('-')
  if (
    dash !== -1 &&
    spec.slice(dash) === '-*' &&
    ctx.profile.has('xadd.auto-seq-id')
  ) {
    const ms = parseUint64(spec.slice(0, dash))
    if (ms === null || spec.length > MAX_ID_LENGTH) {
      throw errors.invalidStreamId()
    }
    return { ms, seq: null }
  }

  return parseExactId(spec)
}

function resolveXaddId(
  id: XaddId,
  lastId: StreamId,
  clockMs: number,
): StreamId {
  if (id === '*') return nextAutoId(lastId, clockMs)
  if (id.seq === null) return nextSeqForMs(id.ms, lastId)
  return { ms: id.ms, seq: id.seq }
}

function nextAutoId(lastId: StreamId, clockMs: number): StreamId {
  const now = BigInt(clockMs)
  if (now > lastId.ms) return { ms: now, seq: 0n }
  if (lastId.seq < MAX_UINT64) return { ms: lastId.ms, seq: lastId.seq + 1n }

  // Not the last possible ID: XADD refuses that before asking for the next.
  return { ms: lastId.ms + 1n, seq: 0n }
}

function nextSeqForMs(ms: bigint, lastId: StreamId): StreamId {
  if (ms > lastId.ms) return { ms, seq: 0n }
  if (ms < lastId.ms) {
    return { ms, seq: lastId.seq === MAX_UINT64 ? MAX_UINT64 : lastId.seq + 1n }
  }
  if (lastId.seq === MAX_UINT64) return { ms, seq: MAX_UINT64 }

  return { ms, seq: lastId.seq + 1n }
}

type XaddOptions = {
  id: XaddId
  nomkstream: boolean
  trim: TrimSpec | undefined
}

// Everything between the key and the fields: the options, then the ID.
function createXaddOptionsSchema() {
  return t.custom<XaddOptions>({ min: 1 }, (input, index, ctx) => {
    // Below XADD's table arity (-5) nothing is parsed.
    if (input.length + 1 < 5) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    let id: XaddId | undefined
    const { trim, nomkstream, nextIndex } = parseStreamTrimOptions(
      input,
      index,
      {
        xadd: true,
        parseOther: token => {
          id = parseXaddId(token.toString(), ctx)
        },
      },
    )
    // Options only: the missing ID shows as missing fields.
    if (id === undefined) throw fieldPairsError(ctx)
    return { value: { id, nomkstream, trim }, nextIndex: nextIndex + 1 }
  })
}

// Past XADD's table arity (-5), a missing or odd field/value tail is XADD's
// own check, which 6.2 words `wrong number of arguments for XADD`
// (`XADD s MAXLEN 10 *`, `XADD s * f v x`).
function fieldPairsError(ctx: ParseContext): Error {
  return ctx.profile.has('error.odd-pairs-arity-wording')
    ? new WrongNumberOfArgumentsError(ctx.commandName)
    : errors.legacyOddPairs('XADD')
}

type FieldList = Buffer[]

// Parses the trailing `field value [field value ...]` of XADD into a flat
// [field1, value1, ...] array, requiring at least one complete pair.
function createStreamFieldsSchema() {
  return t.custom<FieldList>(
    { min: 2 },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const fields: FieldList = []
      let cursor = index
      while (cursor < input.length) {
        const field = input[cursor]
        const value = input[cursor + 1]
        if (value === undefined) {
          throw fieldPairsError(ctx)
        }
        fields.push(field, value)
        cursor += 2
      }
      if (fields.length === 0) {
        throw fieldPairsError(ctx)
      }
      return { value: fields, nextIndex: cursor }
    },
  )
}

export const xaddCommand = defineCommand({
  name: 'xadd',
  schema: t.object({
    key: t.key(),
    options: createXaddOptionsSchema(),
    fields: createStreamFieldsSchema(),
  }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const { id, nomkstream, trim } = args.options
    // An explicit 0-0 is refused before the key is looked up.
    if (id !== '*' && id.ms === 0n && id.seq === 0n) {
      throw errors.streamIdNotGreaterThanZero()
    }

    if (nomkstream && ctx.db.getType(args.key) === null) {
      return bulk(null)
    }

    // With the events first, the key is signalled after those of the trim too.
    const signalsAfterTrim =
      trim !== undefined && ctx.server.profile.has('signal.events-first')
    const db = signalsAfterTrim ? ctx.db.signalling('none') : ctx.db
    const added = db.updateStream(args.key, stream => {
      if (compareStreamId(stream.lastId, MAX_ID) === 0) {
        throw errors.streamIdExhausted()
      }

      const next = resolveXaddId(id, stream.lastId, ctx.server.clock.now())

      // An id must be strictly greater than the stream's last id. lastId is
      // 0-0 for a brand-new stream and is retained even after XDEL empties the
      // stream, so this single comparison covers every case.
      if (compareStreamId(next, stream.lastId) <= 0) {
        throw errors.streamIdEqualOrSmaller()
      }

      stream.appendEntry(next, args.fields)
      const trimmed = trim ? stream.trim(value => applyTrim(value, trim)) : 0
      return { id: next, trimmed }
    })

    // The trim is part of the `xadd` write, and announced after it.
    if (added.trimmed > 0) {
      ctx.db
        .withOrigin('xtrim')
        .updateStream(args.key, stream => stream.announceTrim())
    }
    if (signalsAfterTrim) ctx.db.signalTracking(args.key)

    return bulk(Buffer.from(formatStreamId(added.id)))
  },
})
