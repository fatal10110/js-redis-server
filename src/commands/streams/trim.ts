import { asciiUpperCase } from '../../core/ascii-case'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import type { RedisStreamData, StreamId } from '../../state/data-types'
import {
  markNodeEntriesDeleted,
  STREAM_NODE_MAX_ENTRIES,
  streamNodes,
} from '../../state/stream-nodes'
import { parseInt64Token } from '../helpers'
import { compareStreamId, parseExactId } from './ids'

type TrimStrategy =
  { strategy: 'maxlen'; count: bigint } | { strategy: 'minid'; minId: StreamId }

// Trim specification shared by XADD and XTRIM.
export type TrimSpec = TrimStrategy & {
  approximate: boolean
  // The most entries one call may remove; 0 is unlimited.
  limit: bigint
}

// What `~` without LIMIT may remove at most: 100 full nodes.
const DEFAULT_APPROXIMATE_LIMIT = BigInt(100 * STREAM_NODE_MAX_ENTRIES)

type StreamTrimOptions = {
  trim: TrimSpec | undefined
  nomkstream: boolean
  // Index of the first token that is not an option (XADD's ID).
  nextIndex: number
}

/**
 * The option loop XADD and XTRIM share (`streamParseAddOrTrimArgsOrReply`).
 * Options come in any order and may repeat, except the strategy. A token that
 * is no option, or an option missing its argument, goes to `parseOther`: XADD
 * reads its ID there and stops, XTRIM refuses it.
 */
export function parseStreamTrimOptions(
  input: readonly Buffer[],
  index: number,
  command: { xadd: boolean; parseOther: (token: Buffer) => void },
): StreamTrimOptions {
  let strategy: TrimStrategy | undefined
  let approximate = false
  let limit: bigint | undefined
  let nomkstream = false
  let cursor = index

  while (cursor < input.length) {
    const option = asciiUpperCase(input[cursor].toString())
    const hasArgument = cursor + 1 < input.length

    if ((option === 'MAXLEN' || option === 'MINID') && hasArgument) {
      if (strategy) throw errors.streamTrimStrategyConflict()
      cursor++
      const modifier = input[cursor].toString()
      if ((modifier === '~' || modifier === '=') && cursor + 1 < input.length) {
        approximate = modifier === '~'
        cursor++
      }
      strategy = parseStrategy(option, input[cursor])
      cursor++
      continue
    }

    if (option === 'LIMIT' && hasArgument) {
      limit = parseInt64Token(input[cursor + 1])
      if (limit < 0n) throw errors.streamLimitNegative()
      cursor += 2
      continue
    }

    if (command.xadd && option === 'NOMKSTREAM') {
      nomkstream = true
      cursor++
      continue
    }

    command.parseOther(input[cursor])
    break
  }

  if (limit && !strategy) throw errors.streamLimitRequiresStrategy()
  if (!command.xadd && !strategy) throw errors.xtrimStrategyRequired()
  if (limit !== undefined && !approximate) {
    throw errors.streamLimitRequiresApprox()
  }

  return {
    trim: strategy && {
      ...strategy,
      approximate,
      limit: limit ?? (approximate ? DEFAULT_APPROXIMATE_LIMIT : 0n),
    },
    nomkstream,
    nextIndex: cursor,
  }
}

function parseStrategy(
  option: 'MAXLEN' | 'MINID',
  threshold: Buffer,
): TrimStrategy {
  if (option === 'MINID') {
    return { strategy: 'minid', minId: parseExactId(threshold.toString()) }
  }

  const count = parseInt64Token(threshold)
  if (count < 0n) throw errors.streamMaxlenNegative()
  return { strategy: 'maxlen', count }
}

/** XTRIM's `<MAXLEN | MINID> [= | ~] threshold [LIMIT count]`. */
export function createTrimSpecSchema() {
  return t.custom<TrimSpec>({ min: 2 }, (input, index, ctx) => {
    if (input.length - index < 2) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    const { trim, nextIndex } = parseStreamTrimOptions(input, index, {
      xadd: false,
      parseOther: () => {
        throw errors.syntax()
      },
    })
    if (!trim) throw errors.xtrimStrategyRequired()
    return { value: trim, nextIndex }
  })
}

/**
 * `streamTrim()`: drop whole nodes from the head while the threshold and
 * `limit` allow it, then, for an exact trim, the rest from inside the next
 * node. Trimming never moves max-deleted-entry-id (XDEL does).
 */
export function applyTrim(stream: RedisStreamData, spec: TrimSpec): number {
  const nodes = streamNodes(stream)
  let removed = 0

  while (nodes.length > 0) {
    const node = nodes[0]
    const length = stream.entries.length
    if (spec.strategy === 'maxlen' && BigInt(length) <= spec.count) break
    if (spec.limit > 0n && BigInt(removed + node.entries) > spec.limit) break

    const wholeNode =
      spec.strategy === 'maxlen'
        ? BigInt(length - node.entries) >= spec.count
        : compareStreamId(node.lastId, spec.minId) < 0
    if (wholeNode) {
      nodes.shift()
      stream.entries.splice(0, node.entries)
      removed += node.entries
      continue
    }

    if (spec.approximate) break

    const excess = countExcess(stream, spec)
    stream.entries.splice(0, excess)
    markNodeEntriesDeleted(node, excess)
    removed += excess
    break
  }

  return removed
}

/** How many entries at the head an exact trim still has to remove. */
function countExcess(stream: RedisStreamData, spec: TrimSpec): number {
  if (spec.strategy === 'maxlen') {
    return stream.entries.length - Number(spec.count)
  }

  const kept = stream.entries.findIndex(
    entry => compareStreamId(entry.id, spec.minId) >= 0,
  )
  return kept === -1 ? stream.entries.length : kept
}
