import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { numkeysGetKeys } from '../../core/key-specs'
import { t, type ParseContext } from '../../core/command-schema'
import type { CompatibilityProfile } from '../../core/compatibility/profile'
import type { RedisExecutionContext } from '../../core/redis-context'
import { parseString2dToken } from '../../core/double-token'
import { INT64_MAX, clampInt64 } from '../../core/int64'
import {
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
  errors,
} from '../../core/redis-error'
import { RedisResult } from '../../core/redis-result'
import { RedisValue } from '../../core/redis-value'
import type {
  RedisDatabase,
  RedisDataValue,
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state'
import { replicaValueOf } from '../../state/replica-replay'
import {
  array,
  integer,
  parseClampedInt64Token,
  parseInt64InRange,
  scorePairs,
} from '../helpers'
import { getSortedMembers, storeZsetMembers } from './helpers'

// ZUNIONSTORE/ZINTERSTORE/ZUNION/ZINTER/ZDIFF/ZDIFFSTORE/ZINTERCARD.
// Source keys may be sorted sets OR plain sets (a set is treated as a zset with
// every member scored 1). WEIGHTS multiply each source's scores before they are
// combined; AGGREGATE (SUM default, MIN, MAX) controls how scores merge. ZDIFF
// has neither WEIGHTS nor AGGREGATE — it just subtracts members, keeping the
// scores from the first key. STORE variants write the result to a destination
// key (deleting it when the result is empty) and reply with the cardinality.

type Aggregate = 'sum' | 'min' | 'max'

type SetOpOptions = {
  weights?: number[]
  aggregate: Aggregate
  withScores: boolean
}

/**
 * What the family parses up front. The options stay raw until the sources have
 * been looked up, because real Redis parses them only then: a source of the
 * wrong type answers WRONGTYPE before any option error.
 */
type SetOpArgs = {
  destination?: Buffer
  keys: Buffer[]
  options: readonly Buffer[]
}

type SetOpSource = {
  members: Map<string, RedisSortedSetMember>
  weight: number
}

type ParserOptions = {
  hasDest: boolean
  weightsAggregate: boolean
}

// ---------------------------------------------------------------- shared logic

function getScoredMembers(
  db: RedisDatabase,
  key: Buffer,
): Map<string, RedisSortedSetMember> {
  switch (db.getType(key)) {
    case null:
      return new Map()
    case 'zset':
      return scoredMembers(db.readSortedSet(key))
    case 'set':
      return scoredMembers(db.readSet(key))
    default:
      throw new WrongTypeRedisError()
  }
}

/** The members of a source; none if it is missing or of another type. */
function scoredMembers(
  source: StoredView<RedisDataValue> | null,
): Map<string, RedisSortedSetMember> {
  if (source?.type === 'zset') {
    return new Map(
      Array.from(source.members, ([hex, m]) => [
        hex,
        { member: m.member, score: m.score },
      ]),
    )
  }

  if (source?.type === 'set') {
    return new Map(
      Array.from(source.members, ([hex, member]) => [
        hex,
        { member, score: 1 },
      ]),
    )
  }

  return new Map()
}

function nanToZero(score: number): number {
  return Number.isNaN(score) ? 0 : score
}

// The comparisons are Redis' own: `value` is ignored when it is NaN, which
// Math.min / Math.max would propagate.
function aggregateScores(
  target: number,
  value: number,
  aggregate: Aggregate,
): number {
  if (aggregate === 'min') return value < target ? value : target
  if (aggregate === 'max') return value > target ? value : target
  const sum = target + value
  // SUM of +inf and -inf is NaN; Redis stores 0 in that case.
  return Number.isNaN(sum) ? 0 : sum
}

/**
 * Real Redis combines the sources of a union or an intersection from the
 * smallest to the largest, whatever order they were given in: it shows in the
 * rounding of a sum, and in which infinity or NaN comes first.
 */
function weightedSources(
  sources: Map<string, RedisSortedSetMember>[],
  weights: number[] | undefined,
): SetOpSource[] {
  return sources
    .map((members, i) => ({ members, weight: weights ? weights[i]! : 1 }))
    .sort((a, b) => a.members.size - b.members.size)
}

function computeUnion(
  sources: Map<string, RedisSortedSetMember>[],
  weights: number[] | undefined,
  aggregate: Aggregate,
): Map<string, RedisSortedSetMember> {
  const result = new Map<string, RedisSortedSetMember>()
  for (const { members, weight } of weightedSources(sources, weights)) {
    for (const [hex, { member, score }] of members) {
      const weighted = nanToZero(weight * score)
      const existing = result.get(hex)
      if (!existing) {
        result.set(hex, { member, score: weighted })
        continue
      }
      existing.score = aggregateScores(existing.score, weighted, aggregate)
    }
  }
  return result
}

function computeIntersection(
  sources: Map<string, RedisSortedSetMember>[],
  weights: number[] | undefined,
  aggregate: Aggregate,
): Map<string, RedisSortedSetMember> {
  const result = new Map<string, RedisSortedSetMember>()
  const [first, ...rest] = weightedSources(sources, weights)
  if (!first) return result
  for (const [hex, { member, score }] of first.members) {
    // Only the first source's NaN (0 * inf) becomes 0; a later one reaches
    // aggregateScores() as it is.
    let acc = nanToZero(first.weight * score)
    let present = true
    for (const { members, weight } of rest) {
      const entry = members.get(hex)
      if (!entry) {
        present = false
        break
      }
      acc = aggregateScores(acc, weight * entry.score, aggregate)
    }
    if (present) result.set(hex, { member, score: acc })
  }
  return result
}

function computeDifference(
  sources: Map<string, RedisSortedSetMember>[],
): Map<string, RedisSortedSetMember> {
  const [first, ...rest] = sources
  const result = new Map(first)
  for (const source of rest) {
    for (const hex of source.keys()) result.delete(hex)
  }
  return result
}

function buildScoredResult(
  members: Map<string, RedisSortedSetMember>,
  withScores: boolean,
): RedisResult {
  const sorted = getSortedMembers({
    type: 'zset',
    members,
  } as RedisSortedSetData)
  if (withScores) {
    return RedisResult.create(scorePairs(sorted))
  }
  return array(sorted.map(entry => RedisValue.bulkString(entry.member)))
}

type Combine = (
  sources: Map<string, RedisSortedSetMember>[],
  options: SetOpOptions,
) => Map<string, RedisSortedSetMember>

/** Runs a STORE variant. A replica combines its own sources. */
function storeSetOp(
  args: SetOpArgs,
  ctx: RedisExecutionContext,
  parser: ParserOptions,
  combine: Combine,
): RedisResult {
  const { db, server } = ctx
  const destination = args.destination!
  const { sources, options } = readSetOp(args, ctx, parser)
  const members = combine(sources, options)
  if (members.size === 0) {
    db.delete(destination)
    return integer(0)
  }
  storeZsetMembers(db, server, destination, members, replica =>
    combine(
      args.keys.map(key => scoredMembers(replicaValueOf(replica, db.id, key))),
      options,
    ),
  )
  return integer(members.size)
}

// ------------------------------------------------------------------- parsing

function parseWeight(token: Buffer, profile: CompatibilityProfile): number {
  const value = parseString2dToken(token, profile)
  if (value === undefined) throw errors.weightNotFloat()
  return value
}

function parseSetOp(
  input: readonly Buffer[],
  index: number,
  ctx: ParseContext,
  hasDest: boolean,
): SetOpArgs {
  let cursor = index

  let destination: Buffer | undefined
  if (hasDest) {
    destination = input[cursor]
    if (!destination) throw new WrongNumberOfArgumentsError(ctx.commandName)
    cursor++
  }

  const numkeysToken = input[cursor]
  if (!numkeysToken) throw new WrongNumberOfArgumentsError(ctx.commandName)
  cursor++

  const numkeys = parseClampedInt64Token(numkeysToken)
  if (numkeys <= 0)
    throw errors.atLeastOneInputKey(ctx.commandName, ctx.profile)
  if (cursor + numkeys > input.length) throw errors.syntax()

  const keys = input.slice(cursor, cursor + numkeys)
  return { destination, keys, options: input.slice(cursor + numkeys) }
}

function parseSetOpOptions(
  input: readonly Buffer[],
  numkeys: number,
  profile: CompatibilityProfile,
  options: ParserOptions,
): SetOpOptions {
  let cursor = 0
  let weights: number[] | undefined
  let aggregate: Aggregate = 'sum'
  let withScores = false

  while (cursor < input.length) {
    const option = asciiUpperCase(input[cursor]!.toString())

    // Too few arguments left for every weight is a syntax error, before any
    // weight is read (`remaining >= setnum + 1`, t_zset.c).
    if (
      options.weightsAggregate &&
      option === 'WEIGHTS' &&
      input.length - cursor >= numkeys + 1
    ) {
      cursor++
      weights = input
        .slice(cursor, cursor + numkeys)
        .map(token => parseWeight(token, profile))
      cursor += numkeys
      continue
    }

    if (options.weightsAggregate && option === 'AGGREGATE') {
      cursor++
      const token = input[cursor]
      if (!token) throw errors.syntax()
      const value = asciiUpperCase(token.toString())
      if (value === 'SUM') aggregate = 'sum'
      else if (value === 'MIN') aggregate = 'min'
      else if (value === 'MAX') aggregate = 'max'
      else throw errors.syntax()
      cursor++
      continue
    }

    // WITHSCORES is only valid for the non-store ZUNION/ZINTER/ZDIFF variants.
    if (!options.hasDest && option === 'WITHSCORES') {
      withScores = true
      cursor++
      continue
    }

    throw errors.syntax()
  }

  return { weights, aggregate, withScores }
}

function setOpSchema({ hasDest }: { hasDest: boolean }) {
  const layout = hasDest ? { min: 3, keys: [0] } : { min: 2 }
  return t.custom<SetOpArgs>(layout, (input, index, ctx) => ({
    value: parseSetOp(input, index, ctx, hasDest),
    nextIndex: input.length,
  }))
}

/** Looks every source up, then reads the options, in real Redis' order. */
function readSetOp(
  args: SetOpArgs,
  ctx: RedisExecutionContext,
  parser: ParserOptions,
): { sources: Map<string, RedisSortedSetMember>[]; options: SetOpOptions } {
  const sources = args.keys.map(k => getScoredMembers(ctx.db, k))
  const options = parseSetOpOptions(
    args.options,
    args.keys.length,
    ctx.server.profile,
    parser,
  )
  return { sources, options }
}

const UNION_INTER_STORE = { hasDest: true, weightsAggregate: true }
const UNION_INTER = { hasDest: false, weightsAggregate: true }
const DIFF_STORE = { hasDest: true, weightsAggregate: false }
const DIFF = { hasDest: false, weightsAggregate: false }

// ------------------------------------------------------------------- commands

export const zunionstoreCommand = defineCommand({
  name: 'zunionstore',
  rawKeys: numkeysGetKeys(1, 2, 3),
  schema: setOpSchema(UNION_INTER_STORE),
  flags: ['write', 'denyoom'],
  // Sources first, destination last, as `zunionInterDiffStoreGetKeys` lists
  // them: cluster routing answers for the first key's slot (#604).
  keys: args => [...args.keys, args.destination!],
  execute: (args, ctx) =>
    storeSetOp(
      args,
      ctx,
      UNION_INTER_STORE,
      (sources, { weights, aggregate }) =>
        computeUnion(sources, weights, aggregate),
    ),
})

export const zinterstoreCommand = defineCommand({
  name: 'zinterstore',
  rawKeys: numkeysGetKeys(1, 2, 3),
  schema: setOpSchema(UNION_INTER_STORE),
  flags: ['write', 'denyoom'],
  keys: args => [...args.keys, args.destination!],
  execute: (args, ctx) =>
    storeSetOp(
      args,
      ctx,
      UNION_INTER_STORE,
      (sources, { weights, aggregate }) =>
        computeIntersection(sources, weights, aggregate),
    ),
})

export const zdiffstoreCommand = defineCommand({
  name: 'zdiffstore',
  rawKeys: numkeysGetKeys(1, 2, 3),
  schema: setOpSchema(DIFF_STORE),
  flags: ['write', 'denyoom'],
  keys: args => [...args.keys, args.destination!],
  execute: (args, ctx) => storeSetOp(args, ctx, DIFF_STORE, computeDifference),
})

export const zunionCommand = defineCommand({
  name: 'zunion',
  rawKeys: numkeysGetKeys(0, 1, 2),
  schema: setOpSchema(UNION_INTER),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const { sources, options } = readSetOp(args, ctx, UNION_INTER)
    const result = computeUnion(sources, options.weights, options.aggregate)
    return buildScoredResult(result, options.withScores)
  },
})

export const zinterCommand = defineCommand({
  name: 'zinter',
  rawKeys: numkeysGetKeys(0, 1, 2),
  schema: setOpSchema(UNION_INTER),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const { sources, options } = readSetOp(args, ctx, UNION_INTER)
    const result = computeIntersection(
      sources,
      options.weights,
      options.aggregate,
    )
    return buildScoredResult(result, options.withScores)
  },
})

export const zdiffCommand = defineCommand({
  name: 'zdiff',
  rawKeys: numkeysGetKeys(0, 1, 2),
  schema: setOpSchema(DIFF),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const { sources, options } = readSetOp(args, ctx, DIFF)
    const result = computeDifference(sources)
    return buildScoredResult(result, options.withScores)
  },
})

// ZINTERCARD numkeys key [key ...] [LIMIT limit]
type ZintercardArgs = { keys: Buffer[]; options: readonly Buffer[] }

const zintercardSchema = t.custom<ZintercardArgs>((input, index, ctx) => {
  let cursor = index

  const numkeysToken = input[cursor]
  if (!numkeysToken) throw new WrongNumberOfArgumentsError(ctx.commandName)
  cursor++

  const numkeys = parseClampedInt64Token(numkeysToken)
  if (numkeys <= 0)
    throw errors.atLeastOneInputKey(ctx.commandName, ctx.profile)
  if (cursor + numkeys > input.length) throw errors.syntax()

  const keys = input.slice(cursor, cursor + numkeys)
  const options = input.slice(cursor + numkeys)
  return { value: { keys, options }, nextIndex: input.length }
})

function parseZintercardLimit(input: readonly Buffer[]): number {
  let cursor = 0
  let limit = 0
  // LIMIT may repeat: each value is validated as it is read, the last wins.
  while (cursor < input.length) {
    if (asciiUpperCase(input[cursor]!.toString()) !== 'LIMIT') {
      throw errors.syntax()
    }
    cursor++
    const limitToken = input[cursor]
    if (!limitToken) throw errors.syntax()
    limit = clampInt64(
      parseInt64InRange(limitToken, 0n, INT64_MAX, errors.limitCantBeNegative),
    )
    cursor++
  }

  return limit
}

export const zintercardCommand = defineCommand({
  name: 'zintercard',
  rawKeys: numkeysGetKeys(0, 1, 2),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: t.withLayout(zintercardSchema, { min: 2 }),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const sources = args.keys.map(k => getScoredMembers(ctx.db, k))
    const limit = parseZintercardLimit(args.options)
    const count = computeIntersection(sources, undefined, 'sum').size
    if (limit > 0) return integer(Math.min(count, limit))
    return integer(count)
  },
})
