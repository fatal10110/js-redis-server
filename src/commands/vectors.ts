import { equalsAscii } from '../core/ascii-case'
import {
  defineCommand,
  type CommandDefinition,
} from '../core/command-definition'
import { t, type CommandSchema } from '../core/command-schema'
import type { CompatibilityProfile } from '../core/compatibility'
import { parseString2dToken } from '../core/double-token'
import { clampInt64, INT64_MIN, parseInt64 } from '../core/int64'
import type { RedisExecutionContext } from '../core/redis-context'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { asCString } from '../core/subcommand-errors'
import type { StoredView } from '../state'
import type {
  RedisVectorSetData,
  RedisVectorSetElement,
  VectorQuantization,
} from '../state/data-types'
import {
  decodeVector,
  encodeVector,
  nearestElements,
  projectVector,
} from '../state/vector-set'
import {
  array,
  bulk,
  integer,
  randomElement,
  randomSample,
  scorePair,
} from './helpers'
import { compileVectorFilter, type VectorFilter } from './vector-filter'

// Vector sets (#347): the vectorset module Redis 8.0 is built with
// (redis@8.0.0 modules/vector-sets/vset.c). No Valkey has it.

type VectorSet = StoredView<RedisVectorSetData>

/**
 * A command of the module. The command table gives it no arity, so the command
 * itself refuses a wrong number of arguments: MULTI queues such a call. Its
 * name is in upper case there, whatever case the caller used. It announces
 * nothing, not even the deletion of an emptied set.
 */
function moduleCommand<TArgs>(
  definition: Pick<
    CommandDefinition<TArgs>,
    'name' | 'schema' | 'flags' | 'keys' | 'execute'
  >,
): CommandDefinition<TArgs> {
  return defineCommand({
    ...definition,
    since: { redis: '8.0.0' },
    unannounced: true,
    introspection: {
      name: definition.name,
      arity: -1,
      docs: { group: 'module', module: 'vectorset' },
    },
  })
}

/** Arguments after the name `min` to `max` in number, the first of them the key. */
function moduleArgs<TArgs>(
  name: string,
  min: number,
  max: number,
  read: (args: readonly Buffer[], profile: CompatibilityProfile) => TArgs,
): CommandSchema<TArgs> {
  return t.custom({ min, max, keys: [0] }, (input, _index, { profile }) => {
    if (input.length < min || input.length > max) {
      throw new WrongNumberOfArgumentsError(name)
    }
    return { value: read(input, profile), nextIndex: input.length }
  })
}

const keyArgs = (name: string) => moduleArgs(name, 1, 1, ([key]) => ({ key }))

const elementArgs = (name: string) =>
  moduleArgs(name, 2, 2, ([key, element]) => ({ key, element }))

/** The module compares its options as C strings. */
function isOption(token: Buffer, option: string): boolean {
  return equalsAscii(asCString(token), option)
}

function parseInteger(token: Buffer): bigint | undefined {
  return parseInt64(token.toString('latin1'))
}

function bool(value: boolean): RedisResult {
  return RedisResult.create(RedisValue.boolean(value))
}

function findElement(
  set: VectorSet | null,
  element: Buffer,
): StoredView<RedisVectorSetElement> | undefined {
  return set?.elements.get(element.toString('hex'))
}

/**
 * The set a command opens for writing. Real Redis signals such a key as
 * modified when the command ends, whatever it did, so a command that leaves the
 * key as it was calls `signalModified`; a key of another type is signalled here.
 */
function openForWriting(
  ctx: RedisExecutionContext,
  key: Buffer,
): VectorSet | null {
  const type = ctx.db.getType(key)
  if (type !== null && type !== 'vectorset') {
    ctx.db.signalModified(key)
    throw new WrongTypeRedisError()
  }
  return ctx.db.readVectorSet(key)
}

// ---------------------------------------------------------------------------
// VADD key [REDUCE dim] <FP32 blob | VALUES num value [value ...]> element
//      [CAS] [NOQUANT | Q8 | BIN] [EF n] [SETATTR attributes] [M n]
// ---------------------------------------------------------------------------

const DEFAULT_M = 16n
const MIN_M = 4n
const MAX_M = 4096n
const MAX_EF = 1_000_000n

type VaddArgs = {
  key: Buffer
  vector: Float32Array
  /** The REDUCE dimension, 0 without the option. */
  reduce: number
  element: Buffer
  quantization: VectorQuantization
  m: number
  attributes?: Buffer
}

/**
 * `parseVector()`: the vector at `index` and the index after it. `null` for
 * anything it refuses.
 */
function parseVector(
  args: readonly Buffer[],
  index: number,
  profile: CompatibilityProfile,
): { vector: Float32Array; nextIndex: number } | null {
  const format = args[index]
  const operand = args[index + 1]
  if (operand === undefined) return null
  const next = index + 2

  if (isOption(format, 'fp32')) {
    if (operand.length % 4 !== 0 || operand.length < 4) return null
    const vector = new Float32Array(operand.length / 4)
    for (let i = 0; i < vector.length; i++) {
      vector[i] = operand.readFloatLE(i * 4)
    }
    return { vector, nextIndex: next }
  }

  if (!isOption(format, 'values')) return null
  const dim = parseInteger(operand)
  if (dim === undefined || dim < 1n || dim > args.length - next) return null
  const vector = new Float32Array(Number(dim))
  for (let i = 0; i < vector.length; i++) {
    const value = parseString2dToken(args[next + i], profile)
    if (value === undefined) return null
    vector[i] = value
  }
  return { vector, nextIndex: next + vector.length }
}

/** `parseVector()` with the REDUCE that VADD takes in front of the vector. */
function parseReducedVector(
  args: readonly Buffer[],
  index: number,
  profile: CompatibilityProfile,
): { vector: Float32Array; reduce: number; nextIndex: number } | null {
  let reduce = 0
  let next = index
  if (isOption(args[next], 'reduce')) {
    const dim = parseInteger(args[next + 1])
    if (dim === undefined || dim <= 0n) return null
    // A uint32_t takes it: 2^32 is no REDUCE at all.
    reduce = Number(BigInt.asUintN(32, dim))
    next += 2
  }
  const parsed = parseVector(args, next, profile)
  return parsed && { ...parsed, reduce }
}

const vaddSchema = moduleArgs<VaddArgs>(
  'VADD',
  4,
  Infinity,
  (args, profile) => {
    const parsed = parseReducedVector(args, 1, profile)
    if (!parsed) throw new RedisCommandError('invalid vector specification')

    const { vector, reduce, nextIndex } = parsed
    if (nextIndex >= args.length) throw new WrongNumberOfArgumentsError('VADD')

    let quantization: VectorQuantization = 'int8'
    let m = DEFAULT_M
    let attributes: Buffer | undefined
    for (let i = nextIndex + 1; i < args.length; i++) {
      const option = args[i]
      const hasValue = i + 1 < args.length
      if (isOption(option, 'cas')) {
        // Only picks the neighbors in a thread; the reply is the same.
      } else if (isOption(option, 'ef') && hasValue) {
        const ef = parseInteger(args[++i])
        if (ef === undefined || ef <= 0n || ef > MAX_EF) {
          throw new RedisCommandError('invalid EF')
        }
      } else if (isOption(option, 'm') && hasValue) {
        const value = parseInteger(args[++i])
        if (value === undefined || value < MIN_M || value > MAX_M) {
          throw new RedisCommandError('invalid M')
        }
        m = value
      } else if (isOption(option, 'setattr') && hasValue) {
        attributes = args[++i]
      } else if (isOption(option, 'noquant')) {
        quantization = 'f32'
      } else if (isOption(option, 'bin')) {
        quantization = 'bin'
      } else if (isOption(option, 'q8')) {
        quantization = 'int8'
      } else {
        throw new RedisCommandError('invalid option after element')
      }
    }

    return {
      key: args[0],
      vector,
      reduce,
      element: args[nextIndex],
      quantization,
      m: Number(m),
      attributes,
    }
  },
)

/** Why VADD does not add to a set it did not create, in the order it checks. */
function vaddMismatch(set: VectorSet, args: VaddArgs): string | null {
  const { reduce, vector } = args
  if (set.quantization !== args.quantization) {
    return 'asked quantization mismatch with existing vector set'
  }
  if (set.m !== args.m) {
    return 'asked M value mismatch with existing vector set'
  }
  // A projected set wants its REDUCE repeated, and says so in these words.
  if (set.dim !== (set.inputDim ? reduce : vector.length)) {
    return `Vector dimension mismatch - got ${vector.length} but set has ${set.dim}`
  }
  if (reduce && !set.inputDim) {
    return 'cannot add projection to existing set without projection'
  }
  if (set.inputDim && vector.length !== set.inputDim) {
    return `Input dimension mismatch for projection - got ${vector.length} but projection expects ${set.inputDim}`
  }
  return null
}

export const vaddCommand = moduleCommand({
  name: 'VADD',
  schema: vaddSchema,
  flags: ['write', 'denyoom'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const { key, vector, reduce, element, quantization } = args
    const set = openForWriting(ctx, key)
    const mismatch = set && vaddMismatch(set, args)
    if (mismatch) {
      ctx.db.signalModified(key)
      throw new RedisCommandError(mismatch)
    }

    const encoded = encodeVector(
      reduce ? projectVector(vector, reduce) : vector,
      quantization,
    )
    // Redis 8.0.0 propagates an addition only, not a replaced vector.
    const db = findElement(set, element) ? ctx.db.unpropagated() : ctx.db
    const added = db.updateVectorSet(
      key,
      () => ({
        type: 'vectorset',
        uid: ctx.server.allocateVectorSetUid(),
        quantization,
        m: args.m,
        dim: reduce || vector.length,
        inputDim: reduce ? vector.length : 0,
        lastNodeId: 0,
        elements: new Map(),
      }),
      target => target.put(element, encoded, args.attributes),
    )
    return bool(added)
  },
})

// ---------------------------------------------------------------------------
// VREM key element, VSETATTR key element json
// ---------------------------------------------------------------------------

/** For an update of a set that was just read: it cannot be missing. */
function noSet(): never {
  throw new Error('The vector set is missing')
}

export const vremCommand = moduleCommand({
  name: 'VREM',
  schema: elementArgs('VREM'),
  flags: ['write'],
  keys: args => [args.key],
  execute: ({ key, element }, ctx) => {
    if (!findElement(openForWriting(ctx, key), element)) {
      ctx.db.signalModified(key)
      return bool(false)
    }
    ctx.db.updateVectorSet(key, noSet, set => set.delete(element))
    return bool(true)
  },
})

export const vsetattrCommand = moduleCommand({
  name: 'VSETATTR',
  schema: moduleArgs('VSETATTR', 3, 3, ([key, element, attributes]) => ({
    key,
    element,
    attributes,
  })),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: ({ key, element, attributes }, ctx) => {
    if (!findElement(openForWriting(ctx, key), element)) {
      ctx.db.signalModified(key)
      return bool(false)
    }
    ctx.db.updateVectorSet(key, noSet, set =>
      set.setAttributes(element, attributes),
    )
    return bool(true)
  },
})

// ---------------------------------------------------------------------------
// VCARD key, VDIM key, VGETATTR key element, VEMB key element [RAW]
// ---------------------------------------------------------------------------

export const vcardCommand = moduleCommand({
  name: 'VCARD',
  schema: keyArgs('VCARD'),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key }, ctx) =>
    integer(ctx.db.readVectorSet(key)?.elements.size ?? 0),
})

export const vdimCommand = moduleCommand({
  name: 'VDIM',
  schema: keyArgs('VDIM'),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key }, ctx) => {
    const set = ctx.db.readVectorSet(key)
    if (!set) throw new RedisCommandError('key does not exist')
    return integer(set.dim)
  },
})

export const vgetattrCommand = moduleCommand({
  name: 'VGETATTR',
  schema: elementArgs('VGETATTR'),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key, element }, ctx) =>
    bulk(findElement(ctx.db.readVectorSet(key), element)?.attributes ?? null),
})

export const vismemberCommand = moduleCommand({
  name: 'VISMEMBER',
  schema: elementArgs('VISMEMBER'),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: ({ key, element }, ctx) =>
    bool(findElement(ctx.db.readVectorSet(key), element) !== undefined),
})

export const vembCommand = moduleCommand({
  name: 'VEMB',
  schema: moduleArgs('VEMB', 2, Infinity, ([key, element, ...options]) => {
    if (!options.every(option => isOption(option, 'raw'))) {
      throw new RedisCommandError('invalid option')
    }
    return { key, element, raw: options.length > 0 }
  }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key, element, raw }, ctx) => {
    const set = ctx.db.readVectorSet(key)
    const found = findElement(set, element)
    if (!set || !found) return bulk(null)

    if (!raw) {
      return array(
        decodeVector(found, set.dim, set.quantization).map(component =>
          RedisValue.double(component),
        ),
      )
    }
    return array([
      RedisValue.simpleString(set.quantization),
      RedisValue.bulkString(found.vector),
      RedisValue.double(found.l2),
      ...(set.quantization === 'int8' ? [RedisValue.double(found.range)] : []),
    ])
  },
})

// ---------------------------------------------------------------------------
// VRANDMEMBER key [count]
// ---------------------------------------------------------------------------

export const vrandmemberCommand = moduleCommand({
  name: 'VRANDMEMBER',
  schema: moduleArgs('VRANDMEMBER', 1, 2, ([key, token]) => {
    const count = token && parseInteger(token)
    // Real Redis 8.0.0 crashes on INT64_MIN, whose magnitude overflows.
    if (token && (count === undefined || count === INT64_MIN)) {
      throw new RedisCommandError('COUNT value is not an integer')
    }
    return { key, count }
  }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: ({ key, count }, ctx) => {
    if (count === 0n) return array([])

    const elements = ctx.db.readVectorSet(key)?.elements
    const { random } = ctx.server
    if (count === undefined) {
      if (!elements) return bulk(null)
      return bulk(
        randomElement(elements.values(), elements.size, random)?.element ??
          null,
      )
    }
    if (!elements) return array([])

    const choices = Array.from(elements.values(), ({ element }) =>
      RedisValue.bulkString(element),
    )
    if (count > 0n)
      return array(randomSample(choices, clampInt64(count), random))
    return RedisResult.create(
      RedisValue.randomPicks(choices, -clampInt64(count), random),
    )
  },
})

// ---------------------------------------------------------------------------
// VINFO key
// ---------------------------------------------------------------------------

export const vinfoCommand = moduleCommand({
  name: 'VINFO',
  schema: keyArgs('VINFO'),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key }, ctx) => {
    const set = ctx.db.readVectorSet(key)
    if (!set) return RedisResult.create(RedisValue.nullArray())

    const withAttributes = Array.from(set.elements.values()).filter(
      element => element.attributes,
    )
    const fields: [string, RedisValue][] = [
      ['quant-type', RedisValue.simpleString(set.quantization)],
      ['hnsw-m', RedisValue.integer(set.m)],
      ['vector-dim', RedisValue.integer(set.dim)],
      ['projection-input-dim', RedisValue.integer(set.inputDim)],
      ['size', RedisValue.integer(set.elements.size)],
      // Without a graph every element is on the ground level. A real server
      // draws the level of each at random, 0 for three out of four.
      ['max-level', RedisValue.integer(0)],
      ['attributes-count', RedisValue.integer(withAttributes.length)],
      ['vset-uid', RedisValue.integer(set.uid)],
      ['hnsw-max-node-uid', RedisValue.integer(set.lastNodeId)],
    ]
    return RedisResult.create(
      RedisValue.map(
        fields.map(([name, value]) => [RedisValue.simpleString(name), value]),
      ),
    )
  },
})

// ---------------------------------------------------------------------------
// VSIM key <ELE element | FP32 blob | VALUES num value [value ...]>
//      [WITHSCORES] [COUNT n] [EPSILON distance] [EF n]
//      [FILTER expression] [FILTER-EF n] [TRUTH] [NOTHREAD]
// ---------------------------------------------------------------------------

const DEFAULT_COUNT = 10n
const DEFAULT_SEARCH_EF = 100n

type VsimOptions = {
  withScores: boolean
  count: bigint
  /** The largest distance to reply. */
  epsilon: number
  ef: bigint
  filter?: VectorFilter
}

/** The vector to search with, as long as those of the set, and what follows. */
function parseVsimQuery(
  set: VectorSet,
  query: readonly Buffer[],
  profile: CompatibilityProfile,
): { vector: Float32Array; options: readonly Buffer[] } {
  if (isOption(query[0], 'ele')) {
    const found = findElement(set, query[1])
    if (!found) throw new RedisCommandError('element not found in set')
    const vector = decodeVector(found, set.dim, set.quantization)
    return { vector: Float32Array.from(vector), options: query.slice(2) }
  }

  const parsed = parseVector(query, 0, profile)
  if (!parsed) throw new RedisCommandError('invalid vector specification')
  const { vector, nextIndex } = parsed
  const options = query.slice(nextIndex)
  if (vector.length === set.dim) return { vector, options }

  if (!set.inputDim) {
    throw new RedisCommandError(
      `Vector dimension mismatch - got ${vector.length} but set has ${set.dim}`,
    )
  }
  if (vector.length !== set.inputDim) {
    throw new RedisCommandError(
      `Input dimension mismatch for projection - got ${vector.length} but projection expects ${set.inputDim}`,
    )
  }
  return { vector: projectVector(vector, set.dim), options }
}

function parseVsimOptions(
  args: readonly Buffer[],
  profile: CompatibilityProfile,
): VsimOptions {
  const options: VsimOptions = {
    withScores: false,
    count: DEFAULT_COUNT,
    epsilon: 2,
    ef: DEFAULT_SEARCH_EF,
  }
  const positive = (token: Buffer, name: string): bigint => {
    const value = parseInteger(token)
    if (value === undefined || value <= 0n) {
      throw new RedisCommandError(`invalid ${name}`)
    }
    return value
  }
  for (let i = 0; i < args.length; i++) {
    const option = args[i]
    const hasValue = i + 1 < args.length
    if (isOption(option, 'withscores')) {
      options.withScores = true
    } else if (isOption(option, 'truth') || isOption(option, 'nothread')) {
      // Every search is a linear scan on the main thread.
    } else if (isOption(option, 'count') && hasValue) {
      options.count = positive(args[++i], 'COUNT')
    } else if (isOption(option, 'epsilon') && hasValue) {
      const epsilon = parseString2dToken(args[++i], profile)
      if (epsilon === undefined || epsilon <= 0) {
        throw new RedisCommandError('invalid EPSILON')
      }
      options.epsilon = Math.fround(epsilon)
    } else if (isOption(option, 'ef') && hasValue) {
      options.ef = positive(args[++i], 'EF')
    } else if (isOption(option, 'filter-ef') && hasValue) {
      // How many elements a search of the graph looks at: here it is all.
      positive(args[++i], 'FILTER-EF')
    } else if (isOption(option, 'filter') && hasValue) {
      options.filter = compileVectorFilter(args[++i])
    } else {
      throw new RedisCommandError('syntax error in VSIM command')
    }
  }
  return options
}

export const vsimCommand = moduleCommand({
  name: 'VSIM',
  // The key is looked up before anything after it is checked.
  schema: moduleArgs('VSIM', 3, Infinity, ([key, ...query]) => ({
    key,
    query,
  })),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: ({ key, query }, ctx) => {
    const set = ctx.db.readVectorSet(key)
    if (!set) return array([])

    const { profile } = ctx.server
    const { vector, options } = parseVsimQuery(set, query, profile)
    const { withScores, count, epsilon, ef, filter } = parseVsimOptions(
      options,
      profile,
    )

    // Only among equal scores does it matter that the search keeps EF elements.
    // A real 8.0.0 crashes on a COUNT or EF it cannot allocate.
    const limit = clampInt64(ef > count ? ef : count)
    const encoded = encodeVector(vector, set.quantization)
    const found = nearestElements(
      set,
      encoded,
      limit,
      filter && (({ attributes }) => filter(attributes)),
    )
    // The reply ends at the first one too far away, which a NaN never is.
    const tooFar = found.findIndex(({ distance }) => distance > epsilon)
    const nearest = found
      .slice(0, tooFar === -1 ? undefined : tooFar)
      .slice(0, clampInt64(count))
    if (!withScores) {
      return array(nearest.map(({ element }) => RedisValue.bulkString(element)))
    }
    return RedisResult.create(
      RedisValue.map(
        nearest.map(({ element, distance }) =>
          scorePair({ member: element, score: 1 - distance / 2 }),
        ),
      ),
    )
  },
})

// ---------------------------------------------------------------------------
// VLINKS key element [WITHSCORES]
// ---------------------------------------------------------------------------

export const vlinksCommand = moduleCommand({
  name: 'VLINKS',
  schema: moduleArgs('VLINKS', 2, 3, ([key, element, option]) => {
    if (option && !isOption(option, 'withscores')) {
      throw new WrongNumberOfArgumentsError('VLINKS')
    }
    return { key, element, withScores: option !== undefined }
  }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: ({ key, element, withScores }, ctx) => {
    const set = ctx.db.readVectorSet(key)
    const found = findElement(set, element)
    if (!set || !found) return bulk(null)

    // There is no graph: the nearest elements stand in for the links, on one
    // level, as many as level 0 of a real graph holds.
    const neighbors = nearestElements(set, found, set.m * 2)
    if (!withScores) {
      const names = neighbors.map(({ element }) =>
        RedisValue.bulkString(element),
      )
      return array([RedisValue.array(names)])
    }
    // A float32 here, a double in VSIM.
    const scores = neighbors.map(({ element, distance }) =>
      scorePair({ member: element, score: Math.fround(1 - distance / 2) }),
    )
    return array([RedisValue.map(scores)])
  },
})

export const vectorsCommands = [
  vaddCommand,
  vremCommand,
  vcardCommand,
  vdimCommand,
  vembCommand,
  vgetattrCommand,
  vsetattrCommand,
  vrandmemberCommand,
  vinfoCommand,
  vsimCommand,
  vlinksCommand,
  vismemberCommand,
]
