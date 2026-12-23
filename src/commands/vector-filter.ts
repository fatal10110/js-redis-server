import { scanDoubleToken } from '../core/double-token'
import { RedisCommandError } from '../core/redis-error'
import { asCString } from '../core/subcommand-errors'
import type { StoredView } from '../state'

// The FILTER expressions of VSIM (#349): a boolean expression over the JSON
// attributes of an element, as redis@8.0.0 modules/vector-sets/expr.c compiles
// and runs it. Text is held as latin1 strings, one character per byte.

type Scalar = number | string
type FilterValue = Scalar | Scalar[]

type Operator = {
  precedence: number
  arity: 1 | 2
  /** `a` is the left operand, and the only one of a unary operator. */
  apply: (a: FilterValue, b: FilterValue) => number | boolean
}

type Token =
  | { kind: 'value'; value: FilterValue }
  | { kind: 'selector'; name: string }
  | { kind: 'operator'; operator: Operator }
  | { kind: 'open' }
  | { kind: 'close' }

type Instruction = Exclude<Token, { kind: 'open' | 'close' }>

/** Tells whether an element with these attributes passes the filter. */
export type VectorFilter = (
  attributes: StoredView<Buffer> | undefined,
) => boolean

/** Compiles `expression`, or throws the error VSIM replies to a malformed one. */
export function compileVectorFilter(expression: Buffer): VectorFilter {
  const text = asCString(expression).toString('latin1')
  const { tokens, end } = tokenize(text)
  // Only the tokenizer knows where it stopped.
  const program = tokens && compile(tokens)
  if (!program) {
    const position = tokens || end >= expression.length ? 0 : end
    // The reply is cut at the line ends it finishes with.
    const near = text.slice(position).replace(/[\r\n]+$/, '')
    throw new RedisCommandError(
      Buffer.from(`syntax error in FILTER expression near: ${near}`, 'latin1'),
    )
  }
  return attributes =>
    attributes !== undefined && run(program, attributes.toString('latin1'))
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/** `strtod()` of the whole string, 0 when it is no number. */
function toNumber(value: FilterValue): number {
  if (typeof value === 'number') return value
  // A tuple, or a string longer than the buffer it is copied to.
  if (typeof value !== 'string' || value.length > 127) return 0
  const text = value.replace(/^[ \t\n\v\f\r]+/, '')
  if (/^[+-]?nan(?:\(\w*\))?$/i.test(text)) return NaN
  return scanDoubleToken(text, true)?.value ?? 0
}

/** A NaN and an empty tuple are true. */
function toBoolean(value: FilterValue): boolean {
  return value !== 0 && value !== ''
}

function equal(a: FilterValue, b: FilterValue): boolean {
  if (typeof a === 'string' && typeof b === 'string') return a === b
  return toNumber(a) === toNumber(b)
}

/** C `pow()`, which JavaScript departs from for a base of 1 or -1. */
function power(base: number, exponent: number): number {
  if (base === 1) return 1
  if (base === -1 && Math.abs(exponent) === Infinity) return 1
  return base ** exponent
}

// ---------------------------------------------------------------------------
// Operators
// ---------------------------------------------------------------------------

const numeric = (
  precedence: number,
  apply: (a: number, b: number) => number | boolean,
): Operator => ({
  precedence,
  arity: 2,
  apply: (a, b) => apply(toNumber(a), toNumber(b)),
})

const not: Operator = { precedence: 6, arity: 1, apply: a => !toBoolean(a) }
const and: Operator = {
  precedence: 1,
  arity: 2,
  apply: (a, b) => toBoolean(a) && toBoolean(b),
}
const or: Operator = {
  precedence: 0,
  arity: 2,
  apply: (a, b) => toBoolean(a) || toBoolean(b),
}
const pow = numeric(5, power)

const OPERATORS = new Map<string, Token>([
  ['(', { kind: 'open' }],
  [')', { kind: 'close' }],
  ...Object.entries<Operator>({
    '!': not,
    not,
    '**': pow,
    '*': numeric(4, (a, b) => a * b),
    '/': numeric(4, (a, b) => a / b),
    '%': numeric(4, (a, b) => a % b),
    '+': numeric(3, (a, b) => a + b),
    '-': numeric(3, (a, b) => a - b),
    '>': numeric(2, (a, b) => a > b),
    '>=': numeric(2, (a, b) => a >= b),
    '<': numeric(2, (a, b) => a < b),
    '<=': numeric(2, (a, b) => a <= b),
    '==': { precedence: 2, arity: 2, apply: equal },
    '!=': { precedence: 2, arity: 2, apply: (a, b) => !equal(a, b) },
    in: {
      precedence: 2,
      arity: 2,
      apply: (a, b) => Array.isArray(b) && b.some(item => equal(a, item)),
    },
    and,
    '&&': and,
    or,
    '||': or,
  }).map(([name, operator]): [string, Token] => [
    name,
    { kind: 'operator', operator },
  ]),
])
const LONGEST_OPERATOR = 3

// ---------------------------------------------------------------------------
// Tokenizer
// ---------------------------------------------------------------------------

/** What was read, unless it is malformed, and where reading stopped. */
type Read<T> = { read?: T; end: number }

/** The end of what the sticky `pattern` matches at `position`. */
function skip(pattern: RegExp, text: string, position: number): number {
  pattern.lastIndex = position
  return pattern.test(text) ? pattern.lastIndex : position
}

const skipSpaces = (text: string, position: number) =>
  skip(/[ \t\n\v\f\r]+/y, text, position)

function tokenize(text: string): { tokens?: Token[]; end: number } {
  const tokens: Token[] = []
  let position = skipSpaces(text, 0)
  while (position < text.length) {
    const { read, end } = readToken(text, position, tokens.at(-1))
    if (!read) return { end }
    tokens.push(read)
    position = skipSpaces(text, end)
  }
  return { tokens, end: position }
}

function readToken(
  text: string,
  position: number,
  previous: Token | undefined,
): Read<Token> {
  // After a value a minus is the operator.
  const signed =
    !previous || previous.kind === 'operator' || previous.kind === 'open'
  const start = text.slice(position, position + 2)
  if ((signed ? /^-?\d/ : /^\d/).test(start)) {
    return asValue(readNumber(text, position))
  }
  const char = text[position]
  if (char === '"' || char === "'") return asValue(readString(text, position))
  if (char === '[') return asValue(readTuple(text, position))
  // The dot that ends the text is a selector without a name.
  if (/^\.(?:[\w-]|$)/.test(start)) {
    const end = skip(/[\w-]+/y, text, position + 1)
    const name = text.slice(position + 1, end)
    return { read: { kind: 'selector', name }, end }
  }
  return readOperator(text, position)
}

function asValue({ read, end }: Read<FilterValue>): Read<Token> {
  if (read === undefined) return { end }
  return { read: { kind: 'value', value: read }, end }
}

/** The longest operator that starts the run of operator characters. */
function readOperator(text: string, position: number): Read<Token> {
  const runEnd = skip(/[a-zA-Z+\-*%/!()<>=|&]+/y, text, position)
  for (let length = LONGEST_OPERATOR; length > 0; length--) {
    const end = position + length
    const read = OPERATORS.get(text.slice(position, end))
    if (read && end <= runEnd) return { read, end }
  }
  return { end: runEnd }
}

function readNumber(text: string, position: number): Read<number> {
  // As many characters as its buffer holds; one more is an error.
  const end = skip(/-?[\d.eE]*/y, text, position)
  if (end - position > 63) return { end: position + 63 }
  return { read: scanDoubleToken(text.slice(position, end), false)?.value, end }
}

/** A backslash keeps the quote after it in the string, and stays there too. */
function readString(text: string, position: number): Read<string> {
  const quote = text[position]
  for (let i = position + 1; i < text.length; i++) {
    if (text[i] === '\\') i++
    else if (text[i] === quote) {
      return { read: text.slice(position + 1, i), end: i + 1 }
    }
  }
  return { end: text.length }
}

function readTuple(text: string, position: number): Read<Scalar[]> {
  const items: Scalar[] = []
  let next = skipSpaces(text, position + 1)
  while (text[next] !== ']') {
    const item = /["']/.test(text[next] ?? '')
      ? readString(text, next)
      : /[\d-]/.test(text[next] ?? '')
        ? readNumber(text, next)
        : { end: next }
    if (item.read === undefined) return { end: item.end }
    items.push(item.read)

    next = skipSpaces(text, item.end)
    if (text[next] === ']') break
    if (text[next] !== ',') return { end: next }
    next = skipSpaces(text, next + 1)
  }
  return { read: items, end: next + 1 }
}

// ---------------------------------------------------------------------------
// Compiler
// ---------------------------------------------------------------------------

/**
 * The tokens in postfix order. All that is checked is that every operator finds
 * enough values and that one value is left, so `1 2 +` compiles.
 */
function compile(tokens: readonly Token[]): Instruction[] | undefined {
  const program: Instruction[] = []
  const pending: Exclude<Token, { kind: 'value' | 'selector' | 'close' }>[] = []
  let depth = 0
  /** Moves the last pending operator to the program. */
  const emit = (): boolean => {
    const last = pending.pop()
    if (last?.kind !== 'operator' || depth < last.operator.arity) return false
    program.push(last)
    depth -= last.operator.arity - 1
    return true
  }

  for (const token of tokens) {
    if (token.kind === 'open') {
      pending.push(token)
    } else if (token.kind === 'close') {
      while (pending.at(-1)?.kind !== 'open') if (!emit()) return undefined
      pending.pop()
    } else if (token.kind === 'operator') {
      const { operator } = token
      for (;;) {
        const last = pending.at(-1)
        if (last?.kind !== 'operator') break
        const { precedence } = last.operator
        if (precedence < operator.precedence) break
        // Right associative.
        if (operator === pow && precedence === operator.precedence) break
        if (!emit()) return undefined
      }
      pending.push(token)
    } else {
      program.push(token)
      depth++
    }
  }
  while (pending.length > 0) if (!emit()) return undefined
  return depth === 1 ? program : undefined
}

// ---------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------

/** False as soon as a selector finds no value, whatever the rest says. */
function run(program: readonly Instruction[], json: string): boolean {
  let attributes: JsonValue | undefined
  const stack: FilterValue[] = []
  for (const instruction of program) {
    if (instruction.kind === 'value') {
      stack.push(instruction.value)
    } else if (instruction.kind === 'selector') {
      attributes ??= parseJson(json)
      const value = select(attributes, instruction.name)
      if (value === undefined) return false
      stack.push(value)
    } else {
      const { arity, apply } = instruction.operator
      const [a, b] = stack.splice(-arity)
      stack.push(Number(apply(a, b)))
    }
  }
  return toBoolean(stack[0])
}

/** The first member of that name, in any case, if a filter can hold its value. */
function select(
  attributes: JsonValue | undefined,
  name: string,
): FilterValue | undefined {
  if (!(attributes instanceof JsonObject)) return undefined
  if (name.length === 0 || name.length > 127) return undefined
  const member = attributes.members.find(
    ([key]) => key.toLowerCase() === name.toLowerCase(),
  )
  const value = member?.[1]
  if (typeof value === 'boolean') return Number(value)
  if (isScalar(value)) return value
  return Array.isArray(value) && value.every(isScalar) ? value : undefined
}

function isScalar(value: JsonValue | undefined): value is Scalar {
  return typeof value === 'number' || typeof value === 'string'
}

// ---------------------------------------------------------------------------
// JSON, as the cJSON.c next to expr.c reads it. Unlike JSON.parse it ignores
// what follows the value, keeps every member of a repeated name, takes numbers
// such as `01` and `1.` and any byte in a string, and ends a string at a NUL.
// ---------------------------------------------------------------------------

type JsonValue = Scalar | boolean | null | JsonValue[] | JsonObject

class JsonObject {
  constructor(readonly members: [name: string, value: JsonValue][]) {}
}

const JSON_NESTING_LIMIT = 1000

const JSON_ESCAPES: Record<string, string> = {
  b: '\b',
  f: '\f',
  n: '\n',
  r: '\r',
  t: '\t',
  '"': '"',
  '\\': '\\',
  '/': '/',
}

/** `undefined` for malformed JSON. */
function parseJson(text: string): JsonValue | undefined {
  const start = text.startsWith('\xef\xbb\xbf') ? 3 : 0
  return readJsonValue(text, skipJsonSpaces(text, start), 0).read
}

const skipJsonSpaces = (text: string, position: number) =>
  skip(/[\0- ]+/y, text, position)

function readJsonValue(
  text: string,
  position: number,
  depth: number,
): Read<JsonValue> {
  if (text.startsWith('null', position))
    return { read: null, end: position + 4 }
  if (text.startsWith('true', position))
    return { read: true, end: position + 4 }
  if (text.startsWith('false', position)) {
    return { read: false, end: position + 5 }
  }
  const char = text[position] ?? ''
  if (char === '"') return readJsonString(text, position)
  if (/[\d-]/.test(char)) return readJsonNumber(text, position)
  if (char === '[') {
    return readJsonItems(text, position, ']', depth, readJsonValue)
  }
  if (char === '{') {
    const { read, end } = readJsonItems(
      text,
      position,
      '}',
      depth,
      readJsonMember,
    )
    return { read: read && new JsonObject(read), end }
  }
  return { end: position }
}

/** The comma separated items up to `close`. */
function readJsonItems<T>(
  text: string,
  position: number,
  close: string,
  depth: number,
  readItem: (text: string, position: number, depth: number) => Read<T>,
): Read<T[]> {
  if (depth >= JSON_NESTING_LIMIT) return { end: position }
  const items: T[] = []
  let next = skipJsonSpaces(text, position + 1)
  if (text[next] === close) return { read: items, end: next + 1 }
  for (;;) {
    const { read, end } = readItem(text, next, depth + 1)
    if (read === undefined) return { end }
    items.push(read)
    next = skipJsonSpaces(text, end)
    if (text[next] === close) return { read: items, end: next + 1 }
    if (text[next] !== ',') return { end: next }
    next = skipJsonSpaces(text, next + 1)
  }
}

function readJsonMember(
  text: string,
  position: number,
  depth: number,
): Read<[string, JsonValue]> {
  const name = readJsonString(text, position)
  if (name.read === undefined) return { end: name.end }
  const colon = skipJsonSpaces(text, name.end)
  if (text[colon] !== ':') return { end: colon }
  const start = skipJsonSpaces(text, colon + 1)
  const { read, end } = readJsonValue(text, start, depth)
  return { read: read === undefined ? undefined : [name.read, read], end }
}

/** `strtod()` of the characters its buffer holds. */
function readJsonNumber(text: string, position: number): Read<number> {
  const digits = /^-?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/.exec(
    text.slice(position, position + 63),
  )?.[0]
  if (digits === undefined) return { end: position }
  return { read: Number(digits), end: position + digits.length }
}

function readJsonString(text: string, position: number): Read<string> {
  const { read, end } =
    text[position] === '"' ? readString(text, position) : { end: position }
  if (read === undefined) return { end }

  let value = ''
  for (let i = 0; i < read.length;) {
    if (read[i] !== '\\') {
      value += read[i++]
      continue
    }
    if (read[i + 1] === 'u') {
      const escape = readUnicodeEscape(read, i)
      if (escape.read === undefined) return { end }
      value += escape.read
      i = escape.end
      continue
    }
    const char = JSON_ESCAPES[read[i + 1]]
    if (char === undefined) return { end }
    value += char
    i += 2
  }
  return { read: value.split('\0', 1)[0], end }
}

/** The UTF-8 bytes of a `\uXXXX`, or of the two that make a surrogate pair. */
function readUnicodeEscape(text: string, position: number): Read<string> {
  // Four characters that are no hex digits count as 0.
  const unit = (at: number) => {
    const digits = text.slice(at + 2, at + 6)
    return /^[\da-fA-F]{4}$/.test(digits) ? parseInt(digits, 16) : 0
  }
  let end = position + 6
  if (end > text.length) return { end: position }
  const units = [unit(position)]
  if (units[0] >= 0xdc00 && units[0] <= 0xdfff) return { end: position }
  if (units[0] >= 0xd800 && units[0] <= 0xdbff) {
    if (!text.startsWith('\\u', end) || end + 6 > text.length) {
      return { end: position }
    }
    units.push(unit(end))
    if (units[1] < 0xdc00 || units[1] > 0xdfff) return { end: position }
    end += 6
  }
  const bytes = Buffer.from(String.fromCharCode(...units))
  return { read: bytes.toString('latin1'), end }
}
