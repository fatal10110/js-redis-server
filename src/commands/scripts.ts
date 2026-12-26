import { createHash } from 'node:crypto'
import {
  asciiLowerCase,
  asciiLowerToken,
  asciiUpperCase,
  asciiUpperToken,
} from '../core/ascii-case'
import { redisGlobMatch } from '../core/glob'
import { numkeysGetKeys } from '../core/key-specs'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import { RedisCommandError, errors } from '../core/redis-error'
import {
  isCompileError,
  luaReplyToRedisValue,
  renderFunctionError,
  renderScriptError,
  type LuaReplyValue,
  type RedisLuaRuntime,
} from '../core/lua-runtime'
import type { RedisExecutionContext } from '../core/redis-context'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import {
  isScriptShebangFlag,
  parseScriptShebang,
  SCRIPT_SHEBANG_FLAGS,
  type ParsedScript,
} from '../core/script-shebang'
import {
  parseFunctionDump,
  parseFunctionLibraryMetadata,
  type RedisFunctionDefinition,
  type RedisFunctionLibrary,
} from '../state'
import {
  array,
  bulk,
  expectSubcommandArgCount,
  helpReply,
  INT64_MAX,
  INT64_MIN,
  ok,
  parseInt64Token,
  subcommandArityError,
  subcommandSyntaxError,
  unknownSubcommandError,
} from './helpers'
import { functionHelpLines, scriptHelpLines } from './container-help'
import { commandSubcommandInfo } from './introspection'

type ScriptArgs = {
  subcommand: Buffer
  rest: Buffer[]
}

type EvalArgs = {
  script: Buffer
  numKeys: bigint
  rest: Buffer[]
}

type EvalShaArgs = {
  sha: string
  numKeys: bigint
  rest: Buffer[]
}

type FunctionArgs = {
  subcommand: Buffer
  rest: Buffer[]
}

type FcallArgs = {
  functionName: string
  // Raw: FCALL reads it only once it has found the function (runFunction).
  numKeys: Buffer
  rest: Buffer[]
}

export const scriptCommand = defineCommand({
  name: 'script',
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    rest: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('script|debug', 3),
      commandSubcommandInfo('script|exists', -3),
      commandSubcommandInfo('script|flush', -2),
      commandSubcommandInfo('script|help', 2),
      commandSubcommandInfo('script|kill', 2),
      commandSubcommandInfo('script|load', 3),
      commandSubcommandInfo('script|show', 3),
    ],
  },
  keys: () => [],
  execute: (args, ctx) => {
    switch (asciiLowerCase(args.subcommand.toString())) {
      case 'load':
        return scriptLoad(args, ctx)
      case 'exists':
        return scriptExists(args, ctx)
      case 'show':
        return scriptShow(args, ctx)
      case 'flush':
        return scriptFlush(args, ctx)
      case 'kill':
        return scriptKill(args, ctx)
      case 'debug':
        return scriptDebug(args, ctx)
      case 'help':
        return scriptHelp(args, ctx)
      default:
        throw unknownSubcommandError(
          'SCRIPT',
          args.subcommand,
          ctx.server.profile,
        )
    }
  },
})

export const evalCommand = defineCommand<EvalArgs>({
  name: 'eval',
  rawKeys: numkeysGetKeys(0, 2, 3),
  schema: t.object({
    script: t.bulk(),
    numKeys: evalNumKeysSchema(),
    rest: t.variadic(t.bulk()),
  }),
  flags: ['write', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: evalKeys,
  execute: async (args, ctx) => {
    const { keys, argv } = splitEvalArgs(args)
    return runLuaScript(args.script, keys, argv, ctx, { cache: true })
  },
})

export const evalshaCommand = defineCommand<EvalShaArgs>({
  name: 'evalsha',
  rawKeys: numkeysGetKeys(0, 2, 3),
  schema: t.object({
    sha: t.string(),
    numKeys: evalNumKeysSchema(),
    rest: t.variadic(t.bulk()),
  }),
  flags: ['write', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: evalKeys,
  execute: async (args, ctx) => {
    const script = ctx.server.scriptCache.get(args.sha)
    if (!script) {
      throw errors.noScript(ctx.server.profile)
    }

    const { keys, argv } = splitEvalArgs(args)
    return runLuaScript(script, keys, argv, ctx, { sha: args.sha })
  },
})

export const evalRoCommand = defineCommand<EvalArgs>({
  name: 'eval_ro',
  rawKeys: numkeysGetKeys(0, 2, 3),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: evalCommand.schema,
  flags: ['readonly', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: evalKeys,
  execute: async (args, ctx) => {
    const { keys, argv } = splitEvalArgs(args)
    return runLuaScript(args.script, keys, argv, ctx, {
      cache: true,
      readOnly: true,
    })
  },
})

export const evalshaRoCommand = defineCommand<EvalShaArgs>({
  name: 'evalsha_ro',
  rawKeys: numkeysGetKeys(0, 2, 3),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: evalshaCommand.schema,
  flags: ['readonly', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: evalKeys,
  execute: async (args, ctx) => {
    const script = ctx.server.scriptCache.get(args.sha)
    if (!script) {
      throw errors.noScript(ctx.server.profile)
    }

    const { keys, argv } = splitEvalArgs(args)
    return runLuaScript(script, keys, argv, ctx, {
      readOnly: true,
      sha: args.sha,
    })
  },
})

export const functionCommand = defineCommand<FunctionArgs>({
  name: 'function',
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    rest: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('function|load', -3),
      commandSubcommandInfo('function|delete', 3),
      commandSubcommandInfo('function|list', -2),
      commandSubcommandInfo('function|stats', 2),
      commandSubcommandInfo('function|dump', 2),
      commandSubcommandInfo('function|restore', -3),
      commandSubcommandInfo('function|flush', -2),
      commandSubcommandInfo('function|kill', 2),
      commandSubcommandInfo('function|help', 2),
    ],
  },
  keys: () => [],
  execute: (args, ctx) => {
    switch (asciiLowerCase(args.subcommand.toString())) {
      case 'load':
        return functionLoad(args, ctx)
      case 'delete':
        return functionDelete(args, ctx)
      case 'list':
        return functionList(args, ctx)
      case 'stats':
        return functionStats(args, ctx)
      case 'dump':
        return bulk(ctx.server.functionRegistry.dump())
      case 'restore':
        return functionRestore(args, ctx)
      case 'flush':
        return functionFlush(args, ctx)
      case 'kill':
        return functionKill(args, ctx)
      case 'help':
        return functionHelp(args, ctx)
      default:
        throw unknownSubcommandError(
          'FUNCTION',
          args.subcommand,
          ctx.server.profile,
        )
    }
  },
})

export const fcallCommand = defineCommand<FcallArgs>({
  name: 'fcall',
  rawKeys: numkeysGetKeys(0, 2, 3),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: t.object({
    functionName: t.string(),
    numKeys: t.bulk(),
    rest: t.variadic(t.bulk()),
  }),
  flags: ['write', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: fcallKeys,
  execute: (args, ctx) => runFunction(args, ctx, false),
})

export const fcallRoCommand = defineCommand<FcallArgs>({
  name: 'fcall_ro',
  rawKeys: numkeysGetKeys(0, 2, 3),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: fcallCommand.schema,
  flags: ['readonly', 'movablekeys', 'noscript'],
  capabilities: { scriptKeys: true, movableKeys: true },
  keys: fcallKeys,
  execute: (args, ctx) => runFunction(args, ctx, true),
})

export const scriptsCommands = [
  scriptCommand,
  evalCommand,
  evalshaCommand,
  evalRoCommand,
  evalshaRoCommand,
  functionCommand,
  fcallCommand,
  fcallRoCommand,
]

/**
 * Caches a script without running it. Like real Redis (every version), one
 * that does not compile is refused with the error EVAL would give and is not
 * cached, and so is one whose shebang Redis refuses (7.0+, see
 * {@link parseScriptShebang}). The shebang line is blanked for the compile.
 */
async function scriptLoad(
  args: ScriptArgs,
  ctx: RedisExecutionContext,
): Promise<RedisResult> {
  expectRestLength(args, 'SCRIPT', 1, ctx)
  const script = args.rest[0]
  const parsed = parseScriptShebang(script, ctx.server.profile)
  const runtime = await ctx.server.getLuaRuntime()
  const compileError = runtime.compile(parsed.body)
  if (compileError) {
    return RedisResult.create(
      luaReplyToRedisValue(
        renderScriptError(compileError, { profile: ctx.server.profile }),
      ),
    )
  }
  const sha = ctx.server.scriptCache.loadAndPropagate(script)
  return RedisResult.create(RedisValue.bulkString(Buffer.from(sha)))
}

function scriptExists(
  args: ScriptArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  // 6.2 has no `script|exists` arity check: no sha is an empty answer.
  if (
    args.rest.length === 0 &&
    ctx.server.profile.has('error.unknown-subcommand-dispatch-timing')
  ) {
    throw subcommandArityError('SCRIPT', args.subcommand, ctx.server.profile)
  }

  return array(
    args.rest.map(sha =>
      RedisValue.integer(ctx.server.scriptCache.exists(sha.toString()) ? 1 : 0),
    ),
  )
}

function scriptShow(args: ScriptArgs, ctx: RedisExecutionContext): RedisResult {
  // From 7.0 the subcommand lookup refuses it first; 6.2 has none.
  if (!ctx.server.profile.has('script.show')) {
    throw unknownSubcommandError('SCRIPT', args.subcommand, ctx.server.profile)
  }

  expectRestLength(args, 'SCRIPT', 1, ctx)
  const script = ctx.server.scriptCache.get(args.rest[0].toString())
  if (!script) {
    throw errors.noScript(ctx.server.profile)
  }
  return bulk(script)
}

function scriptFlush(
  args: ScriptArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  if (args.rest.length > 1) {
    throw errors.scriptFlushOption()
  }

  const mode = asciiUpperToken(args.rest[0])
  if (mode !== undefined && mode !== 'ASYNC' && mode !== 'SYNC') {
    throw errors.scriptFlushOption()
  }

  ctx.server.scriptCache.flush()
  return ok()
}

function scriptKill(args: ScriptArgs, ctx: RedisExecutionContext): RedisResult {
  expectRestLength(args, 'SCRIPT', 0, ctx)
  return RedisResult.error('No scripts in execution right now.', 'NOTBUSY')
}

function scriptDebug(
  args: ScriptArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  expectRestLength(args, 'SCRIPT', 1, ctx)
  const mode = asciiUpperCase(args.rest[0].toString())
  if (mode !== 'YES' && mode !== 'SYNC' && mode !== 'NO') {
    throw errors.scriptDebugMode()
  }

  if (ctx.transactionReplay) {
    throw new RedisCommandError(
      'SCRIPT DEBUG must be called outside a pipeline',
    )
  }

  return ok()
}

function scriptHelp(args: ScriptArgs, ctx: RedisExecutionContext): RedisResult {
  expectRestLength(args, 'SCRIPT', 0, ctx)
  return helpReply(scriptHelpLines(ctx.server.profile), ctx.server.profile)
}

function expectRestLength(
  args: ScriptArgs,
  container: 'SCRIPT' | 'FUNCTION',
  expected: number,
  ctx: RedisExecutionContext,
): void {
  expectSubcommandArgCount(
    container,
    args.subcommand,
    args.rest,
    expected,
    ctx.server.profile,
  )
}

/**
 * EVAL's numkeys: any int64 (`getLongLongFromObjectOrReply`), so a value past
 * the range or `-0` is `value is not an integer or out of range` while a
 * negative one reaches {@link evalNumKeys}.
 */
function evalNumKeysSchema() {
  return t.bigInteger({ min: INT64_MIN, max: INT64_MAX })
}

function evalKeys(args: Pick<EvalArgs, 'numKeys' | 'rest'>): readonly Buffer[] {
  return args.rest.slice(0, evalNumKeys(args))
}

function splitEvalArgs(args: EvalArgs | EvalShaArgs): {
  keys: Buffer[]
  argv: Buffer[]
} {
  return splitScriptArgs(args.rest, evalNumKeys(args))
}

/**
 * The key count, checked as evalGenericCommand and fcallCommandGeneric do
 * (redis@7.0.15 eval.c:498-501, functions.c:642-648): more than the
 * arguments, then negative (#519).
 */
function checkedNumKeys(numKeys: bigint, rest: readonly Buffer[]): number {
  if (numKeys > BigInt(rest.length)) {
    throw errors.wrongNumberOfKeys()
  }
  if (numKeys < 0n) {
    throw errors.negativeNumberOfKeys()
  }
  return Number(numKeys)
}

function evalNumKeys(args: Pick<EvalArgs, 'numKeys' | 'rest'>): number {
  return checkedNumKeys(args.numKeys, args.rest)
}

function splitScriptArgs(
  rest: readonly Buffer[],
  numKeys: number,
): { keys: Buffer[]; argv: Buffer[] } {
  return { keys: rest.slice(0, numKeys), argv: rest.slice(numKeys) }
}

async function runLuaScript(
  script: Buffer,
  keys: readonly Buffer[],
  argv: readonly Buffer[],
  ctx: RedisExecutionContext,
  options: {
    /** EVAL / EVAL_RO: cache the script for EVALSHA once it compiles. */
    cache?: boolean
    readOnly?: boolean
    /** EVALSHA / EVALSHA_RO: the script's SHA, as the client sent it. */
    sha?: string
  } = {},
): Promise<RedisResult> {
  // A shebang Redis refuses fails before anything is compiled or cached.
  const parsed = parseScriptShebang(script, ctx.server.profile)
  // The engine names the SHA of the body it ran; Redis names the script's.
  const sha =
    parsed.body === script
      ? undefined
      : () => asciiLowerCase(options.sha ?? scriptSha(script))
  const render = (value: LuaReplyValue) =>
    RedisResult.create(
      luaReplyToRedisValue(
        renderScriptError(value, { profile: ctx.server.profile, sha }),
        ctx.server.profile,
      ),
    )
  const runtime = await ctx.server.getLuaRuntime()

  // Redis caches a script once it compiles, before it checks the
  // shebang's flags against the call, so a refused script is cached.
  const refusal = scriptRunRefusal(parsed.flags, options.readOnly, ctx)
  if (refusal) {
    const compileError = runtime.compile(parsed.body)
    if (compileError) {
      return render(compileError)
    }
    if (options.cache) {
      ctx.server.scriptCache.load(script)
    }
    return RedisResult.fromError(refusal)
  }

  // On a cluster node a shebang script keeps to one slot unless it declares
  // `allow-cross-slot-keys`; a script without a shebang does not.
  const singleSlot =
    parsed.flags !== null && !parsed.flags.includes('allow-cross-slot-keys')
  // What the engine throws (a fault, a script its heap cannot hold) is this
  // server's own failure: the executor answers it as an internal error, and
  // the next call gets a fresh runtime after a fault (#539).
  const result = runtime.eval(parsed.body, keys, argv, ctx, {
    readOnly: options.readOnly === true || parsed.flags?.includes('no-writes'),
    ...(singleSlot && ctx.server.clusterEnabled
      ? { scriptSlot: { slot: declaredSlot(keys, ctx) } }
      : {}),
  })
  // Real Redis caches a script when it compiles, before it runs, so one
  // that fails at run time is cached and one that does not compile is not.
  if (options.cache && !isCompileError(result)) {
    ctx.server.scriptCache.load(script)
  }
  return render(result)
}

/**
 * The slot a script's declared keys pin it to (Redis's `original_c->slot`),
 * `null` when it declared none. The cluster policy has already refused
 * declared keys of two slots.
 */
function declaredSlot(
  keys: readonly Buffer[],
  ctx: RedisExecutionContext,
): number | null {
  const slot = ctx.server.clusterTopology.calculateSlotForKeys(keys)
  return slot === -1 ? null : slot
}

/**
 * Redis's `scriptPrepareForRun` checks of a script's declared flags against
 * the call, or `null` when it may run. A script without a shebang (`flags`
 * `null`) declares nothing and is never refused here. `allow-cross-slot-keys`
 * is read by `runLuaScript`; `allow-oom` and `allow-stale` are accepted but
 * change nothing: the server has no `maxmemory` and no stale replica for
 * them to relax.
 */
function scriptRunRefusal(
  flags: ParsedScript['flags'],
  readOnly: boolean | undefined,
  ctx: RedisExecutionContext,
): RedisCommandError | null {
  if (!flags) {
    return null
  }
  if (flags.includes('no-cluster') && ctx.server.clusterEnabled) {
    return new RedisCommandError(
      "Can not run script on cluster, 'no-cluster' flag is set.",
    )
  }
  if (readOnly && !flags.includes('no-writes')) {
    return new RedisCommandError(
      'Can not execute a script with write flag using *_ro command.',
    )
  }
  // Only EXEC gets here with it: a client's call was refused as a write.
  if (!flags.includes('no-writes') && !ctx.server.hasEnoughGoodReplicas()) {
    return errors.notEnoughReplicas()
  }
  return null
}

function scriptSha(script: Buffer): string {
  return createHash('sha1').update(script).digest('hex')
}

/**
 * Redis's order (`functionsCreateWithLibraryCtx`): the metadata, an existing
 * library without REPLACE, then the code must compile, run without an error
 * and register a function whose name no other library has. A library that is
 * refused changes nothing, REPLACE included (#538).
 */
async function functionLoad(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): Promise<RedisResult> {
  // Every argument before the code is an option, and REPLACE the only one
  // (functions.c functionLoadCommand); it may repeat.
  let replace = false
  for (const option of args.rest.slice(0, -1)) {
    if (asciiLowerCase(option.toString()) !== 'replace') {
      throw new RedisCommandError(`Unknown option given: ${option.toString()}`)
    }
    replace = true
  }
  const code = args.rest.at(-1)
  if (!code) {
    throw subcommandArityError('FUNCTION', args.subcommand, ctx.server.profile)
  }

  const { name, body } = functionLibraryCall(() =>
    parseFunctionLibraryMetadata(code),
  )
  if (!replace && ctx.server.functionRegistry.has(name)) {
    throw new RedisCommandError(`Library '${name}' already exists`)
  }
  const runtime = await ctx.server.getLuaRuntime('functions')
  const library = createFunctionLibrary(name, code, body, runtime, ctx)
  functionLibraryCall(() => ctx.server.functionRegistry.load(library, replace))
  return bulk(Buffer.from(name))
}

/** Compiles and runs a library, and checks what it registered. */
function createFunctionLibrary(
  name: string,
  code: Buffer,
  body: Buffer,
  runtime: RedisLuaRuntime,
  ctx: RedisExecutionContext,
): RedisFunctionLibrary {
  const compileError = runtime.compile(body)
  if (compileError) {
    throw new RedisCommandError(functionCompileError(compileError.err))
  }
  const loaded = runtime.loadLibrary(body, ctx)
  if ('error' in loaded) {
    throw new RedisCommandError(
      Buffer.concat([
        Buffer.from('Error registering functions: '),
        loaded.error,
      ]),
    )
  }

  // Before Valkey 8.1 `register_function` itself has refused these.
  const names = new Set<string>()
  for (const fn of loaded.functions) {
    if (!/^[A-Za-z0-9_]+$/.test(fn.name)) {
      throw new RedisCommandError(
        'Function names can only contain letters, numbers, or underscores(_) and must be at least one character long',
      )
    }
    if (names.has(fn.name)) {
      throw new RedisCommandError('Function already exists in the library')
    }
    names.add(fn.name)
  }
  if (names.size === 0) {
    throw new RedisCommandError('No functions registered')
  }

  return {
    name,
    code,
    source: loaded.source,
    functions: loaded.functions.map(fn => ({ ...fn, libraryName: name })),
  }
}

/**
 * Redis compiles a library under the chunk name `user_function`
 * (`Error compiling function: user_function:2: ...`); the engine always
 * names its chunk `user_script`, so the prefix is swapped here.
 */
function functionCompileError(luaMessage: Buffer): string {
  const message = luaMessage.toString()
  const engineChunk = 'user_script:'
  return `Error compiling function: ${
    message.startsWith(engineChunk)
      ? `user_function:${message.slice(engineChunk.length)}`
      : message
  }`
}

function functionDelete(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  expectRestLength(args, 'FUNCTION', 1, ctx)
  if (!ctx.server.functionRegistry.delete(args.rest[0].toString())) {
    throw new RedisCommandError(`Library not found`)
  }

  return ok()
}

function functionList(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { libraryName, withCode } = parseFunctionListOptions(args.rest)
  // LIBRARYNAME is a case-insensitive glob (`stringmatchlen(..., 1)`,
  // redis@7.0.15 functions.c:543, #583).
  const libraries = ctx.server.functionRegistry.list().filter(
    library =>
      libraryName === undefined ||
      redisGlobMatch(
        libraryName,
        Buffer.from(library.name),
        ctx.server.profile,
        {
          nocase: true,
        },
      ),
  )
  return array(
    libraries.map(library => functionLibraryReply(library, withCode)),
  )
}

function functionStats(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  expectRestLength(args, 'FUNCTION', 0, ctx)
  const libraries = ctx.server.functionRegistry.list()
  const functionCount = libraries.reduce(
    (count, library) => count + library.functions.length,
    0,
  )

  return RedisResult.create(
    RedisValue.map([
      [RedisValue.bulkString(Buffer.from('running_script')), RedisValue.null()],
      [
        RedisValue.bulkString(Buffer.from('engines')),
        RedisValue.map([
          [
            RedisValue.bulkString(Buffer.from('LUA')),
            RedisValue.map([
              [
                RedisValue.bulkString(Buffer.from('libraries_count')),
                RedisValue.integer(libraries.length),
              ],
              [
                RedisValue.bulkString(Buffer.from('functions_count')),
                RedisValue.integer(functionCount),
              ],
            ]),
          ],
        ]),
      ],
    ]),
  )
}

async function functionRestore(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): Promise<RedisResult> {
  if (args.rest.length < 1) {
    throw subcommandArityError('FUNCTION', args.subcommand, ctx.server.profile)
  }
  if (args.rest.length > 2) {
    throw subcommandSyntaxError('FUNCTION', args.subcommand, ctx.server.profile)
  }

  const mode = asciiLowerToken(args.rest[1]) ?? 'append'
  if (mode !== 'append' && mode !== 'flush' && mode !== 'replace') {
    throw new RedisCommandError(
      'Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.',
    )
  }

  const codes = functionLibraryCall(() => parseFunctionDump(args.rest[0]))
  const runtime = await ctx.server.getLuaRuntime('functions')
  const libraries = codes.map(code => {
    const { name, body } = functionLibraryCall(() =>
      parseFunctionLibraryMetadata(code),
    )
    return createFunctionLibrary(name, code, body, runtime, ctx)
  })
  functionLibraryCall(() =>
    ctx.server.functionRegistry.restore(libraries, mode),
  )
  return ok()
}

/** The function library code words Redis's errors as plain `Error`s. */
function functionLibraryCall<T>(call: () => T): T {
  try {
    return call()
  } catch (err) {
    throw new RedisCommandError(
      err instanceof Error ? err.message : String(err),
    )
  }
}

function functionFlush(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  if (args.rest.length > 1) {
    throw subcommandSyntaxError('FUNCTION', args.subcommand, ctx.server.profile)
  }

  const mode = asciiUpperToken(args.rest[0])
  if (mode !== undefined && mode !== 'ASYNC' && mode !== 'SYNC') {
    throw errors.functionFlushOption()
  }

  ctx.server.functionRegistry.clear()
  return ok()
}

function functionKill(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  expectRestLength(args, 'FUNCTION', 0, ctx)
  return RedisResult.error('No scripts in execution right now.', 'NOTBUSY')
}

function functionHelp(
  args: FunctionArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  expectRestLength(args, 'FUNCTION', 0, ctx)
  return helpReply(functionHelpLines(ctx.server.profile), ctx.server.profile)
}

async function runFunction(
  args: FcallArgs,
  ctx: RedisExecutionContext,
  readOnly: boolean,
): Promise<RedisResult> {
  const found = ctx.server.functionRegistry.findFunction(args.functionName)
  if (!found) {
    throw new RedisCommandError('Function not found')
  }
  const { fn, source } = found

  // FCALL reads numkeys after it finds the function, and before the
  // function's flags are checked (functions.c fcallCommandGeneric).
  const numKeys = fcallNumKeys(args)

  // A function always declares its flags (it never runs in the shebang-less
  // compatibility mode), so they are checked like a shebang's.
  const refusal = scriptRunRefusal(
    fn.flags.filter(isScriptShebangFlag),
    readOnly,
    ctx,
  )
  if (refusal) {
    throw refusal
  }

  const { keys, argv } = splitScriptArgs(args.rest, numKeys)
  const singleSlot =
    ctx.server.clusterEnabled && !fn.flags.includes('allow-cross-slot-keys')
  const { profile } = ctx.server
  const runtime = await ctx.server.getLuaRuntime('functions')
  const result = runtime.callLibraryFunction(source, fn.name, keys, argv, ctx, {
    // A no-writes function runs read-only under FCALL too.
    readOnly: readOnly || fn.flags.includes('no-writes'),
    ...(singleSlot ? { scriptSlot: { slot: declaredSlot(keys, ctx) } } : {}),
  })
  return RedisResult.create(
    luaReplyToRedisValue(
      renderFunctionError(result, { profile, name: fn.name }),
      profile,
    ),
  )
}

const fcallGetKeys = numkeysGetKeys(0, 2, 3)

/**
 * FCALL's keys, read as Redis's getkeys proc reads them (`atoi`) for routing
 * and the keyspace. The numkeys errors come from {@link runFunction}, after
 * the function lookup: `FCALL nosuch -1` is `Function not found`.
 */
function fcallKeys(args: FcallArgs): readonly Buffer[] {
  return fcallGetKeys([
    FCALL_NAME,
    Buffer.from(args.functionName),
    args.numKeys,
    ...args.rest,
  ]).map(entry => entry.key)
}

const FCALL_NAME = Buffer.from('fcall')

/** FCALL's numkeys: `Bad number of keys provided` when it is not an int64. */
function fcallNumKeys(args: FcallArgs): number {
  let numKeys: bigint
  try {
    numKeys = parseInt64Token(args.numKeys)
  } catch {
    throw errors.badNumberOfKeys()
  }
  return checkedNumKeys(numKeys, args.rest)
}

function parseFunctionListOptions(args: readonly Buffer[]): {
  libraryName?: Buffer
  withCode: boolean
} {
  let libraryName: Buffer | undefined
  let withCode = false

  // Each option once; a repeat is an unknown argument (functions.c
  // functionListCommand).
  for (let index = 0; index < args.length; index++) {
    const option = asciiLowerCase(args[index].toString())
    if (!withCode && option === 'withcode') {
      withCode = true
      continue
    }

    if (libraryName === undefined && option === 'libraryname') {
      if (index + 1 >= args.length) {
        throw new RedisCommandError('library name argument was not given')
      }
      libraryName = args[++index]
      continue
    }

    throw new RedisCommandError(`Unknown argument ${args[index].toString()}`)
  }

  return { libraryName, withCode }
}

function functionLibraryReply(
  library: RedisFunctionLibrary,
  withCode: boolean,
): RedisValue {
  const entries: [RedisValue, RedisValue][] = [
    [field('library_name'), RedisValue.bulkString(Buffer.from(library.name))],
    [field('engine'), RedisValue.bulkString(Buffer.from('LUA'))],
    [
      field('functions'),
      RedisValue.array(library.functions.map(functionReply)),
    ],
  ]

  if (withCode) {
    entries.push([field('library_code'), RedisValue.bulkString(library.code)])
  }

  // A map on RESP3, a flat array on RESP2 (functions.c `addReplyMapLen`).
  return RedisValue.map(entries)
}

// The flags are status strings in a set (`addReplySetLen` + `addReplyStatus`):
// `~N +flag` on RESP3, `*N +flag` on RESP2. Real Redis keeps them as a
// bitmask and walks `scripts_flags_def` (functions.c `functionListReplyFlags`),
// so they come in that fixed order, each once, whatever the library declared.
function functionReply(fn: RedisFunctionDefinition): RedisValue {
  const flags = SCRIPT_SHEBANG_FLAGS.filter(flag => fn.flags.includes(flag))
  return RedisValue.map([
    [field('name'), RedisValue.bulkString(Buffer.from(fn.name))],
    [field('description'), RedisValue.bulkString(fn.description)],
    [field('flags'), RedisValue.set(flags.map(RedisValue.simpleString))],
  ])
}

function field(name: string): RedisValue {
  return RedisValue.bulkString(Buffer.from(name))
}
