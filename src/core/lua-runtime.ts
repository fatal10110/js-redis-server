import { deferredLength } from './deferred-length'
import {
  LuaEngine,
  WasmFault,
  type CompatOverrides,
  type CompatProfile,
  type EngineOptions,
  type LoadOptions,
  type RedisCallContext,
  type RedisPropArg,
  type RedisProps,
  type ReplyError,
  type ReplyValue,
} from 'lua-redis-wasm'
import {
  VALKEY_REDIS_COMPAT_VERSION,
  type CompatibilityProfile,
} from './compatibility/profile'
import { logAclDenial } from './acl-audit'
import { aclDenial } from './acl-check'
import { commandTableEntry } from './compatibility/command-table'
import { mayReplicate } from './compatibility/may-replicate'
import type { CommandDefinition, CommandPlan } from './command-definition'
import { rawCommandKeys } from './key-specs'
import { failsTableArity, lookupTableArity } from './command-arity'
import { countRefusal } from './command-stats-accounting'
import {
  formatRedisDouble,
  formatScriptNumber,
  type DoubleFormatProfile,
} from './double-format'
import {
  errorReplyBytes,
  RedisCommandError,
  UnknownRedisCommandError,
  UnknownSubcommandError,
  errors,
} from './redis-error'
import type {
  ParkHandler,
  RedisExecutionContext,
  ScriptDatabase,
  ScriptSlotPin,
} from './redis-context'
import { handleInternalError } from './internal-error'
import {
  CALL_HIDDEN_GLOBALS,
  LIBRARY_RUNNER,
  LIST_GLOBALS_SCRIPT,
  libraryErrorApi,
  librarySource,
  loadHiddenGlobals,
  readLibraryFunctions,
  revealGlobals,
  type LibraryFunction,
} from './lua-library'
import { LuaRandomState, type LuaRandomSequence } from './lua-random-state'
import {
  RedisValue,
  bigNumberBytes,
  simpleStringBytes,
  verbatimFormatBytes,
} from './redis-value'
import type { RespVersion } from './resp-encoder'

type LuaHostState = {
  ctx: RedisExecutionContext | null
  readOnly: boolean
  /** The running script's slot pin, when it must keep to one slot. */
  scriptSlot: ScriptSlotPin | null
  /** The database the running script has selected (#566). */
  database: ScriptDatabase
  // The protocol the running script selected with `redis.setresp()`. It picks
  // the shape `redis.call` replies take in Lua — not the client's protocol.
  resp: RespVersion
  /** The keys the running script declared. */
  keys: readonly Buffer[]
  /** What the running script has written, as 6.2 tells. */
  writes: ScriptWrites
}

/**
 * 6.2 replicates a script's effects in a MULTI, opened by the first call that
 * runs once a write got past the ACL and replica checks, whether or not it
 * changed anything (`lua_write_dirty` and CLIENT_MULTI,
 * redis@6.2.14:src/scripting.c:796,832-843), but not while
 * `redis.set_repl(REPL_NONE)` holds (`replicated`). `ACL LOG` tells the MULTI,
 * and `redis.replicate_commands()` the write.
 */
type ScriptWrites = { dirty: boolean; inMulti: boolean; replicated: boolean }

const noWrites = (): ScriptWrites => ({
  dirty: false,
  inMulti: false,
  replicated: true,
})

/**
 * Which function a script called: `redis.call` raises the error a command
 * replies, `redis.pcall` returns it.
 */
type ScriptCallKind = 'call' | 'pcall'

export type LuaReplyValue = ReplyValue

const EMPTY_SCRIPT = Buffer.alloc(0)

/** A call the scripting layer refuses, for INFO, which keeps only its code. */
const REFUSED = { kind: 'error', code: 'ERR', message: '' } as const

/** How many seeds C's `rand()` picks from. */
const RAND_RANGE = 2 ** 31

/** How the engine ends a run that used up its instruction budget. */
const FUEL_LIMIT_ERROR = Buffer.from('Script killed by fuel limit')

export class RedisLuaRuntime {
  private readonly hostState: LuaHostState = {
    ctx: null,
    readOnly: false,
    scriptSlot: null,
    database: { selected: null },
    resp: 2,
    keys: [],
    writes: noWrites(),
  }
  private broken = false
  /** Run before each script, see the constructor. */
  private readonly scriptSeeding: Buffer | undefined
  private readonly random: LuaRandomState | null
  /** What a library must not see while it loads, once asked for. */
  private loadHidden: ReadonlySet<string> | null = null

  /**
   * `randomSeed` starts `math.random`'s sequence, before each script when
   * `reseeds` is set, as Redis 6.2 starts it with 0; else once, and scripts go
   * on with it. The engine must not reseed by itself then.
   *
   * `sequence` is shared by the runtimes of a server, so that `math.random`
   * goes on from one to the other.
   */
  constructor(
    private readonly engine: LuaEngine,
    randomSeed?: number,
    reseeds = false,
    private readonly sequence: LuaRandomSequence = {},
  ) {
    this.random = LuaRandomState.of(engine)
    if (randomSeed === undefined) return
    // Lua takes the seed as a signed int.
    const seeding = Buffer.from(`math.randomseed(${randomSeed | 0})`)
    if (reseeds) this.scriptSeeding = seeding
    else this.engine.eval(seeding)
  }

  /**
   * False once the engine can no longer run scripts. Since lua-redis-wasm
   * 2.0 an exception that escapes the WASM module (a `WasmFault`, an
   * Emscripten abort, a trap) leaves the engine unusable: every later call
   * throws `LuaEngine is unusable: ...`. `RedisServerState.getLuaRuntime()`
   * then replaces this runtime with a fresh one (#539).
   */
  get usable(): boolean {
    return !this.broken
  }

  /**
   * Runs a script. A script-aborting error comes back as the engine reports
   * it, with its `meta`; {@link renderScriptError} turns it into the reply.
   *
   * `scriptSlot`, on a cluster node, keeps the script to one slot: every
   * `redis.call` runs with it on its context (`RedisExecutionContext.scriptSlot`).
   */
  eval(
    script: Buffer,
    keys: readonly Buffer[],
    args: readonly Buffer[],
    ctx: RedisExecutionContext,
    options?: { readOnly?: boolean; scriptSlot?: ScriptSlotPin },
  ): ReplyValue {
    if (this.hostState.ctx) {
      throw new RedisCommandError('Lua runtime is already executing a script')
    }

    this.hostState.ctx = ctx
    this.hostState.readOnly = options?.readOnly ?? false
    this.hostState.scriptSlot = options?.scriptSlot ?? null
    // Each run starts on the caller's database (#566).
    this.hostState.database = { selected: null }
    this.hostState.resp = 2
    this.hostState.keys = keys
    this.hostState.writes = noWrites()
    if (this.sequence.words) this.random?.write(this.sequence.words)

    try {
      return this.guard(() => {
        if (this.scriptSeeding) this.engine.eval(this.scriptSeeding)
        return this.engine.evalWithArgs(script, [...keys], [...args])
      })
    } finally {
      this.sequence.words = this.random?.read()
      this.hostState.ctx = null
      this.hostState.readOnly = false
      this.hostState.scriptSlot = null
      this.hostState.resp = 2
      this.hostState.keys = []
    }
  }

  /**
   * Compiles a script without running it, for `SCRIPT LOAD`: `null` when it
   * is valid Lua, else the compile error (`meta.kind` `compile`) that `eval`
   * would abort with.
   */
  compile(script: Buffer): ReplyError | null {
    return this.guard(() => this.engine.compile(script))
  }

  /**
   * Runs a function library that compiles, as FUNCTION LOAD does: what it
   * registered and the source {@link callLibraryFunction} takes, or the
   * message of the error that stopped it, its `ERR` code included. Redis stops
   * a load after 500 ms; here the engine's instruction budget does (#754).
   */
  loadLibrary(
    body: Buffer,
    ctx: RedisExecutionContext,
  ): { functions: LibraryFunction[]; source: Buffer } | { error: Buffer } {
    const profile = ctx.server.profile
    this.loadHidden ??= loadHiddenGlobals(
      this.eval(LIST_GLOBALS_SCRIPT, [], [], ctx),
      profile,
    )
    const result = this.runLibrary(
      librarySource(body, this.loadHidden, profile),
      '',
      [],
      [],
      ctx,
    )
    if (isErrorReply(result)) {
      const { meta } = result
      const message =
        meta?.kind === 'global-read'
          ? nonexistentGlobal('user_function', meta.line, meta.name)
          : FUEL_LIMIT_ERROR.equals(result.err)
            ? Buffer.from('FUNCTION LOAD timeout')
            : result.err
      return {
        error: revealGlobals(
          Buffer.concat([
            result.code ?? Buffer.from('ERR'),
            Buffer.from(' '),
            message,
          ]),
        ),
      }
    }
    return {
      functions: readLibraryFunctions(result),
      source: librarySource(body, CALL_HIDDEN_GLOBALS, profile),
    }
  }

  /** Calls `name`, a function of the library {@link loadLibrary} prepared. */
  callLibraryFunction(
    source: Buffer,
    name: string,
    keys: readonly Buffer[],
    args: readonly Buffer[],
    ctx: RedisExecutionContext,
    options?: { readOnly?: boolean; scriptSlot?: ScriptSlotPin },
  ): ReplyValue {
    return this.runLibrary(source, name, keys, args, ctx, options)
  }

  private runLibrary(
    source: Buffer,
    name: string,
    keys: readonly Buffer[],
    args: readonly Buffer[],
    ctx: RedisExecutionContext,
    options?: { readOnly?: boolean; scriptSlot?: ScriptSlotPin },
  ): ReplyValue {
    const { profile } = ctx.server
    const checkNames = !profile.has('function.names-checked-after-load')
    return this.eval(
      LIBRARY_RUNNER,
      keys,
      [
        ...args,
        source,
        Buffer.from(name),
        Buffer.from(libraryErrorApi(profile)),
        Buffer.from(checkNames ? '1' : '0'),
      ],
      ctx,
      options,
    )
  }

  /** Releases the engine. The runtime cannot run scripts afterwards. */
  dispose(): void {
    this.broken = true
    try {
      this.engine.dispose()
    } catch {
      // Only a running script makes dispose() throw; the engine is dropped
      // with this runtime either way.
    }
  }

  /**
   * Runs an engine call and, when it throws, finds out whether the engine
   * survived. A `WasmFault` always leaves it unusable. Any other throw (a
   * trap rethrown as is, the heap-size `RangeError`, which leaves it usable)
   * is told apart by asking the engine for an empty compile, which throws
   * once the engine is unusable.
   */
  private guard<T>(call: () => T): T {
    try {
      return call()
    } catch (err) {
      if (err instanceof WasmFault || !this.engineResponds()) {
        this.broken = true
      }
      throw err
    }
  }

  private engineResponds(): boolean {
    try {
      this.engine.compile(EMPTY_SCRIPT)
      return true
    } catch {
      return false
    }
  }

  /** `redis.setresp()`: the protocol the script's replies take from now on. */
  setResp(version: RespVersion): void {
    this.hostState.resp = version
  }

  /**
   * `redis.call()` and `redis.pcall()`: {@link runRedisCommand}, noting its
   * errors as ones INFO has counted.
   */
  callFromScript(
    kind: ScriptCallKind,
    args: Buffer[],
    call: RedisCallContext | undefined,
  ): ReplyValue {
    const reply = this.runRedisCommand(kind, args, call)
    const server = this.hostState.ctx?.server
    // A call without a command fails before Redis would count it.
    if (
      args.length > 0 &&
      server?.profile.has('info.script-refusals-counted')
    ) {
      for (const item of Array.isArray(reply) ? reply : [reply]) {
        if (!isErrorReply(item)) continue
        const { code, err } = item
        server.stats.scriptErrors.add(code ? `${code} ${err}` : err.toString())
      }
    }
    return reply
  }

  /**
   * `redis.set_repl()`: checks its argument, the flags `lua_tonumber` reads as
   * a C int, and returns nothing (redis@7.2.4:src/script_lua.c:1097-1119).
   * The engine adds the `ERR` its errors have from 7.0.
   */
  setRepl(args: readonly RedisPropArg[]): ReplyValue | undefined {
    const ctx = this.hostState.ctx
    if (!ctx) {
      throw new Error('ERR Lua runtime is not initialized')
    }

    if (args.length !== 1) {
      return {
        err: errorReplyBytes(errors.scriptSetReplArity(ctx.server.profile)),
      }
    }
    const flags = Math.trunc(luaToNumber(args[0]))
    // Written so that NaN, which C casts to INT_MIN, fails too.
    if (!(flags >= REPL_NONE && flags <= REPL_ALL)) {
      return { err: errorReplyBytes(errors.scriptSetReplFlags()) }
    }
    this.hostState.writes.replicated = flags !== REPL_NONE
    return undefined
  }

  /**
   * `redis.replicate_commands()`: on 6.2 false once the script has written, as
   * it could not switch to effects replication any more. Else it can use random
   * numbers, so `math.random` gets a new seed on every call
   * (redis@6.2.14:src/scripting.c:1002-1013).
   */
  replicateCommands(): boolean {
    const { ctx, writes } = this.hostState
    if (!ctx) {
      throw new Error('ERR Lua runtime is not initialized')
    }

    const { profile, random } = ctx.server
    if (profile.has('script.replicate-commands-always-true')) return true
    if (writes.dirty) return false
    this.random?.seed(random.index(RAND_RANGE))
    return true
  }

  /**
   * `redis.acl_check_cmd()`: whether the user running the script may make the
   * call. It only looks the command up and asks the rules: no arity,
   * `noscript` or read-only check, and a refusal is neither logged nor counted
   * (redis@7.2.4:src/script_lua.c:1121-1154).
   */
  aclCheckCmd(args: readonly RedisPropArg[]): ReplyValue {
    const ctx = this.hostState.ctx
    if (!ctx) {
      throw new Error('ERR Lua runtime is not initialized')
    }

    const profile = ctx.server.profile
    if (args.length === 0) {
      return redisErrorToLuaReply(errors.scriptCallNoCommand(profile))
    }

    const argv: Buffer[] = []
    for (const arg of args) {
      if (typeof arg === 'number') {
        argv.push(Buffer.from(formatScriptNumber(arg, profile)))
      } else if (Buffer.isBuffer(arg)) {
        argv.push(arg)
      } else {
        return redisErrorToLuaReply(errors.scriptArgumentType(profile))
      }
    }

    const [rawCommand, ...rawArgs] = argv
    const definition = ctx.executor.getCommandDefinition(rawCommand.toString())
    if (
      !definition ||
      ctx.executor.lookupCommandName(rawCommand, rawArgs) === null
    ) {
      return redisErrorToLuaReply(errors.scriptAclCheckUnknownCommand(profile))
    }

    const keys = rawCommandKeys(definition, rawCommand, rawArgs, profile)
    const call = { definition, rawArgs, keys }
    return aclDenial(ctx.session.user, call, profile) === undefined
  }

  // Host callback for redis.call()/redis.pcall(). Both kinds share the same
  // dispatch: the engine decides whether an error aborts the script (call) or is
  // returned as a value (pcall) and decorates it with the script sha accordingly.
  // Only an error inside an array takes the kind, see `redisValueToLuaReply`.
  // `call` is the calling Lua frame, which 6.2's rejections name.
  private runRedisCommand(
    kind: ScriptCallKind,
    args: Buffer[],
    call: RedisCallContext | undefined,
  ): ReplyValue {
    const ctx = this.hostState.ctx
    if (!ctx) {
      throw new Error('ERR Lua runtime is not initialized')
    }

    // Every profile-dependent choice for a script reads the server's profile,
    // the one the runtime was created with and renderScriptError decorates
    // with. The executor resolves its own from the same spec in every builder.
    const profile = ctx.server.profile
    if (args.length === 0) {
      return scriptRejection(
        'no-command',
        errors.scriptCallNoCommand(profile),
        profile,
        call,
      )
    }

    // Real Redis checks a script's call in this order: command lookup, the
    // command-table arity, then noscript / read-only, and only then does the
    // command run and check its own arguments. `planForQueue()` throws for the
    // first two and leaves the last in the plan, behind the policies (#519);
    // the arity error is held back until `definition` is known.
    let plan: CommandPlan | null = null
    let commandError: RedisCommandError | null = null
    try {
      plan = ctx.executor.planForQueue(args[0], args.slice(1), {
        inScript: true,
      })
    } catch (err) {
      // From 7.0 an unknown container subcommand fails the same command
      // lookup as an unknown command (#439). Only the plan's lookup throws it
      // at plan time; a container that rejects its subcommand while running
      // (6.2) returns the error as an ordinary command reply below.
      if (
        err instanceof UnknownRedisCommandError ||
        err instanceof UnknownSubcommandError
      ) {
        countRefusal(null, REFUSED, ctx, true)
        return scriptRejection(
          'unknown-command',
          errors.scriptUnknownCommand(profile),
          profile,
          call,
        )
      }

      if (!(err instanceof RedisCommandError)) {
        return redisValueToLuaReply(
          handleInternalError(err, ctx).value,
          this.hostState.resp,
          profile,
        )
      }
      commandError = err
    }

    const definition =
      plan?.definition ?? ctx.executor.getCommandDefinition(args[0].toString())
    if (!definition) {
      // The plan got past lookup, so it threw: keep its error.
      return redisErrorToLuaReply(commandError as RedisCommandError)
    }

    // Only a count the command table itself rejects is the scripting layer's
    // arity error, and it comes before noscript / read-only. A count the table
    // accepts but the command refuses (HSET's field/value pairs, an odd MSET)
    // is the command's own error, `ERR` code and all, as when a client sends
    // it.
    const lookup = lookupTableArity(definition, args.slice(1), profile)
    if (failsTableArity(lookup.arity, args.length)) {
      countRefusal(lookup.name, REFUSED, ctx, true)
      return scriptRejection(
        'wrong-arity',
        errors.scriptWrongArity(profile),
        profile,
        call,
      )
    }

    const refusal = noscriptRefusal(definition, lookup.name, profile)
    if (refusal) {
      countRefusal(lookup.name, REFUSED, ctx, true)
      return scriptRejection(
        refusal,
        refusal === 'unknown-command'
          ? errors.scriptUnknownCommand(profile)
          : errors.scriptNotAllowedCommand(profile),
        profile,
        call,
      )
    }

    // Without a plan the parser failed, which is after this check in Redis;
    // `planForQueue` only throws for the lookups handled above.
    const denial = plan && aclDenial(ctx.session.user, plan, profile)
    if (denial) {
      logAclDenial(denial, ctx, this.hostState.writes)
      countRefusal(lookup.name, REFUSED, ctx, true)
      const error = errors.noPermInScript(denial, profile)
      return profile.has('script.abort-error-suffix')
        ? redisErrorToLuaReply(error)
        : legacyScriptError(error.message, call)
    }

    // Read-only scripts (EVAL_RO) are 7.0+, so this has no 6.2 wording.
    if (this.hostState.readOnly && mayWrite(definition, lookup.name, profile)) {
      countRefusal(lookup.name, REFUSED, ctx, true)
      return scriptRejection(
        'read-only-write',
        new RedisCommandError(
          'Write commands are not allowed from read-only scripts.',
        ),
        profile,
        call,
      )
    }

    // Like a replica's READONLY: before the keys are routed, and not a write.
    if (
      isWrite(definition, lookup.name, profile) &&
      !ctx.server.hasEnoughGoodReplicas()
    ) {
      const error = errors.notEnoughReplicas()
      const { code, message } = error
      countRefusal(lookup.name, { kind: 'error', code, message }, ctx, true)
      return profile.has('script.abort-error-suffix')
        ? redisErrorToLuaReply(error)
        : legacyErrorLine(error, call)
    }

    if (!plan) {
      // Planning threw, so commandError is set.
      return redisErrorToLuaReply(commandError as RedisCommandError)
    }

    const result = ctx.executor.executePlanSync(
      plan,
      createLuaCallContext(
        ctx,
        this.hostState.scriptSlot,
        this.hostState.database,
        this.hostState.keys,
      ),
    )
    const rejection = scriptClusterRejection(
      result.value,
      lookup.name,
      profile,
      call,
    )
    const { writes } = this.hostState
    // A replica refuses the write before it counts, a wrong slot after.
    if (
      isWrite(definition, lookup.name, profile) &&
      !(result.value.kind === 'error' && result.value.code === 'READONLY')
    ) {
      writes.dirty = true
    }
    if (writes.dirty && writes.replicated && !rejection) writes.inMulti = true
    return (
      rejection ??
      redisValueToLuaReply(result.value, this.hostState.resp, profile, kind)
    )
  }
}

/**
 * Whether the command has the `write` flag in the real table's entry
 * `tableName`; a name the table does not have keeps the definition's.
 */
function isWrite(
  definition: CommandDefinition<unknown>,
  tableName: string,
  profile: CompatibilityProfile,
): boolean {
  const flags = commandTableEntry(tableName, profile)?.flags ?? definition.flags
  return flags.includes('write')
}

/**
 * Whether a read-only script refuses the command: a write, or a command
 * flagged may-replicate (`CMD_WRITE|CMD_MAY_REPLICATE` in
 * `scriptVerifyWriteCommandAllow`). The flags are those of the real table's
 * entry `tableName`, so a subcommand's own: CLUSTER FLUSHSLOT writes and XGROUP
 * HELP does not. A name the table does not have keeps the definition's. Of the
 * may-replicate commands a script reaches only PUBLISH, SPUBLISH and PFCOUNT
 * (and Valkey's CLUSTER SETSLOT / SYNCSLOTS): EVAL, EVALSHA, FCALL and 6.2's
 * SCRIPT are `noscript`, refused before this check.
 */
function mayWrite(
  definition: CommandDefinition<unknown>,
  tableName: string,
  profile: CompatibilityProfile,
): boolean {
  return (
    isWrite(definition, tableName, profile) || mayReplicate(tableName, profile)
  )
}

/**
 * The rejection a script's `redis.call`/`redis.pcall` gets for a `noscript`
 * command, or `null` when the command may run.
 *
 * Whether a command is `noscript` is read from the real command table of the
 * profile's version, the entry `tableName` the call is looked up as
 * (`lookupTableArity`): it differs between versions (#500). SPOP, SRANDMEMBER
 * and HRANDFIELD never carry it. BLPOP, BRPOP, BLMOVE, BZPOPMIN and BZPOPMAX
 * carry it up to 7.0 and run without blocking from 7.2; BLMPOP and BZMPOP
 * never carry it, so they run without blocking from 7.0 (see `blockOrTimeOut`).
 * A name the table does not have keeps the definition's own flag: a command
 * added with `extraCommands`, or a real subcommand this server does not
 * implement (the captured table only has the ones it does).
 *
 * On Redis 6.2 `noscript` is a property of the whole command, so a flagged
 * container (CLIENT, CONFIG, ACL, SCRIPT) refuses every subcommand, unknown
 * ones included. From 7.0 a script resolves `container|subcommand` through
 * the command table and the flag lives on each subcommand. An unknown
 * subcommand has already failed that lookup in `CommandExecutor.plan()`
 * (against the *real* table, so a real subcommand this server lacks, like
 * `CLIENT PAUSE`, still gets here and, through the container's own flag, is
 * refused), and no container's HELP carries the flag, so `<container> HELP`
 * runs.
 */
function noscriptRefusal(
  definition: CommandDefinition<unknown>,
  tableName: string,
  profile: CompatibilityProfile,
): 'unknown-command' | 'not-allowed' | null {
  // 6.2 has no QUIT table entry, so its lookup fails before any flag check.
  if (definition.name === 'quit' && !profile.has('command.quit-table-entry')) {
    return 'unknown-command'
  }

  const entry = commandTableEntry(tableName, profile)
  const noscript = entry
    ? entry.flags.includes('noscript')
    : definition.flags.includes('noscript')
  return noscript ? 'not-allowed' : null
}

/**
 * The park handler of a script's commands. A command called from a script
 * never blocks (real Redis sets `CLIENT_DENY_BLOCKING` on the script client),
 * so blocking commands answer their timeout reply instead of parking (see
 * `blockOrTimeOut`). One that reaches `park` anyway is refused here, never
 * handed the caller's turn-aware park: that would release the EVAL's turn
 * while the script still runs (#563).
 */
const refuseScriptPark: ParkHandler = () =>
  Promise.reject(
    new RedisCommandError('a command called from a script cannot block'),
  )

/**
 * The execution context every `redis.call`/`redis.pcall` runs under: the
 * caller's context with the script's own monitor sink, its own selected
 * database (#566) and the `inScript` flag, which commands whose reply must
 * be reproducible branch on.
 */
function createLuaCallContext(
  ctx: RedisExecutionContext,
  scriptSlot: ScriptSlotPin | null,
  database: ScriptDatabase,
  scriptKeys: readonly Buffer[],
): RedisExecutionContext {
  return {
    get db() {
      return database.selected === null
        ? ctx.db
        : ctx.server.getDatabase(database.selected)
    },
    server: ctx.server,
    session: ctx.session,
    executor: ctx.executor,
    inScript: true,
    scriptDatabase: database,
    scriptKeys,
    ...(ctx.transactionReplay
      ? { transactionReplay: ctx.transactionReplay }
      : {}),
    ...(scriptSlot ? { scriptSlot } : {}),
    monitor: {
      ...ctx.monitor,
      defer: true,
      clientAddress: 'lua',
    },
    signal: ctx.signal,
    park: refuseScriptPark,
  }
}

// Each RedisLuaRuntime gets its own WASM instance + LuaEngine + hostState
// (lua-redis-wasm compiles the WebAssembly module once per process; every
// engine after the first only instantiates it).
// Scoping a runtime per RedisServerState (see RedisServerState.getLuaRuntime)
// keeps each logical node's script re-entrancy guard isolated, so concurrent
// EVALs on independent server/cluster nodes never collide (issue #130).
let luaWasmLoadOptions: LoadOptions = {}

/**
 * Override where the Lua WASM module + Emscripten glue are loaded from — e.g. a
 * CDN URL (`{ modulePath, wasmPath }`) or preloaded bytes (`{ wasmBytes }`).
 * Affects every runtime created afterwards, so set it once before the first EVAL.
 * Mainly useful in browser bundles that want the `.wasm` served from a CDN
 * instead of emitted as a local asset.
 */
export function setLuaWasmLoadOptions(options: LoadOptions): void {
  luaWasmLoadOptions = options
}

/** The options {@link setLuaWasmLoadOptions} last set. */
export function getLuaWasmLoadOptions(): LoadOptions {
  return luaWasmLoadOptions
}

/**
 * The instruction budget of a run unless `luaInstructionLimit` sets another:
 * five times the engine's own, which a loop of ten million rounds exceeds
 * (#698). Not more, as it is all that ends an endless loop: at once for a bare
 * one, but after minutes for one of `redis.call`s, whose time is not counted.
 */
const DEFAULT_INSTRUCTION_LIMIT = 50_000_000
/** The engine counts in a u32, and takes 0 for its own default. */
const MAX_INSTRUCTION_LIMIT = 0xffff_ffff

export function assertLuaInstructionLimit(limit: number): void {
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_INSTRUCTION_LIMIT) {
    throw new Error(
      `Invalid luaInstructionLimit ${limit}: expected an integer from 1 to ${MAX_INSTRUCTION_LIMIT}`,
    )
  }
}

/** Longest delay a timer accepts; this one only has to exist, never fire. */
const KEEP_ALIVE_MS = 0x7fffffff

/** What a runtime runs. Redis 7.0+ and Valkey have a Lua state for each. */
export type LuaRuntimeKind = 'scripts' | 'functions'

export async function createRedisLuaRuntime(
  profile?: CompatibilityProfile,
  instructionLimit?: number,
  randomSeed?: number,
  kind: LuaRuntimeKind = 'scripts',
  sequence?: LuaRandomSequence,
): Promise<RedisLuaRuntime> {
  // LuaEngine.create() awaits WebAssembly compilation and instantiation, which
  // V8 runs on its worker threads and which hold nothing in the event loop. A
  // caller with no socket open (the in-memory client, the client mocks) then
  // empties the loop, and Node drains its platform tasks with a blocking wait.
  // When a concurrent Maglev compile is at that moment waiting for the main
  // thread to run a GC, both sides wait forever (nodejs/node#54918; seen on
  // Node 22.6, #541 and #454). A referenced timer keeps the loop alive, so Node
  // keeps polling instead of entering that drain until the engine has loaded.
  const keepAlive = setTimeout(() => {}, KEEP_ALIVE_MS)
  // Scripts only run once the runtime exists, so the host can call it.
  let runtime: RedisLuaRuntime | undefined
  try {
    const options: EngineOptions = {
      ...luaWasmLoadOptions,
      ...(profile ? toLuaCompat(profile) : {}),
      host: {
        redisCall: (args, call) => runtime!.callFromScript('call', args, call),
        redisPcall: (args, call) =>
          runtime!.callFromScript('pcall', args, call),
        log: () => {},
        onSetResp: version => runtime!.setResp(version),
      },
      redisProps: {
        ...luaRedisProps(profile),
        set_repl: { call: args => runtime!.setRepl(args) },
        ...(kind === 'scripts' && {
          ...SCRIPT_ONLY_PROPS,
          replicate_commands: { call: () => runtime!.replicateCommands() },
        }),
        ...(profile?.has('acl.check-cmd') && {
          acl_check_cmd: {
            call: (args: RedisPropArg[]) => runtime!.aclCheckCmd(args),
          },
        }),
        ...luaWasmLoadOptions.redisProps,
      },
      limits: {
        ...luaWasmLoadOptions.limits,
        maxFuel:
          instructionLimit ??
          luaWasmLoadOptions.limits?.maxFuel ??
          DEFAULT_INSTRUCTION_LIMIT,
      },
    }
    const reseeds =
      options.compat?.reseedRandom ?? options.profile === 'redis-6.2'
    if (randomSeed !== undefined) {
      options.compat = { ...options.compat, reseedRandom: false }
    }
    const hasPrint = options.compat?.print ?? options.profile === 'redis-6.2'
    const engine = await (hasPrint
      ? withPrintOnStderr(() => LuaEngine.create(options))
      : LuaEngine.create(options))
    runtime = new RedisLuaRuntime(engine, randomSeed, reseeds, sequence)
    return runtime
  } finally {
    clearTimeout(keepAlive)
  }
}

/** The `console.log` functions being redirected, and by how many loads. */
const printRedirects = new Map<typeof console.log, number>()

/**
 * Loads an engine whose scripts have `print`, and sends what they print to
 * stderr. Redis writes it to the server's own stdout, but here that is the
 * stdout of the process under test, which under `node --test` carries the
 * runner's events (#784).
 *
 * The engine (lua-redis-wasm 2.2.0) has no hook for it, and a script's globals
 * are read-only, so `print` cannot be replaced from Lua either. Its Emscripten
 * glue prints with `console.log.bind(console)`, taken once while the module
 * loads, so only `bind` is replaced, and only until then: `console.log` itself
 * keeps working for whoever calls it meanwhile.
 */
async function withPrintOnStderr<T>(run: () => Promise<T>): Promise<T> {
  const { log } = console
  printRedirects.set(log, (printRedirects.get(log) ?? 0) + 1)
  Reflect.defineProperty(log, 'bind', {
    configurable: true,
    value:
      () =>
      (...args: unknown[]) =>
        console.error(...args),
  })
  try {
    return await run()
  } finally {
    const others = printRedirects.get(log)! - 1
    if (others > 0) {
      printRedirects.set(log, others)
    } else {
      printRedirects.delete(log)
      Reflect.deleteProperty(log, 'bind')
    }
  }
}

/**
 * Map a server compatibility profile to the closest Lua engine profile. It
 * picks the sandbox (`print` on 6.2 only, `os` from 7.4, the `server` alias
 * on Valkey), the error model (6.2's string errors) and the `redis.log` and
 * argument-type wording. Valkey 7.2 is a fork of Redis 7.2.4 and its scripts
 * behave like 7.2's (no `os`, `Invalid debug level.`, `redis.log()` and
 * `Lua redis lib ...` wording) except that it already has the `server` alias
 * (checked against valkey-server 7.2.14). The first 7.2 patches of both write
 * no integer out in a number argument (`script.number-arg-integers`).
 */
function toLuaCompat(
  profile: CompatibilityProfile,
): Pick<LoadOptions, 'profile' | 'compat'> {
  const [major, minor] = profile.version.split('.').map(n => parseInt(n, 10))
  if (profile.flavor === 'valkey' && major >= 8) {
    return { profile: major < 9 ? 'valkey-8.0' : 'valkey-9.0' }
  }
  const engineProfile = toRedisLuaProfile(major, minor)
  if (engineProfile !== 'redis-7.2') {
    return { profile: engineProfile }
  }
  const compat: CompatOverrides = {}
  if (profile.flavor === 'valkey') compat.serverAlias = true
  if (!profile.has('script.number-arg-integers')) {
    compat.numberArgFormat = 'shortest-no-int'
  }
  return {
    profile: engineProfile,
    compat: { ...compat, ...luaWasmLoadOptions.compat },
  }
}

function toRedisLuaProfile(major: number, minor: number): CompatProfile {
  if (major < 7) {
    return 'redis-6.2'
  }
  if (major === 7) {
    return minor < 2 ? 'redis-7.0' : minor < 4 ? 'redis-7.2' : 'redis-7.4'
  }
  return 'redis-8.0'
}

/** The flags of `redis.set_repl()`. */
const REPL_NONE = 0
const REPL_AOF = 1
const REPL_REPLICA = 2
const REPL_ALL = REPL_AOF | REPL_REPLICA

/**
 * The debugger hooks, which do nothing outside a `SCRIPT DEBUG` session. Like
 * `replicate_commands`, a function does not have them
 * (redis@7.0.15:src/eval.c:201-219).
 */
const SCRIPT_ONLY_PROPS: RedisProps = {
  breakpoint: { returns: false },
  debug: { returns: null },
}

/**
 * The constant `redis.*` members the engine leaves to the host; those that
 * call back are in {@link createRedisLuaRuntime}. Every version has the
 * replication constants. 7.0 added `REDIS_VERSION` / `REDIS_VERSION_NUM`;
 * Valkey reports the Redis version it forked from there (7.2.4, as its INFO
 * does) and its own under `VALKEY_VERSION` / `VALKEY_VERSION_NUM`, with
 * `SERVER_NAME`. Values checked against redis-server 6.2.24, 7.0.15, 7.2.16,
 * 7.4.11, 8.0.6 and valkey-server 7.2.14, 8.0.11, 9.0.6.
 */
function luaRedisProps(profile?: CompatibilityProfile): RedisProps {
  const props: RedisProps = {
    REPL_NONE: { value: REPL_NONE },
    REPL_AOF: { value: REPL_AOF },
    REPL_SLAVE: { value: REPL_REPLICA },
    REPL_REPLICA: { value: REPL_REPLICA },
    REPL_ALL: { value: REPL_ALL },
  }
  if (!profile?.has('script.redis-version-props')) {
    return props
  }

  const redisVersion =
    profile.flavor === 'valkey' ? VALKEY_REDIS_COMPAT_VERSION : profile.version
  props.REDIS_VERSION = { value: redisVersion }
  props.REDIS_VERSION_NUM = { value: luaVersionNum(redisVersion) }
  if (profile.flavor === 'valkey') {
    props.SERVER_NAME = { value: 'valkey' }
    props.VALKEY_VERSION = { value: profile.version }
    props.VALKEY_VERSION_NUM = { value: luaVersionNum(profile.version) }
  }
  return props
}

/**
 * `lua_tonumber()`: a number, or a string that reads as one; anything else is
 * 0. JavaScript also reads binary and octal literals, C also `inf` and `nan`.
 */
function luaToNumber(arg: RedisPropArg): number {
  if (typeof arg === 'number') return arg
  if (!Buffer.isBuffer(arg)) return 0
  const text = arg.toString('latin1').trim()
  if (/^[+-]?(inf|infinity|nan)$/i.test(text)) return NaN
  if (/^0[bo]/i.test(text)) return 0
  return Number(text) || 0
}

/** The version as Redis encodes `REDIS_VERSION_NUM`: one byte per part. */
function luaVersionNum(version: string): number {
  const [major = 0, minor = 0, patch = 0] = version
    .split('.')
    .map(n => parseInt(n, 10))
  return major * 0x10000 + minor * 0x100 + patch
}

/**
 * What a 6.2 script gets for a verbatim reply after `redis.setresp(3)` (#838).
 * `redisProtocolToLuaType` has no case for one there and pushes nothing
 * (redis@6.2.14:src/scripting.c:235-246), so Lua takes the function the script
 * called, `redis.call` or `redis.pcall`, as the call's result. The engine
 * (lua-redis-wasm 2.2.0) cannot hand a script a function, so it gets this
 * table, marked by a format no command sends and without the text, which 6.2
 * scripts cannot reach. {@link luaReplyToRedisValue} knows it by the mark and
 * answers the null a returned function is. The engine keeps a format of three
 * bytes as it is, but not a NUL in it.
 */
const CALLED_FUNCTION = {
  verbatim_string: { format: Buffer.from('\x01fn'), string: Buffer.alloc(0) },
}

function isCalledFunction(value: ReplyValue): boolean {
  return (
    value !== null &&
    typeof value === 'object' &&
    'verbatim_string' in value &&
    value.verbatim_string.format.equals(CALLED_FUNCTION.verbatim_string.format)
  )
}

/**
 * Converts a script's return value (or a rendered script error) to a reply.
 * `profile` is the server's: before 7.0 a returned `{big_number=}` or
 * `{verbatim_string=}` table is not a typed reply but an ordinary table with
 * no array part, which Redis 6.2 sends as an empty array, at any depth
 * (`script.big-number-verbatim-returns`). The engine converts those tables on
 * every profile and drops the rest of the table, so a 6.2 table that also has
 * an array part or a `set`/`map` field is not reproduced. Without a profile
 * the 7.0+ conversion applies. {@link CALLED_FUNCTION} is the exception: 6.2
 * sends a returned function as a null.
 */
export function luaReplyToRedisValue(
  value: ReplyValue,
  profile?: CompatibilityProfile,
): RedisValue {
  const convert = (inner: ReplyValue) => luaReplyToRedisValue(inner, profile)
  if (value === null || value === undefined) {
    return RedisValue.null()
  }

  if (typeof value === 'number' || typeof value === 'bigint') {
    return RedisValue.integer(value)
  }

  // RESP3 boolean reply (redis.setresp(3) + a Lua boolean).
  if (typeof value === 'boolean') {
    return RedisValue.boolean(value)
  }

  if (Buffer.isBuffer(value)) {
    return RedisValue.bulkString(value)
  }

  if (Array.isArray(value)) {
    return deferredLength(RedisValue.array(value.map(convert)))
  }

  if ('ok' in value) {
    return RedisValue.simpleString(value.ok)
  }

  if ('err' in value) {
    // The engine supplies an explicit code (or none, for verbatim returned error
    // tables); the host does not infer one.
    // `value.err` is already bytes; decoding it here would undo the
    // byte-exact echo a command like `CONFIG <raw bytes>` produced.
    return RedisValue.error(value.err, value.code?.toString())
  }

  // RESP3 reply shapes the engine produces under redis.setresp(3).
  if ('double' in value) {
    return RedisValue.double(value.double)
  }

  if (
    ('big_number' in value || 'verbatim_string' in value) &&
    profile &&
    !profile.has('script.big-number-verbatim-returns')
  ) {
    return isCalledFunction(value) ? RedisValue.null() : RedisValue.array([])
  }

  if ('big_number' in value) {
    return RedisValue.bigNumber(value.big_number)
  }

  if ('verbatim_string' in value) {
    return RedisValue.verbatim(
      value.verbatim_string.format,
      value.verbatim_string.string,
    )
  }

  if ('map' in value) {
    return deferredLength(
      RedisValue.map(value.map.map(([k, v]) => [convert(k), convert(v)])),
    )
  }

  if ('set' in value) {
    return deferredLength(RedisValue.set(value.set.map(convert)))
  }

  return RedisValue.bulkString(Buffer.from(String(value)))
}

/**
 * Renders a script-aborting error into its final Redis wire message. The engine
 * classifies these errors and attaches metadata — `{ line, sha }` always, plus a
 * machine `kind`/`name` for the errors it originates itself — but composes no
 * user-facing prose, so the host owns the wording and the decoration:
 * `<error> script: <sha>, on @user_script:<line>.` from Redis 7.0 / Valkey 7.2,
 * `Error running script (call to f_<sha>): @user_script:<line>: <error>` before
 * that (`script.abort-error-suffix`), always with the `ERR` code. An error
 * value that is no string or number makes 6.2's error handler fail itself, and
 * `meta.source` names that (`@err_handler_def`).
 *
 * A script that does not compile never ran, so it has neither decoration:
 * every version replies `-ERR Error compiling script (new function): <Lua's
 * message>`.
 *
 * Errors carrying their own message (Lua runtime errors, propagated command
 * errors, script-level rejections of a redis.call, and global writes — which
 * Lua's native readonly table rejects with "Attempt to modify a readonly
 * table") have no kind and pass through. On 6.2 the engine hands over the
 * whole Lua error string, a failing command's `<CODE> ` included, which is
 * the body 6.2 decorates. Replies without metadata (returned error tables,
 * redis.error_reply, host-side limit errors) are emitted verbatim, matching
 * real Redis.
 */
export function renderScriptError(
  value: ReplyValue,
  options: {
    /** Picks the decoration (`script.abort-error-suffix`). */
    profile: CompatibilityProfile
    /**
     * The SHA to name, when the engine ran a rewritten body: a shebang
     * script runs with its shebang line blanked, but Redis names the SHA of
     * the script the client sent. Called only for an error it decorates.
     */
    sha?: () => string
  },
): ReplyValue {
  if (!isErrorReply(value)) {
    return value
  }
  const meta = value.meta
  if (!meta) {
    return value
  }

  const { line, kind, name, source = '@user_script' } = meta
  if (kind === 'compile') {
    return {
      err: Buffer.concat([
        Buffer.from('Error compiling script (new function): '),
        value.err,
      ]),
      code: Buffer.from('ERR'),
    }
  }

  const sha = options.sha?.() ?? meta.sha
  const legacy = !options.profile.has('script.abort-error-suffix')
  let body: Buffer
  switch (kind) {
    case 'global-read':
      body = nonexistentGlobal('user_script', line, name)
      break
    case 'command-arg-type':
      // Raised by redis.call without a script-position prefix, except on 6.2,
      // where `luaPushError` adds the calling line.
      body = Buffer.from(
        legacy
          ? `@user_script: ${line}: ${LEGACY_ARGUMENT_TYPE}`
          : errors.scriptArgumentType(options.profile).message,
      )
      break
    default:
      // Kept as bytes: a propagated command error or a Lua runtime error can
      // carry raw client bytes (`error(ARGV[1])`, a nested unknown-subcommand
      // echo), and a UTF-8 round trip would turn them into U+FFFD.
      body = value.err
  }

  if (legacy) {
    return {
      err: Buffer.concat([
        Buffer.from(
          `Error running script (call to f_${sha}): ${source}:${line}: `,
        ),
        body,
      ]),
      code: Buffer.from('ERR'),
    }
  }

  return {
    err: Buffer.concat([
      body,
      Buffer.from(` script: ${sha}, on @user_script:${line}.`),
    ]),
    code: value.code,
  }
}

/**
 * Renders an error that aborted a function: decorated like a script's, but
 * naming the function and the library's chunk, `<error> script: <function>,
 * on @user_function:<line>.`
 */
export function renderFunctionError(
  value: ReplyValue,
  options: { profile: CompatibilityProfile; name: string },
): ReplyValue {
  if (!isErrorReply(value) || !value.meta) {
    return value
  }

  const { kind, name } = value.meta
  let { line } = value.meta
  let body = value.err
  if (kind === 'global-read') {
    body = nonexistentGlobal('user_function', line, name)
  } else if (kind === 'command-arg-type') {
    body = Buffer.from(errors.scriptArgumentType(options.profile).message)
  } else {
    // The library API's own errors are raised by Lua code of the runner, so
    // the engine names that code's line; the caller's is in the message.
    const raised = LIBRARY_API_ERROR.exec(body.toString('latin1'))
    if (raised) {
      line = Number(raised[1])
      body = raised[2] ? Buffer.from(raised[2]) : body
    }
  }
  return {
    err: Buffer.concat([
      revealGlobals(body),
      Buffer.from(` script: ${options.name}, on @user_function:${line}.`),
    ]),
    code: value.code,
  }
}

/**
 * A library API error at call time: `register_function`'s, which Redis raises
 * without a position (group 2), or an access through a captured `redis`.
 */
const LIBRARY_API_ERROR =
  /^user_function:(\d+): (?:((?:redis|server)\.register_function can only be called on FUNCTION LOAD command)|Script attempted to access nonexistent global variable '[^]*'|Attempt to modify a readonly table)$/

function nonexistentGlobal(
  chunk: 'user_script' | 'user_function',
  line: number,
  name: string | undefined,
): Buffer {
  return Buffer.from(
    `${chunk}:${line}: Script attempted to access nonexistent global variable '${name}'`,
  )
}

/** Whether `eval` aborted because the script does not compile. */
export function isCompileError(value: ReplyValue): boolean {
  return isErrorReply(value) && value.meta?.kind === 'compile'
}

function isErrorReply(
  value: ReplyValue,
): value is Extract<ReplyValue, { err: Buffer }> {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    !Buffer.isBuffer(value) &&
    'err' in value
  )
}

/**
 * Convert a `redis.call`/`redis.pcall` reply into the value the script sees.
 * Like real Redis, the shape follows the protocol the script selected with
 * `redis.setresp()`: at RESP2 every reply is flattened to what a RESP2 client
 * would read, while at RESP3 maps and doubles reach Lua as their typed tables
 * (`{map=…}`, `{double=…}`) — the shapes `encodeResp3` writes to the wire,
 * except null (see {@link resp3TypedLuaReply}).
 *
 * At RESP2 a double reaches Lua as the text the served profile spells it
 * with (#451); without a profile, the default profile's spelling.
 *
 * `kind` only matters to an error inside an array.
 *
 * Exported for unit tests only.
 */
export function redisValueToLuaReply(
  value: RedisValue,
  resp: RespVersion,
  profile?: DoubleFormatProfile,
  kind: ScriptCallKind = 'call',
): ReplyValue {
  const toLua = (item: RedisValue) =>
    redisValueToLuaReply(item, resp, profile, kind)
  if (resp === 3) {
    const typed = resp3TypedLuaReply(value, toLua, profile)
    if (typed !== undefined) {
      return typed
    }
  }

  switch (value.kind) {
    case 'simple-string':
      return { ok: simpleStringBytes(value) }
    case 'bulk-string':
      return value.value
    case 'integer':
      return value.value
    case 'double':
      return Buffer.from(value.text ?? formatRedisDouble(value.value, profile))
    case 'boolean':
      return value.value ? 1 : 0
    case 'big-number':
      return bigNumberBytes(value)
    case 'verbatim':
      return value.value
    case 'array': {
      // Real servers hand the script the array, and nothing raises. So does
      // the engine for `redis.pcall`, but for `redis.call` it raises for an
      // error at any depth, so the script gets the error itself (#540).
      const error =
        kind === 'call' && value.items.find(item => item.kind === 'error')
      return error ? toLua(error) : value.items.map(toLua)
    }
    case 'set':
      return value.items.map(toLua)
    case 'map':
      return value.entries.flatMap(([key, entryValue]) => [
        toLua(key),
        toLua(entryValue),
      ])
    case 'map-pairs':
      return value.entries.map(([key, entryValue]) => [
        toLua(key),
        toLua(entryValue),
      ])
    case 'flat-pairs':
      // At RESP2 a WITHSCORES reply is a flat array to scripts.
      return value.entries.flatMap(([key, entryValue]) => [
        toLua(key),
        toLua(entryValue),
      ])
    case 'push':
      return [Buffer.from(value.name), ...value.items.map(toLua)]
    case 'null':
    case 'null-array':
      return null
    case 'error':
      return {
        err: value.messageBytes ?? Buffer.from(value.message),
        code: value.code ? Buffer.from(value.code) : undefined,
      }
  }
}

/**
 * The RESP3 reply kinds whose Lua shape differs from RESP2, mirroring
 * `encodeResp3`; `undefined` for every kind both protocols convert alike. (A
 * null reaches Lua as `nil` at either protocol, as in Redis.)
 *
 * Through `redis.call`, `double`, `map`, `map-pairs`, `flat-pairs`, `set`
 * (SMEMBERS, SINTER, SUNION, SDIFF, SPOP with a count) and `verbatim` (INFO)
 * are reachable. No command a script may call emits `boolean` or `big-number`
 * yet, so those branches just mirror `encodeResp3` for when one does.
 *
 * Before 7.0 a verbatim string is {@link CALLED_FUNCTION}; without a profile
 * the 7.0+ table applies.
 */
function resp3TypedLuaReply(
  value: RedisValue,
  toLua: (item: RedisValue) => ReplyValue,
  profile: DoubleFormatProfile | undefined,
): ReplyValue | undefined {
  switch (value.kind) {
    case 'double':
      return { double: value.value }
    case 'boolean':
      return value.value
    case 'big-number':
      return { big_number: bigNumberBytes(value) }
    case 'verbatim':
      if (profile && !profile.has('script.big-number-verbatim-returns')) {
        return CALLED_FUNCTION
      }
      return {
        verbatim_string: {
          format: verbatimFormatBytes(value),
          string: value.value,
        },
      }
    case 'set':
      return { set: value.items.map(toLua) }
    case 'map':
    case 'map-pairs':
      return {
        map: value.entries.map(([key, entryValue]) => [
          toLua(key),
          toLua(entryValue),
        ]),
      }
    case 'flat-pairs':
      return value.entries.map(([key, entryValue]) => [
        toLua(key),
        toLua(entryValue),
      ])
    default:
      return undefined
  }
}

/**
 * A command run from a script cannot redirect the client, so a MOVED, ASK,
 * TRYAGAIN, unserved-slot (CLUSTERDOWN) or CROSSSLOT routing reply reaches the script
 * as the scripting layer's own error (`scriptVerifyClusterState`): from redis
 * 7.4 / valkey 8.0 `Script attempted to access a slot not served` for an
 * unserved slot and `Command '<name>' in script attempted to access keys that
 * don't hash to the same slot` for keys in different slots (`name` is the
 * command's lowercase full name), `Script attempted to access a non local key
 * in a cluster node` otherwise, and on 6.2 the `luaPushError` form `<source>:
 * <line>: Lua script attempted to access a non local key in a cluster node`
 * with no code. That the cluster is down has a text of its own everywhere. A
 * replica's refusal of a write takes that form on 6.2 too
 * ({@link legacyErrorLine}), and is an ordinary error from 7.0.
 */
function scriptClusterRejection(
  value: RedisValue,
  name: string,
  profile: CompatibilityProfile,
  call: RedisCallContext | undefined,
): ReplyValue | undefined {
  if (value.kind === 'error' && value.code === 'READONLY') {
    return profile.has('script.abort-error-suffix')
      ? undefined
      : legacyErrorLine({ code: value.code, message: value.message }, call)
  }

  if (
    value.kind !== 'error' ||
    (value.code !== 'MOVED' &&
      value.code !== 'ASK' &&
      value.code !== 'TRYAGAIN' &&
      value.code !== 'CLUSTERDOWN' &&
      value.code !== 'CROSSSLOT')
  ) {
    return undefined
  }

  if (
    value.code === 'CLUSTERDOWN' &&
    value.message.toString() === errors.clusterDown().message
  ) {
    const refusal = 'attempted to execute a command while the cluster is down'
    return profile.has('script.abort-error-suffix')
      ? redisErrorToLuaReply(new RedisCommandError(`Script ${refusal}`))
      : legacyScriptError(`Lua script ${refusal}`, call)
  }

  if (
    value.code === 'TRYAGAIN' &&
    profile.has('script.cluster-tryagain-wording')
  ) {
    return redisErrorToLuaReply(
      new RedisCommandError(
        `Unable to execute command '${name}' in script because undeclared keys were accessed during rehashing of the slot`,
      ),
    )
  }

  if (
    value.code === 'CROSSSLOT' &&
    profile.has('script.cluster-crossslot-command-wording')
  ) {
    return redisErrorToLuaReply(
      new RedisCommandError(
        `Command '${name}' in script attempted to access keys that don't hash to the same slot`,
      ),
    )
  }

  if (
    value.code === 'CLUSTERDOWN' &&
    profile.has('script.cluster-slot-not-served')
  ) {
    return redisErrorToLuaReply(
      new RedisCommandError('Script attempted to access a slot not served'),
    )
  }

  if (profile.has('script.abort-error-suffix')) {
    return redisErrorToLuaReply(
      new RedisCommandError(
        'Script attempted to access a non local key in a cluster node',
      ),
    )
  }

  return legacyScriptError(
    'Lua script attempted to access a non local key in a cluster node',
    call,
  )
}

// Errors the scripting layer itself raises before a command runs (no command
// given, unknown command, wrong arity, not allowed from scripts, write from a
// read-only script).
type ScriptRejectionKind =
  | 'no-command'
  | 'unknown-command'
  | 'not-allowed'
  | 'wrong-arity'
  | 'read-only-write'

/**
 * Redis 6.2's wording for each rejection, verified byte for byte against
 * redis-server 6.2.24 (`redis.pcall` gets the same text; the no-command one
 * names `redis.call()` either way). Read-only scripts are 7.0+, so that
 * rejection has no 6.2 form.
 */
const LEGACY_SCRIPT_REJECTIONS: Record<
  Exclude<ScriptRejectionKind, 'read-only-write'>,
  string
> = {
  'no-command': 'Please specify at least one argument for redis.call()',
  'unknown-command': 'Unknown Redis command called from Lua script',
  'not-allowed': 'This Redis command is not allowed from scripts',
  'wrong-arity': 'Wrong number of args calling Redis command From Lua script',
}

/** Redis 6.2's wording for a redis.call argument that is not a string or number. */
const LEGACY_ARGUMENT_TYPE =
  'Lua redis() command arguments must be strings or integers'

/**
 * A rejection reply, in the profile's wording. Real Redis 6.2 builds these
 * with `luaPushError`: no error code, and the calling frame's position in
 * front, `<source>: <line>: ` (`@user_script: 2: ` for a call on the script's
 * second line, `=[C]: -1: ` for `pcall(redis.call, ...)`), for redis.call and
 * redis.pcall alike. The engine names that frame in `call`; without one the
 * position is left out, as Redis does when it cannot find the frame.
 */
function scriptRejection(
  kind: ScriptRejectionKind,
  current: RedisCommandError,
  profile: CompatibilityProfile,
  call: RedisCallContext | undefined,
): ReplyValue {
  if (kind === 'read-only-write' || profile.has('script.abort-error-suffix')) {
    return redisErrorToLuaReply(current)
  }

  return legacyScriptError(LEGACY_SCRIPT_REJECTIONS[kind], call)
}

/**
 * A 6.2 `luaPushError` of a shared reply: the whole line, with its `-` and its
 * line end (redis@6.2.14:src/scripting.c:757,775). A script that reads `err`
 * sees both; the line end goes when the error itself is the reply.
 */
function legacyErrorLine(
  { code, message }: { readonly code: string; readonly message: string },
  call: RedisCallContext | undefined,
): ReplyValue {
  return legacyScriptError(`-${code} ${message}\r\n`, call)
}

/** A 6.2 `luaPushError` reply: no code, the calling frame's position first. */
function legacyScriptError(
  text: string,
  call: RedisCallContext | undefined,
): ReplyValue {
  const message = Buffer.from(text)
  const source = call?.source
  return {
    err:
      source && source.length > 0
        ? Buffer.concat([source, Buffer.from(`: ${call.line}: `), message])
        : message,
  }
}

function redisErrorToLuaReply(err: RedisCommandError): ReplyValue {
  return {
    err: errorReplyBytes(err),
    code: Buffer.from(err.code),
  }
}
