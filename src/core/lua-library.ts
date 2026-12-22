import type { ReplyValue } from 'lua-redis-wasm'
import type { CompatibilityProfile } from './compatibility'
import { SCRIPT_SHEBANG_FLAGS } from './script-shebang'

/**
 * Running a function library in the Lua engine.
 *
 * Redis runs a library once, at FUNCTION LOAD, with only `redis` (on Valkey
 * also `server`) in scope, and keeps the callbacks it registered in the Lua VM.
 * The engine (lua-redis-wasm 2.1.0) cannot keep a Lua function between two
 * evaluations, so {@link LIBRARY_RUNNER} runs the library on every FCALL and
 * then calls the callback: what a library keeps in its own locals starts over
 * on each call (#694).
 */

/** What `redis.register_function` was given. */
export type LibraryFunction = {
  name: string
  flags: string[]
  description: Buffer | null
}

/**
 * Appended to the globals a library must not see. The engine then finds no
 * such global and raises its own error; {@link revealGlobals} restores the
 * name in it.
 */
const HIDDEN_SUFFIX = '__hidden_from_library'

/** The globals a function does not have when it is called (`EVAL` does). */
export const CALL_HIDDEN_GLOBALS: ReadonlySet<string> = new Set([
  'KEYS',
  'ARGV',
])

/** Names every global of the engine, for {@link loadHiddenGlobals}. */
export const LIST_GLOBALS_SCRIPT = Buffer.from(
  'local names = {} for name in pairs(_G) do names[#names + 1] = name end return names',
)

/** The globals a library does not have while it loads: all but its API. */
export function loadHiddenGlobals(
  names: ReplyValue,
  profile: CompatibilityProfile,
): ReadonlySet<string> {
  const api = libraryApiNames(profile)
  return new Set(
    (Array.isArray(names) ? names : [])
      .map(String)
      .filter(name => !api.includes(name)),
  )
}

/** The API table's names in a library: Valkey also calls it `server`. */
function libraryApiNames(profile: CompatibilityProfile): string[] {
  return profile.flavor === 'valkey' ? ['redis', 'server'] : ['redis']
}

/**
 * The library as {@link LIBRARY_RUNNER} compiles it. `body` opens with the
 * metadata line's line feed, so the code put before it leaves every line
 * number as Redis counts it. That code makes the API names locals the runner
 * can switch: they hold the library API while the library loads and the
 * scripts' `redis` once a function is called, as the globals do in Redis. A
 * library that assigns to them (`redis = 1`) is therefore not refused.
 */
export function librarySource(
  body: Buffer,
  hidden: ReadonlySet<string>,
  profile: CompatibilityProfile,
): Buffer {
  const names = libraryApiNames(profile)
  const same = (value: string) => names.map(() => value).join(', ')
  return Buffer.from(
    `local ${names.join(', ')} = ${same('KEYS.api')} ` +
      `KEYS.use = function(api) ${names.join(', ')} = ${same('api')} end;` +
      renameNames(body.toString('latin1'), hidden),
    'latin1',
  )
}

/** Undoes {@link librarySource}'s renames in an error message. */
export function revealGlobals(message: Buffer): Buffer {
  return message.includes(HIDDEN_SUFFIX)
    ? Buffer.from(
        message.toString('latin1').replaceAll(HIDDEN_SUFFIX, ''),
        'latin1',
      )
    : message
}

// One Lua 5.1 token that matters here: a comment or a string (skipped whole,
// so nothing in them is taken for a name), a number, a name, or one symbol.
const LUA_TOKEN =
  /--\[(=*)\[[^]*?\]\1\]|--[^\n]*|\[(=*)\[[^]*?\]\2\]|"(?:\\[^]|[^"\\])*"|'(?:\\[^]|[^'\\])*'|\.?\d(?:[eE][+-]|[\w.])*|[A-Za-z_]\w*|\.{2,3}|[=~<>]=|\S/g

/**
 * Renames every variable called one of `names`, whatever its scope, so a
 * library that has a local of that name still means its local. Field names
 * (`a.name`, `a:name()`, `{name = 1}`) are not variables and stay. `source`
 * is known to compile.
 */
function renameNames(source: string, names: ReadonlySet<string>): string {
  // The open brackets and blocks: `name =` is a field only directly in `{}`.
  const open: string[] = []
  let previous = ''
  return source.replace(LUA_TOKEN, (token, ...rest) => {
    const offset = rest[2] as number
    if (token.startsWith('--')) {
      return token
    }
    const before = previous
    previous = token
    if (/^(?:[{([]|function|if|do|repeat)$/.test(token)) {
      open.push(token)
    } else if (/^(?:[})\]]|end|until)$/.test(token)) {
      open.pop()
    } else if (names.has(token) && before !== '.' && before !== ':') {
      const field =
        open.at(-1) === '{' &&
        /^(?:[{,;])$/.test(before) &&
        isAssigned(source, offset + token.length)
      return field ? token : token + HIDDEN_SUFFIX
    }
    return token
  })
}

/** Whether the next token from `index` on is `=`. */
function isAssigned(source: string, index: number): boolean {
  const tokens = new RegExp(LUA_TOKEN)
  tokens.lastIndex = index
  let token = tokens.exec(source)?.[0]
  while (token?.startsWith('--')) {
    token = tokens.exec(source)?.[0]
  }
  return token === '='
}

/**
 * Runs a library, then returns what it registered or calls one of its
 * functions. The last ARGV entries are the runner's own: the library, the
 * function to call (empty: only load), the name errors give the API
 * (`redis` / `server`) and whether a bad name is the library's error (`1`)
 * or left to the caller.
 *
 * `register_function` checks its arguments as Redis's `luaRegisterFunction`
 * (function_lua.c) does, in its order.
 */
export const LIBRARY_RUNNER = Buffer.from(`
local checkNames = table.remove(ARGV) == '1'
local register = table.remove(ARGV) .. '.register_function'
local wanted = table.remove(ARGV)
local source = table.remove(ARGV)
local keys, argv = {}, {}
for i, key in ipairs(KEYS) do keys[i] = key end
for i, arg in ipairs(ARGV) do argv[i] = arg end

local knownFlags = { ${SCRIPT_SHEBANG_FLAGS.map(flag => `['${flag}'] = true`).join(', ')} }
local registered, callbacks, loading = {}, {}, true

local function fail(message) error(message, 0) end
local function text(value, message)
  if type(value) ~= 'string' and type(value) ~= 'number' then fail(message) end
  return tostring(value)
end

local function readFlags(value)
  if type(value) ~= 'table' then
    fail('flags argument to ' .. register .. ' must be a table representing function flags')
  end
  local flags, i = {}, 1
  while value[i] ~= nil do
    local flag = text(value[i], 'unknown flag given'):lower()
    if not knownFlags[flag] then fail('unknown flag given') end
    flags[i] = flag
    i = i + 1
  end
  return flags
end

local function readNamed(given)
  if type(given) ~= 'table' then
    fail('calling ' .. register .. ' with a single argument is only applicable to Lua table (representing named arguments).')
  end
  local name, callback, description
  local flags = {}
  for key, value in next, given do
    key = text(key, 'named argument key given to ' .. register .. ' is not a string'):lower()
    if key == 'function_name' then
      name = text(value, 'function_name argument given to ' .. register .. ' must be a string')
    elseif key == 'description' then
      description = text(value, 'description argument given to ' .. register .. ' must be a string')
    elseif key == 'callback' then
      if type(value) ~= 'function' then
        fail('callback argument given to ' .. register .. ' must be a function')
      end
      callback = value
    elseif key == 'flags' then
      flags = readFlags(value)
    else
      fail('unknown argument given to ' .. register)
    end
  end
  if not name then fail(register .. ' must get a function name argument') end
  if not callback then fail(register .. ' must get a callback argument') end
  return name, callback, flags, description
end

local function readPositional(name, callback)
  name = text(name, 'first argument to ' .. register .. ' must be a string')
  if type(callback) ~= 'function' then
    fail('second argument to ' .. register .. ' must be a function')
  end
  return name, callback, {}
end

local members = {
  log = redis.log,
  register_function = function(...)
    if not loading then
      error(register .. ' can only be called on FUNCTION LOAD command', 2)
    end
    local count = select('#', ...)
    if count < 1 or count > 2 then
      fail('wrong number of arguments to ' .. register)
    end
    local name, callback, flags, description
    if count == 1 then
      name, callback, flags, description = readNamed(...)
    else
      name, callback, flags = readPositional(...)
    end
    if checkNames then
      if not name:find('^[%w_]+$') then
        fail('Library names can only contain letters, numbers, or underscores(_) and must be at least one character long')
      end
      if callbacks[name] then fail('Function already exists in the library') end
    end
    callbacks[name] = callback
    registered[#registered + 1] = { name, flags, description }
  end,
}
for _, name in ipairs({
  'LOG_DEBUG', 'LOG_VERBOSE', 'LOG_NOTICE', 'LOG_WARNING',
  'REDIS_VERSION', 'REDIS_VERSION_NUM',
  'SERVER_NAME', 'VALKEY_VERSION', 'VALKEY_VERSION_NUM',
}) do members[name] = redis[name] end

local library, message = loadstring(source, '@user_function')
if not library then fail(message) end
KEYS.api = setmetatable({}, {
  __index = function(_, name)
    local member = members[name]
    if member == nil then
      error("Script attempted to access nonexistent global variable '" .. tostring(name) .. "'", 2)
    end
    return member
  end,
  __newindex = function() error('Attempt to modify a readonly table', 2) end,
})
library()
loading = false
if wanted == '' then return registered end

KEYS.use(redis)
KEYS.api, KEYS.use = nil, nil
return callbacks[wanted](keys, argv)
`)

/** Reads {@link LIBRARY_RUNNER}'s list of registered functions. */
export function readLibraryFunctions(value: ReplyValue): LibraryFunction[] {
  return (value as [Buffer, Buffer[], Buffer?][]).map(
    ([name, flags, description]) => ({
      name: name.toString(),
      flags: flags.map(String),
      description: description ?? null,
    }),
  )
}

/** The name `register_function`'s errors give its table. */
export function libraryErrorApi(profile: CompatibilityProfile): string {
  return profile.has('function.register-server-wording') ? 'server' : 'redis'
}
