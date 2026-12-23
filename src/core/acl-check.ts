import type { AclSelector, AclUser } from '../state/acl-users'
import { lookupSubcommandEntry, lookupTableArity } from './command-arity'
import { introspectionFor, type CommandPlan } from './command-definition'
import type { CompatibilityProfile } from './compatibility'
import { commandTableEntry } from './compatibility/command-table'
import { asciiLowerCase } from './ascii-case'
import { textOrBytes } from './byte-text'
import { redisGlobMatch } from './glob'
import {
  fallbackKeyAccessFlags,
  keysFromKeySpecs,
  legacyKeyRange,
  legacyRangeKeys,
  type KeyWithFlags,
} from './key-specs'
import { RedisCommandError } from './redis-error'

/**
 * Commands a client may issue before authenticating, which no ACL rule can
 * take away either. Mirrors Redis' `no-auth` command flag: AUTH/HELLO let the
 * client authenticate, RESET clears connection state (from 7.0,
 * `reset.no-auth`: 6.2 refuses it too), QUIT closes the connection.
 */
const NO_AUTH_COMMANDS = new Set(['auth', 'hello', 'reset', 'quit'])

export function isNoAuthCommand(
  name: string,
  profile: CompatibilityProfile,
): boolean {
  return (
    NO_AUTH_COMMANDS.has(name) &&
    (name !== 'reset' || profile.has('reset.no-auth'))
  )
}

/** Why a user may not run a command. */
export type AclDenial = {
  readonly user: string
  readonly kind: 'command' | 'key' | 'channel'
  /** The command, from 7.0 as `container|subcommand`. */
  readonly command: string
  /** The key or channel that was refused. */
  readonly target?: Buffer
}

type Refusal = Pick<AclDenial, 'kind' | 'target'> & { position: number }

/** `ACL_DENIED_*`: the refusal to report is the one that got furthest. */
const REFUSAL_ORDER = { command: 1, key: 2, channel: 3 }

/**
 * `ACLCheckAllUserCommandPerm`: whether one of the user's selectors allows the
 * whole call, and otherwise why not (redis@7.2.4:src/acl.c:1657-1850).
 */
export function aclDenial(
  user: AclUser,
  plan: CommandPlan,
  profile: CompatibilityProfile,
): AclDenial | undefined {
  const { root, selectors } = user.state
  if (root.allCommands && root.allKeys && root.allChannels) {
    return undefined
  }

  const command = lookupTableArity(plan.definition, plan.rawArgs, profile).name
  const keys = commandKeys(plan, profile)
  const channels = commandChannels(plan)
  let worst: Refusal | undefined
  for (const selector of [root, ...selectors]) {
    const refusal = selectorRefusal(
      selector,
      plan,
      command,
      keys,
      channels,
      profile,
    )
    if (!refusal) {
      return undefined
    }
    if (
      !worst ||
      REFUSAL_ORDER[refusal.kind] > REFUSAL_ORDER[worst.kind] ||
      (refusal.kind === worst.kind && refusal.position > worst.position)
    ) {
      worst = refusal
    }
  }
  return worst && { user: user.name, command, ...worst }
}

function selectorRefusal(
  selector: AclSelector,
  plan: CommandPlan,
  command: string,
  keys: readonly KeyWithFlags[],
  channels: CommandChannels,
  profile: CompatibilityProfile,
): Refusal | undefined {
  if (
    !selector.allows(command) &&
    !isNoAuthCommand(plan.definition.name, profile) &&
    !allowsFirstArg(selector, command, plan.rawArgs)
  ) {
    return { kind: 'command', position: 0 }
  }

  if (!selector.allKeys) {
    const position = keys.findIndex(key => !allowsKey(selector, key, profile))
    if (position !== -1) {
      return { kind: 'key', position, target: keys[position].key }
    }
  }

  if (!selector.allChannels) {
    const position = channels.names.findIndex(
      name =>
        !aclChannelAllowed(selector.channels, name, channels.pattern, profile),
    )
    if (position !== -1) {
      return { kind: 'channel', position, target: channels.names[position] }
    }
  }
  return undefined
}

function allowsFirstArg(
  selector: AclSelector,
  command: string,
  rawArgs: readonly Buffer[],
): boolean {
  const allowed = selector.firstArgs.get(command)
  if (!allowed || rawArgs.length === 0) {
    return false
  }
  const first = asciiLowerCase(rawArgs[0].toString('latin1'))
  return allowed.some(arg => asciiLowerCase(arg) === first)
}

function allowsKey(
  selector: AclSelector,
  { key, flags }: KeyWithFlags,
  profile: CompatibilityProfile,
): boolean {
  const reads = flags.includes('access')
  const writes =
    flags.includes('insert') ||
    flags.includes('delete') ||
    flags.includes('update')
  return selector.keyPatterns.some(
    ({ pattern, read, write }) =>
      (read || !reads) &&
      (write || !writes) &&
      redisGlobMatch(Buffer.from(pattern, 'latin1'), key, profile),
  )
}

/**
 * Whether the rules open a channel. A pattern (PSUBSCRIBE) is only allowed by
 * the rule spelled the same (redis@7.2.4:src/acl.c:1607-1632).
 */
export function aclChannelAllowed(
  rules: readonly string[],
  channel: Buffer,
  isPattern: boolean,
  profile: CompatibilityProfile,
): boolean {
  if (isPattern) {
    return rules.includes(channel.toString('latin1'))
  }
  return rules.some(rule =>
    redisGlobMatch(Buffer.from(rule, 'latin1'), channel, profile),
  )
}

/**
 * Whether SORT may read the keys its BY and GET patterns name, which no key
 * spec shows: the selector that allows the command has to open every key for
 * reading (`ACLUserCheckCmdWithUnrestrictedKeyAccess`, 7.0+).
 */
export function aclReadsEveryKey(
  user: AclUser,
  command: string,
  profile: CompatibilityProfile,
): boolean {
  if (!profile.has('acl.selectors')) {
    return true
  }
  const { root, selectors } = user.state
  return [root, ...selectors].some(
    selector =>
      selector.allows(command) &&
      (selector.allKeys ||
        selector.keyPatterns.some(
          ({ pattern, read }) => read && pattern === '*',
        )),
  )
}

type CommandChannels = {
  readonly names: readonly Buffer[]
  readonly pattern: boolean
}

/** The channels a command publishes or subscribes to (redis@7.2.4:src/db.c:2043). */
function commandChannels(plan: CommandPlan): CommandChannels {
  switch (plan.definition.name) {
    case 'subscribe':
    case 'ssubscribe':
      return { names: plan.rawArgs, pattern: false }
    case 'psubscribe':
      return { names: plan.rawArgs, pattern: true }
    case 'publish':
    case 'spublish':
      return { names: plan.rawArgs.slice(0, 1), pattern: false }
    default:
      return { names: [], pattern: false }
  }
}

/**
 * The keys of a call with how it accesses them, found in its raw arguments as
 * Redis's `getKeysFromCommandWithSpecs` does: from 7.0 by the key specs, or by
 * the getkeys procedure when a spec cannot tell; on 6.2 by the procedure, else
 * the legacy key range. A command the real table does not have (one of
 * `extraCommands`) answers with its own keys.
 */
function commandKeys(
  plan: CommandPlan,
  profile: CompatibilityProfile,
): readonly KeyWithFlags[] {
  const { definition, rawArgs } = plan
  if (!commandTableEntry(definition.name, profile)) {
    const flags = fallbackKeyAccessFlags(definition.flags)
    return plan.keys.map(key => ({ key, flags }))
  }

  const argv = [Buffer.from(definition.name), ...rawArgs]
  const subcommand = lookupSubcommandEntry(definition, rawArgs, profile)
  const entry = subcommand
    ? introspectionFor(subcommand.introspection, profile, subcommand.name)
    : introspectionFor(definition.introspection, profile, definition.name)

  if (!profile.has('command.getkeysandflags')) {
    return (
      definition.rawKeys?.(argv, profile) ??
      legacyRangeKeys(legacyKeyRange(entry, definition.schema), argv).map(
        key => ({ key, flags: [] }),
      )
    )
  }

  const specs = entry?.keySpecs ?? []
  if (
    specs.length > 0 &&
    !specs.some(spec => spec.flags.includes('variable_flags'))
  ) {
    const keys = keysFromKeySpecs(specs, argv)
    if (keys) {
      return keys
    }
  }
  return subcommand ? [] : (definition.rawKeys?.(argv, profile) ?? [])
}

/** The `-NOPERM` a refused command answers. */
export function noPermError(
  denial: AclDenial,
  profile: CompatibilityProfile,
): RedisCommandError {
  return denialError(denialText(denial, profile), 'NOPERM')
}

/** The `-NOPERM` a queued command answers when EXEC finds it refused. */
export function noPermAtExecError(denial: AclDenial): RedisCommandError {
  const reason = {
    command: 'no permission to execute the command or subcommand',
    key: 'no permission to touch the specified keys',
    channel: 'no permission to access one of the channels used as arguments',
  }[denial.kind]
  return new RedisCommandError(
    `ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: ${reason}`,
    'NOPERM',
  )
}

/** What `redis.call` / `redis.pcall` fail with. */
export function noPermInScriptError(
  denial: AclDenial,
  profile: CompatibilityProfile,
): RedisCommandError {
  if (profile.has('acl.denial-names-user')) {
    return denialError(`ACL failure in script: ${denialText(denial, profile)}`)
  }
  const reason = {
    command: "can't run this command or subcommand",
    key: "can't access at least one of the keys mentioned in the command arguments",
    channel: "can't publish to the channel mentioned in the command",
  }[denial.kind]
  return new RedisCommandError(`The user executing the script ${reason}`)
}

/** What `ACL DRYRUN` replies, a string: it names the key or channel. */
export function aclDryRunText(
  denial: AclDenial,
  profile: CompatibilityProfile,
): Buffer {
  const user = profile.has('acl.denial-names-user')
    ? `User ${denial.user}`
    : 'This user'
  const text =
    denial.kind === 'command'
      ? `${user} has no permissions to run the '${denial.command}' command`
      : `${user} has no permissions to access the '${denial.target?.toString('latin1')}' ${denial.kind}`
  return Buffer.from(text, 'latin1')
}

function denialText(denial: AclDenial, profile: CompatibilityProfile): string {
  const { user, kind, command } = denial
  if (profile.has('acl.denial-names-user')) {
    return kind === 'command'
      ? `User ${user} has no permissions to run the '${command}' command`
      : `No permissions to access a ${kind}`
  }
  if (kind !== 'command') {
    return `this user has no permissions to access one of the ${kind}s used as arguments`
  }
  const suffix = profile.has('acl.selectors') ? '' : ' or its subcommand'
  return `this user has no permissions to run the '${command}' command${suffix}`
}

function denialError(text: string, code?: string): RedisCommandError {
  return new RedisCommandError(textOrBytes(Buffer.from(text, 'latin1')), code)
}
