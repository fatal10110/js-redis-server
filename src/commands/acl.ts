import { randomBytes } from 'node:crypto'
import { aclChannelAllowed, aclDenial, aclDryRunText } from '../core/acl-check'
import { asciiLowerCase } from '../core/ascii-case'
import { textOrBytes } from '../core/byte-text'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { CompatibilityProfile, FeatureId } from '../core/compatibility'
import type {
  RedisClientSession,
  RedisExecutionContext,
} from '../core/redis-context'
import {
  RedisCommandError,
  UnknownSubcommandError,
  errors,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { AclLogEntry } from '../state/acl-log'
import {
  DEFAULT_ACL_USER,
  type AclSelector,
  type AclUser,
  type AclUserState,
} from '../state/acl-users'
import { AclCatalog } from './acl-catalog'
import {
  applyAclRules,
  describeAclCommands,
  describeAclUser,
  describeChannels,
  describeKeyPatterns,
  describeUserFlags,
  hasAclSpaces,
  type AclRuleContext,
} from './acl-rules'
import { aclHelpLines } from './container-help'
import {
  array,
  bulk,
  expectSubcommandArgCount,
  helpReply,
  ok,
  parseInt64Token,
  subcommandSyntaxError,
  unknownSubcommandError,
} from './helpers'
import { commandSubcommandInfo } from './introspection'

type AclSubcommand = {
  /**
   * The arguments after the subcommand: an exact count or a minimum. Real
   * servers let any number past `max` through to the command, which answers
   * with its own syntax error.
   */
  readonly args: number | { min: number; max?: number }
  readonly since?: FeatureId
  execute(args: readonly Buffer[], ctx: RedisExecutionContext): RedisResult
}

const SUBCOMMANDS = new Map<string, AclSubcommand>([
  ['whoami', { args: 0, execute: (_args, ctx) => aclWhoami(ctx) }],
  ['users', { args: 0, execute: (_args, ctx) => aclUsers(ctx) }],
  ['list', { args: 0, execute: (_args, ctx) => aclList(ctx) }],
  ['getuser', { args: 1, execute: aclGetUser }],
  ['setuser', { args: { min: 1 }, execute: aclSetUser }],
  ['deluser', { args: { min: 1 }, execute: aclDelUser }],
  ['dryrun', { args: { min: 2 }, since: 'acl.dryrun', execute: aclDryRun }],
  ['cat', { args: { min: 0, max: 1 }, execute: aclCat }],
  ['genpass', { args: { min: 0, max: 1 }, execute: aclGenPass }],
  ['log', { args: { min: 0, max: 1 }, execute: aclLog }],
  // 6.2 looks for the file ahead of the argument count, which from 7.0 the
  // command lookup has checked (redis@6.2.14:src/acl.c:2068).
  ['save', { args: { min: 0 }, execute: aclFileCommand }],
  ['load', { args: { min: 0 }, execute: aclFileCommand }],
  [
    'help',
    {
      args: 0,
      execute: (_args, ctx) =>
        helpReply(aclHelpLines(ctx.server.profile), ctx.server.profile),
    },
  ],
])

export const aclCommand = defineCommand({
  name: 'acl',
  schema: t.object({
    // Raw bytes, not `t.string()`: the unknown-subcommand reply echoes the
    // name the client sent, and a UTF-8 decode here would lose its bytes.
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('acl|whoami', 2),
      commandSubcommandInfo('acl|users', 2),
      commandSubcommandInfo('acl|list', 2),
      commandSubcommandInfo('acl|getuser', 3),
      commandSubcommandInfo('acl|setuser', -3),
      commandSubcommandInfo('acl|deluser', -3),
      commandSubcommandInfo('acl|dryrun', -4),
      commandSubcommandInfo('acl|cat', -2),
      commandSubcommandInfo('acl|genpass', -2),
      commandSubcommandInfo('acl|log', -2),
      commandSubcommandInfo('acl|save', 2),
      commandSubcommandInfo('acl|load', 2),
      commandSubcommandInfo('acl|help', 2),
    ],
  },
  keys: () => [],
  execute: ({ subcommand, args }, ctx) => {
    const { profile } = ctx.server
    const entry = SUBCOMMANDS.get(asciiLowerCase(subcommand.toString('latin1')))
    if (!entry || (entry.since && !profile.has(entry.since))) {
      throw unknownSubcommandError('ACL', subcommand, profile)
    }
    expectSubcommandArgCount('ACL', subcommand, args, entry.args, profile)
    if (
      typeof entry.args === 'object' &&
      args.length > (entry.args.max ?? Infinity)
    ) {
      throw subcommandSyntaxError('ACL', subcommand, profile)
    }
    return entry.execute(args, ctx)
  },
})

function ruleContext(ctx: RedisExecutionContext): AclRuleContext {
  const { acl: users, profile } = ctx.server
  const catalog = new AclCatalog(ctx.executor.getCommandDefinitions(), profile)
  return { users, catalog, profile }
}

function bytes(text: string): RedisValue {
  return RedisValue.bulkString(Buffer.from(text, 'latin1'))
}

function bytesArray(texts: readonly string[]): RedisValue {
  return RedisValue.array(texts.map(bytes))
}

function aclWhoami(ctx: RedisExecutionContext): RedisResult {
  return RedisResult.create(bytes(ctx.session.user.name))
}

function aclUsers(ctx: RedisExecutionContext): RedisResult {
  return array(ctx.server.acl.list().map(user => bytes(user.name)))
}

function aclList(ctx: RedisExecutionContext): RedisResult {
  const context = ruleContext(ctx)
  return array(
    ctx.server.acl
      .list()
      .map(({ name, state }) =>
        bytes(`user ${name} ${describeAclUser(state, context)}`),
      ),
  )
}

function aclGetUser(
  [name]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const user = ctx.server.acl.get(name.toString('latin1'))
  if (!user) {
    return bulk(null)
  }
  const context = ruleContext(ctx)
  return RedisResult.create(
    context.profile.has('acl.selectors')
      ? userReply(user.state, context)
      : legacyUserReply(user.state, context),
  )
}

function userReply(state: AclUserState, context: AclRuleContext): RedisValue {
  const selectorFields = (
    selector: AclSelector,
  ): [RedisValue, RedisValue][] => [
    [bytes('commands'), bytes(describeAclCommands(selector, context))],
    [bytes('keys'), bytes(describeKeyPatterns(selector).join(' '))],
    [bytes('channels'), bytes(describeChannels(selector).join(' '))],
  ]
  return RedisValue.map([
    [bytes('flags'), RedisValue.set(describeUserFlags(state).map(bytes))],
    [bytes('passwords'), bytesArray(state.passwords)],
    ...selectorFields(state.root),
    [
      bytes('selectors'),
      RedisValue.array(
        state.selectors.map(selector =>
          RedisValue.map(selectorFields(selector)),
        ),
      ),
    ],
  ])
}

/**
 * 6.2: the `all...` rules are flags, and patterns come one by one, without
 * their `~` / `&` (redis@6.2.14:src/acl.c:1969-2036).
 */
function legacyUserReply(
  state: AclUserState,
  context: AclRuleContext,
): RedisValue {
  const { root } = state
  const [enabled, ...otherFlags] = describeUserFlags(state)
  const flags = [enabled]
  if (root.allKeys) flags.push('allkeys')
  if (root.allChannels) flags.push('allchannels')
  if (root.allCommands) flags.push('allcommands')
  flags.push(...otherFlags)
  const patterns = (rules: readonly string[]): RedisValue =>
    bytesArray(rules.map(rule => rule.slice(1)))
  return RedisValue.map([
    [bytes('flags'), RedisValue.set(flags.map(bytes))],
    [bytes('passwords'), bytesArray(state.passwords)],
    [bytes('commands'), bytes(describeAclCommands(root, context))],
    [bytes('keys'), patterns(describeKeyPatterns(root))],
    [bytes('channels'), patterns(describeChannels(root))],
  ])
}

function aclSetUser(
  [rawName, ...rules]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const { acl } = ctx.server
  const name = rawName.toString('latin1')
  if (hasAclSpaces(name)) {
    throw new RedisCommandError(
      "Usernames can't contain spaces or null characters",
    )
  }

  const user = acl.get(name)
  const state = user?.draft() ?? acl.newUserState()
  const failure = applyAclRules(
    state,
    rules.map(rule => rule.toString('latin1')),
    ruleContext(ctx),
  )
  if (failure) {
    throw new RedisCommandError(textOrBytes(Buffer.from(failure, 'latin1')))
  }

  const revoked = user ? sessionsLosingChannels(user, state, ctx) : []
  acl.save(name, state)
  return closeSessions(revoked, ctx, RedisValue.simpleString('OK'))
}

/**
 * The user's subscribers with a channel the new rules do not open
 * (`ACLKillPubsubClientsIfNeeded`, redis@7.2.4:src/acl.c:1863-1973). Nobody is
 * checked while the user has no channel rule to lose, so a connection that
 * subscribed before it logged in, to a channel the user never had, stays.
 */
function sessionsLosingChannels(
  user: AclUser,
  next: AclUserState,
  ctx: RedisExecutionContext,
): RedisClientSession[] {
  const selectors = [next.root, ...next.selectors]
  if (selectors.some(selector => selector.allChannels)) {
    return []
  }
  const rules = selectors.flatMap(selector => selector.channels)
  const { profile } = ctx.server
  // 7.0+ mean to look the old rules up in the new ones too, but compare
  // pointers (`listSearchKey` without a match method): none is ever found.
  const isKept = (channel: string): boolean =>
    !profile.has('acl.selectors') && rules.includes(channel)
  const { root, selectors: extra } = user.state
  const losesNoRule = [root, ...extra].every(
    selector => !selector.allChannels && selector.channels.every(isKept),
  )
  if (losesNoRule) {
    return []
  }
  return ctx.server
    .getConnectedClients()
    .filter(
      session =>
        session.user === user &&
        (['pattern', 'channel', 'shard'] as const).some(kind =>
          session
            .pubsubTargets(kind)
            .some(
              target =>
                !aclChannelAllowed(rules, target, kind === 'pattern', profile),
            ),
        ),
    )
}

function aclDelUser(
  rawNames: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const names = rawNames.map(name => name.toString('latin1'))
  if (names.includes(DEFAULT_ACL_USER)) {
    throw new RedisCommandError("The 'default' user cannot be removed")
  }

  const { removed, sessions } = ctx.server.removeAclUsers(names)
  return closeSessions(sessions, ctx, RedisValue.integer(removed))
}

/** Close connections; the caller's own once it has its reply. */
function closeSessions(
  sessions: readonly RedisClientSession[],
  ctx: RedisExecutionContext,
  reply: RedisValue,
): RedisResult {
  for (const session of sessions) {
    if (session !== ctx.session) {
      session.kill('acl user changed')
    }
  }
  return sessions.includes(ctx.session)
    ? RedisResult.create(reply, { disconnect: true })
    : RedisResult.create(reply)
}

function aclDryRun(
  [name, command, ...args]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const { acl, profile } = ctx.server
  const user = acl.get(name.toString('latin1'))
  if (!user) {
    throw quotedError('User ', name, ' not found')
  }
  if (!ctx.executor.getCommandDefinition(command.toString())) {
    throw quotedError('Command ', command, ' not found')
  }

  let plan
  try {
    plan = ctx.executor.planForQueue(command, args)
  } catch (err) {
    // A 7.0+ lookup resolves `command|subcommand` as one name, so an
    // unknown subcommand is an unknown command here too (acl.c).
    if (err instanceof UnknownSubcommandError) {
      throw quotedError('Command ', command, ' not found')
    }
    throw err
  }
  const denial = aclDenial(user, plan, profile)
  return denial ? bulk(aclDryRunText(denial, profile)) : ok()
}

/**
 * The categories, or the commands in one. Real servers list the commands in
 * the order of a hash table with a random seed.
 */
function aclCat(
  [category]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const { catalog, profile } = ruleContext(ctx)
  if (!category) {
    return array(catalog.categories.map(bytes))
  }
  const name = asciiLowerCase(category.toString('latin1'))
  if (!catalog.hasCategory(name)) {
    throw errors.unknownAclCategory(category, profile)
  }
  return array(catalog.inCategory(name).map(command => bytes(command.name)))
}

const GENPASS_DEFAULT_BITS = 256n
const GENPASS_MAX_BITS = 4096n

/** A random password: a hex digit for every 4 bits, rounded up. */
function aclGenPass([token]: readonly Buffer[]): RedisResult {
  const bits = token ? parseInt64Token(token) : GENPASS_DEFAULT_BITS
  if (bits <= 0n || bits > GENPASS_MAX_BITS) {
    throw new RedisCommandError(
      `ACL GENPASS argument must be the number of bits for the output password, a positive number up to ${GENPASS_MAX_BITS}`,
    )
  }
  const digits = Math.ceil(Number(bits) / 4)
  const random = randomBytes(Math.ceil(digits / 2)).toString('hex')
  return RedisResult.create(bytes(random.slice(0, digits)))
}

const LOG_DEFAULT_COUNT = 10n

/** The newest events first (redis@7.2.4:src/acl.c:2943-3016). */
function aclLog(
  [option]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const { aclLog: log, profile } = ctx.server
  if (option && asciiLowerCase(option.toString('latin1')) === 'reset') {
    log.clear()
    return ok()
  }

  const count = option ? parseInt64Token(option) : LOG_DEFAULT_COUNT
  const now = ctx.server.clock.now()
  const listed = log.list().filter((_entry, index) => BigInt(index) < count)
  return array(listed.map(entry => logEntryReply(entry, now, profile)))
}

function logEntryReply(
  entry: AclLogEntry,
  now: number,
  profile: CompatibilityProfile,
): RedisValue {
  const fields: [RedisValue, RedisValue][] = [
    [bytes('count'), RedisValue.integer(entry.count)],
    [bytes('reason'), bytes(entry.reason)],
    [bytes('context'), bytes(entry.context)],
    [bytes('object'), RedisValue.bulkString(entry.object)],
    [bytes('username'), RedisValue.bulkString(entry.username)],
    [bytes('age-seconds'), RedisValue.double((now - entry.updatedAtMs) / 1000)],
    [bytes('client-info'), bytes(entry.clientInfo)],
  ]
  if (profile.has('acl.log-entry-ids')) {
    fields.push(
      [bytes('entry-id'), RedisValue.integer(entry.id)],
      [bytes('timestamp-created'), RedisValue.integer(entry.createdAtMs)],
      [bytes('timestamp-last-updated'), RedisValue.integer(entry.updatedAtMs)],
    )
  }
  return RedisValue.map(fields)
}

/** SAVE and LOAD: there is never an ACL file here (`aclfile` is empty). */
function aclFileCommand(
  _args: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  throw errors.noAclFile(ctx.server.profile)
}

/** An error that quotes an argument with `%s`: it ends at a NUL. */
function quotedError(
  before: string,
  name: Buffer,
  after: string,
): RedisCommandError {
  const nul = name.indexOf(0)
  return new RedisCommandError(
    textOrBytes(
      Buffer.concat([
        Buffer.from(`${before}'`),
        nul === -1 ? name : name.subarray(0, nul),
        Buffer.from(`'${after}`),
      ]),
    ),
  )
}
