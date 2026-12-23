import { aclChannelAllowed, aclDenial, aclDryRunText } from '../core/acl-check'
import { asciiLowerCase } from '../core/ascii-case'
import { textOrBytes } from '../core/byte-text'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { FeatureId } from '../core/compatibility'
import type {
  RedisClientSession,
  RedisExecutionContext,
} from '../core/redis-context'
import { RedisCommandError, UnknownSubcommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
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
  unknownSubcommandError,
} from './helpers'
import { commandSubcommandInfo } from './introspection'

type AclSubcommand = {
  /** The arguments after the subcommand: an exact count or a minimum. */
  readonly args: number | { min: number }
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
