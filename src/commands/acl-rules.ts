import { asciiLowerCase } from '../core/ascii-case'
import type { CompatibilityProfile } from '../core/compatibility'
import {
  hashAclPassword,
  type AclKeyPattern,
  type AclSelector,
  type AclUserState,
  type AclUsers,
} from '../state/acl-users'
import type { AclCatalog, AclCommand } from './acl-catalog'

/** Why a rule is refused: `ACLSetUserStringError` (redis@7.2.4:src/acl.c:1356). */
const FAILURES = {
  unknownCommand: 'Unknown command or category name in ACL',
  syntax: 'Syntax error',
  patternAfterAllKeys:
    "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns",
  patternAfterAllChannels:
    "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect. Try 'resetchannels' to start with an empty list of channels",
  unknownPassword:
    'The password you are trying to remove from the user does not exist',
  badHash:
    'The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters',
  firstArgOfSubcommand: 'Allowing first-arg of a subcommand is not supported',
}

/** What the rules are read against. */
export type AclRuleContext = {
  readonly users: AclUsers
  readonly catalog: AclCatalog
  readonly profile: CompatibilityProfile
}

/** isspace() or NUL, which no user name or pattern can hold. */
export function hasAclSpaces(text: string): boolean {
  return /[\0\t-\r ]/.test(text)
}

/**
 * Apply `ACL SETUSER`'s rules to a draft of the user's state, in order
 * (`ACLStringSetUser`). Returns the error text of the first one refused; the
 * caller then drops the draft.
 */
export function applyAclRules(
  state: AclUserState,
  rules: readonly string[],
  context: AclRuleContext,
): string | undefined {
  const { profile } = context
  const merged = profile.has('acl.selectors')
    ? mergeSelectorRules(rules)
    : { rules }
  if ('unmatched' in merged) {
    return `Unmatched parenthesis in acl selector starting at '${untilNul(merged.unmatched)}'.`
  }
  for (const rule of merged.rules) {
    const failure = applyUserRule(state, rule, context)
    if (failure) {
      return `Error in ACL SETUSER modifier '${untilNul(rule)}': ${failure}`
    }
  }
  return undefined
}

/** What `%s` prints of an argument. */
function untilNul(text: string): string {
  return text.split('\0', 1)[0]
}

/** A `(...)` selector may be spread over several arguments. */
function mergeSelectorRules(
  rules: readonly string[],
): { rules: string[] } | { unmatched: string } {
  const merged: string[] = []
  let open: { start: string; parts: string[] } | undefined
  for (const rule of rules) {
    if (open) {
      open.parts.push(rule)
      if (rule.endsWith(')')) {
        merged.push(open.parts.join(' '))
        open = undefined
      }
      continue
    }
    if (rule.startsWith('(') && !rule.endsWith(')')) {
      open = { start: rule, parts: [rule] }
      continue
    }
    merged.push(rule)
  }
  return open ? { unmatched: open.start } : { rules: merged }
}

/** `ACLSetUser` (redis@7.2.4:src/acl.c:1252-1352). */
function applyUserRule(
  state: AclUserState,
  rule: string,
  context: AclRuleContext,
): string | undefined {
  const { users, profile } = context
  switch (asciiLowerCase(rule)) {
    case '':
      return undefined
    case 'on':
      state.enabled = true
      return undefined
    case 'off':
      state.enabled = false
      return undefined
    case 'skip-sanitize-payload':
      state.sanitizePayload = 'skip'
      return undefined
    case 'sanitize-payload':
      state.sanitizePayload = 'sanitize'
      return undefined
    case 'nopass':
      state.nopass = true
      state.passwords = []
      return undefined
    case 'resetpass':
      state.nopass = false
      state.passwords = []
      return undefined
    case 'reset':
      // The flag stays set, even on 6.2 and 7.0, where a new user has none.
      Object.assign(state, users.newUserState(), {
        sanitizePayload: 'sanitize',
      })
      return undefined
    case 'clearselectors':
      if (!profile.has('acl.selectors')) {
        return FAILURES.syntax
      }
      state.selectors = []
      return undefined
  }

  if (/^[>#<!]/.test(rule)) {
    return applyPasswordRule(state, rule)
  }
  if (
    rule.startsWith('(') &&
    rule.endsWith(')') &&
    profile.has('acl.selectors')
  ) {
    const selector = users.newSelector()
    for (const part of rule.slice(1, -1).split(/[\0\t-\r ]+/)) {
      const failure = part && applySelectorRule(selector, part, context)
      if (failure) {
        return failure
      }
    }
    state.selectors = [...state.selectors, selector]
    return undefined
  }
  return applySelectorRule(state.root, rule, context)
}

/** `>password`, `#hash`, `<password` and `!hash`. */
function applyPasswordRule(
  state: AclUserState,
  rule: string,
): string | undefined {
  const kind = rule[0]
  const value = rule.slice(1)
  const hashed = kind === '#' || kind === '!'
  if (hashed && !/^[0-9a-f]{64}$/.test(value)) {
    return FAILURES.badHash
  }
  const hash = hashed ? value : hashAclPassword(Buffer.from(value, 'latin1'))
  const known = state.passwords.includes(hash)

  if (kind === '>' || kind === '#') {
    state.nopass = false
    if (!known) {
      state.passwords = [...state.passwords, hash]
    }
    return undefined
  }
  if (!known) {
    return FAILURES.unknownPassword
  }
  state.passwords = state.passwords.filter(password => password !== hash)
  return undefined
}

/** `ACLSetSelector` (redis@7.2.4:src/acl.c:1010-1180). */
function applySelectorRule(
  selector: AclSelector,
  rule: string,
  context: AclRuleContext,
): string | undefined {
  switch (asciiLowerCase(rule)) {
    case 'allkeys':
    case '~*':
      selector.allKeys = true
      selector.keyPatterns = []
      return undefined
    case 'resetkeys':
      selector.allKeys = false
      selector.keyPatterns = []
      return undefined
    case 'allchannels':
    case '&*':
      selector.allChannels = true
      selector.channels = []
      return undefined
    case 'resetchannels':
      selector.allChannels = false
      selector.channels = []
      return undefined
    case 'allcommands':
    case '+@all':
      selector.setAllCommands(true)
      return undefined
    case 'nocommands':
    case '-@all':
      selector.setAllCommands(false)
      return undefined
  }

  switch (rule[0]) {
    case '~':
    case '%':
      return applyKeyPattern(selector, rule, context.profile)
    case '&':
      return applyChannelPattern(selector, rule.slice(1))
    case '+':
    case '-':
      return rule[1] === '@'
        ? applyCategoryRule(selector, rule, context)
        : applyCommandRule(selector, rule, context)
    default:
      return FAILURES.syntax
  }
}

function applyKeyPattern(
  selector: AclSelector,
  rule: string,
  profile: CompatibilityProfile,
): string | undefined {
  const typed = rule[0] === '%'
  if (typed && !profile.has('acl.selectors')) {
    return FAILURES.syntax
  }
  if (selector.allKeys) {
    return FAILURES.patternAfterAllKeys
  }
  // `%~pattern`, without a permission, is a syntax error since the patch
  // releases that fixed it (7.4.4, valkey 9.0.0). Earlier ones take it, and
  // the next ACL GETUSER or LIST crashes them. After a permission the `~` may
  // be missing: the pattern is then empty (redis@7.2.4:src/acl.c:1048-1061).
  const match = typed
    ? /^%(r|w|rw|wr)(?:~([^]*))?$/i.exec(rule)
    : /^(~)([^]*)$/.exec(rule)
  const pattern = match?.[2] ?? ''
  if (!match || hasAclSpaces(pattern)) {
    return FAILURES.syntax
  }

  const access = typed ? asciiLowerCase(match[1]) : 'rw'
  const added: AclKeyPattern = {
    pattern,
    read: access.includes('r'),
    write: access.includes('w'),
  }
  const index = selector.keyPatterns.findIndex(
    known => known.pattern === pattern,
  )
  if (index === -1) {
    selector.keyPatterns.push(added)
    return undefined
  }
  const previous = selector.keyPatterns[index]
  selector.keyPatterns[index] = {
    pattern,
    read: previous.read || added.read,
    write: previous.write || added.write,
  }
  return undefined
}

function applyChannelPattern(
  selector: AclSelector,
  pattern: string,
): string | undefined {
  if (selector.allChannels) {
    return FAILURES.patternAfterAllChannels
  }
  if (hasAclSpaces(pattern)) {
    return FAILURES.syntax
  }
  if (!selector.channels.includes(pattern)) {
    selector.channels.push(pattern)
  }
  return undefined
}

function applyCategoryRule(
  selector: AclSelector,
  rule: string,
  { catalog }: AclRuleContext,
): string | undefined {
  const category = asciiLowerCase(rule.slice(2))
  if (!catalog.hasCategory(category)) {
    return FAILURES.unknownCommand
  }
  recordCommandRule(selector, `@${category}`, rule[0])
  setCategory(selector, category, rule[0] === '+', catalog)
  return undefined
}

function applyCommandRule(
  selector: AclSelector,
  rule: string,
  { catalog, profile }: AclRuleContext,
): string | undefined {
  const allow = rule[0] === '+'
  const name = rule.slice(1)
  const recordsSubcommands = profile.has('acl.selectors')
  // 7.0+ splits at the last `|`, 6.2 at the first.
  const bar = recordsSubcommands ? name.lastIndexOf('|') : name.indexOf('|')
  if (!allow || bar === -1) {
    const command = catalog.get(name)
    if (!command) {
      return FAILURES.unknownCommand
    }
    setCommand(selector, command, allow)
    recordCommandRule(selector, command.name, rule[0])
    return undefined
  }

  const container = catalog.get(name.slice(0, bar))
  const argument = name.slice(bar + 1)
  if (!container) {
    return FAILURES.unknownCommand
  }
  if (container.isSubcommand) {
    return FAILURES.firstArgOfSubcommand
  }
  if (argument === '') {
    return FAILURES.syntax
  }

  if (container.subcommands.length > 0) {
    const subcommand = catalog.get(name)
    if (!subcommand) {
      return FAILURES.unknownCommand
    }
    setCommand(selector, subcommand, true)
  } else if (recordsSubcommands || !selector.allows(container.name)) {
    addFirstArg(selector, container.name, argument)
  }
  recordCommandRule(selector, asciiLowerCase(name), '+')
  return undefined
}

/** `ACLChangeSelectorPerm`: a container takes its subcommands along. */
function setCommand(
  selector: AclSelector,
  command: AclCommand,
  allow: boolean,
): void {
  selector.firstArgs.delete(command.name)
  for (const name of [command.name, ...command.subcommands]) {
    selector.setCommand(name, allow)
  }
}

function setCategory(
  selector: AclSelector,
  category: string,
  allow: boolean,
  catalog: AclCatalog,
): void {
  for (const command of catalog.inCategory(category)) {
    setCommand(selector, command, allow)
  }
}

function addFirstArg(
  selector: AclSelector,
  command: string,
  argument: string,
): void {
  const args = selector.firstArgs.get(command) ?? []
  const folded = asciiLowerCase(argument)
  if (!args.some(arg => asciiLowerCase(arg) === folded)) {
    selector.firstArgs.set(command, [...args, argument])
  }
}

/**
 * `ACLUpdateCommandRules`: a rule replaces the earlier ones for the same
 * command or category, and those for a container's subcommands.
 */
function recordCommandRule(
  selector: AclSelector,
  subject: string,
  sign: string,
): void {
  selector.commandRules = [
    ...selector.commandRules.filter(rule => {
      const previous = rule.slice(1)
      return previous !== subject && !previous.startsWith(`${subject}|`)
    }),
    sign + subject,
  ]
}

/** The command part of a selector, as rules that would set it again. */
export function describeAclCommands(
  selector: AclSelector,
  { catalog, profile }: Pick<AclRuleContext, 'catalog' | 'profile'>,
): string {
  const start = selector.allowsByDefault ? '+@all' : '-@all'
  const rules = profile.has('acl.recorded-command-rules')
    ? selector.commandRules
    : deriveCommandRules(selector, catalog)
  return [start, ...rules].join(' ')
}

/**
 * Before 7.2 only the permission of each command is kept, and the rules are
 * worked out from those: categories as long as one fits more commands than
 * not, the best first, then single commands
 * (`ACLDescribeSelectorCommandRules`, redis@7.0.15:src/acl.c:618-760;
 * redis@6.2.14:src/acl.c:464-603). The single commands come in the order of a
 * hash table seeded per process, so their order means nothing.
 */
function deriveCommandRules(
  selector: AclSelector,
  catalog: AclCatalog,
): string[] {
  const additive = !selector.allowsByDefault
  const sign = additive ? '+' : '-'
  const rules: string[] = []
  // What the rules so far allow, and what is still to be covered.
  const described = selector.clone()
  described.setAllCommands(!additive)
  const remaining = selector.clone()
  const candidates = new Set(catalog.categories)

  for (;;) {
    let best: { category: string; same: number; diff: number } | undefined
    for (const category of candidates) {
      const members = catalog.inCategory(category)
      const allowed = members.filter(({ name }) =>
        remaining.allows(name),
      ).length
      const same = additive ? allowed : members.length - allowed
      const diff = members.length - same
      if (
        same > diff &&
        (!best || diff < best.diff || (diff === best.diff && same > best.same))
      ) {
        best = { category, same, diff }
      }
    }
    if (!best) {
      break
    }
    rules.push(`${sign}@${best.category}`)
    setCategory(described, best.category, additive, catalog)
    setCategory(remaining, best.category, !additive, catalog)
    candidates.delete(best.category)
  }

  for (const command of catalog.all()) {
    const allowed = selector.allows(command.name)
    if (allowed !== described.allows(command.name)) {
      rules.push((allowed ? '+' : '-') + command.name)
      setCommand(described, command, allowed)
    }
    if (!allowed) {
      for (const arg of selector.firstArgs.get(command.name) ?? []) {
        rules.push(`+${command.name}|${arg}`)
      }
    }
  }
  return rules
}

/** `~pattern`, `%R~pattern` or `%W~pattern`. */
export function describeKeyPatterns(selector: AclSelector): string[] {
  if (selector.allKeys) {
    return ['~*']
  }
  return selector.keyPatterns.map(({ pattern, read, write }) => {
    if (read && write) return `~${pattern}`
    return `${read ? '%R' : '%W'}~${pattern}`
  })
}

export function describeChannels(selector: AclSelector): string[] {
  return selector.allChannels
    ? ['&*']
    : selector.channels.map(channel => `&${channel}`)
}

/** The flags ACL GETUSER and ACL LIST both show, in their order. */
export function describeUserFlags(state: AclUserState): string[] {
  const flags = [state.enabled ? 'on' : 'off']
  if (state.nopass) flags.push('nopass')
  if (state.sanitizePayload === 'skip') flags.push('skip-sanitize-payload')
  if (state.sanitizePayload === 'sanitize') flags.push('sanitize-payload')
  return flags
}

/** `ACLDescribeUser`: a user as the rules that make it, for ACL LIST. */
export function describeAclUser(
  state: AclUserState,
  context: Pick<AclRuleContext, 'catalog' | 'profile'>,
): string {
  const describeSelector = (selector: AclSelector): string =>
    [
      ...describeKeyPatterns(selector),
      ...(selector.allChannels ? [] : ['resetchannels']),
      ...describeChannels(selector),
      describeAclCommands(selector, context),
    ].join(' ')

  return [
    ...describeUserFlags(state),
    ...state.passwords.map(password => `#${password}`),
    describeSelector(state.root),
    ...state.selectors.map(selector => `(${describeSelector(selector)})`),
  ].join(' ')
}
