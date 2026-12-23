import { asciiLowerCase } from '../core/ascii-case'
import type { CommandDefinition } from '../core/command-definition'
import type { CompatibilityProfile } from '../core/compatibility'
import {
  commandTableEntry,
  commandTableNames,
} from '../core/compatibility/command-table'
import {
  containerSubcommandExists,
  containerSubcommandIsAdmin,
  containerSubcommandNames,
} from '../core/compatibility/subcommand-gates'
import { inferCategories } from './command'

/** The categories of redis@7.2.4:src/acl.c:63-86, in its order. */
const CATEGORIES = [
  'keyspace',
  'read',
  'write',
  'set',
  'sortedset',
  'list',
  'hash',
  'string',
  'bitmap',
  'hyperloglog',
  'geo',
  'stream',
  'pubsub',
  'admin',
  'fast',
  'slow',
  'blocking',
  'dangerous',
  'connection',
  'transaction',
  'scripting',
]

const ADMIN = ['@admin', '@slow', '@dangerous']
const SLOW = ['@slow']

/** Real commands this server does not have: a rule may still name them. */
const UNIMPLEMENTED: Readonly<Record<string, readonly string[]>> = {
  psync: ADMIN,
  replconf: ADMIN,
  sync: ADMIN,
}

/** The same for MODULE, whose subcommands have entries from 7.0. */
const UNIMPLEMENTED_MODULE: Readonly<Record<string, readonly string[]>> = {
  module: SLOW,
  'module|help': SLOW,
  'module|list': ADMIN,
  'module|load': ADMIN,
  'module|loadex': ADMIN,
  'module|unload': ADMIN,
}

/** The same for COMMANDLOG (Valkey 8.1). */
const UNIMPLEMENTED_COMMANDLOG: Readonly<Record<string, readonly string[]>> = {
  commandlog: SLOW,
  'commandlog|get': ADMIN,
  'commandlog|help': SLOW,
  'commandlog|len': ADMIN,
  'commandlog|reset': ADMIN,
}

export type AclCommand = {
  readonly name: string
  readonly categories: ReadonlySet<string>
  /** Full names; empty for a command that is not a container. */
  readonly subcommands: readonly string[]
  readonly isSubcommand: boolean
}

/** The commands and categories ACL rules can name on one server. */
export class AclCatalog {
  readonly categories: readonly string[]
  private readonly commands = new Map<string, AclCommand>()

  constructor(
    definitions: readonly CommandDefinition<unknown>[],
    profile: CompatibilityProfile,
  ) {
    const categoriesOf = commandCategories(definitions, profile)
    const subcommands = new Map<string, string[]>()
    for (const name of categoriesOf.keys()) {
      const container = name.split('|')[0]
      if (container !== name) {
        const siblings = subcommands.get(container) ?? []
        siblings.push(name)
        subcommands.set(container, siblings)
      }
    }

    const known = new Set(CATEGORIES)
    for (const [name, categories] of categoriesOf) {
      const names = categories.map(category => category.slice(1))
      names.forEach(category => known.add(category))
      this.commands.set(name, {
        name,
        categories: new Set(names),
        subcommands: subcommands.get(name) ?? [],
        isSubcommand: name.includes('|'),
      })
    }
    this.categories = [...known]
  }

  get(name: string): AclCommand | undefined {
    return this.commands.get(asciiLowerCase(name))
  }

  /** Every command, a container ahead of its subcommands. */
  all(): AclCommand[] {
    return [...this.commands.values()]
      .filter(({ isSubcommand }) => !isSubcommand)
      .flatMap(command => [
        command,
        ...command.subcommands.flatMap(name => this.commands.get(name) ?? []),
      ])
  }

  hasCategory(category: string): boolean {
    return this.categories.includes(category)
  }

  inCategory(category: string): AclCommand[] {
    return [...this.commands.values()].filter(command =>
      command.categories.has(category),
    )
  }
}

/** Every command a rule can name, a subcommand from 7.0 as its own. */
function commandCategories(
  definitions: readonly CommandDefinition<unknown>[],
  profile: CompatibilityProfile,
): Map<string, readonly string[]> {
  const found = new Map(Object.entries(UNIMPLEMENTED))
  if (!profile.has('acl.selectors')) {
    found.set('module', ADMIN)
  } else {
    addAll(found, Object.entries(UNIMPLEMENTED_MODULE))
    if (profile.has('acl.commandlog')) {
      addAll(found, Object.entries(UNIMPLEMENTED_COMMANDLOG))
    }
    addAll(found, unimplementedSubcommands(profile))
    addAll(
      found,
      definitions.flatMap(definition =>
        declaredSubcommands(definition, profile),
      ),
    )
  }
  addAll(
    found,
    definitions.map(({ name, flags, introspection }) => [
      name,
      introspection?.categories ?? inferCategories(flags),
    ]),
  )
  // What the real table says goes over all of these.
  addAll(
    found,
    commandTableNames(profile).map(name => [
      name,
      commandTableEntry(name, profile)?.categories ?? SLOW,
    ]),
  )
  // The connection loop of 6.2 answers QUIT: it has no table entry.
  if (!profile.has('command.quit-table-entry')) {
    found.delete('quit')
  }
  return found
}

type Categories = readonly [name: string, categories: readonly string[]]

function addAll(
  found: Map<string, readonly string[]>,
  entries: readonly Categories[],
): void {
  for (const [name, categories] of entries) {
    found.set(name, categories)
  }
}

/** Real subcommands: the captured table has only those implemented here. */
function unimplementedSubcommands(profile: CompatibilityProfile): Categories[] {
  return containerSubcommandNames(profile).map(name => {
    const [container, subcommand] = name.split('|')
    const categories = containerSubcommandIsAdmin(container, subcommand)
      ? ADMIN
      : SLOW
    return [
      name,
      container === 'client' ? [...categories, '@connection'] : categories,
    ]
  })
}

/** The subcommands of a container of `extraCommands`. */
function declaredSubcommands(
  { name: container, introspection }: CommandDefinition<unknown>,
  profile: CompatibilityProfile,
): Categories[] {
  return (introspection?.subcommands ?? []).flatMap(
    ({ name, categories, flags }) => {
      if (
        !name ||
        containerSubcommandExists(container, name.split('|')[1], profile) !==
          undefined
      ) {
        return []
      }
      return [[name, categories ?? inferCategories(flags ?? [])]]
    },
  )
}
