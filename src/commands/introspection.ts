import type {
  CommandIntrospection,
  CommandKeySpec,
} from '../core/command-definition'

export function commandKeySpec(
  beginSearchIndex: number,
  lastKey: number,
  keyStep: number,
  flags: readonly string[],
  options?: { notes?: string },
): CommandKeySpec {
  return {
    flags,
    beginSearchIndex,
    lastKey,
    keyStep,
    notes: options?.notes,
  }
}

/**
 * A declared `container|subcommand` entry: its name and arity. Its flags,
 * categories, tips and key specs come from the real command table
 * (`commandTableEntry`), its documentation from `commandDocsEntry`.
 * `uncaptured` is what a real server reports for a subcommand its captured
 * table lacks: a custom `{ flavor, version }` profile newer than the capture.
 * Its documentation goes in command-docs-uncaptured.ts.
 */
export function commandSubcommandInfo(
  name: string,
  arity: CommandIntrospection['arity'],
  uncaptured?: Pick<CommandIntrospection, 'flags' | 'categories' | 'tips'>,
): CommandIntrospection {
  return { name, arity, ...uncaptured }
}

/**
 * The entry of a container whose subcommands take a key right after their
 * name. From Redis 7.0 / Valkey 7.2 the subcommands' own entries carry the
 * details; Redis 6.2 has none, and its single entry has the 2,2,1 key range of
 * that key.
 */
export function keyedContainerIntrospection(
  subcommands: readonly CommandIntrospection[],
): CommandIntrospection {
  return {
    subcommands,
    forProfile: profile =>
      profile.has('error.unknown-subcommand-dispatch-timing')
        ? undefined
        : { keySpecs: [commandKeySpec(2, 0, 1, [])] },
  }
}
