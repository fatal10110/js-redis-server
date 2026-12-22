import { lookupSubcommandEntry } from './command-arity'
import type { CommandPlan } from './command-definition'
import type { CompatibilityProfile } from './compatibility'
import { commandTableEntry } from './compatibility/command-table'
import { scriptDeclaredFlags } from './script-shebang'
import type { RedisServerState } from '../state'

/**
 * Whether Redis sees a call as a write (`getCommandFlags(c) & CMD_WRITE`,
 * redis@7.2.4:src/server.c:3803-3815): the flag of the real command table's
 * entry (`container|subcommand` from 7.0), except that a script or function
 * which declares its flags is a write unless one of them is `no-writes`
 * (`scriptFlagsToCmdFlags`), whichever command runs it, the `_RO` ones
 * included. A command the real table does not have answers with its own flags.
 */
export function isWriteCommand(
  plan: CommandPlan,
  server: RedisServerState,
): boolean {
  const scriptFlags = declaredScriptFlags(plan, server)
  if (scriptFlags) {
    return !scriptFlags.includes('no-writes')
  }

  return commandTableFlags(plan, server.profile).includes('write')
}

/**
 * The flags of the real command table's entry a call resolves to
 * (`container|subcommand` from 7.0); a command the real table does not have
 * answers with its own flags.
 */
export function commandTableFlags(
  plan: CommandPlan,
  profile: CompatibilityProfile,
): readonly string[] {
  const { definition } = plan
  const name =
    lookupSubcommandEntry(definition, plan.rawArgs, profile)?.name ??
    definition.name
  return commandTableEntry(name, profile)?.flags ?? definition.flags
}

/**
 * The flags the script or function of an EVAL / EVALSHA / FCALL call declares
 * (`evalGetCommandFlags`, `fcallGetCommandFlags`). `null` for every other
 * command, a script without a shebang and one that cannot be found or read:
 * the command's own flags then stand.
 */
function declaredScriptFlags(
  plan: CommandPlan,
  server: RedisServerState,
): readonly string[] | null {
  const [first] = plan.rawArgs
  switch (plan.definition.name) {
    case 'eval':
    case 'eval_ro':
      return shebangFlags(first, server.profile)
    case 'evalsha':
    case 'evalsha_ro':
      return shebangFlags(
        server.scriptCache.get(first.toString()),
        server.profile,
      )
    case 'fcall':
    case 'fcall_ro':
      return (
        server.functionRegistry.findFunction(first.toString())?.fn.flags ?? null
      )
    default:
      return null
  }
}

function shebangFlags(
  script: Buffer | null | undefined,
  profile: CompatibilityProfile,
): readonly string[] | null {
  return script ? scriptDeclaredFlags(script, profile) : null
}
