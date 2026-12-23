import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  createRedisCommandRegistry,
} from '../src/internal'
import type { CommandDefinition, CompatibilitySpec } from '../src/internal'
import type { EnableDebugCommand } from '../src/state'

export function createRedisSessionHarness(options?: {
  databaseCount?: number
  extraCommands?: readonly CommandDefinition[]
  requirepass?: string
  compatibility?: CompatibilitySpec
  enableDebugCommand?: EnableDebugCommand
}) {
  const server = new RedisServerState({
    databaseCount: options?.databaseCount ?? 1,
    requirepass: options?.requirepass,
    compatibility: options?.compatibility,
    enableDebugCommand: options?.enableDebugCommand,
  })
  const registry = createRedisCommandRegistry(options?.extraCommands)
  const executor = createRedisCommandExecutor({
    extraCommands: options?.extraCommands,
  })
  const session = new ClientSession({ server, executor })

  return { server, registry, executor, session }
}
