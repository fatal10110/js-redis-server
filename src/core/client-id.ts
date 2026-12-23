import type { RedisClientSession } from './redis-context'

/** The connected client with CLIENT ID `id`, if any (`lookupClientByID`). */
export function findClientById(
  clients: readonly RedisClientSession[],
  id: number,
): RedisClientSession | undefined {
  return clients.find(client => client.clientId === id)
}
