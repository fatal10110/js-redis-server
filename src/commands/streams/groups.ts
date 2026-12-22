import type { CompatibilityProfile } from '../../core/compatibility'
import { errors } from '../../core/redis-error'
import type { RedisDatabase } from '../../state/database'
import type { StreamLagRules } from '../../state/stream-groups'
import type {
  RedisStreamConsumer,
  RedisStreamConsumerGroup,
  RedisStreamData,
  StoredView,
  StreamId,
} from '../../state/data-types'
import { bufferId, cloneStreamId, maxStreamId } from './ids'

// Pure consumer-group lookups moved to the state layer (so TrackedStreamData can
// use them); re-exported here for the streams command modules.
export {
  findEntry,
  firstEntryAfter,
  firstEntryFrom,
  pendingEntriesSorted,
  ensureConsumer,
  streamGroupLag,
} from '../../state/stream-groups'

/** The profile's form of the consumer-group lag bookkeeping. */
export function streamLagRules(profile: CompatibilityProfile): StreamLagRules {
  return {
    tombstoneCheck: profile.has('stream.group-lag-tombstone-check'),
    readFirstIdCheck: profile.has('stream.group-lag-read-first-id-check'),
    shortcuts: profile.has('stream.group-lag-shortcuts'),
  }
}

/** Buffers in byte order, the order of real Redis' rax-keyed listings. */
export function byName<T extends { name: Buffer }>(items: Iterable<T>): T[] {
  return Array.from(items).sort((a, b) => Buffer.compare(a.name, b.name))
}

export function updateMaxDeletedId(
  stream: RedisStreamData,
  id: StreamId,
): void {
  stream.maxDeletedEntryId = cloneStreamId(
    maxStreamId(stream.maxDeletedEntryId, id),
  )
}

export function streamGroup(
  stream: RedisStreamData,
  groupName: Buffer,
): RedisStreamConsumerGroup | null
export function streamGroup(
  stream: StoredView<RedisStreamData>,
  groupName: Buffer,
): StoredView<RedisStreamConsumerGroup> | null
export function streamGroup(
  stream: StoredView<RedisStreamData>,
  groupName: Buffer,
): StoredView<RedisStreamConsumerGroup> | null {
  return stream.groups.get(bufferId(groupName)) ?? null
}

export function requireStreamGroup(
  stream: RedisStreamData | null,
  key: Buffer,
  groupName: Buffer,
  commandName?: string,
): RedisStreamConsumerGroup
export function requireStreamGroup(
  stream: StoredView<RedisStreamData> | null,
  key: Buffer,
  groupName: Buffer,
  commandName?: string,
): StoredView<RedisStreamConsumerGroup>
export function requireStreamGroup(
  stream: StoredView<RedisStreamData> | null,
  key: Buffer,
  groupName: Buffer,
  commandName?: string,
): StoredView<RedisStreamConsumerGroup> {
  const group = stream ? streamGroup(stream, groupName) : null
  if (!group) {
    throw errors.noSuchStreamGroup(key, groupName, commandName)
  }
  return group
}

/**
 * Create `consumerName` in the group if it does not exist yet, for XREADGROUP
 * / XCLAIM / XAUTOCLAIM. From Redis 7.0 that is its own mutation published as
 * `xgroup-createconsumer` (their own work publishes nothing); 6.2 creates the
 * consumer silently (`stream.implicit-consumer-event`). Like XGROUP
 * CREATECONSUMER it leaves a WATCH on the stream intact. The caller has
 * already validated that the group exists.
 *
 * `propagatedAs` is the command that creates the consumer on the replicas:
 * `xgroup` for XGROUP CREATECONSUMER (a NOACK read), which announces it there
 * on every version, `xclaim` for the XCLAIM of an entry already claimed. With
 * `null` they learn of it only once an entry goes to it.
 */
export function createConsumerIfMissing(
  db: RedisDatabase,
  key: Buffer,
  groupName: Buffer,
  consumerName: Buffer,
  now: number,
  profile: CompatibilityProfile,
  propagatedAs: 'xgroup' | 'xclaim' | null,
): void {
  const consumer: RedisStreamConsumer = {
    name: Buffer.from(consumerName),
    seenAt: now,
    activeAt: null,
    ...(propagatedAs === null && { unpropagated: true }),
  }
  if (!profile.has('stream.implicit-consumer-event')) {
    db.updateStream(key, stream => {
      const group = streamGroup(stream.value, groupName)
      if (!group) return
      if (
        stream.addConsumerSilently(group, bufferId(consumerName), consumer) &&
        propagatedAs === 'xgroup'
      ) {
        stream.announceOnReplica('xgroup-createconsumer')
      }
    })
    return
  }

  db.withOrigin('xgroup-createconsumer').updateStream(key, stream => {
    const group = streamGroup(stream.value, groupName)
    if (!group) return
    stream.addConsumer(group, bufferId(consumerName), consumer)
    if (propagatedAs === null) stream.announceOnReplica()
  })
}

export function consumerPendingCount(
  group: StoredView<RedisStreamConsumerGroup>,
  consumerId: string,
): number {
  let count = 0
  for (const pending of group.pending.values()) {
    if (pending.consumerId === consumerId) count++
  }
  return count
}
