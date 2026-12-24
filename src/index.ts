// Curated public surface — the small set of symbols a test/dev consumer needs:
// the test-mock facade, the `create*` server/cluster builders, seeding, the
// socketless client, and the client-visible error classes.
//
// Deep internals and hand-wiring building blocks (command definitions, schema
// parsing, execution policies, transports, `Resp2Server` / `RedisServerState` /
// `createRedisCommandExecutor`, Lua, data-type helpers, …) are intentionally
// NOT on the root. Import them from the `js-redis-server/core` subpath instead.
// The root exports only the *types* of those its own signatures name.

// Test-mock facade
export {
  createRedisMock,
  createValkeyMock,
  createRedisServer,
  type CreateRedisMockOptions,
  type CreateRedisServerOptions,
  type CreateRedisServerClusterOptions,
  type RedisAddress,
  type RedisMock,
  type RedisMockClusterOptions,
  type RedisServerHandle,
} from './mock'
export type {
  BlockedClient,
  CommandListener,
  MockClient,
  RecordedCommand,
  WatchedKey,
} from './mock-inspector'
export { seedCluster, seedStandalone, type SeedEntry } from './seed'
export { MockClock } from './mock-clock'

// In-memory drop-in client mocks (socketless real client over the in-memory
// pipeline). `ioredis` is an optional peer dependency, imported lazily.
export {
  createIoredisMock,
  type CreateIoredisMockOptions,
  type CreateIoredisMockStandaloneOptions,
  type CreateIoredisMockClusterOptions,
} from './client-mocks/ioredis-mock'
export {
  InMemoryRedis,
  InMemoryRedisClient,
  createInMemoryRedis,
  createInMemoryClient,
  type ConnectOptions,
  type CreateInMemoryRedisOptions,
  type CreateInMemoryClientOptions,
  type InMemoryRedisClientOptions,
  type RedisCommandArgument,
  type RedisNativeReply,
} from './in-memory-client'

// In-memory node-redis-shaped client mock (drop-in facade — no TCP socket).
export {
  createNodeRedisMock,
  NodeRedisMockClient,
  NodeRedisMockCluster,
  NodeRedisMockMulti,
  NodeRedisMockClusterMulti,
  type CreateNodeRedisMockOptions,
  type CreateNodeRedisMockStandaloneOptions,
  type CreateNodeRedisMockClusterOptions,
  type NodeRedisMockClientOptions,
  type NodeRedisMockClientOverrides,
  type NodeRedisMockClusterOverrides,
  type NodeRedisScanIteratorOptions,
  type NodeRedisMockClusterOptions,
  type NodeRedisCommandArgument,
  type NodeRedisReply,
  type NodeRedisRespVersion,
  type NodeRedisZMember,
  type NodeRedisZRangeOptions,
  type NodeRedisPubSubListener,
  type NodeRedisVariadicArgument,
  type NodeRedisSetOptions,
  type NodeRedisHashValue,
  type NodeRedisHashFields,
  type NodeRedisMSetArguments,
  type NodeRedisExpireMode,
  type NodeRedisZAddOptions,
  type NodeRedisZKeyAndWeight,
  type NodeRedisZKeys,
  type NodeRedisMockClusterNode,
  type NodeRedisMockClusterShard,
} from './client-mocks/node-redis-mock'

// Cluster builder.
export { computeSlotRange, type RedisClusterOptions } from './cluster'
export {
  RedisCluster,
  createRedisCluster,
  type RedisClusterNodeHandle,
} from './cluster-server'

export type { Logger } from './logger'

// Types the signatures above name; the classes are on `js-redis-server/core`.
export type { ServerClock } from './core/clock'
export type { CommandExecutor } from './core/command-executor'
export type { Resp2Server } from './core/transports/resp2/server'
export type {
  EnableDebugCommand,
  RedisClusterTopology,
  RedisServerState,
} from './state'
export type {
  CompatibilityProfile,
  CompatibilitySpec,
  FeatureId,
  RedisFlavor,
  VersionGate,
} from './core/compatibility'
export {
  FEATURE_GATES,
  gateSatisfied,
  resolveCompatibilityProfile,
} from './core/compatibility'

// Client-visible error classes: the base class plus the few subclasses code
// tells apart (`instanceof`) or that name a cluster / auth / transaction
// protocol error. Every other error reply is a plain `RedisCommandError`.
export {
  ExecCommandAbortError,
  NoAuthError,
  RedisAskError,
  RedisClusterDownError,
  RedisCommandError,
  RedisCrossSlotError,
  RedisMovedError,
  RedisTryAgainError,
  UnknownRedisCommandError,
  UnknownSubcommandError,
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
} from './core/redis-error'
