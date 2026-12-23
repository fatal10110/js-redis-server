import type { NodeRedisCommandParser } from './node-redis-commands'
import type {
  NodeRedisCommandOptions,
  NodeRedisTypeMapping,
} from './node-redis-type-mapping'

/**
 * node-redis 6.2+'s cluster-wide commands, borrowed like its command
 * definitions (`node-redis-commands.ts`): a table gives every command a request
 * policy (which nodes it goes to) and a response policy (how their replies
 * become one), so `MGET` is split per slot, `DBSIZE` summed over the masters and
 * `SCAN` walks them one by one. The routers and reducers are the client's own
 * (`cluster/request-response-policies/`); {@link ClusterRouting} stands in for
 * the `RedisClusterSlots` they work on, and {@link runWithPolicies} for
 * `RedisCluster#_executeWithPolicies`.
 */
export type NodeRedisClusterPolicies = {
  resolve(parser: NodeRedisCommandParser): Policy
  /** Whether a replica may serve the command; a defined `isReadonly` wins. */
  isReplicaSafe(policy: Policy, isReadonly?: boolean): boolean
  routers: Readonly<Record<string, Router>>
  reducers: Readonly<Record<string, Reducer>>
  numericReducers: ReadonlySet<string>
  remapAggregateReply(
    reply: unknown,
    typeMapping: NodeRedisTypeMapping | undefined,
  ): unknown
  finalizeScanCursor(
    slots: unknown,
    parser: NodeRedisCommandParser,
    plan: readonly PlanEntry[],
    reply: unknown,
  ): unknown
}

type Policy = { request: string; response: string; keySpecs?: unknown }

/** One node of a command's plan, or with only a `parser` its key's owner. */
type PlanEntry = {
  client?: unknown
  getClient?: () => Promise<unknown>
  parser?: NodeRedisCommandParser
  groupIndices?: readonly number[]
}

type Router = (
  slots: unknown,
  parser: NodeRedisCommandParser,
  isReadonly: boolean,
  keySpecs: unknown,
) => Promise<PlanEntry[]>

type Reducer = (
  replies: Promise<unknown>[],
  parser: NodeRedisCommandParser,
  positionHints: (readonly number[] | undefined)[],
) => Promise<unknown>

/**
 * The policies of the installed `@redis/client`, whose modules `load` requires,
 * or `undefined` before 6.2: that cluster client sends every command to one
 * node.
 */
export function loadClusterPolicies(
  load: (path: string) => unknown,
): NodeRedisClusterPolicies | undefined {
  try {
    const policies = 'cluster/request-response-policies'
    const metadata = load('command-metadata') as {
      defaultCommandMetadata: {
        resolvePolicy(
          command: unknown,
        ): { ok: true; value: Policy } | { ok: false }
      }
      defaultCommandPolicies(isKeyless: boolean): Policy
      isReplicaSafe: NodeRedisClusterPolicies['isReplicaSafe']
    }
    const dispatch = load(`${policies}/dispatch`) as {
      REQUEST_ROUTERS: NodeRedisClusterPolicies['routers']
      RESPONSE_REDUCERS: NodeRedisClusterPolicies['reducers']
      NUMERIC_AGG_POLICIES: ReadonlySet<string>
      remapAggregateReply: NodeRedisClusterPolicies['remapAggregateReply']
    }
    const { finalizeScanCursor } = load(`${policies}/scan-cursor`) as Pick<
      NodeRedisClusterPolicies,
      'finalizeScanCursor'
    >
    return {
      resolve(parser) {
        const found = metadata.defaultCommandMetadata.resolvePolicy(
          parser.commandIdentifier,
        )
        return found.ok
          ? found.value
          : metadata.defaultCommandPolicies(parser.keys.length === 0)
      },
      isReplicaSafe: metadata.isReplicaSafe,
      routers: dispatch.REQUEST_ROUTERS,
      reducers: dispatch.RESPONSE_REDUCERS,
      numericReducers: dispatch.NUMERIC_AGG_POLICIES,
      remapAggregateReply: dispatch.remapAggregateReply,
      finalizeScanCursor,
    }
  } catch {
    return undefined
  }
}

/** How to run one command of a plan. */
export type PolicyExecution<Client> = {
  isReadonly: boolean
  options: NodeRedisCommandOptions | undefined
  /** The node it goes to; without one, the owner of its first key. */
  client: Client | undefined
}

/** node-redis' `RedisCluster#_executeWithPolicies`. */
export async function runWithPolicies<Client extends object>(
  policies: NodeRedisClusterPolicies,
  slots: ClusterRouting<ClusterRoutingNode, Client>,
  command: {
    parser: NodeRedisCommandParser
    isReadonly: boolean | undefined
    options: NodeRedisCommandOptions | undefined
  },
  execute: (
    parser: NodeRedisCommandParser,
    execution: PolicyExecution<Client>,
  ) => Promise<unknown>,
): Promise<unknown> {
  const { parser, options } = command
  const policy = policies.resolve(parser)
  const isReadonly = policies.isReplicaSafe(policy, command.isReadonly)
  if (
    policy.request === 'default-keyed' &&
    policy.response === 'default-keyed'
  ) {
    return execute(parser, { isReadonly, options, client: undefined })
  }
  const plan = await policies.routers[policy.request](
    slots,
    parser,
    isReadonly,
    policy.keySpecs,
  )
  // Numbers are aggregated as numbers, then mapped.
  const numeric = policies.numericReducers.has(policy.response)
  const typeMapping = options?.typeMapping
  const nodeOptions =
    numeric && typeMapping ? { ...options, typeMapping: undefined } : options
  const replies = plan.map(async entry =>
    execute(entry.parser ?? parser, {
      isReadonly,
      options: nodeOptions,
      client: (entry.client ?? (await entry.getClient?.())) as
        Client | undefined,
    }),
  )
  const reply = await policies.reducers[policy.response](
    replies,
    parser,
    plan.map(entry => entry.groupIndices),
  )
  return policies.finalizeScanCursor(
    slots,
    parser,
    plan,
    numeric ? policies.remapAggregateReply(reply, typeMapping) : reply,
  )
}

/** The node facts {@link ClusterRouting} reads. */
export type ClusterRoutingNode = { id: string; address: string }

type ScanCursor = {
  address: string
  cursor: string
  visited: Set<string>
  label?: string
  createdAt: number
}

/** `DEFAULT_CURSOR_MAX_IDLE_MS` of node-redis' `cluster-slots`. */
const SCAN_CURSOR_MAX_IDLE_MS = 300_000

/**
 * The part of node-redis' `RedisClusterSlots` its routers and `SCAN` cursors
 * use, over a facade's nodes. The method names are node-redis'.
 */
export class ClusterRouting<
  Node extends ClusterRoutingNode,
  Client extends object,
> {
  private turn = 0
  private cursorTokens = 0
  private readonly scanCursors = new Map<string, ScanCursor>()
  private readonly addresses = new WeakMap<Client, string>()

  constructor(
    private readonly cluster: {
      readonly masters: Node[]
      readonly replicas: Node[]
      nodeClient(node: Node): Promise<Client>
    },
    private readonly now: () => number,
  ) {}

  getAllMasterNodes(): Node[] {
    return this.cluster.masters
  }

  getAllNodes(): Node[] {
    return [...this.cluster.masters, ...this.cluster.replicas]
  }

  /**
   * The node of a command without a key: each in turn. node-redis starts at a
   * random one; starting at the first master keeps a test run repeatable.
   */
  getRandomNode(): Node {
    const nodes = this.getAllNodes()
    return nodes[this.turn++ % nodes.length]
  }

  async nodeClient(node: Node): Promise<Client> {
    const client = await this.cluster.nodeClient(node)
    this.addresses.set(client, node.address)
    return client
  }

  nodeAddressByClient(client: Client): string | undefined {
    return this.addresses.get(client)
  }

  async getMasterByAddress(address: string): Promise<Client | undefined> {
    const node = this.getAllNodes().find(node => node.address === address)
    return node && this.nodeClient(node)
  }
  /** A cursor the caller gets in place of a node's own. */
  mintCursorToken(): string {
    return String(++this.cursorTokens)
  }

  bindScanCursor(
    token: string,
    address: string,
    cursor: string,
    visited: Set<string>,
    label?: string,
  ): void {
    const createdAt = this.now()
    for (const [stale, entry] of this.scanCursors) {
      if (createdAt - entry.createdAt > SCAN_CURSOR_MAX_IDLE_MS) {
        this.scanCursors.delete(stale)
      }
    }
    this.scanCursors.set(token, { address, cursor, visited, label, createdAt })
  }

  lookupScanCursor(token: string): ScanCursor | undefined {
    return this.scanCursors.get(token)
  }

  evictScanCursor(token: string): void {
    this.scanCursors.delete(token)
  }

  /** The address of the first master a `SCAN` has not finished with. */
  nextScanTarget(visited: ReadonlySet<string>): string | undefined {
    return this.cluster.masters.find(node => !visited.has(node.address))
      ?.address
  }

  /** `FT.CURSOR`: no `FT.AGGREGATE` here ever hands a cursor out. */
  lookupCursor(): undefined {
    return undefined
  }
}
