import type { CommandPlan } from './command-definition'
import { CommandExecutor } from './command-executor'
import { applyClientReplyMode, dropsReply } from './client-reply'
import {
  createAbortError,
  createDefaultParkHandler,
  createNonBlockingParkHandler,
  type ClientAttributes,
  type ClientSessionMode,
  type ParkHandler,
  type ParkRequest,
  type PubSubKind,
  type RedisClientSession,
  type RedisExecutionContext,
  type RedisMonitorContext,
} from './redis-context'
import { internalErrorReply } from './internal-error'
import { RedisCommandError, errors } from './redis-error'
import { RedisResult, type RedisResultOptions } from './redis-result'
import { RedisValue } from './redis-value'
import { encodeRedisValue, type RespVersion } from './resp-encoder'
import { type RedisTurnHandle } from './turn-queue'
import type { Logger } from '../logger'
import type { AclUser } from '../state/acl-users'
import { keyHashSlot } from '../state/cluster-topology'
import type { RedisDatabase } from '../state/database'
import type { RedisServerState } from '../state/server-state'
import type { Unsubscribe } from '../state/mutation-events'
import type { RedisMonitorCommandEvent } from '../state/monitor-feed'
import type { RedisPubSubBroker } from '../state/pubsub-broker'

export type ClientSessionOptions = {
  id?: string
  clientAddress?: string
  /** The server's end of the connection, `host:port` (CLIENT LIST `laddr=`). */
  localAddress?: string
  /** The socket's file descriptor (CLIENT LIST `fd=`), when it has one. */
  fd?: number
  server: RedisServerState
  executor: CommandExecutor
  database?: number
  signal?: AbortSignal
  park?: ParkHandler
  /** `dropOutput`: without the output that is not written yet. */
  closeConnection?: (reason?: string, dropOutput?: boolean) => void
  /** Receives internal errors; `console.error` does without one. */
  logger?: Pick<Logger, 'error'>
}

/**
 * Mutable view of the turn currently held by an in-flight command. A blocking
 * command suspends its turn while parked and is later resumed on a *new* handle,
 * so the holder must be able to both read the current turn and swap it.
 */
type TurnAccess = {
  get(): RedisTurnHandle | undefined
  set(turn: RedisTurnHandle | undefined): void
}

type WatchRegistration = {
  db: RedisDatabase
  /** The database number `db` had when WATCH ran. */
  database: number
  key: Buffer
  /**
   * The key was past its deadline, but not removed yet, when WATCH ran, or
   * when a SWAPDB put it where there was none. Cleared once it is removed.
   */
  expiredAtWatch: boolean
  unsubscribe: Unsubscribe
}

type PubSubRegistration = {
  value: Buffer
  unsubscribe: Unsubscribe
}

/**
 * The command-name prefix each kind's frames carry. All nine frame names are
 * derived from these three, so a row cannot borrow another kind's names.
 */
type PubSubFramePrefix = {
  channel: ''
  shard: 's'
  pattern: 'p'
}

/**
 * Everything that distinguishes one pub/sub kind from the other two. The three
 * `SUBSCRIBE`/`UNSUBSCRIBE` families are otherwise identical bookkeeping, so
 * they are driven from this table instead of being written out per kind.
 *
 * The kind parameter defaults to the full union so the type stays usable bare
 * (see `pubsubCount` and `PUBSUB_KIND_ENTRIES`); the table below binds each row
 * to its own kind, which is what makes a crossed frame name a compile error.
 */
type PubSubKindSpec<TKind extends PubSubKind = PubSubKind> = {
  /**
   * Registers the session's listener with the broker and builds the items of
   * every push frame it delivers — `pmessage` carries the matched pattern in
   * front of the channel, the other two do not.
   */
  readonly listen: (
    broker: RedisPubSubBroker,
    target: Buffer,
    emit: (items: RedisValue[]) => void,
  ) => Unsubscribe
  /** Push frame name used to deliver a message to a subscriber. */
  readonly message: `${PubSubFramePrefix[TKind]}message`
  /** Confirmation frame name echoed back by SUBSCRIBE/SSUBSCRIBE/PSUBSCRIBE. */
  readonly subscribed: `${PubSubFramePrefix[TKind]}subscribe`
  /** Confirmation frame name echoed back by the matching UNSUBSCRIBE. */
  readonly unsubscribed: `${PubSubFramePrefix[TKind]}unsubscribe`
  /**
   * Which counter the confirmation frames report. Redis reports channels and
   * patterns together, but keeps the shard count separate — do not unify.
   */
  readonly counter: 'regular' | 'shard'
}

const PUBSUB_KINDS: { readonly [TKind in PubSubKind]: PubSubKindSpec<TKind> } =
  {
    channel: {
      listen: (broker, target, emit) =>
        broker.subscribe(target, m => emit([bulk(m.channel), bulk(m.message)])),
      message: 'message',
      subscribed: 'subscribe',
      unsubscribed: 'unsubscribe',
      counter: 'regular',
    },
    shard: {
      listen: (broker, target, emit) =>
        broker.ssubscribe(target, m =>
          emit([bulk(m.channel), bulk(m.message)]),
        ),
      message: 'smessage',
      subscribed: 'ssubscribe',
      unsubscribed: 'sunsubscribe',
      counter: 'shard',
    },
    pattern: {
      listen: (broker, target, emit) =>
        broker.psubscribe(target, m =>
          emit([bulk(m.pattern), bulk(m.channel), bulk(m.message)]),
        ),
      message: 'pmessage',
      subscribed: 'psubscribe',
      unsubscribed: 'punsubscribe',
      counter: 'regular',
    },
  }

/**
 * `Object.entries` widens the key to `string`; the table is keyed by
 * `PubSubKind`, so narrowing it back is sound and keeps the kind list derived
 * from the table instead of restated beside it.
 */
const PUBSUB_KIND_ENTRIES = Object.entries(PUBSUB_KINDS) as [
  PubSubKind,
  PubSubKindSpec,
][]

/**
 * Per-connection server state and the concrete {@link RedisClientSession}.
 *
 * One instance exists per connected client and owns everything that is scoped
 * to that connection rather than to the shared server:
 *  - the selected database index and the resolved {@link RedisDatabase};
 *  - the session {@link ClientSessionMode} (normal / transaction / subscribed);
 *  - the negotiated RESP protocol version (HELLO);
 *  - the cluster READONLY flag (replica reads via READONLY/READWRITE);
 *  - the MULTI command queue and its dirty bit;
 *  - WATCH key registrations for optimistic locking.
 *
 * Commands are serialized through the server's single turn queue so that, even
 * though execution is async, only one command runs at a time on any database.
 * This is also what makes blocking commands (BLPOP, ...) cooperate instead of
 * deadlock — see {@link createTurnAwareParkHandler}.
 */
export class ClientSession implements RedisClientSession {
  readonly id: string
  readonly clientId: number
  readonly attributes: ClientAttributes = {
    name: null,
    libraryName: null,
    libraryVersion: null,
    noEvict: false,
    noTouch: false,
    importSource: false,
    redirectCapable: false,
    blockedCommands: new Set(),
    replicationOffset: 0,
    reply: { off: false, skip: false, skipNext: false },
  }
  readonly clientAddress?: string
  readonly localAddress?: string
  readonly fd?: number
  readonly connectedAtMs: number
  readonly server: RedisServerState
  /** Aborted when the connection closes; threaded into every command's ctx. */
  readonly signal: AbortSignal

  private readonly executor: CommandExecutor
  private readonly signalSource?: AbortController
  private readonly parkHandler: ParkHandler
  private readonly closeConnection?: ClientSessionOptions['closeConnection']
  private readonly logger?: Pick<Logger, 'error'>
  private selectedDatabaseId: number
  private sessionMode: ClientSessionMode = 'normal'
  private respVersion: RespVersion = 2
  /**
   * Set from the start on a server without a password, and kept when it gets
   * one: only connections opened (or RESET) from then on have to AUTH.
   */
  private authenticated = false
  private authenticatedBefore = false
  private currentUser: AclUser
  /** Set by READONLY, cleared by READWRITE/RESET; lets a replica serve reads. */
  private clusterReadOnlyMode = false
  private clusterAskingMode = false
  /** Commands buffered between MULTI and EXEC, in submission order. */
  private transactionPlans: CommandPlan[] = []
  private transactionWrites = false
  /** True once a queued command errored — forces EXEC to abort with EXECABORT. */
  private transactionDirty = false
  /** Active WATCH registrations, keyed by `db:keyHex`. */
  private readonly watches = new Map<string, WatchRegistration>()
  /** A watched key changed since WATCH: the next EXEC fails. */
  private watchDirty = false
  /** Active pub/sub registrations per kind, keyed by `channelOrPatternHex`. */
  private readonly pubsubSubscriptions: Record<
    PubSubKind,
    Map<string, PubSubRegistration>
  > = {
    channel: new Map(),
    shard: new Map(),
    pattern: new Map(),
  }
  outputBytes = 0
  private readonly pushQueue: RedisResult[] = []
  private readonly pushWaiters = new Set<() => void>()
  private deferredPushes: RedisResult[] | null = null
  /** Pushes made while a reply is held back, see {@link waitForHeldReply}. */
  private pushesDuringHold: RedisResult[] | null = null
  /** Pushes for this connection made by the command EXEC is running. */
  private transactionPushes: RedisResult[] | null = null
  private pushQueueClosed = false
  /** Teardown for push producers (MONITOR); run on RESET and close. */
  private readonly resetHooks = new Set<() => void>()
  /** Set while this connection is in MONITOR mode; leaves it. */
  private stopMonitor?: () => void
  /**
   * The monitor lines of this connection's own command, collected while it
   * runs and delivered after its reply (see {@link execute}). Set only while
   * a call that started in MONITOR mode holds the turn.
   */
  private ownMonitorLines: RedisResult[] | null = null
  private unregisterClientSession?: Unsubscribe
  private lastCommandName: string | null = null
  private lastInteraction: number
  /** Aborted by {@link endInput}; aborts every park from then on. */
  private readonly inputEnd = new AbortController()
  /** Commands of this session parked right now (see {@link onPark}). */
  private parkedCommands = 0
  /**
   * Set when a command's reply asks to close the connection (QUIT), before
   * its turn is released: Redis reads nothing after
   * `CLIENT_CLOSE_AFTER_REPLY`, so a command already waiting for its turn
   * must not run.
   */
  private closing = false
  private closeIsPending = false
  private readonly parkListeners = new Set<() => void>()
  /**
   * While EXEC runs its queue: how many commands it holds. Redis keeps the
   * client's `CLIENT_MULTI` flag and `mstate.count` until EXEC is done, so a
   * queued CLIENT INFO / LIST sees `flags=x multi=<count>`; -1 otherwise.
   */
  private execQueuedCount = -1
  /** Identifies the EXEC that runs its queue, while it does. */
  runningTransaction: symbol | undefined
  /**
   * Whether MULTI or WATCH ever ran: Valkey 8.1+ allocates the client's multi
   * state then and keeps it, so CLIENT INFO shows `multi=0` from then on
   * (`client.info-multi-lazy-state`).
   */
  private multiStateAllocated = false

  constructor(options: ClientSessionOptions) {
    this.server = options.server
    this.currentUser = this.server.acl.defaultUser
    this.setAuthenticated(!this.server.acl.authRequired)
    this.clientId = this.server.allocateClientId()
    this.id = options.id ?? `client-${this.clientId}`
    this.clientAddress = options.clientAddress
    this.localAddress = options.localAddress
    this.fd = options.fd
    this.connectedAtMs = this.server.clock.now()
    this.lastInteraction = this.connectedAtMs
    this.executor = options.executor
    this.selectedDatabaseId = options.database ?? 0
    this.parkHandler =
      options.park ?? createDefaultParkHandler(this.server.clock)
    this.closeConnection = options.closeConnection
    this.logger = options.logger

    if (options.signal) {
      this.signal = options.signal
    } else {
      this.signalSource = new AbortController()
      this.signal = this.signalSource.signal
    }

    this.server.getDatabase(this.selectedDatabaseId)
    this.unregisterClientSession = this.server.registerClientSession(this)
  }

  get closePending(): boolean {
    return this.closeIsPending
  }

  get selectedDatabase(): number {
    return this.selectedDatabaseId
  }

  get mode(): ClientSessionMode {
    return this.sessionMode
  }

  get protocolVersion(): RespVersion {
    return this.respVersion
  }

  get usesSubscribedReplyMode(): boolean {
    return this.sessionMode === 'subscribed' && this.respVersion === 2
  }

  get clusterReadOnly(): boolean {
    return this.clusterReadOnlyMode
  }

  get clusterAsking(): boolean {
    return this.clusterAskingMode
  }

  get lastCommand(): string | null {
    return this.lastCommandName
  }

  get lastInteractionMs(): number {
    return this.lastInteraction
  }

  get hasQueuedWrite(): boolean {
    return this.sessionMode === 'transaction' && this.transactionWrites
  }

  get queuedCommandCount(): number {
    return this.sessionMode === 'transaction'
      ? this.transactionPlans.length
      : this.execQueuedCount
  }

  get clientInfoMultiCount(): number {
    const count = this.queuedCommandCount
    return count === -1 &&
      this.multiStateAllocated &&
      this.server.profile.has('client.info-multi-lazy-state')
      ? 0
      : count
  }

  get watchedKeyCount(): number {
    return this.watches.size
  }

  watchedKeys(): readonly { database: number; key: Buffer }[] {
    return [...this.watches.values()]
  }

  get isAuthenticated(): boolean {
    return this.authenticated
  }

  /** Whether the client was ever authenticated: RESET does not change that. */
  get everAuthenticated(): boolean {
    return this.authenticatedBefore
  }

  get pubsubChannelCount(): number {
    return this.pubsubSubscriptions.channel.size
  }

  get pubsubShardChannelCount(): number {
    return this.pubsubSubscriptions.shard.size
  }

  get pubsubPatternCount(): number {
    return this.pubsubSubscriptions.pattern.size
  }

  get pubsubSubscriptionCount(): number {
    let total = 0
    for (const registrations of Object.values(this.pubsubSubscriptions)) {
      total += registrations.size
    }

    return total
  }

  get user(): AclUser {
    return this.currentUser
  }

  logIn(user: AclUser): void {
    this.currentUser = user
    this.setAuthenticated(true)
  }

  resetUser(): void {
    this.currentUser = this.server.acl.defaultUser
    this.setAuthenticated(!this.server.acl.authRequired)
  }

  logOut(): void {
    this.currentUser = this.server.acl.defaultUser
    this.setAuthenticated(false)
  }

  private setAuthenticated(authenticated: boolean): void {
    this.authenticated = authenticated
    this.authenticatedBefore ||= authenticated
  }

  pubsubTargets(kind: PubSubKind): Buffer[] {
    return [...this.pubsubSubscriptions[kind].values()].map(
      ({ value }) => value,
    )
  }

  /** The live database object for the currently selected index. */
  get db(): RedisDatabase {
    return this.server.getDatabase(this.selectedDatabaseId)
  }

  setProtocolVersion(version: RespVersion): void {
    this.respVersion = version
  }

  /** Toggle replica read mode for this connection (READONLY / READWRITE). */
  setClusterReadOnly(value: boolean): void {
    this.clusterReadOnlyMode = value
  }

  /** ASKING: the next command may use a slot this node is importing. */
  setClusterAsking(value: boolean): void {
    this.clusterAskingMode = value
  }

  selectDatabase(database: number): void {
    if (
      !Number.isInteger(database) ||
      database < 0 ||
      database >= this.server.databases.length
    ) {
      throw errors.dbIndexOutOfRange()
    }

    this.selectedDatabaseId = database
  }

  /** MULTI: enter transaction mode. Redis forbids nesting. */
  beginTransaction(): void {
    if (this.sessionMode === 'transaction') {
      throw new RedisCommandError('MULTI calls can not be nested')
    }

    this.sessionMode = 'transaction'
    this.multiStateAllocated = true
    this.transactionPlans = []
    this.transactionWrites = false
    this.transactionDirty = false
  }

  /** Buffer one command while in MULTI; replies "+QUEUED" to the client. */
  queueTransaction(plan: CommandPlan, write = false): void {
    if (this.sessionMode !== 'transaction') {
      throw new RedisCommandError('MULTI has not been called')
    }

    this.transactionPlans.push(plan)
    this.transactionWrites ||= write
  }

  /**
   * EXEC step 1: hand back the queued plans and atomically reset the session to
   * normal mode (clearing the queue, dirty bit, and WATCHes). The caller is
   * responsible for actually running the returned plans via
   * {@link executeTransaction}. Returns an empty list if not in MULTI.
   */
  drainTransaction(): CommandPlan[] {
    if (this.sessionMode !== 'transaction') {
      return []
    }

    const plans = [...this.transactionPlans]
    this.transactionPlans = []
    this.leaveTransactionMode()
    this.transactionDirty = false
    this.unwatch()
    return plans
  }

  /** DISCARD: drop the queued commands and leave transaction mode. */
  discardTransaction(): void {
    this.transactionPlans = []
    this.leaveTransactionMode()
    this.transactionDirty = false
    this.unwatch()
  }

  /**
   * Back to normal mode, or to subscribed mode: a RESP3 connection may
   * MULTI while subscribed and stays subscribed after EXEC / DISCARD.
   */
  private leaveTransactionMode(): void {
    if (this.sessionMode === 'transaction') {
      this.sessionMode = 'normal'
    }
    this.refreshPubSubMode()
  }

  /** Flag the transaction as poisoned (a queued command failed). No-op outside MULTI. */
  markTransactionDirty(): void {
    if (this.sessionMode === 'transaction') {
      this.transactionDirty = true
    }
  }

  isTransactionDirty(): boolean {
    return this.transactionDirty
  }

  /**
   * EXEC step 2: run the drained plans in order and collect their replies into a
   * single array reply. Each command runs in its own fresh execution context.
   *
   * The reply is pre-encoded item by item whenever an item's wire bytes cannot
   * be rebuilt from the array value alone: a queued `HELLO` switched the
   * protocol partway, a command pre-encoded its own reply (a multi-channel
   * `SUBSCRIBE`, whose extra confirmations Redis appends inside the array),
   * or a push for this connection is written inline (below).
   *
   * Pushes a queued command produces for this connection (its PUBLISH to a
   * channel it subscribes to) follow the EXEC reply on Redis 7.2+ / valkey
   * 8.0+ (`server.pending_push_messages`, flushed after the outermost call);
   * older versions write them into the output buffer as they happen, inside
   * the array ahead of the item that produced them. Each item's `afterReply`
   * and `trailingFrames` move to the EXEC reply (#509).
   *
   * After a CLIENT KILL of this connection the rest of the queue still runs,
   * but nothing is added to the output any more (`CLIENT_CLOSE_AFTER_REPLY`):
   * the array ends there, under a header that counts every command.
   *
   * With the reply dropped by CLIENT REPLY OFF only the pushes go out
   * ({@link unansweredTransaction}).
   */
  async executeTransaction(
    plans: readonly CommandPlan[],
  ): Promise<RedisResult> {
    // Blocking commands must not park while the EXEC turn is held — that would
    // deadlock because no other session could produce the wakeup write. Override
    // park so any blocking command queued in MULTI behaves non-blocking (returns
    // null immediately), matching real Redis BLPOP-inside-MULTI semantics. The
    // handler still consumes the park request (waitFor + abort signal) instead of
    // discarding it — see createNonBlockingParkHandler.
    const noBlockCtx = this.createExecutionContext(
      undefined,
      createNonBlockingParkHandler(),
      undefined,
      true,
    )
    this.execQueuedCount = plans.length
    this.runningTransaction = Symbol('exec')
    try {
      return await this.runTransactionPlans(plans, noBlockCtx)
    } finally {
      this.execQueuedCount = -1
      this.runningTransaction = undefined
      this.server.persistence.finishBackgroundJobs()
    }
  }

  private async runTransactionPlans(
    plans: readonly CommandPlan[],
    noBlockCtx: RedisExecutionContext,
  ): Promise<RedisResult> {
    const values: RedisValue[] = []
    const encodedValues: (() => Buffer)[] = []
    const trailingFrames: RedisValue[] = []
    const heldPushes: RedisResult[] = []
    // The pushes among the items themselves, which CLIENT REPLY never drops.
    const inlinePushes: RedisResult[] = []
    const afterReplies: (() => void)[] = []
    let disconnect = false
    let pushedAfterDisconnect = false
    let incomplete = false
    let dropOutput = false
    const pushesAfterReply = this.server.profile.has(
      'pubsub.resp3-publish-reply-first',
    )
    let preEncode = false

    // The EXEC turn is server-wide, so a queued SELECT switching databases
    // mid-EXEC needs no turn handoff: later commands stay serialized (#94).
    for (const plan of plans) {
      this.signal.throwIfAborted()

      // executePlan converts what a command throws into an error result. An
      // exception from the pipeline around it would still propagate out and
      // abandon the partial results array. Real Redis always replies with an
      // N-element EXEC array, so trap the failure into this command's slot
      // and keep running the rest (#83).
      let result: RedisResult
      const versionBefore = this.protocolVersion
      const pushes: RedisResult[] = []
      this.transactionPushes = pushes
      try {
        result = await this.executor.executePlan(plan, noBlockCtx)
      } catch (err) {
        if (this.signal.aborted) {
          throw err
        }
        this.logInternalError(err)
        result = internalErrorReply(err)
      } finally {
        this.transactionPushes = null
      }

      // A queued SHUTDOWN (6.2) ends the server there: EXEC gets no reply and
      // the rest of the queue never runs.
      if (result.options?.exit) {
        return RedisResult.serverExit()
      }

      if (result.options?.afterReply) {
        afterReplies.push(result.options.afterReply)
      }
      dropOutput ||= Boolean(result.options?.dropOutput)
      if (disconnect) {
        incomplete = true
        pushedAfterDisconnect ||=
          pushes.length > 0 || Boolean(result.options?.push)
        continue
      }
      disconnect = closesConnection(result)

      this.appendTransactionValue(
        result.value,
        values,
        encodedValues,
        result.encoded,
      )
      preEncode ||=
        this.protocolVersion !== versionBefore || result.encoded !== undefined

      const made = pushes.map(push => this.withPushEncoded(push))
      if (made.length > 0 && pushesAfterReply) {
        heldPushes.push(...made)
      } else if (made.length > 0) {
        const last = encodedValues.length - 1
        const encodeItem = encodedValues[last]
        const inline = made.map(push => this.encodePush(push))
        encodedValues[last] = () => Buffer.concat([...inline, encodeItem()])
        trailingFrames.push(...made.map(push => push.value))
        inlinePushes.push(...made)
        preEncode = true
      }
      if (result.options?.push) {
        const frames = [result.value, ...(result.options.trailingFrames ?? [])]
        inlinePushes.push(
          ...frames.map(frame =>
            this.withPushEncoded(RedisResult.create(frame)),
          ),
        )
      }

      trailingFrames.push(...(result.options?.trailingFrames ?? []))
    }

    // The rest of the queue has run, but nothing is left to answer.
    if (dropOutput) {
      return RedisResult.dropConnection()
    }

    const value = RedisValue.array(values)
    if (dropsReply(this)) {
      return this.unansweredTransaction(
        value,
        [...inlinePushes, ...heldPushes],
        afterReplies,
        { disconnect, pushedAfterDisconnect },
      )
    }

    const options = this.transactionReplyOptions(
      trailingFrames,
      heldPushes,
      afterReplies,
      { disconnect, incomplete },
    )
    if (!preEncode && !incomplete) {
      return RedisResult.create(value, options)
    }

    return RedisResult.preEncoded(
      value,
      encodeTransactionArray(
        plans.length,
        encodedValues.map(encode => encode()),
      ),
      options,
    )
  }

  private transactionReplyOptions(
    trailingFrames: readonly RedisValue[],
    heldPushes: readonly RedisResult[],
    afterReplies: readonly (() => void)[],
    { disconnect, incomplete }: { disconnect: boolean; incomplete: boolean },
  ): RedisResultOptions | undefined {
    if (
      trailingFrames.length === 0 &&
      heldPushes.length === 0 &&
      afterReplies.length === 0 &&
      !disconnect
    ) {
      return undefined
    }

    return {
      ...(trailingFrames.length > 0 ? { trailingFrames } : {}),
      // A queued command closes the connection only once EXEC is answered.
      ...(disconnect ? { disconnect } : {}),
      ...(incomplete ? { incomplete } : {}),
      afterReply: () => {
        for (const push of heldPushes) {
          this.enqueuePush(push)
        }
        for (const afterReply of afterReplies) {
          afterReply()
        }
      },
    }
  }

  /**
   * An EXEC whose reply CLIENT REPLY drops: its pushes are still delivered. A
   * CLIENT KILL of this connection in the queue then closes it if there is
   * output to write, or if a later push schedules a write that finds none
   * (Redis only, as in {@link enqueuePush}). Without either the close stays
   * pending, which {@link applyClientReplyMode} sees to.
   */
  private unansweredTransaction(
    value: RedisValue,
    pushes: readonly RedisResult[],
    afterReplies: readonly (() => void)[],
    {
      disconnect,
      pushedAfterDisconnect,
    }: { disconnect: boolean; pushedAfterDisconnect: boolean },
  ): RedisResult {
    const closes =
      disconnect &&
      (pushes.length > 0 ||
        (pushedAfterDisconnect &&
          !this.server.profile.has('client.pending-close-ignores-pushes')))
    return RedisResult.create(value, {
      ...this.transactionReplyOptions([], pushes, afterReplies, {
        disconnect,
        incomplete: false,
      }),
      ...(closes ? { omitReply: true } : {}),
    })
  }

  /**
   * `push` in the protocol in force now: one that waits for the end of EXEC
   * must not be changed by a later queued HELLO.
   */
  private withPushEncoded(push: RedisResult): RedisResult {
    return RedisResult.preEncoded(
      push.value,
      this.encodePush(push),
      push.options,
    )
  }

  private encodePush(push: RedisResult): Buffer {
    return push.encoded
      ? Buffer.from(push.encoded)
      : encodeRedisValue(push.value, {
          version: this.protocolVersion,
          profile: this.server.profile,
        })
  }

  /**
   * An item's bytes are made only if the EXEC reply is pre-encoded, in the
   * protocol in force now: a later queued HELLO must not change them.
   */
  private appendTransactionValue(
    value: RedisValue,
    values: RedisValue[],
    encodedValues: (() => Buffer)[],
    encoded?: Buffer,
  ): void {
    const options = {
      version: this.protocolVersion,
      profile: this.server.profile,
    }
    values.push(value)
    encodedValues.push(() => encoded ?? encodeRedisValue(value, options))
  }

  /**
   * WATCH the given keys for optimistic locking. Each key is subscribed in the
   * keyspace; any mutation dirties the session, which a subsequent EXEC checks
   * via {@link isWatchDirty}. Already-watched keys are skipped so re-WATCHing
   * is idempotent.
   *
   * The first touch also drops every watch (`touchWatchedKey`), and a dirty
   * session registers no more; a flush only dirties
   * (`touchAllWatchedKeysInDb`). Redis does both from 7.0, but only `watch=`
   * (7.4+) shows it, so there is no gate.
   *
   * From 7.0 the removal of a key that had already expired when WATCH ran, as
   * an expiry or a deletion (CLUSTER FLUSHSLOT, the DEL a replica gets), is no
   * change (`wk->expired`, `watch.ignores-expired-key`): it was logically
   * missing all along. A write to it removes it first, then dirties.
   *
   * SWAPDB dirties, like a flush, when either database holds the key, except
   * (7.0+) where it was logically missing before and after.
   */
  watch(keys: readonly Buffer[]): void {
    this.multiStateAllocated = true
    if (this.watchDirty) {
      return
    }

    const database = this.selectedDatabaseId
    const db = this.db
    const ignoresExpired = this.server.profile.has('watch.ignores-expired-key')

    for (const key of keys) {
      const id = watchId(database, key)
      if (this.watches.has(id)) {
        continue
      }

      const unsubscribeSwap = db.subscribeKeySwap(key, swap => {
        const wasMissing = watch.expiredAtWatch || !swap.existed
        const isMissing = swap.expired || swap.valueType === null
        if (ignoresExpired && wasMissing && isMissing) {
          watch.expiredAtWatch = swap.expired
          return
        }
        this.watchDirty = true
      })
      const unsubscribeKey = db.subscribeKey(key, event => {
        if (
          watch.expiredAtWatch &&
          (event.type === 'evict' ||
            event.type === 'delete' ||
            event.type === 'flush')
        ) {
          watch.expiredAtWatch = false
          return
        }
        this.watchDirty = true
        if (event.type !== 'flush') {
          this.dropWatches()
        }
      })
      const watch: WatchRegistration = {
        db,
        database,
        key: Buffer.from(key),
        expiredAtWatch: ignoresExpired && this.findsExpired(db, key),
        unsubscribe: () => {
          unsubscribeKey()
          unsubscribeSwap()
        },
      }
      this.watches.set(id, watch)
    }
  }

  /** Whether `key` is expired as this client sees it (CLIENT IMPORT-SOURCE). */
  private findsExpired(db: RedisDatabase, key: Buffer): boolean {
    return db.withOrigin('watch', this).isExpired(key)
  }

  /** UNWATCH / cleanup: drop every keyspace subscription and clear dirty state. */
  unwatch(): void {
    this.dropWatches()
    this.watchDirty = false
  }

  private dropWatches(): void {
    for (const watch of this.watches.values()) {
      watch.unsubscribe()
    }

    this.watches.clear()
  }

  /** True if any watched key was mutated since WATCH — EXEC must return nil. */
  isWatchDirty(): boolean {
    return this.watchDirty
  }

  /**
   * True if a watched key has expired since WATCH but is not removed yet, so
   * no mutation has dirtied the watch — EXEC must return nil all the same.
   * Only EXEC asks (real Redis' `isWatchedKeyExpired`): until then the session
   * is not dirty.
   */
  hasExpiredWatch(): boolean {
    for (const watch of this.watches.values()) {
      if (!watch.expiredAtWatch && this.findsExpired(watch.db, watch.key)) {
        return true
      }
    }

    return false
  }

  /**
   * SUBSCRIBE / SSUBSCRIBE / PSUBSCRIBE bookkeeping for one kind.
   *
   * Registering an already-subscribed target is a no-op on the broker but still
   * produces a confirmation frame, exactly like real Redis.
   */
  pubsubSubscribe(kind: PubSubKind, targets: readonly Buffer[]): RedisResult[] {
    const spec = PUBSUB_KINDS[kind]
    const registrations = this.pubsubSubscriptions[kind]
    const frames: RedisResult[] = []

    for (const target of targets) {
      const key = pubsubId(target)
      if (!registrations.has(key)) {
        const value = Buffer.from(target)
        const unsubscribe = spec.listen(
          this.server.pubsubBroker,
          value,
          items => {
            this.sendPush(pubsubFrame(spec.message, items))
            if (kind === 'shard') {
              this.countShardMessage(value)
            }
          },
        )

        registrations.set(key, { value, unsubscribe })
      }

      this.refreshPubSubMode()
      frames.push(
        pubsubFrame(spec.subscribed, [
          bulk(target),
          RedisValue.integer(this.pubsubCount(spec.counter)),
        ]),
      )
    }

    return frames
  }

  /**
   * UNSUBSCRIBE / SUNSUBSCRIBE / PUNSUBSCRIBE bookkeeping for one kind.
   *
   * With no targets Redis drops every current subscription of that kind and
   * replies with a single nil-named frame when there was nothing to drop.
   *
   * Real Redis emits those frames in the iteration order of the client's
   * subscription dict. That order is stable within one `redis-server` process
   * and changes across restarts, because the dict hash seed is randomized at
   * startup — so it is not a documented contract and not reproducible. We emit
   * in reverse insertion order instead, purely because a mock should be
   * deterministic. Do not pin this order in a test as though it were Redis
   * behavior.
   */
  pubsubUnsubscribe(
    kind: PubSubKind,
    targets: readonly Buffer[],
  ): RedisResult[] {
    const spec = PUBSUB_KINDS[kind]
    const registrations = this.pubsubSubscriptions[kind]
    const resolved =
      targets.length > 0
        ? targets
        : Array.from(registrations.values(), entry => entry.value).reverse()

    if (resolved.length === 0) {
      this.refreshPubSubMode()
      return [
        pubsubFrame(spec.unsubscribed, [
          RedisValue.bulkString(null),
          RedisValue.integer(this.pubsubCount(spec.counter)),
        ]),
      ]
    }

    const frames: RedisResult[] = []
    for (const target of resolved) {
      const key = pubsubId(target)
      const existing = registrations.get(key)
      if (existing) {
        existing.unsubscribe()
        registrations.delete(key)
      }

      this.refreshPubSubMode()
      frames.push(
        pubsubFrame(spec.unsubscribed, [
          bulk(target),
          RedisValue.integer(this.pubsubCount(spec.counter)),
        ]),
      )
    }

    return frames
  }

  resetPubSub(): void {
    for (const registrations of Object.values(this.pubsubSubscriptions)) {
      for (const registration of registrations.values()) {
        registration.unsubscribe()
      }

      registrations.clear()
    }

    this.refreshPubSubMode()
  }

  deferPushesUntilAfterReply(): () => void {
    // The command's own hold (see execute) already delivers after the reply.
    if (this.deferredPushes) {
      return () => {}
    }
    const deferred: RedisResult[] = []
    this.deferredPushes = deferred
    return () => {
      this.deferredPushes = null
      for (const result of deferred) {
        this.enqueuePush(result)
      }
    }
  }

  get monitoring(): boolean {
    return this.stopMonitor !== undefined
  }

  /**
   * MONITOR: deliver every client's command to this connection as a push
   * frame, rendered by `frame`, until RESET or close. No-op while already
   * monitoring, so a repeated MONITOR cannot double lines.
   *
   * Real Redis feeds the monitoring connection its own commands too (#456):
   * `call()` adds the line after the command's reply, so a line from this
   * connection's own command waits in {@link ownMonitorLines} until the
   * reply is out, and every other line waits behind it
   * ({@link holdPushesUntilReply}).
   *
   * A line is written like a reply, not as a push, so CLIENT REPLY OFF / SKIP
   * drop it as of the moment it is made (`replicationFeedMonitors`).
   */
  startMonitor(frame: (event: RedisMonitorCommandEvent) => RedisResult): void {
    if (this.stopMonitor) {
      return
    }

    const unsubscribe = this.server.monitorFeed.subscribe(event => {
      if (this.closePending || dropsReply(this)) {
        return
      }
      const line = frame(event)
      if (event.clientId === this.id && this.ownMonitorLines) {
        this.ownMonitorLines.push(line)
        return
      }

      this.enqueuePush(line)
    })
    this.stopMonitor = this.onReset(() => {
      unsubscribe()
      this.stopMonitor = undefined
    })
  }

  /**
   * Register teardown for something that keeps producing pushes for this
   * connection. It runs once, on RESET or close, unless the returned function
   * runs it first. A cleanup that throws there cannot stop the rest of the
   * teardown: RESET and close run every other hook and finish, and the error
   * is dropped (#509).
   */
  onReset(cleanup: () => void): () => void {
    const hook = () => {
      if (this.resetHooks.delete(hook)) {
        cleanup()
      }
    }
    this.resetHooks.add(hook)
    return hook
  }

  /** RESET / close: tear down every producer registered with {@link onReset}. */
  resetPushProducers(): void {
    for (const hook of Array.from(this.resetHooks)) {
      try {
        hook()
      } catch {
        // Teardown must complete; see onReset.
      }
    }
  }

  /**
   * The client's input is broken and CLIENT REPLY dropped the error reply:
   * with nothing to write the close stays pending, see {@link closePending}.
   */
  holdClose(): void {
    this.closeIsPending = true
  }

  enqueuePush(result: RedisResult, beforeReply = false): void {
    if (this.pushQueueClosed || this.signal.aborted) {
      return
    }

    // The message is dropped either way. Redis schedules the write all the
    // same, finds nothing to write and closes.
    if (this.closePending) {
      if (!this.server.profile.has('client.pending-close-ignores-pushes')) {
        this.disconnect('pending close')
      }
      return
    }

    if (this.pushesDuringHold) {
      this.pushesDuringHold.push(result)
      return
    }

    if (this.transactionPushes && !beforeReply) {
      this.transactionPushes.push(result)
      return
    }

    if (this.deferredPushes && !beforeReply) {
      this.deferredPushes.push(result)
      return
    }

    this.pushQueue.push(result)
    this.wakePushWaiters()
  }

  sendPush(result: RedisResult, beforeReply = false): void {
    const { slotStats, clusterEnabled } = this.server
    if (slotStats.enabled && clusterEnabled) {
      this.outputBytes += this.encodePush(result).length
    }
    this.enqueuePush(result, beforeReply)
  }

  /**
   * A shard message counts for its channel's slot, with all that was written
   * to its subscriber before, and that client's count starts over
   * (`clusterSlotStatsAddNetworkBytesOutForShardedPubSubInternalPropagation`).
   */
  private countShardMessage(channel: Buffer): void {
    this.server.slotStats.add(keyHashSlot(channel), {
      networkBytesOut: this.outputBytes,
    })
    this.outputBytes = 0
  }

  async *readPushes(signal: AbortSignal): AsyncIterable<RedisResult> {
    while (!signal.aborted && !this.signal.aborted) {
      const frame = this.pushQueue.shift()
      if (frame) {
        yield frame
        continue
      }

      if (this.pushQueueClosed) {
        return
      }

      await this.waitForPush(signal)
    }
  }

  /**
   * Resolves true once a push is queued, false once the queue is closed or a
   * signal aborts. A transport pairs it with {@link takePushes} to move every
   * queued push onto its output at once.
   */
  async waitForPushes(signal: AbortSignal): Promise<boolean> {
    while (!signal.aborted && !this.signal.aborted) {
      if (this.pushQueue.length > 0) {
        return true
      }
      if (this.pushQueueClosed) {
        return false
      }
      await this.waitForPush(signal)
    }
    return false
  }

  /** Every push queued so far, oldest first, removed from the queue. */
  takePushes(): RedisResult[] {
    return this.pushQueue.splice(0)
  }

  /**
   * Public entry point for executing one client command.
   *
   * Acquires a turn on the server's turn queue before running, guaranteeing
   * serialized access to every database, and always releases it afterward. The
   * acquired turn is exposed to the command via a turn-aware park handler so a
   * blocking command can yield the turn while parked (see
   * {@link createTurnAwareParkHandler}); `turn` is reassigned through the
   * {@link TurnAccess} closure because suspending returns a *new* handle.
   */
  async execute(
    rawCommand: Buffer | string,
    rawArgs: readonly Buffer[],
    inlineRequest = false,
  ): Promise<RedisResult> {
    this.signal.throwIfAborted()

    let turn: RedisTurnHandle | undefined =
      await this.server.turnQueue.waitTurn()
    // The connection may have closed while this command waited: Redis never
    // runs what a closed client still had queued.
    if (this.closing || this.signal.aborted) {
      turn.release()
      throw createAbortError()
    }
    // Input after a close still pending is never read: no reply either.
    if (this.closePending) {
      turn.release()
      return RedisResult.create(RedisValue.null(), { omitReply: true })
    }
    // Call-scoped: re-installed whenever this call gets the turn back, so
    // overlapping calls (one parked, another running) never swap lines.
    const ownLines: RedisResult[] | null = this.monitoring ? [] : null
    this.ownMonitorLines = ownLines
    // Redis 7.2+ and valkey 8.0+ hold every push for the calling connection
    // made while its command runs (a keyspace notification, its own PUBLISH,
    // a script's inner calls) until the reply is out
    // (`server.pending_push_messages`, joined after the outermost call).
    // Older servers write each push as it is made.
    const holdsOwnPushes = this.server.profile.has(
      'pubsub.resp3-publish-reply-first',
    )
    let ownPushes: RedisResult[] | null = null
    const holdOwnPushes = () => {
      if (holdsOwnPushes && !this.deferredPushes) {
        ownPushes = []
        this.deferredPushes = ownPushes
      }
    }
    // A blocked command's call returns before it has a reply: what it held
    // so far goes out then, and pushes others make meanwhile are not held.
    const flushOwnPushes = () => {
      const held = ownPushes
      ownPushes = null
      if (!held) {
        return
      }
      if (this.deferredPushes === held) {
        this.deferredPushes = null
      }
      for (const push of held) {
        this.enqueuePush(push)
      }
    }
    holdOwnPushes()
    // Where the server's replication offset was when the command started;
    // undefined once it blocked. A blocked command is over for the client's
    // offset: neither what others write meanwhile nor what serves it counts.
    // One that CLIENT PAUSE holds back starts when it gets the turn again.
    let startOffset: number | undefined
    const endCallOnBlock = () => {
      if (
        startOffset === undefined ||
        this.attributes.blockedCommands.size === 0
      ) {
        return
      }
      this.rememberReplicationOffset(startOffset)
      startOffset = undefined
    }
    const turnAccess: TurnAccess = {
      get: () => turn,
      set: nextTurn => {
        turn = nextTurn
        this.ownMonitorLines = nextTurn ? ownLines : null
        if (nextTurn) {
          holdOwnPushes()
          if (startOffset !== undefined) {
            startOffset = this.server.replication.offset
          }
        } else {
          flushOwnPushes()
          endCallOnBlock()
        }
      },
    }
    let result: RedisResult | undefined
    let releaseHeld: ((deliver: boolean) => void) | undefined
    let deliverTracking: (() => void) | undefined
    try {
      // Redis records the command as the client's last one (`cmd=` in CLIENT
      // LIST) at lookup, before any check can refuse it, and stamps the
      // interaction when the command is read and again when it is answered.
      const commandName = this.executor.lookupCommandName(rawCommand, rawArgs)
      // Redis 6.2 answers QUIT before the lookup.
      if (
        commandName !== 'quit' ||
        this.server.profile.has('command.quit-table-entry')
      ) {
        this.lastCommandName = commandName
      }
      this.lastInteraction = this.server.clock.now()
      const ctx = this.createExecutionContext(
        turnAccess,
        undefined,
        undefined,
        false,
        inlineRequest,
      )
      this.executor.onCommand?.(rawCommand, rawArgs, ctx)
      const droppedFromStart = dropsReply(this)
      const wasInTransaction = this.sessionMode === 'transaction'
      startOffset = this.server.replication.offset
      // CLIENT REPLY OFF / SKIP drop the reply of every command processed,
      // refused ones included, as real Redis checks before writing any reply.
      result = applyClientReplyMode(
        this,
        await this.executor.executeRaw(rawCommand, rawArgs, ctx),
        droppedFromStart,
      )
      // ASKING lasts one command (`resetClient`): any other command clears
      // it once processed, refused or not, unless it leaves the client in
      // MULTI, where the flag holds until EXEC or DISCARD is done.
      if (commandName !== 'asking' && this.sessionMode !== 'transaction') {
        this.clusterAskingMode = false
      }
      // Not for a command MULTI queued.
      if (
        startOffset !== undefined &&
        (!wasInTransaction || this.sessionMode !== 'transaction')
      ) {
        this.rememberReplicationOffset(startOffset)
      }
    } finally {
      this.outputBytes = 0
      this.lastInteraction = this.server.clock.now()
      this.ownMonitorLines = null
      releaseHeld = this.holdPushesUntilReply(ownPushes, ownLines)
      deliverTracking = this.server.clientTracking.afterCommand(
        this,
        isClientCommand(rawCommand),
        closesConnection(result),
      )
      // Only an owner that closes on such a reply handed over a way to.
      if (this.closeConnection && closesConnection(result)) {
        this.closing = true
      }
      if (result?.options?.closePending) {
        this.closeIsPending = true
      }
      turn?.release()
      // A throw has no reply to wait for.
      if (!result) {
        releaseHeld?.(true)
        deliverTracking?.()
      }
    }

    const reply = this.deliverTrackingAfter(
      this.deliverHeldPushesAfter(result, releaseHeld),
      deliverTracking,
    )
    return this.executor.holdReply
      ? this.waitForHeldReply(rawCommand, rawArgs, reply)
      : reply
  }

  /**
   * Wait out {@link CommandExecutor.holdReply}. The client counts as parked, so
   * its socket is read on and a hang-up ends the wait. What other clients push
   * meanwhile follows the reply and the pushes of the command itself: a real
   * server has the reply in the client's output buffer by then.
   */
  private async waitForHeldReply(
    rawCommand: Buffer | string,
    rawArgs: readonly Buffer[],
    reply: RedisResult,
  ): Promise<RedisResult> {
    const wait = this.executor.holdReply?.(
      rawCommand,
      rawArgs,
      AbortSignal.any([this.signal, this.inputEnd.signal]),
    )
    if (!wait) {
      return reply
    }
    const pushes: RedisResult[] = []
    this.pushesDuringHold = pushes
    this.parkedCommands += 1
    try {
      for (const listener of [...this.parkListeners]) listener()
      await wait
    } finally {
      this.parkedCommands -= 1
    }
    const afterReply = reply.options?.afterReply
    return new RedisResult(
      reply.value,
      {
        ...reply.options,
        afterReply: () => {
          this.pushesDuringHold = null
          afterReply?.()
          // Output added after CLIENT_CLOSE_AFTER_REPLY is dropped.
          if (closesConnection(reply)) return
          for (const push of pushes) this.enqueuePush(push)
        },
      },
      reply.encoded,
    )
  }

  /**
   * Send the CLIENT TRACKING invalidations this connection's own command
   * caused once its reply is written (`tracking_pending_keys`, handled after
   * the reply on every version), behind the pushes it held: the server adds
   * them to `pending_push_messages` last.
   */
  private deliverTrackingAfter(
    result: RedisResult,
    deliver: (() => void) | undefined,
  ): RedisResult {
    if (!deliver) {
      return result
    }
    const afterReply = result.options?.afterReply
    return new RedisResult(
      result.value,
      {
        ...result.options,
        afterReply: () => {
          afterReply?.()
          deliver()
        },
      },
      result.encoded,
    )
  }

  /**
   * Keep holding every push from here until the reply is written: real Redis
   * appends to one output buffer, so the reply comes first, then the pushes
   * the command made (`ownPushes`, the hold {@link execute} took), then its
   * own monitor lines, then whatever other clients run once the turn is
   * released. Returns the release (deliver or drop), or nothing when there
   * is no hold to take: no own hold and not monitoring, or a hold is already
   * up (MONITOR's own, or an overlapping call's), which its `afterReply`
   * releases and the own lines join.
   */
  private holdPushesUntilReply(
    ownPushes: RedisResult[] | null,
    ownLines: readonly RedisResult[] | null,
  ): ((deliver: boolean) => void) | undefined {
    // Nothing held and nothing to receive: let go (the monitor hold below
    // still applies).
    if (
      ownPushes &&
      this.deferredPushes === ownPushes &&
      ownPushes.length === 0 &&
      this.pubsubSubscriptionCount === 0
    ) {
      this.deferredPushes = null
    }

    if (ownPushes && this.deferredPushes === ownPushes) {
      const held = ownPushes
      const madeByCommand = held.length
      held.push(...(ownLines ?? []))
      return deliver => {
        if (this.deferredPushes === held) {
          this.deferredPushes = null
        }
        // A closing command's pending pushes still join its reply
        // (`listJoin` skips the CLIENT_CLOSE_AFTER_REPLY check); later
        // output is dropped.
        for (const push of deliver ? held : held.slice(0, madeByCommand)) {
          this.enqueuePush(push)
        }
      }
    }

    if (!this.monitoring) {
      return undefined
    }

    if (this.deferredPushes) {
      this.deferredPushes.push(...(ownLines ?? []))
      return undefined
    }

    const held: RedisResult[] = [...(ownLines ?? [])]
    this.deferredPushes = held
    return deliver => {
      if (this.deferredPushes === held) {
        this.deferredPushes = null
      }
      if (!deliver) {
        return
      }
      for (const push of held) {
        this.enqueuePush(push)
      }
    }
  }

  /**
   * Release {@link holdPushesUntilReply}'s hold once the reply is written. A
   * command that closes the connection (QUIT) drops it: Redis discards output
   * added after `CLIENT_CLOSE_AFTER_REPLY` is set.
   */
  private deliverHeldPushesAfter(
    result: RedisResult,
    releaseHeld: ((deliver: boolean) => void) | undefined,
  ): RedisResult {
    if (!releaseHeld) {
      return result
    }

    const deliver = !closesConnection(result) && !result.options?.closePending
    const afterReply = result.options?.afterReply
    return new RedisResult(
      result.value,
      {
        ...result.options,
        // Released first: the command's `afterReply` (EXEC's held pushes)
        // goes out after what the command itself made.
        afterReply: () => {
          releaseHeld(deliver)
          afterReply?.()
        },
      },
      result.encoded,
    )
  }

  /**
   * Build the {@link RedisExecutionContext} passed to a command's `execute`.
   * When a turn is supplied (the normal client path) the context gets a
   * turn-aware park handler so blocking commands release their turn while
   * waiting; without one (e.g. nested transaction execution) the plain park
   * handler is used.
   */
  createExecutionContext(
    turnAccess?: TurnAccess,
    parkOverride?: ParkHandler,
    monitor?: RedisMonitorContext,
    transactionReplay = false,
    inlineRequest = false,
  ): RedisExecutionContext {
    // `db` is a live getter, not a snapshot: a queued `SELECT N` runs mid-EXEC
    // and updates `selectedDatabaseId`, so every command must resolve the
    // currently selected database at access time, not at context-build time
    // (issue #94). Arrow keeps `this` bound to the session without aliasing.
    const resolveDb = () => this.db
    return {
      get db() {
        return resolveDb()
      },
      server: this.server,
      session: this,
      executor: this.executor,
      ...(transactionReplay ? { transactionReplay } : {}),
      ...(inlineRequest ? { inlineRequest } : {}),
      ...(monitor ? { monitor } : {}),
      signal: this.signal,
      park:
        parkOverride ??
        (turnAccess
          ? this.createTurnAwareParkHandler(turnAccess)
          : this.parkHandler),
    }
  }

  /** Whether one of this session's commands is parked (BLPOP, XREAD BLOCK, ...). */
  get parked(): boolean {
    return this.parkedCommands > 0
  }

  /**
   * Call `listener` each time a command of this session parks. The transport
   * adapter uses it to keep reading the socket while the client is blocked,
   * as Redis keeps reading a blocked client's input (#554).
   */
  onPark(listener: () => void): Unsubscribe {
    this.parkListeners.add(listener)
    return () => this.parkListeners.delete(listener)
  }

  /**
   * The client's input has ended (EOF, or the socket went away). Redis frees
   * a blocked client as soon as its read returns 0, so a command parked now,
   * or one that parks later from a frame read before the EOF, is aborted. A
   * command that does not park still runs and is answered, as Redis answers
   * the commands it read before the EOF.
   */
  endInput(): void {
    this.inputEnd.abort()
  }

  /** After a command that started at the server's replication offset `before`. */
  private rememberReplicationOffset(before: number): void {
    const { profile, replication } = this.server
    if (
      replication.offset === before &&
      profile.has('replication.client-offset-of-writes')
    ) {
      return
    }
    this.attributes.replicationOffset = replication.offset
  }

  /** Tear down the session: abort in-flight work and reset all per-connection state. */
  close(): void {
    this.unregisterClientSession?.()
    this.unregisterClientSession = undefined
    this.resetPushProducers()
    this.signalSource?.abort()
    this.unwatch()
    this.resetPubSub()
    this.closePushQueue()
    this.transactionPlans = []
    this.transactionDirty = false
    this.sessionMode = 'normal'
    this.clusterReadOnlyMode = false
    this.clusterAskingMode = false
  }

  logInternalError(err: unknown): void {
    ;(this.logger ?? console).error(err)
  }

  disconnect(reason = 'client disconnected'): void {
    if (this.closeConnection) {
      this.closeConnection(reason)
      return
    }

    this.close()
  }

  kill(reason = 'client killed'): void {
    this.closeConnection?.(reason, true)
    // Not left to the transport's read loop, which ends later: whatever runs
    // next must not serve this client or see it in CLIENT LIST.
    this.close()
  }

  /**
   * Wrap the base park handler so that parking also yields the command's turn.
   *
   * Blocking commands (BLPOP, BRPOP, ...) must not hold the server turn while
   * they wait, or no other client could ever produce the value that unblocks
   * them — a deadlock. The flow:
   *  1. Start the underlying park, capturing its eventual value.
   *  2. Clear the local turn and call `turn.suspend(parked)`, which releases the
   *     turn back to the queue and resolves with a fresh turn once the park
   *     settles and this session is scheduled again.
   *  3. Store the new turn (so `finally`/subsequent parks see it) and return the
   *     parked value.
   *
   * If there is no current turn, fall back to plain parking.
   */
  private createTurnAwareParkHandler(turnAccess: TurnAccess): ParkHandler {
    return async <TValue>(request: ParkRequest<TValue>) => {
      const parkRequest: ParkRequest<TValue> = {
        ...request,
        signal: AbortSignal.any([request.signal, this.inputEnd.signal]),
      }
      this.parkedCommands += 1
      try {
        for (const listener of [...this.parkListeners]) listener()
        this.executor.onBlock?.(this)

        const turn = turnAccess.get()
        if (!turn) {
          return await this.parkHandler(parkRequest)
        }

        let parkedValue: TValue | null = null
        const parked = this.parkHandler(parkRequest).then(value => {
          parkedValue = value
        })

        turnAccess.set(undefined)
        const nextTurn = await turn.suspend(parked, resume =>
          request.onWake?.(resume),
        )
        turnAccess.set(nextTurn)
        return parkedValue
      } finally {
        this.parkedCommands -= 1
      }
    }
  }

  /**
   * Totals every kind that reports through the given counter — channels and
   * patterns share the 'regular' one, shard channels have their own. Derived
   * from the table rather than hand-enumerated so that adding a kind cannot
   * silently under-count the frames it appears in.
   */
  private pubsubCount(counter: PubSubKindSpec['counter']): number {
    let total = 0
    for (const [kind, spec] of PUBSUB_KIND_ENTRIES) {
      if (spec.counter === counter) {
        total += this.pubsubSubscriptions[kind].size
      }
    }

    return total
  }

  private refreshPubSubMode(): void {
    // A slot can take shard subscriptions along while the client is in MULTI.
    if (this.sessionMode === 'transaction') {
      return
    }

    if (this.pubsubSubscriptionCount > 0) {
      this.sessionMode = 'subscribed'
      return
    }

    if (this.sessionMode === 'subscribed') {
      this.sessionMode = 'normal'
    }
  }

  private waitForPush(signal: AbortSignal): Promise<void> {
    if (signal.aborted || this.signal.aborted || this.pushQueueClosed) {
      return Promise.resolve()
    }

    return new Promise(resolve => {
      const cleanup = () => {
        this.pushWaiters.delete(waiter)
        signal.removeEventListener('abort', waiter)
        this.signal.removeEventListener('abort', waiter)
      }
      const waiter = () => {
        cleanup()
        resolve()
      }

      this.pushWaiters.add(waiter)
      signal.addEventListener('abort', waiter, { once: true })
      this.signal.addEventListener('abort', waiter, { once: true })
    })
  }

  private closePushQueue(): void {
    this.pushQueueClosed = true
    this.pushQueue.length = 0
    this.wakePushWaiters()
  }

  private wakePushWaiters(): void {
    for (const waiter of Array.from(this.pushWaiters)) {
      waiter()
    }
  }
}

/** The connection is closed once this reply is written. */
function closesConnection(result: RedisResult | undefined): boolean {
  return Boolean(result?.options?.close || result?.options?.disconnect)
}

function watchId(database: number, key: Buffer): string {
  return `${database}:${key.toString('hex')}`
}

function pubsubId(value: Buffer): string {
  return value.toString('hex')
}

/**
 * Defensive copy — neither broker payloads nor caller-owned command args may
 * alias into an emitted frame.
 */
function bulk(value: Buffer): RedisValue {
  return RedisValue.bulkString(Buffer.from(value))
}

/** CLIENT, any subcommand: it keeps a CLIENT CACHING flag alive. */
function isClientCommand(rawCommand: Buffer | string): boolean {
  const name =
    typeof rawCommand === 'string' ? rawCommand : rawCommand.toString('latin1')
  return name.length === 6 && name.toLowerCase() === 'client'
}

function pubsubFrame(name: string, items: RedisValue[]): RedisResult {
  return RedisResult.create(RedisValue.push(name, items))
}

/** `count` is what the header says, more than follow if the array is cut. */
function encodeTransactionArray(
  count: number,
  encodedValues: readonly Buffer[],
): Buffer {
  return Buffer.concat([Buffer.from(`*${count}\r\n`), ...encodedValues])
}
