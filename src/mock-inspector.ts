import { asciiUpperCase } from './core/ascii-case'
import { clientPeerAddress } from './core/client-info'
import type { CommandExecutor } from './core/command-executor'
import type { RedisClientSession } from './core/redis-context'
import type { RedisServerState } from './state'

/** A connection to a `RedisMock`, as `CLIENT LIST` shows it. */
export type MockClient = {
  /** `CLIENT ID`. Every node of a cluster counts its own clients. */
  id: number
  /** `CLIENT SETNAME`: what client libraries call the connection name. */
  name: string | null
  /** The client's end of the connection, `host:port`. */
  address: string
  /** The port of the node the client is connected to. */
  nodePort: number
}

/** A command a client sent to a `RedisMock`. */
export type RecordedCommand = {
  /** The name in upper case, however the client library wrote it: `GET`. */
  command: string
  /** What follows the name, as UTF-8 text: `CONFIG GET save` has two. */
  args: string[]
  /** {@link RecordedCommand.args} as sent, for binary values. */
  rawArgs: Buffer[]
  /** The database the client had selected. */
  database: number
  client: MockClient
}

/** A client that waits in a blocking command. */
export type BlockedClient = {
  /** The name in upper case: `BLPOP`. */
  command: string
  /** The keys it waits for; none for `WAIT` and `WAITAOF`. */
  keys: string[]
  database: number
  client: MockClient
}

/** A key a client watches. */
export type WatchedKey = {
  key: string
  database: number
  client: MockClient
}

export type CommandListener = (command: RecordedCommand) => void

type BlockWait = {
  key: Buffer
  resolve: () => void
  reject: (error: Error) => void
}

/**
 * What a `RedisMock` tells a test about its clients. The executor, which every
 * node of a cluster shares, reports commands and blocked clients only while
 * somebody wants to know; everything else is read when asked for.
 */
export class MockInspector {
  private readonly recorded: RecordedCommand[] | undefined
  private listeners: readonly { notify: CommandListener }[] = []
  private waits: readonly BlockWait[] = []
  private closed = false

  constructor(
    private readonly servers: readonly RedisServerState[],
    private readonly executor: CommandExecutor,
    recordCommands: boolean,
  ) {
    this.recorded = recordCommands ? [] : undefined
    this.updateCommandHook()
  }

  /** See `RedisMock.commands`. */
  commands(): RecordedCommand[] {
    if (!this.recorded) {
      throw new Error(
        'No commands are recorded: create the mock with { recordCommands: true }',
      )
    }
    return [...this.recorded]
  }

  /** See `RedisMock.on`. */
  on(event: 'command', listener: CommandListener): () => void {
    if (event !== 'command') {
      throw new Error(`Unknown event '${String(event)}'`)
    }
    const added = { notify: listener }
    this.listeners = [...this.listeners, added]
    this.updateCommandHook()
    return () => {
      this.listeners = this.listeners.filter(other => other !== added)
      this.updateCommandHook()
    }
  }

  /** See `RedisMock.blockedClients`. */
  async blockedClients(): Promise<BlockedClient[]> {
    const perServer = this.servers.map(async server => {
      let blocked: BlockedClient[] = []
      await this.readClients(server, sessions => {
        blocked = sessions.flatMap(session =>
          [...session.attributes.blockedCommands].map(({ keys }) => ({
            command: asciiUpperCase(session.lastCommand ?? ''),
            keys: keys.map(key => key.toString()),
            database: session.selectedDatabase,
            client: describeClient(session, server),
          })),
        )
      })
      return blocked
    })
    return (await Promise.all(perServer)).flat()
  }

  /** See `RedisMock.watchedKeys`. */
  watchedKeys(): WatchedKey[] {
    return this.servers.flatMap(server =>
      server.getConnectedClients().flatMap(session =>
        session.watchedKeys().map(({ key, database }) => ({
          key: key.toString(),
          database,
          client: describeClient(session, server),
        })),
      ),
    )
  }

  /** See `RedisMock.waitForBlocked`. */
  waitForBlocked(key: string | Buffer): Promise<void> {
    const blocked = new Promise<void>((resolve, reject) => {
      const wait = { key: Buffer.from(key), resolve, reject }
      if (this.closed) rejectClosed(wait)
      else this.setWaits([...this.waits, wait])
    })
    // A test may be over, and its mock closed, before it awaits this.
    blocked.catch(() => {})
    for (const server of this.servers) {
      void this.readClients(server, sessions => sessions.forEach(this.endWaits))
    }
    return blocked
  }

  /** Forget the commands recorded so far. */
  clear(): void {
    if (this.recorded) this.recorded.length = 0
  }

  /** The mock closes: no client will block until it is started again. */
  close(): void {
    const { waits } = this
    this.closed = true
    this.setWaits([])
    waits.forEach(rejectClosed)
  }

  /** The mock starts again. */
  reopen(): void {
    this.closed = false
  }

  private updateCommandHook(): void {
    const wanted = this.recorded !== undefined || this.listeners.length > 0
    this.executor.onCommand = wanted ? this.noteCommand : undefined
  }

  private readonly noteCommand: CommandExecutor['onCommand'] = (
    rawCommand,
    rawArgs,
    { session, server },
  ) => {
    const command: RecordedCommand = {
      command: asciiUpperCase(rawCommand.toString()),
      args: rawArgs.map(arg => arg.toString()),
      rawArgs: rawArgs.map(arg => Buffer.from(arg)),
      database: session.selectedDatabase,
      client: describeClient(session, server),
    }
    this.recorded?.push(command)
    for (const { notify } of this.listeners) {
      try {
        notify(command)
      } catch (err) {
        // The test's own error (a failed assertion): it must reach the test
        // runner, not the client.
        queueMicrotask(() => {
          throw err
        })
      }
    }
  }

  private setWaits(waits: readonly BlockWait[]): void {
    this.waits = waits
    this.executor.onBlock = waits.length === 0 ? undefined : this.endWaits
  }

  /** End the waits for a key `session` is blocked on. */
  private readonly endWaits = (session: RedisClientSession): void => {
    const keys = [...session.attributes.blockedCommands].flatMap(
      command => command.keys,
    )
    const isOver = (wait: BlockWait) => keys.some(key => key.equals(wait.key))
    const over = this.waits.filter(isOver)
    if (over.length === 0) return
    this.setWaits(this.waits.filter(wait => !over.includes(wait)))
    for (const { resolve } of over) resolve()
  }

  /**
   * Look at who is blocked, in a turn: a client that a write or the clock has
   * just woken has run by then, and no `EXEC` is halfway.
   */
  private readClients(
    server: RedisServerState,
    read: (sessions: readonly RedisClientSession[]) => void,
  ): Promise<void> {
    return server.runInTurn(() => read(server.getConnectedClients()))
  }
}

function rejectClosed({ key, reject }: BlockWait): void {
  reject(new Error(`The mock closed before a client blocked on '${key}'`))
}

function describeClient(
  session: RedisClientSession,
  server: RedisServerState,
): MockClient {
  return {
    id: session.clientId,
    name: session.attributes.name?.toString() ?? null,
    address: clientPeerAddress(session),
    nodePort: server.port,
  }
}
