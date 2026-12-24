import { Server, Socket, createServer } from 'net'
import { inspect } from 'util'
import type { CommandExecutor } from '../../command-executor'
import type { Logger } from '../../../logger'
import type { RedisServerState } from '../../../state'
import type { ClientSession } from '../../client-session'
import {
  DEFAULT_HOST,
  formatHostPort,
  formatSocketAddressParts,
} from '../../network-address'
import { attachSession } from '../attach-session'
import { SocketConnectionTransport } from '../socket-connection-transport'

export type Resp2ServerOptions = {
  server: RedisServerState
  executor: CommandExecutor
  logger?: Pick<Logger, 'error'>
  /** Address or host name to bind. Defaults to `127.0.0.1` (loopback only). */
  host?: string
  /** Called with the port (0: none) CONFIG SET port moved the listener to. */
  onPortChange?: (port: number) => void
}

export class Resp2Server {
  /** The host {@link listen} binds, as configured. */
  readonly host: string

  private readonly state: RedisServerState
  private readonly executor: CommandExecutor
  private readonly logger?: Pick<Logger, 'error'>
  private readonly onPortChange?: (port: number) => void
  private current: Server
  /** Those {@link movePort} closed whose connections are still open. */
  private readonly retired = new Set<Server>()
  /** Every accepted socket; one over `maxclients` has no session. */
  private readonly connections = new Map<Socket, ClientSession | undefined>()
  /** The port of the last {@link listen}; CONFIG SET port does not change it. */
  private startPort = 0
  /** The {@link listen}, port move or {@link close} in progress, if any. */
  private listening?: Promise<void>
  private closing?: Promise<void>

  constructor(options: Resp2ServerOptions) {
    this.state = options.server
    this.executor = options.executor
    this.logger = options.logger
    this.onPortChange = options.onPortChange
    // `||`: Node binds every interface for an empty host.
    this.host = options.host || DEFAULT_HOST

    this.current = this.createListener()
  }

  /** The listening server: another one after a CONFIG SET port. */
  get server(): Server {
    return this.current
  }

  private createListener(): Server {
    return createServer({ keepAlive: true })
      .on('error', err => {
        // A failed listen() rejects with this error instead.
        if (!this.listening) {
          this.logger?.error(err)
        }
      })
      .on('connection', socket => this.handleConnection(socket))
  }

  /**
   * Bind `port` (0, the default, lets the OS assign one). After {@link close}
   * it starts the server again on the same state, data included.
   */
  listen(port?: number): Promise<void> {
    return this.whileListening(this.bind(port))
  }

  private whileListening(work: Promise<void>): Promise<void> {
    const listening = work.finally(() => {
      if (this.listening === listening) {
        this.listening = undefined
      }
    })
    this.listening = listening
    return listening
  }

  private async bind(port = 0): Promise<void> {
    // Node takes a string that is not a number for a unix socket path.
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new Error(`Invalid port ${inspect(port)}`)
    }
    // The close in progress still has to release the state.
    if (this.closing) {
      await this.closing
    }
    await this.start(port)
  }

  private async start(port: number): Promise<void> {
    await this.bindServer(this.server, port, () => {
      const startPort = this.getPort()
      this.startPort = startPort
      this.state.reopen()
      this.state.listenAddress = { host: this.host, port: startPort }
      this.state.listener = {
        startPort,
        move: to => this.whileListening(this.movePort(to)),
      }
    })
  }

  private bindServer(
    server: Server,
    port: number,
    onBound: () => void,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const onError = (err: Error) => {
        server.removeListener('listening', onListening)
        reject(err)
      }
      const onListening = () => {
        server.removeListener('error', onError)
        onBound()
        resolve()
      }

      server.once('error', onError)
      server.once('listening', onListening)
      server.listen(port, this.host)
    })
  }

  /**
   * CONFIG SET port (`changeListener`, redis@7.2.4:src/server.c:6457): the
   * old listener closes, its connections stay open. Port 0 listens nowhere.
   */
  private async movePort(port: number): Promise<void> {
    if (this.closing) {
      throw new Error('Server is closing')
    }

    const next = this.createListener()
    if (port !== 0) {
      await this.bindServer(next, port, () => {})
    }
    const old = this.current
    this.current = next
    this.retired.add(old)
    old.close(() => this.retired.delete(old))
    this.state.listenAddress = { host: this.host, port }
    this.onPortChange?.(port)
  }

  /**
   * Stop listening, drop every connection as an exiting server does, and
   * release the state. Safe to call again, or before {@link listen}.
   */
  close(): Promise<void> {
    // A listen in progress may be waiting for the close in progress, which
    // then does not cover it.
    if (this.closing && !this.listening) {
      return this.closing
    }

    const closing = this.shutDown().finally(() => {
      if (this.closing === closing) {
        this.closing = undefined
      }
    })
    this.closing = closing
    return closing
  }

  private async shutDown(): Promise<void> {
    // Node resolves the host before it binds, so closing now would leave the
    // listen in progress to bind afterwards.
    if (this.listening) {
      await this.listening.catch(() => {})
    }

    this.state.listener = undefined
    const closed = [this.server, ...this.retired].map(
      server =>
        // The only error Node reports here is ERR_SERVER_NOT_RUNNING.
        new Promise<void>(resolve => server.close(() => resolve())),
    )
    await Promise.all([...closed, this.disconnectClients()])
    this.state.close()
  }

  /**
   * {@link close}, then listen on the port of the last {@link listen} again.
   * `whileDown` runs in between, on a state nothing is connected to. A close
   * during the restart wins; the restart of a closed server starts it.
   */
  restart(whileDown?: () => Promise<void>): Promise<void> {
    const restart = async () => {
      await this.close()
      await whileDown?.()
      // Not `bind`: a later close waits for this restart, which must not wait
      // for that close in turn.
      await this.start(this.startPort)
    }
    return this.whileListening(restart())
  }

  /**
   * Drop every connection, blocked clients included, and go on listening. The
   * clients are gone from the server when this returns; the promise resolves
   * once their sockets are closed.
   */
  async disconnectClients(): Promise<void> {
    const closed = [...this.connections].map(([socket, session]) => {
      const socketClosed = new Promise<void>(resolve =>
        socket.once('close', () => resolve()),
      )
      session?.kill('clients disconnected')
      socket.destroy()
      return socketClosed
    })
    await Promise.all(closed)
  }

  /** The bound `host:port`. */
  getAddress(): string {
    return formatHostPort(this.host, this.getPort())
  }

  getPort(): number {
    const address = this.server.address()
    if (!address || typeof address === 'string') {
      throw new Error('Server not listening')
    }
    return address.port
  }

  private handleConnection(socket: Socket) {
    this.connections.set(socket, undefined)
    socket.once('close', () => this.connections.delete(socket))
    if (this.state.getConnectedClients().length >= this.state.maxClients) {
      this.rejectConnection(socket)
      return
    }
    // As Redis does (`connEnableTcpNoDelay`): Nagle's algorithm would hold a
    // second small write until the client's delayed ACK, about 40 ms.
    socket.setNoDelay(true)

    const transport = new SocketConnectionTransport(socket)
    // Fire-and-forget: the returned `done` promise already swallows and logs
    // its own errors, and the session tears itself down when the socket closes.
    const { session } = attachSession(transport, {
      state: this.state,
      executor: this.executor,
      logger: this.logger,
      clientAddress: formatSocketAddressParts(
        socket.remoteAddress,
        socket.remotePort,
      ),
      localAddress: formatSocketAddressParts(
        socket.localAddress,
        socket.localPort,
      ),
      fd: socketFd(socket),
    })
    this.connections.set(socket, session)
  }

  /**
   * Refuse a connection over `maxclients` (`acceptCommonHandler`,
   * redis@7.0.15:src/networking.c:1300-1320): the error, unprompted, then the
   * close. What the client sends is read and dropped, or the close would reset
   * the connection and could lose the error on its way.
   */
  private rejectConnection(socket: Socket) {
    this.state.rejectedConnections++
    const reached = this.state.clusterEnabled
      ? 'max number of clients + cluster connections reached'
      : 'max number of clients reached'
    socket.on('error', () => {})
    socket.resume()
    socket.end(`-ERR ${reached}\r\n`)
  }
}

/**
 * The OS file descriptor behind an accepted socket, which real Redis reports
 * as CLIENT LIST's `fd=`. Node has no public API for it: this reads the
 * private libuv handle (`socket._handle.fd`, a `TCPWrap`), which a Node
 * release could rename. `undefined` when it is missing or negative (libuv
 * reports -1 where the platform has none to expose, e.g. Windows); CLIENT
 * LIST then prints `fd=-1`.
 */
function socketFd(socket: Socket): number | undefined {
  const fd = (socket as unknown as { _handle?: { fd?: unknown } })._handle?.fd
  return typeof fd === 'number' && fd >= 0 ? fd : undefined
}
