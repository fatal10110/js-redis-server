import { Server, Socket, createServer } from 'net'
import type { CommandExecutor } from '../../command-executor'
import type { Logger } from '../../../logger'
import type { RedisClusterNodeRole, RedisServerState } from '../../../state'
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
  nodeRole?: RedisClusterNodeRole
  /** Address or host name to bind. Defaults to `127.0.0.1` (loopback only). */
  host?: string
}

export class Resp2Server {
  readonly server: Server
  /** The host {@link listen} binds, as configured. */
  readonly host: string

  private readonly state: RedisServerState
  private readonly executor: CommandExecutor
  private readonly logger?: Pick<Logger, 'error'>
  private readonly nodeRole?: RedisClusterNodeRole
  private readonly sockets = new Set<Socket>()
  /** The {@link listen} / {@link close} in progress, if any. */
  private listening?: Promise<void>
  private closing?: Promise<void>

  constructor(options: Resp2ServerOptions) {
    this.state = options.server
    this.executor = options.executor
    this.logger = options.logger
    this.nodeRole = options.nodeRole
    // `||`: Node binds every interface for an empty host.
    this.host = options.host || DEFAULT_HOST

    this.server = createServer({ keepAlive: true })
      .on('error', err => {
        // A failed listen() rejects with this error instead.
        if (!this.listening) {
          this.logger?.error(err)
        }
      })
      .on('connection', socket => this.handleConnection(socket))
  }

  listen(port?: number): Promise<void> {
    this.listening = new Promise<void>((resolve, reject) => {
      const onError = (err: Error) => {
        this.server.removeListener('listening', onListening)
        reject(err)
      }
      const onListening = () => {
        this.server.removeListener('error', onError)
        this.state.listenAddress = { host: this.host, port: this.getPort() }
        resolve()
      }

      this.server.once('error', onError)
      this.server.once('listening', onListening)
      this.server.listen(port, this.host)
    }).finally(() => {
      this.listening = undefined
    })
    return this.listening
  }

  /**
   * Stop listening, drop every connection as an exiting server does, and
   * release the state. Safe to call again, or before {@link listen}.
   */
  close(): Promise<void> {
    this.closing ??= this.shutDown().finally(() => {
      this.closing = undefined
    })
    return this.closing
  }

  private async shutDown(): Promise<void> {
    // Node resolves the host before it binds, so closing now would leave the
    // listen in progress to bind afterwards.
    if (this.listening) {
      await this.listening.catch(() => {})
    }

    await new Promise<void>(resolve => {
      // The only error Node reports here is ERR_SERVER_NOT_RUNNING.
      this.server.close(() => resolve())
      for (const socket of this.sockets) {
        socket.destroy()
      }
    })
    this.state.close()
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
    this.sockets.add(socket)
    socket.once('close', () => this.sockets.delete(socket))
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
    attachSession(transport, {
      state: this.state,
      executor: this.executor,
      nodeRole: this.nodeRole,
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
