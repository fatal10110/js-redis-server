import { dropsReply } from '../../client-reply'
import { ClientSession } from '../../client-session'
import { internalErrorReply } from '../../internal-error'
import { RedisCommandError } from '../../redis-error'
import { RedisResult } from '../../redis-result'
import { RedisValue } from '../../redis-value'
import { encodeRedisResultChunks } from '../../resp-encoder'
import type { Logger } from '../../../logger'
import type { ConnectionTransport } from '../connection-transport'
import {
  Resp2CommandDecoder,
  Resp2ParseError,
  type Resp2CommandFrame,
} from './decoder'

/**
 * Buffered replies are written out once they reach this size, even mid-batch
 * (Redis' `NET_MAX_WRITES_PER_EVENT`), so a pipeline of large replies waits for
 * the client to drain them instead of piling up in memory.
 */
const MAX_BUFFERED_OUTPUT = 64 * 1024

/** How much Redis reads from a client at a time (`PROTO_IOBUF_LEN`). */
const READ_SIZE = 16 * 1024

/** The unparsed input a client may have before it authenticates. */
const UNAUTHENTICATED_MAX_INPUT = 1024 * 1024

/**
 * Redis collects replies in a buffer of the client (`c->buf`) and, once that is
 * full, in blocks (`c->reply`). The buffer is 16KB when the client connects. The
 * second `clientsCron` run after that finds it unused and shrinks it to 1KB,
 * 0.1 to 0.2 seconds later on a server with few clients.
 */
const REPLY_BUFFER_SIZE = 16 * 1024
const SHRUNK_REPLY_BUFFER_SIZE = 1024
const REPLY_BUFFER_SHRINKS_AFTER_MS = 200

/**
 * What a reply block holds at least: 16KB, rounded up to the 20480 bytes that
 * jemalloc gives, less its 16-byte header.
 */
const REPLY_BLOCK_SIZE = 20464

const EMPTY = Buffer.alloc(0)

export type Resp2SessionAdapterOptions = {
  transport: ConnectionTransport
  session: ClientSession
  /** Receives the adapter's own errors; the session's logger without one. */
  logger?: Pick<Logger, 'error'>
}

export class Resp2SessionAdapter {
  private readonly decoder: Resp2CommandDecoder
  private readonly transport: ConnectionTransport
  private readonly session: ClientSession
  private readonly logger?: Pick<Logger, 'error'>
  private writeChain: Promise<void> = Promise.resolve()
  private input?: AsyncIterator<Buffer>
  /** The read in flight, if any; {@link pull} shares it between callers. */
  private pulling?: Promise<void>
  /** The client's input is over: EOF, or the read loop failed. */
  private inputEnded = false
  private inputError: unknown
  private readingWhileParked = false
  /** A command of the last read parked, see {@link run}. */
  private parkedInBatch = false
  /** What the client still sends is read and dropped, see {@link run}. */
  private ignoringInput = false
  /** Encoded output not handed to the transport yet, see {@link flush}. */
  private output: Buffer[] = []
  private outputBytes = 0
  /** What Redis' reply buffer and blocks hold for {@link output}. */
  private outputCapacity = 0
  /** Input read but not in the decoder yet, see {@link nextInput}. */
  private unread: Buffer = EMPTY
  /** Commands of the last read are still being answered. */
  private inBatch = false
  private scheduledFlush?: NodeJS.Immediate

  constructor(options: Resp2SessionAdapterOptions) {
    this.transport = options.transport
    this.session = options.session
    this.logger = options.logger
    this.decoder = new Resp2CommandDecoder({
      // Read per bulk header, not captured once: `CONFIG SET
      // proto-max-bulk-len` moves the ceiling for every connection immediately.
      maxBulkLength: () => this.session.server.protoMaxBulkLen,
      profile: this.session.server.profile,
      // Live as well: AUTH lifts the unauthenticated request caps and RESET
      // puts them back, from the very next request header.
      authRequired: () => this.authRequired,
    })
  }

  async run(): Promise<void> {
    const pushWriter = this.writeSessionPushes()
    this.input = this.transport.read()[Symbol.asyncIterator]()
    // Redis keeps reading a blocked client's socket (it only stops parsing
    // it), so the EOF of a client that hangs up while blocked frees it at
    // once. Between commands the loop below reads; while one is parked, this
    // does, and buffers what arrives for the loop to parse afterwards.
    const unsubscribePark = this.session.onPark(() => {
      this.parkedInBatch = true
      void this.readWhileParked()
    })

    try {
      for (;;) {
        // Real Redis parses nothing more (`CLIENT_CLOSE_AFTER_REPLY`), but
        // still sees the client hang up.
        if (this.session.closePending) {
          this.ignoringInput = true
          while (!this.inputEnded) {
            await this.pull()
          }
          return
        }

        let frame: Resp2CommandFrame | null
        try {
          // Pulled one at a time so each command has run — and any config it
          // changed has landed — before the next frame is parsed.
          frame = this.decoder.next()
        } catch (err) {
          if (!(err instanceof Resp2ParseError)) {
            throw err
          }
          // Valid frames before the bad one were answered by earlier passes
          // of this loop; now report the protocol error and close, matching
          // real Redis. With replies off there may be nothing to write, and
          // the connection stays open until there is.
          if (dropsReply(this.session)) {
            await this.dropProtocolError(err)
            if (this.transport.signal.aborted) {
              return
            }
            continue
          }
          await this.writeError(err)
          this.close('resp2 protocol error')
          return
        }

        if (frame) {
          await this.handleFrame(frame)
          if (this.transport.signal.aborted) {
            return
          }
          continue
        }

        // The batch is answered. Pushes its last command made belong to it.
        this.inBatch = false
        await this.chainWrites()
        // The reply of a command another client woke leaves with the flush
        // `buffer` scheduled, once that client's batch is over: Redis writes
        // to its clients before it sleeps, so a CLIENT KILL later in the same
        // batch still drops the reply.
        if (!this.parkedInBatch) {
          await this.flush()
        }
        this.parkedInBatch = false

        if (this.inputEnded) {
          if (this.inputError !== undefined) {
            throw this.inputError
          }
          return
        }

        await this.pull()
        this.inBatch = true
      }
    } catch (err) {
      // A command aborted because the client hung up while it was parked
      // has no one to answer.
      if (!this.transport.signal.aborted && !this.inputEnded) {
        await this.writeError(err)
        this.close('resp2 adapter error')
      }
    } finally {
      unsubscribePark()
      // Not awaited: a read still in flight settles once the stream ends.
      // `destroyOnReturn: false` keeps this from destroying the stream.
      void this.input.return?.().catch(() => {})
      try {
        this.session.close()
        await pushWriter
      } finally {
        // The read loop is over, so close our side as Redis does: a half-close
        // that lets output already queued go out first. This is the real
        // close whichever end finished first — on a client EOF the transport
        // defers its own teardown by an immediate, so it has not happened yet
        // — and it is what still delivers e.g. every confirmation of a
        // `SUBSCRIBE a b c` sent together with the EOF. Last, so the push
        // writer gets to finish; in a finally, so a throw from session.close()
        // cannot skip it.
        this.close('session ended')
      }
    }
  }

  /** Close the connection after the output buffered so far. */
  close(reason: string): void {
    // Not awaited: the transport's close lets a write already made go out.
    void this.writeOutput()?.catch(() => {})
    this.transport.close(reason)
  }

  /**
   * Close the connection as Redis's `freeClient` does, without the output that
   * is not written yet.
   */
  drop(reason: string): void {
    this.takeOutput()
    this.unread = EMPTY
    this.transport.close(reason)
  }

  /**
   * Read the next chunk into the decoder, or note the end of input (which
   * aborts a parked command, see {@link ClientSession.endInput}). Concurrent
   * callers share one read, so every chunk is pushed exactly once.
   */
  private pull(): Promise<void> {
    this.pulling ??= (async () => {
      try {
        const chunk = await this.nextInput()
        if (chunk) {
          this.receive(chunk)
          return
        }
        this.inputEnded = true
      } catch (err) {
        this.inputEnded = true
        this.inputError = err
      } finally {
        this.pulling = undefined
      }
      this.session.endInput()
    })()
    return this.pulling
  }

  /**
   * The next input for the decoder, or undefined at its end. Redis writes the
   * replies to one read before the next one, and what an unauthenticated client
   * may have unwritten is limited, so such a client's input is handed out in
   * the portions Redis would read, one per turn of the event loop.
   */
  private async nextInput(): Promise<Buffer | undefined> {
    let chunk = this.unread
    if (chunk.length > 0) {
      await new Promise<void>(resolve => setImmediate(resolve))
      if (this.transport.signal.aborted) {
        return undefined
      }
    } else {
      const next = await this.input!.next()
      if (next.done) {
        return undefined
      }
      chunk = next.value
    }

    const size = this.authRequired ? this.readSize() : chunk.length
    this.unread = chunk.subarray(size)
    return chunk.subarray(0, size)
  }

  /**
   * How much Redis reads at once: a query buffer that already holds a read's
   * worth is grown to twice what it needs, and filled (`readQueryFromClient`).
   */
  private readSize(): number {
    const { unparsedBytes } = this.decoder
    return unparsedBytes < READ_SIZE ? READ_SIZE : unparsedBytes + 2 * READ_SIZE
  }

  private receive(chunk: Buffer): void {
    if (this.ignoringInput) {
      return
    }
    this.decoder.push(chunk)
    if (
      this.decoder.unparsedBytes > UNAUTHENTICATED_MAX_INPUT &&
      this.authRequired &&
      this.session.server.profile.has('client.unauthenticated-input-limit')
    ) {
      this.drop('unauthenticated client reached the input limit')
    }
  }

  /** Whether the client still has to authenticate (Redis' `authRequired`). */
  private get authRequired(): boolean {
    return this.session.server.acl.authRequired && !this.session.isAuthenticated
  }

  private async readWhileParked(): Promise<void> {
    if (this.readingWhileParked) {
      return
    }
    this.readingWhileParked = true
    try {
      while (this.session.parked && !this.inputEnded) {
        await this.pull()
      }
    } finally {
      this.readingWhileParked = false
    }
  }

  private async handleFrame(frame: Resp2CommandFrame): Promise<void> {
    const result = await this.session.execute(
      frame.command,
      frame.args,
      frame.inline,
    )
    await this.writeRedisResult(result)
  }

  private async writeRedisResult(result: RedisResult): Promise<void> {
    await this.chainWrites(result)
  }

  /**
   * Appends to the write chain every push the session has queued, then
   * `result` if given, all synchronously. Redis has one output buffer per
   * client, so a push queued before a reply (another client's keyspace
   * notification while this one's BLPOP was parked) goes out before it; taking
   * pushes one per awaited write would let a reply slip between two of them.
   */
  private chainWrites(result?: RedisResult): Promise<void> {
    for (const push of this.session.takePushes()) {
      this.chainWrite(push)
    }
    if (result) {
      this.chainWrite(result)
    }
    return this.writeChain
  }

  private chainWrite(result: RedisResult): void {
    const write = async () => {
      if (!result.options?.omitReply) {
        await this.bufferReply(result)
      }

      const { close, disconnect, closePending, dropOutput } =
        result.options ?? {}
      const closes = close || disconnect
      if (closes) {
        // What others pushed since the reply was made is dropped, unlike the
        // command's own pushes, which `afterReply` queues.
        this.session.takePushes()
      }
      result.options?.afterReply?.()

      // A pending close happens once the output is written, so only when
      // earlier replies of the batch are still in it.
      if (closes || (closePending && this.output.length > 0)) {
        for (const push of this.session.takePushes()) {
          await this.bufferReply(push)
        }
        if (dropOutput) {
          this.takeOutput()
        }
        await this.writeOutput()
        this.close('command requested close')
      }
    }

    this.writeChain = this.writeChain.catch(() => {}).then(write)
  }

  /**
   * Encode a reply into the output. One that comes in many chunks (millions of
   * random picks, #706) goes out as the client takes it: each write is waited
   * for, and the event loop gets a turn before the next one, which an
   * in-process wire that takes every write at once would never give it.
   */
  private async bufferReply(result: RedisResult): Promise<void> {
    const chunks = encodeRedisResultChunks(result, {
      version: this.session.protocolVersion,
      profile: this.session.server.profile,
    })
    let written: Promise<void> | undefined
    for (const chunk of chunks) {
      if (written) {
        await written
        await new Promise<void>(resolve => setImmediate(resolve))
      }
      if (this.transport.signal.aborted) {
        return
      }
      written = this.buffer(chunk)
    }
    await written
  }

  /**
   * Add to the output that leaves in one write when the batch is answered, as
   * Redis fills the client's output buffer and writes it before it sleeps. A
   * batch that does not finish in this turn of the event loop (a command
   * blocks, is paused, or loads the Lua engine) must not hold back the replies
   * before it, so a flush is scheduled as well.
   *
   * A client that has not authenticated is dropped when a reply needs a new
   * block (see {@link REPLY_BUFFER_SIZE}), whoever filled the ones before.
   */
  private buffer(chunk: Buffer): Promise<void> | undefined {
    if (this.output.length === 0) {
      this.outputCapacity = this.replyBufferSize()
    }
    this.output.push(chunk)
    this.outputBytes += chunk.length
    if (this.outputBytes > this.outputCapacity) {
      if (this.outputLimited) {
        this.drop('unauthenticated client reached the output limit')
        return undefined
      }
      this.outputCapacity = Math.max(
        this.outputCapacity + REPLY_BLOCK_SIZE,
        this.outputBytes,
      )
    }
    if (this.outputBytes >= MAX_BUFFERED_OUTPUT) {
      return this.writeOutput()
    }

    this.scheduledFlush ??= setImmediate(() => {
      this.scheduledFlush = undefined
      this.flush().catch(err => this.failWrite(err))
    })
    return undefined
  }

  private replyBufferSize(): number {
    const { server, connectedAtMs } = this.session
    return server.profile.has('client.reply-buffer-shrinks') &&
      server.clock.now() - connectedAtMs >= REPLY_BUFFER_SHRINKS_AFTER_MS
      ? SHRUNK_REPLY_BUFFER_SIZE
      : REPLY_BUFFER_SIZE
  }

  private get outputLimited(): boolean {
    const { profile } = this.session.server
    return (
      this.authRequired &&
      profile.has('client.unauthenticated-output-limit') &&
      !(
        this.session.everAuthenticated &&
        profile.has('client.unauthenticated-output-limit-first-login')
      )
    )
  }

  /** Write the buffered output once everything on the write chain is in it. */
  private flush(): Promise<void> {
    this.writeChain = this.writeChain
      .catch(() => {})
      .then(() => this.writeOutput())
    return this.writeChain
  }

  private writeOutput(): Promise<void> | undefined {
    const output = this.takeOutput()
    if (output.length === 0) {
      return undefined
    }

    const chunk = output.length === 1 ? output[0] : Buffer.concat(output)
    return Promise.resolve(this.transport.write(chunk))
  }

  /** Empty the output buffer: what it held, to write out or to drop. */
  private takeOutput(): Buffer[] {
    if (this.scheduledFlush) {
      clearImmediate(this.scheduledFlush)
      this.scheduledFlush = undefined
    }
    const output = this.output
    this.output = []
    this.outputBytes = 0
    return output
  }

  private logError(err: unknown): void {
    if (this.logger) {
      this.logger.error(err)
      return
    }
    this.session.logInternalError(err)
  }

  private failWrite(err: unknown): void {
    if (!this.transport.signal.aborted) {
      this.logError(err)
      this.transport.close('resp2 write error')
    }
  }

  private async writeSessionPushes(): Promise<void> {
    try {
      while (await this.session.waitForPushes(this.transport.signal)) {
        await this.chainWrites()
        // Mid-batch, the pushes leave with the batch's replies.
        if (!this.inBatch) {
          await this.flush()
        }
      }
    } catch (err) {
      this.failWrite(err)
    }
  }

  /**
   * A protocol error under CLIENT REPLY OFF / SKIP: counted, not answered, and
   * the connection closes only if earlier output is still to be written.
   */
  private async dropProtocolError(err: Resp2ParseError): Promise<void> {
    this.countProtocolError(err)
    this.session.holdClose()
    await this.writeRedisResult(
      RedisResult.create(RedisValue.null(), {
        omitReply: true,
        closePending: true,
      }),
    )
  }

  private countProtocolError(err: Resp2ParseError): void {
    this.session.server.stats.countError(`ERR ${err.message}`)
  }

  /** Report `err` to the client, after the replies still buffered. */
  private async writeError(err: unknown): Promise<void> {
    if (this.transport.signal.aborted) {
      return
    }

    await this.writeErrorReply(err)
    await this.flush()
  }

  private async writeErrorReply(err: unknown): Promise<void> {
    if (err instanceof RedisCommandError) {
      await this.writeRedisResult(RedisResult.fromError(err))
      return
    }

    if (err instanceof Resp2ParseError) {
      this.countProtocolError(err)
      // Pre-encoded from `messageBytes`, not `message`: some protocol errors
      // echo a raw client byte that a string would re-encode as UTF-8.
      await this.writeRedisResult(
        RedisResult.preEncoded(
          RedisValue.error(err.message, 'ERR'),
          Buffer.concat([
            Buffer.from('-ERR '),
            err.messageBytes,
            Buffer.from('\r\n'),
          ]),
        ),
      )
      return
    }

    this.logError(err)
    await this.writeRedisResult(internalErrorReply(err))
  }
}
