import { createConnection, type Socket } from 'node:net'
import { fault, isFault, parseReply, type Reply } from './reply'

export const REPLY_TIMEOUT_MS = 10_000

export function commandFrame(args: readonly string[]): Buffer {
  return Buffer.concat([
    Buffer.from(`*${args.length}\r\n`),
    ...args.flatMap(arg => {
      const bytes = Buffer.from(arg, 'latin1')
      return [Buffer.from(`$${bytes.length}\r\n`), bytes, Buffer.from('\r\n')]
    }),
  ])
}

/** A socket that hands out one frame at a time, pushes included. */
export class DiffConnection {
  private buffered = Buffer.alloc(0)
  private closed = false
  private wake: () => void = () => {}
  private tokens = 0

  private constructor(
    private readonly socket: Socket,
    private readonly timeoutMs: number,
  ) {
    socket.on('data', chunk => {
      this.buffered = Buffer.concat([this.buffered, chunk])
      this.wake()
    })
    socket.on('error', () => {})
    socket.on('close', () => {
      this.closed = true
      this.wake()
    })
  }

  static connect(
    port: number,
    timeoutMs = REPLY_TIMEOUT_MS,
  ): Promise<DiffConnection> {
    return new Promise((resolve, reject) => {
      const socket = createConnection({ host: '127.0.0.1', port })
      socket.setNoDelay(true)
      socket.once('error', reject)
      socket.once('connect', () => {
        socket.off('error', reject)
        resolve(new DiffConnection(socket, timeoutMs))
      })
    })
  }

  send(args: readonly string[]): void {
    this.socket.write(commandFrame(args))
  }

  /** The next frame, or the fault that stands for it. */
  async frame(): Promise<Reply> {
    const deadline = Date.now() + this.timeoutMs
    for (;;) {
      const parsed = this.buffered.length
        ? parseReply(this.buffered)
        : undefined
      if (parsed) {
        this.buffered = this.buffered.subarray(parsed.next)
        return parsed.reply
      }
      if (this.closed) return fault('closed')
      const left = deadline - Date.now()
      if (left <= 0) return fault('timeout')
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, left)
        this.wake = () => {
          clearTimeout(timer)
          resolve()
        }
      })
    }
  }

  /** The frames up to and including the first that is not a push. */
  async replies(): Promise<Reply[]> {
    const frames: Reply[] = []
    for (;;) {
      const frame = await this.frame()
      frames.push(frame)
      if (frame.type !== '>') return frames
    }
  }

  /**
   * Every frame the server has for this connection: those before the answer
   * to a PING sent now. That answer is a bulk string, or the RESP2 array of a
   * subscribed connection. Not for a connection inside MULTI.
   */
  async drain(): Promise<Reply[]> {
    const token = `drain-${++this.tokens}`
    this.send(['PING', token])
    const frames: Reply[] = []
    for (;;) {
      const frame = await this.frame()
      if (isFault(frame)) return [...frames, frame]
      const answer = frame.items?.length === 2 ? frame.items[1] : frame
      if (answer.text === token) return frames
      frames.push(frame)
    }
  }

  async call(...args: string[]): Promise<Reply> {
    this.send(args)
    return (await this.replies()).at(-1)!
  }

  close(): void {
    this.socket.destroy()
  }
}
