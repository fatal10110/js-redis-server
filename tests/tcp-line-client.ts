import { once } from 'node:events'
import { connect } from 'node:net'
import { commandFrame } from './shared-test-helpers'

export interface TcpLineClient {
  /** Sends a command whose reply is one line, and returns that line. */
  send(...args: string[]): Promise<string>
  close(): void
}

/** A client of a listening server for replies of one line (`+`, `-`, `:`). */
export async function connectLineClient(port: number): Promise<TcpLineClient> {
  const socket = connect(port, '127.0.0.1')
  await once(socket, 'connect')
  return {
    async send(...args) {
      socket.write(commandFrame(...args))
      let reply = ''
      while (!reply.endsWith('\r\n')) {
        const [chunk] = await once(socket, 'data')
        reply += String(chunk)
      }
      return reply
    },
    close: () => socket.destroy(),
  }
}
