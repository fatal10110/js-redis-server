import assert from 'node:assert'

import { commandFrame, randomKey } from '../utils'
import { send } from './helpers'
import type { RawRedisConnection } from './raw-connection'

/** A monitor line's arguments as Redis quotes them (plain ASCII only). */
export function line(argv: readonly string[]): string {
  return argv.map(arg => `"${arg}"`).join(' ')
}

/**
 * Whether MONITOR skips a command that CLIENT PAUSE postponed (#776), by the
 * version the server reports: the redis 8.0 stack of CI runs the newest patch,
 * not the preset's 8.0.0. Redis has it from 7.2.0, fixed in 7.4.6 and 8.0.4
 * (never in 7.2); Valkey from 7.2, fixed in 7.2.10, 8.0.5 and 8.1.2.
 */
export function hidesPostponed(info: string): boolean {
  const valkey = /^valkey_version:(\S+)/m.exec(info)?.[1]
  const version = valkey ?? /^redis_version:(\S+)/m.exec(info)?.[1]
  assert.ok(version, 'INFO server has no version')
  const [major, minor, patch] = version.split('.').map(Number)
  const fixedIn: Record<string, number> = valkey
    ? { '7.2': 10, '8.0': 5, '8.1': 2 }
    : { '7.2': Infinity, '7.4': 6, '8.0': 4 }
  return patch < (fixedIn[`${major}.${minor}`] ?? 0)
}

/** A MONITOR connection read for the lines of the connections it follows. */
export class Monitor {
  readonly sources = new Set<string>()
  private readonly bySource = new Map<RawRedisConnection, string>()

  constructor(readonly connection: RawRedisConnection) {}

  sourceOf(connection: RawRedisConnection): string {
    const source = this.bySource.get(connection)
    assert.ok(source, 'connection not followed')
    return source
  }

  /** Learn each connection's address from the line of a PING it sends. */
  async follow(...connections: RawRedisConnection[]): Promise<void> {
    for (const connection of connections) {
      const marker = randomKey()
      connection.write(commandFrame('PING', marker))
      if (connection !== this.connection) await connection.readRawFrame()
      let read = await this.read()
      while (!read.args.includes(marker)) read = await this.read()
      this.sources.add(read.source)
      this.bySource.set(connection, read.source)
    }
  }

  /** The arguments of the next line from a followed connection. */
  async next(): Promise<string> {
    let read = await this.read()
    while (!this.sources.has(read.source)) read = await this.read()
    return read.args
  }

  /** The next frame that is not a monitor line. */
  async nextReply(): Promise<string> {
    let raw = await this.readRaw()
    while (LINE.test(raw)) raw = await this.readRaw()
    return raw
  }

  /**
   * What the connection gets, in order, up to the line that mentions
   * `marker`: the arguments of the followed connections' lines, and replies
   * as they are on the wire.
   */
  async trace(marker: string): Promise<string[]> {
    const seen: string[] = []
    for (;;) {
      const raw = await this.readRaw()
      const match = LINE.exec(raw)
      if (match?.[2].includes(marker)) return seen
      if (!match) seen.push(raw)
      else if (this.sources.has(match[1])) seen.push(match[2])
    }
  }

  /**
   * The lines left from the followed connections, and those of scripts that
   * mention `scriptKey`, up to a PING `connection` sends now.
   */
  async rest(
    connection: RawRedisConnection,
    scriptKey?: string,
  ): Promise<string[]> {
    const marker = randomKey()
    await send(connection, ['PING', marker])
    const lines: string[] = []
    for (;;) {
      const { source, args } = await this.read()
      if (args.includes(marker)) return lines
      const fromScript =
        source === 'lua' && scriptKey !== undefined && args.includes(scriptKey)
      if (fromScript || this.sources.has(source)) lines.push(args)
    }
  }

  private async read(): Promise<{ source: string; args: string }> {
    for (;;) {
      const match = LINE.exec(await this.readRaw())
      if (match) return { source: match[1], args: match[2] }
    }
  }

  private async readRaw(): Promise<string> {
    let timer: NodeJS.Timeout | undefined
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error('no monitor line within 5 s')),
        5000,
      )
    })
    try {
      const frame = this.connection.readRawFrame()
      return (await Promise.race([frame, timeout])).toString()
    } finally {
      clearTimeout(timer)
    }
  }
}

const LINE = /^\+\d+\.\d{6} \[\d+ ([^\]]+)\] (.*)\r\n$/
