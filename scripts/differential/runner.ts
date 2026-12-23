import type { CompatibilityProfile } from '../../src/core/compatibility'
import type { Case, Step } from './case'
import { DiffConnection } from './connection'
import { exclusionFor } from './exclusions'
import {
  knownDifference,
  leavesSameState,
  type Difference,
  type KnownDifference,
} from './known-differences'
import { commandName, effectiveArgs, maskNoise } from './masks'
import { isFault, renderReply, type Reply } from './reply'

/** One of the two servers, as one case sees it. */
class Side {
  private readonly connections: DiffConnection[] = []
  /** The connections with a blocking command whose reply is not read yet. */
  private readonly blocked = new Set<number>()
  private events: DiffConnection | undefined

  private constructor(
    private readonly port: number,
    private readonly resp: 2 | 3,
    readonly admin: DiffConnection,
  ) {}

  static async open(
    port: number,
    testCase: Case,
    admin: DiffConnection,
  ): Promise<Side> {
    await admin.call('FLUSHALL')
    // Functions outlive FLUSHALL. Redis 6.2 has none, and answers an error.
    await admin.call('FUNCTION', 'FLUSH')
    const side = new Side(port, testCase.resp, admin)
    if (testCase.events) {
      side.events = await DiffConnection.connect(port)
      side.events.send(['PSUBSCRIBE', '__key*__:*'])
      await side.events.frame()
      await setEvents(admin, true)
    }
    return side
  }

  /** Sends one step and returns what it made the server write. */
  async run({ conn = 0, args, blocks }: Step): Promise<Reply[]> {
    const connection = await this.connection(conn)
    const frames: Reply[] = []
    if (this.blocked.delete(conn)) frames.push(...(await connection.replies()))
    const waiting = blocks ? await blockedClients(this.admin) : 0
    connection.send(args)
    if (blocks) {
      this.blocked.add(conn)
      // The next step may use another connection, which can overtake this one.
      const deadline = Date.now() + BLOCK_TIMEOUT_MS
      while ((await blockedClients(this.admin)) <= waiting) {
        if (Date.now() > deadline) {
          throw new Error(`${args.join(' ')} does not block`)
        }
      }
    } else if (/^[ps]?(un)?subscribe$/i.test(args[0])) {
      // One frame per channel.
      frames.push(...(await connection.drain()))
    } else {
      frames.push(...(await connection.replies()))
    }
    return frames
  }

  async drainEvents(): Promise<Reply[]> {
    return this.events ? this.events.drain() : []
  }

  /** What each connection still holds: pushes and replies of blocked commands. */
  async finish(): Promise<Reply[][]> {
    const rest: Reply[][] = []
    for (const [conn, connection] of this.connections.entries()) {
      rest[conn] = connection ? await connection.drain() : []
    }
    return rest
  }

  async close(): Promise<void> {
    for (const connection of this.connections) connection?.close()
    this.events?.close()
    if (this.events) await setEvents(this.admin, false)
  }

  private async connection(index: number): Promise<DiffConnection> {
    if (!this.connections[index]) {
      const connection = await DiffConnection.connect(this.port)
      this.connections[index] = connection
      if (this.resp === 3) await connection.call('HELLO', '3')
    }
    return this.connections[index]
  }
}

async function setEvents(admin: DiffConnection, on: boolean): Promise<void> {
  const set = (flags: string) =>
    admin.call('CONFIG', 'SET', 'notify-keyspace-events', flags)
  // `n` (new keys) came with Redis 7.0.
  if (on && (await set('EAmn')).type === '-') await set('EAm')
  if (!on) await set('')
}

const BLOCK_TIMEOUT_MS = 5_000

async function blockedClients(admin: DiffConnection): Promise<number> {
  const { text } = await admin.call('INFO', 'clients')
  return Number(/^blocked_clients:(\d+)/m.exec(text ?? '')?.[1])
}

const READERS: Readonly<Record<string, readonly string[]>> = {
  string: ['GET'],
  list: ['LRANGE', '0', '-1'],
  set: ['SMEMBERS'],
  zset: ['ZRANGE', '0', '-1', 'WITHSCORES'],
  hash: ['HGETALL'],
  stream: ['XRANGE', '-', '+'],
}

export type CaseResult = {
  differences: Difference[]
  known: Array<{ known: KnownDifference; difference: Difference }>
}

/** Runs cases on a real server and on the mock, one after the other. */
export class DifferentialRunner {
  commands = 0

  private constructor(
    private readonly profile: CompatibilityProfile,
    private readonly ports: { real: number; mock: number },
    private readonly admins: { real: DiffConnection; mock: DiffConnection },
  ) {}

  static async create(
    profile: CompatibilityProfile,
    ports: { real: number; mock: number },
  ): Promise<DifferentialRunner> {
    return new DifferentialRunner(profile, ports, {
      real: await DiffConnection.connect(ports.real),
      mock: await DiffConnection.connect(ports.mock),
    })
  }

  close(): void {
    this.admins.real.close()
    this.admins.mock.close()
  }

  async run(testCase: Case): Promise<CaseResult> {
    for (const { args } of testCase.steps) {
      const exclusion = exclusionFor(args)
      if (exclusion?.unsafe) {
        throw new Error(`${args.join(' ')} is excluded: ${exclusion.reason}`)
      }
    }
    const real = await Side.open(this.ports.real, testCase, this.admins.real)
    const mock = await Side.open(this.ports.mock, testCase, this.admins.mock)
    try {
      return await this.compare(testCase, real, mock)
    } finally {
      await real.close()
      await mock.close()
    }
  }

  private async compare(
    testCase: Case,
    real: Side,
    mock: Side,
  ): Promise<CaseResult> {
    const result: CaseResult = { differences: [], known: [] }
    /** The commands each connection has queued since its MULTI. */
    const queues = new Map<number, string[][]>()

    /** Whether the case can go on: both servers are still in one state. */
    const check = (
      at: number,
      args: readonly string[],
      realFrames: Reply[],
      mockFrames: Reply[],
      queued?: string[][],
      eventsOf?: Reply[],
    ): boolean => {
      const found = this.differences(
        {
          testCase: testCase.name,
          resp: testCase.resp,
          step: at,
          reply: (eventsOf ?? realFrames).map(renderReply).join(' '),
        },
        args,
        realFrames,
        mockFrames,
        queued,
        eventsOf !== undefined,
      )
      let goOn = true
      for (const difference of found) {
        const known = knownDifference(this.profile, difference)
        if (known) result.known.push({ known, difference })
        else result.differences.push(difference)
        goOn &&= known !== undefined && leavesSameState(known, difference)
      }
      return goOn
    }

    for (const [at, step] of testCase.steps.entries()) {
      this.commands++
      const { conn = 0, args } = step
      const [realFrames, mockFrames] = await Promise.all([
        real.run(step),
        mock.run(step),
      ])
      await this.checkAlive(realFrames, testCase, args)

      const name = commandName(args)
      const queued = queues.get(conn)
      if (name === 'EXEC' || name === 'DISCARD' || name === 'RESET') {
        queues.delete(conn)
      }
      const queuedByExec = name === 'EXEC' ? queued : undefined
      const answer = realFrames.at(-1)
      if (name === 'MULTI' && answer?.text === 'OK') queues.set(conn, [])
      if (queued && answer?.type === '+' && answer.text === 'QUEUED') {
        queued.push(args)
      }
      if (!check(at, args, realFrames, mockFrames, queuedByExec)) {
        return result
      }
      const events = await Promise.all([real.drainEvents(), mock.drainEvents()])
      if (!check(at, args, ...events, queuedByExec, realFrames)) {
        return result
      }
    }

    if (queues.size === 0) {
      const last = testCase.steps.length - 1
      const [realRest, mockRest] = await Promise.all([
        real.finish(),
        mock.finish(),
      ])
      for (const [conn, frames] of realRest.entries()) {
        const args = ['(rest)', String(conn)]
        if (!check(last, args, frames ?? [], mockRest[conn] ?? []))
          return result
      }
    }
    await this.compareState(testCase, real.admin, mock.admin, check)
    return result
  }

  private async compareState(
    testCase: Case,
    real: DiffConnection,
    mock: DiffConnection,
    check: (at: number, args: string[], a: Reply[], b: Reply[]) => boolean,
  ): Promise<void> {
    const at = testCase.steps.length
    const ask = async (args: string[]) => {
      this.commands++
      const replies = await Promise.all([
        real.call(...args),
        mock.call(...args),
      ])
      const same = check(at, args, [replies[0]], [replies[1]])
      return same ? replies[0] : undefined
    }
    const keys = await ask(['KEYS', '*'])
    for (const key of keys?.items ?? []) {
      const name = key.text ?? ''
      const type = await ask(['TYPE', name])
      if (!type) continue
      await ask(['OBJECT', 'ENCODING', name])
      await ask(['PTTL', name])
      const [reader, ...rest] = READERS[type.text ?? ''] ?? []
      if (reader) await ask([reader, name, ...rest])
    }
  }

  private differences(
    where: Pick<Difference, 'testCase' | 'resp' | 'step' | 'reply'>,
    args: readonly string[],
    real: Reply[],
    mock: Reply[],
    queued: string[][] | undefined,
    events: boolean,
  ): Difference[] {
    const commands = (events && queued ? queued : [args]).map(effectiveArgs)
    // SORT reads its weights in the order of a hash table.
    const unordered = events && commands.some(ran => /^sort/i.test(ran[0]))
    const difference = (
      of: readonly string[],
      ran: Difference['commands'],
      ...sides: [Reply[], Reply[]]
    ): Difference[] => {
      const [left, right] = sides.map(replies => {
        const lines = replies.map(reply =>
          renderReply(events ? reply : maskNoise(of, reply)),
        )
        return (unordered ? lines.sort() : lines).join(' ')
      })
      return left === right
        ? []
        : [
            {
              ...where,
              args: of,
              commands: ran,
              events,
              real: left,
              mock: right,
            },
          ]
    }
    const [a, b] = [real.at(-1)?.items, mock.at(-1)?.items]
    const perCommand =
      !events && queued && a?.length === queued.length && b?.length === a.length
    if (!perCommand) return difference(args, commands, real, mock)
    return [
      ...difference(args, commands, real.slice(0, -1), mock.slice(0, -1)),
      ...queued.flatMap((of, i) =>
        difference(of, [effectiveArgs(of)], [a[i]], [b[i]]),
      ),
    ]
  }

  /** A real server that stops answering ends the run: an input to exclude. */
  private async checkAlive(
    frames: Reply[],
    testCase: Case,
    args: readonly string[],
  ): Promise<void> {
    if (!frames.some(isFault)) return
    if (isFault(await this.admins.real.call('PING'))) {
      throw new Error(
        `the real server stopped answering at ${JSON.stringify(args)} in ` +
          `${testCase.name}: add the input to exclusions.ts`,
      )
    }
  }
}
