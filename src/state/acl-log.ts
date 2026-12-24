import type { CompatibilityProfile } from '../core/compatibility'

/** What was refused: a login, or the part of a command ACL rules forbid. */
export type AclLogReason = 'auth' | 'command' | 'key' | 'channel'

/** Where the refused command came from. */
export type AclLogContext = 'toplevel' | 'multi' | 'lua'

export type AclLogEvent = {
  readonly reason: AclLogReason
  readonly context: AclLogContext
  /** The command, key or channel refused, or the command that logs in. */
  readonly object: Buffer
  readonly username: Buffer
  /** The client's CLIENT LIST line, its bytes held as latin1. */
  readonly clientInfo: string
}

export type AclLogEntry = AclLogEvent & {
  /** How many alike events the entry stands for. */
  count: number
  clientInfo: string
  readonly id: number
  readonly createdAtMs: number
  updatedAtMs: number
}

/** How many events of each reason there were, for INFO. */
export type AclDenialCounts = Record<AclLogReason, number>

const noDenials = (): AclDenialCounts => ({
  auth: 0,
  command: 0,
  key: 0,
  channel: 0,
})

const DEFAULT_MAX_LENGTH = 128n
/** `ACL_LOG_GROUPING_MAX_TIME_DELTA`. */
const GROUPING_WINDOW_MS = 60_000
/** How many of the newest entries are searched for one to group with. */
const GROUPING_DEPTH = 10

/** The security events `ACL LOG` lists (redis@7.2.4:src/acl.c:2523-2649). */
export class AclLog {
  /**
   * `acllog-max-len`, managed via CONFIG GET/SET. A lower one only trims the
   * log once a new entry is added.
   */
  maxLength = DEFAULT_MAX_LENGTH
  /**
   * INFO's `acl_access_denied_*`: every event since startup, listed or not.
   * Neither `ACL LOG RESET` nor `CONFIG RESETSTAT` resets them
   * (redis@7.2.4:src/acl.c:2547-2578, server.c:2702-2706).
   */
  denied: Readonly<AclDenialCounts> = noDenials()
  /** Newest first. */
  private entries: AclLogEntry[] = []
  private nextId = 0

  constructor(private readonly profile: CompatibilityProfile) {}

  list(): readonly AclLogEntry[] {
    return this.entries
  }

  /** Count the event on a recent entry like it, or add an entry. */
  record(event: AclLogEvent, now: number): void {
    const { reason } = event
    this.denied = { ...this.denied, [reason]: this.denied[reason] + 1 }

    if (this.maxLength === 0n && this.profile.has('acl.log-off-at-zero')) {
      this.entries = []
      return
    }

    const alike = this.entries
      .slice(0, GROUPING_DEPTH)
      .find(entry => isAlike(entry, event, now))
    if (alike) {
      alike.count++
      alike.clientInfo = event.clientInfo
      alike.updatedAtMs = now
      this.entries = [alike, ...this.entries.filter(entry => entry !== alike)]
      return
    }

    const entry = {
      ...event,
      count: 1,
      id: this.nextId++,
      createdAtMs: now,
      updatedAtMs: now,
    }
    this.entries = [entry, ...this.entries]
    if (BigInt(this.entries.length) > this.maxLength) {
      this.entries.length = Number(this.maxLength)
    }
  }

  /** `ACL LOG RESET`: the entry ids go on from where they were. */
  clear(): void {
    this.entries = []
  }

  /** Back to the state at startup. */
  reset(): void {
    this.clear()
    this.denied = noDenials()
    this.nextId = 0
    this.maxLength = DEFAULT_MAX_LENGTH
  }
}

function isAlike(entry: AclLogEntry, event: AclLogEvent, now: number): boolean {
  return (
    entry.reason === event.reason &&
    entry.context === event.context &&
    Math.abs(entry.updatedAtMs - now) <= GROUPING_WINDOW_MS &&
    entry.object.equals(event.object) &&
    entry.username.equals(event.username)
  )
}
