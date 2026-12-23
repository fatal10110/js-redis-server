import { createHash } from 'node:crypto'
import type { CompatibilityProfile } from '../core/compatibility'

/** The user every connection starts as, and the one `requirepass` is for. */
export const DEFAULT_ACL_USER = 'default'

/** A `~pattern` (both), `%R~pattern` or `%W~pattern` rule. */
export type AclKeyPattern = {
  readonly pattern: string
  readonly read: boolean
  readonly write: boolean
}

/**
 * One set of permissions: a user's own (its root selector) or a `(...)` one.
 * Names and patterns are bytes, held as latin1 strings, here and in
 * {@link AclUser}.
 */
export class AclSelector {
  allKeys = false
  keyPatterns: AclKeyPattern[] = []
  allChannels: boolean
  channels: string[] = []
  /** Set by `+@all`, until a command is taken away again. */
  allCommands = false
  /**
   * What the last `+@all` / `-@all` said: the answer for every command no
   * later rule touched, ones added to the server afterwards included.
   */
  allowsByDefault = false
  /** The commands whose permission is the opposite of the default. */
  private readonly exceptions = new Set<string>()
  /** `+command|first-arg` on a command without real subcommands. */
  readonly firstArgs = new Map<string, readonly string[]>()
  /** The command rules since the last `@all` one, as 7.2+ reports them. */
  commandRules: readonly string[] = []

  constructor(allChannels: boolean) {
    this.allChannels = allChannels
  }

  allows(command: string): boolean {
    return this.allowsByDefault !== this.exceptions.has(command)
  }

  setAllCommands(allow: boolean): void {
    this.allCommands = allow
    this.allowsByDefault = allow
    this.exceptions.clear()
    this.firstArgs.clear()
    this.commandRules = []
  }

  setCommand(command: string, allow: boolean): void {
    if (allow === this.allowsByDefault) {
      this.exceptions.delete(command)
    } else {
      this.exceptions.add(command)
    }
    if (!allow) {
      this.allCommands = false
    }
  }

  clone(): AclSelector {
    const copy = new AclSelector(this.allChannels)
    copy.allKeys = this.allKeys
    copy.keyPatterns = [...this.keyPatterns]
    copy.channels = [...this.channels]
    copy.setAllCommands(this.allowsByDefault)
    copy.allCommands = this.allCommands
    for (const command of this.exceptions) copy.exceptions.add(command)
    for (const [command, args] of this.firstArgs) {
      copy.firstArgs.set(command, args)
    }
    copy.commandRules = this.commandRules
    return copy
  }
}

/** The RESTORE payload flag: never set, or one of the two rules. */
export type AclSanitizePayload = 'unset' | 'sanitize' | 'skip'

/** What `ACL SETUSER` can change of a user. */
export type AclUserState = {
  enabled: boolean
  nopass: boolean
  sanitizePayload: AclSanitizePayload
  /** SHA-256 of each password, in hex, oldest first. */
  passwords: readonly string[]
  root: AclSelector
  selectors: readonly AclSelector[]
}

/**
 * A user. The object stays the same for as long as the user exists, so a
 * connection logged in as it sees every later `ACL SETUSER`.
 */
export class AclUser {
  constructor(
    readonly name: string,
    public state: AclUserState,
  ) {}

  /** A copy to change rule by rule: `ACL SETUSER` applies all or nothing. */
  draft(): AclUserState {
    return {
      ...this.state,
      root: this.state.root.clone(),
      selectors: this.state.selectors.map(selector => selector.clone()),
    }
  }

  /** `ACLCheckUserCredentials` (redis@7.2.4:src/acl.c:1412-1446). */
  accepts(password: Buffer): boolean {
    const { enabled, nopass, passwords } = this.state
    return enabled && (nopass || passwords.includes(hashAclPassword(password)))
  }
}

export function hashAclPassword(password: Buffer): string {
  return createHash('sha256').update(password).digest('hex')
}

/** The users of one server: `default`, and those `ACL SETUSER` made. */
export class AclUsers {
  readonly defaultUser: AclUser
  /**
   * `acl-pubsub-default`, managed via CONFIG GET/SET: whether a new user or
   * selector starts with every channel, or with none.
   */
  allChannelsByDefault: boolean
  private readonly users = new Map<string, AclUser>()

  constructor(
    private readonly profile: CompatibilityProfile,
    password: Buffer,
  ) {
    this.allChannelsByDefault = this.startsWithAllChannels
    this.defaultUser = new AclUser(
      DEFAULT_ACL_USER,
      this.defaultUserState(password),
    )
    this.users.set(DEFAULT_ACL_USER, this.defaultUser)
  }

  /**
   * Whether a new connection has to authenticate: the default user has a
   * password, or is off (redis@7.2.4:src/networking.c:110-117).
   */
  get authRequired(): boolean {
    const { enabled, nopass } = this.defaultUser.state
    return !enabled || !nopass
  }

  get(name: string): AclUser | undefined {
    return this.users.get(name)
  }

  /** Every user, sorted by the bytes of its name. */
  list(): AclUser[] {
    return [...this.users.values()].sort((a, b) => (a.name < b.name ? -1 : 1))
  }

  /** The state a user has just after its creation. */
  newUserState(): AclUserState {
    return {
      enabled: false,
      nopass: false,
      sanitizePayload: this.profile.has('acl.default-sanitize-payload')
        ? 'sanitize'
        : 'unset',
      passwords: [],
      root: this.newSelector(),
      selectors: [],
    }
  }

  /** A selector without permissions, but for `acl-pubsub-default`. */
  newSelector(): AclSelector {
    return new AclSelector(this.allChannelsByDefault)
  }

  /** Change the user, or create it. */
  save(name: string, state: AclUserState): void {
    const user = this.users.get(name)
    if (user) {
      user.state = state
      return
    }
    this.users.set(name, new AclUser(name, state))
  }

  /** Forget the user; its connections are the caller's to close. */
  delete(name: string): AclUser | undefined {
    const user = this.users.get(name)
    this.users.delete(name)
    return user
  }

  /**
   * `requirepass` is the default user's only password; an empty one is
   * `nopass` (redis@7.2.4:src/acl.c:3141-3150).
   */
  setDefaultPassword(password: Buffer): void {
    const nopass = password.length === 0
    this.defaultUser.state = {
      ...this.defaultUser.state,
      nopass,
      passwords: nopass ? [] : [hashAclPassword(password)],
    }
  }

  /** Put the default user and the settings back to their state at startup. */
  resetDefaults(password: Buffer): void {
    this.allChannelsByDefault = this.startsWithAllChannels
    this.defaultUser.state = this.defaultUserState(password)
  }

  private get startsWithAllChannels(): boolean {
    return !this.profile.has('acl.default-resetchannels')
  }

  private defaultUserState(password: Buffer): AclUserState {
    const root = this.newSelector()
    root.allKeys = true
    root.allChannels = true
    root.setAllCommands(true)
    const nopass = password.length === 0
    return {
      ...this.newUserState(),
      enabled: true,
      nopass,
      passwords: nopass ? [] : [hashAclPassword(password)],
      root,
    }
  }
}
