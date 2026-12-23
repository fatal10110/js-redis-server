import type { AclLogContext } from '../state/acl-log'
import type { AclDenial } from './acl-check'
import { clientInfoLine } from './client-info'
import type { RedisExecutionContext } from './redis-context'

/** The script that called a refused command. */
export type AclLogScript = {
  /** Whether 6.2 has flagged its script client CLIENT_MULTI for a write. */
  readonly inMulti: boolean
}

/**
 * Record in `ACL LOG` that the connection's user was refused a command, its
 * own or one its `script` called.
 */
export function logAclDenial(
  { user, kind, command, target }: AclDenial,
  ctx: RedisExecutionContext,
  script?: AclLogScript,
): void {
  ctx.server.aclLog.record(
    {
      reason: kind,
      context: logContext(ctx, script),
      object: target ?? Buffer.from(command),
      username: Buffer.from(user, 'latin1'),
      clientInfo: clientInfo(ctx),
    },
    ctx.server.clock.now(),
  )
}

/**
 * Record a failed AUTH or HELLO AUTH; `username` is the one it asked for. The
 * object is the command as the client typed it (`c->argv[0]`).
 */
export function logAuthFailure(
  username: Buffer,
  ctx: RedisExecutionContext,
): void {
  ctx.server.aclLog.record(
    {
      reason: 'auth',
      context: logContext(ctx),
      object: Buffer.from(ctx.rawCommand ?? 'AUTH'),
      username: Buffer.from(username),
      clientInfo: clientInfo(ctx),
    },
    ctx.server.clock.now(),
  )
}

function clientInfo({ session, server }: RedisExecutionContext): string {
  return clientInfoLine(
    session,
    server.profile,
    server.clientTracking,
    server.clock.now(),
  )
}

/**
 * 6.2 says `multi` for a script that EXEC runs, and for any script once it
 * has written: it replicates in a MULTI of its own from there.
 */
function logContext(
  { session, server }: RedisExecutionContext,
  script?: AclLogScript,
): AclLogContext {
  if (script && server.profile.has('acl.log-script-context')) {
    return 'lua'
  }
  const inMulti = session.queuedCommandCount >= 0 || script?.inMulti
  if (script && !inMulti) {
    return 'lua'
  }
  return inMulti ? 'multi' : 'toplevel'
}
