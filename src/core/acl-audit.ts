import type { AclLogContext } from '../state/acl-log'
import type { AclDenial } from './acl-check'
import { clientInfoLine } from './client-info'
import type { RedisExecutionContext } from './redis-context'

/**
 * Record in `ACL LOG` that the connection's user was refused a command, its
 * own or (`inScript`) one its script called.
 */
export function logAclDenial(
  { user, kind, command, target }: AclDenial,
  ctx: RedisExecutionContext,
  inScript = false,
): void {
  ctx.server.aclLog.record({
    reason: kind,
    context: logContext(ctx, inScript),
    object: target ?? Buffer.from(command),
    username: Buffer.from(user, 'latin1'),
    clientInfo: clientInfo(ctx),
  })
}

/**
 * Record a failed AUTH or HELLO AUTH; `username` is the one it asked for. The
 * object is the command as the client typed it (`c->argv[0]`).
 */
export function logAuthFailure(
  username: Buffer,
  ctx: RedisExecutionContext,
): void {
  ctx.server.aclLog.record({
    reason: 'auth',
    context: logContext(ctx, false),
    object: Buffer.from(ctx.rawCommand ?? 'AUTH'),
    username: Buffer.from(username),
    clientInfo: clientInfo(ctx),
  })
}

function clientInfo({ session, server }: RedisExecutionContext): string {
  return clientInfoLine(session, server.profile, server.clientTracking)
}

/** 6.2 says `multi` for a script that EXEC runs too. */
function logContext(
  { session, server }: RedisExecutionContext,
  inScript: boolean,
): AclLogContext {
  const inMulti = session.queuedCommandCount >= 0
  if (inScript && (!inMulti || server.profile.has('acl.log-script-context'))) {
    return 'lua'
  }
  return inMulti ? 'multi' : 'toplevel'
}
