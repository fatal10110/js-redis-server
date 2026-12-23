/**
 * RESP replies as a tree that keeps what the wire said: the type byte of every
 * node and the text as sent (`-0`, `1.0` and `1` stay different), so two
 * replies render alike only when their bytes are the same.
 */
export type Reply = {
  /** The RESP type byte, e.g. `$`, `*`, `>`; `!` followed by a word for a fault. */
  type: string
  /** The text of a scalar, latin1; `null` for a null bulk string or array. */
  text?: string | null
  /** The elements of an aggregate; a map's keys and values alternate. */
  items?: Reply[]
}

/** What a server did instead of replying. */
export function fault(what: 'timeout' | 'closed'): Reply {
  return { type: `!${what}` }
}

export function isFault(reply: Reply): boolean {
  return reply.type.startsWith('!') && reply.text === undefined
}

export function timedOut(replies: readonly Reply[]): boolean {
  return replies.some(({ type }) => type === '!timeout')
}

/** Parses the frame at `index`; `undefined` while it is incomplete. */
export function parseReply(
  buffer: Buffer,
  index = 0,
): { reply: Reply; next: number } | undefined {
  const lineEnd = buffer.indexOf('\r\n', index, 'latin1')
  if (lineEnd < 0) return undefined
  const type = String.fromCharCode(buffer[index])
  const text = buffer.toString('latin1', index + 1, lineEnd)
  const next = lineEnd + 2

  switch (type) {
    case '+':
    case '-':
    case ':':
    case ',':
    case '#':
    case '(':
    case '_':
      return { reply: { type, text }, next }
    case '$':
    case '=':
    case '!': {
      const length = Number(text)
      if (length < 0) return { reply: { type, text: null }, next }
      if (buffer.length < next + length + 2) return undefined
      const body = buffer.toString('latin1', next, next + length)
      return { reply: { type, text: body }, next: next + length + 2 }
    }
    case '*':
    case '~':
    case '>':
    case '%':
    case '|': {
      const count = Number(text)
      if (count < 0) return { reply: { type, text: null }, next }
      const items: Reply[] = []
      let cursor = next
      const total = type === '%' || type === '|' ? count * 2 : count
      for (let i = 0; i < total; i++) {
        const item = parseReply(buffer, cursor)
        if (!item) return undefined
        items.push(item.reply)
        cursor = item.next
      }
      return { reply: { type, items }, next: cursor }
    }
    default:
      throw new Error(
        `not a RESP frame: ${JSON.stringify(buffer.toString('latin1', index, index + 40))}`,
      )
  }
}

/** One line, e.g. `*2[$"a" :1]`. */
export function renderReply(reply: Reply): string {
  if (isFault(reply)) return `(${reply.type.slice(1)})`
  if (reply.items) {
    const count = reply.items.length
    const size = reply.type === '%' || reply.type === '|' ? count / 2 : count
    return `${reply.type}${size}[${reply.items.map(renderReply).join(' ')}]`
  }
  if (reply.text === null || reply.text === undefined) return `${reply.type}-1`
  return '$=!'.includes(reply.type)
    ? `${reply.type}${JSON.stringify(reply.text)}`
    : `${reply.type}${reply.text}`
}
