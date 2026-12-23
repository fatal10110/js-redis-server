/** One keyspace event of a rendered list of them. */
export type KeyEvent = { name: string; key: string; frame: string }

/** The `pmessage` frames `renderReply` made one line of. */
export function eventsIn(rendered: string): KeyEvent[] {
  if (!rendered) return []
  return rendered.split(/(?<=\]) (?=\*4\[\$"pmessage")/).map(frame => {
    const [, name, key] =
      /:([\w-]+)" \$("(?:[^"\\]|\\.)*")\]$/.exec(frame) ?? []
    // Anything else, a fault for example, has no name and so stays as it is.
    return { frame, name: name ?? '', key: key ? JSON.parse(key) : '' }
  })
}

export function sameEvents(
  a: readonly KeyEvent[],
  b: readonly KeyEvent[],
): boolean {
  return a.length === b.length && a.every((it, i) => it.frame === b[i].frame)
}
