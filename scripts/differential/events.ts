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

/**
 * Whether `longer` is `shorter` and at least one event `name` more, at most
 * one for each time its key is in `keys`.
 */
export function onlyAdds(
  longer: readonly KeyEvent[],
  shorter: readonly KeyEvent[],
  name: string,
  keys: readonly string[],
): boolean {
  const left = [...keys]
  let at = 0
  for (const event of longer) {
    if (event.frame === shorter[at]?.frame) {
      at++
      continue
    }
    const allowed = event.name === name ? left.indexOf(event.key) : -1
    if (allowed < 0) return false
    left.splice(allowed, 1)
  }
  return at === shorter.length && left.length < keys.length
}
