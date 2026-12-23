/**
 * node-redis' scan iterators: `scan` from `start` until the cursor is back at
 * `0`, yielding the whole batch of each reply, an empty one included.
 */
export async function* scanPages<Reply extends { cursor: string }, Page>(
  start: string | undefined,
  scan: (cursor: string) => Promise<Reply>,
  page: (reply: Reply) => Page,
): AsyncGenerator<Page, void, undefined> {
  let cursor = start ?? '0'
  do {
    const reply = await scan(cursor)
    cursor = reply.cursor
    yield page(reply)
    // A `Buffer` under a type mapping of blob strings.
  } while (cursor.toString() !== '0')
}
