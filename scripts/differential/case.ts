export type Step = {
  /** The connection that sends it, 0 by default; opened on first use. */
  conn?: number
  args: string[]
  /**
   * The command blocks: its reply is read at the end of the case, or after a
   * later step on the same connection.
   */
  blocks?: boolean
}

export type Case = {
  name: string
  /** The protocol every connection of the case speaks. */
  resp: 2 | 3
  /** Compare the keyspace events of every step as well. */
  events?: boolean
  steps: Step[]
}
