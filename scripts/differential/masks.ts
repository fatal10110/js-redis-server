import type { Reply } from './reply'

/**
 * Noise: what differs between two servers that behave the same. A mask
 * replaces only that part of a reply, on both sides, and keeps the rest.
 */
export type NoiseMask = {
  what: string
  /** `name` is the command, in uppercase, with a container's subcommand. */
  applies(name: string, args: readonly string[]): boolean
  apply(reply: Reply): Reply
}

const token = (text: string): Reply => ({ type: '!', text })

/** Rebuilds `reply` with `change` applied to every node, children first. */
function mapNodes(reply: Reply, change: (node: Reply) => Reply): Reply {
  return change(
    reply.items
      ? { ...reply, items: reply.items.map(item => mapNodes(item, change)) }
      : reply,
  )
}

function sorted(reply: Reply): Reply {
  if (!reply.items) return reply
  const byText = (a: Reply, b: Reply) =>
    (a.text ?? '') < (b.text ?? '') ? -1 : 1
  return { ...reply, items: [...reply.items].sort(byText) }
}

/** Replaces the value after each of `names` in a map or a flat pair list. */
function maskFields(reply: Reply, names: readonly string[]): Reply {
  return mapNodes(reply, node =>
    node.items
      ? {
          ...node,
          items: node.items.map((item, i) =>
            i % 2 === 1 && names.includes(node.items![i - 1].text ?? '')
              ? token(`<${node.items![i - 1].text}>`)
              : item,
          ),
        }
      : node,
  )
}

const among =
  (...names: string[]) =>
  (name: string) =>
    names.includes(name)

export const NOISE_MASKS: readonly NoiseMask[] = [
  {
    what: 'order of a set or of the keyspace',
    applies: among(
      'SMEMBERS',
      'SINTER',
      'SUNION',
      'SDIFF',
      'KEYS',
      'PUBSUB CHANNELS',
      'PUBSUB SHARDCHANNELS',
    ),
    apply: sorted,
  },
  {
    what: 'order of a scan',
    applies: among('SCAN', 'SSCAN'),
    apply: reply =>
      reply.items?.length === 2
        ? { ...reply, items: [reply.items[0], sorted(reply.items[1])] }
        : reply,
  },
  {
    what: 'random elements',
    applies: among(
      'SRANDMEMBER',
      'HRANDFIELD',
      'ZRANDMEMBER',
      'SPOP',
      'RANDOMKEY',
    ),
    apply: reply =>
      mapNodes(reply, node =>
        ('$,'.includes(node.type) || node.type === '+') && node.text !== null
          ? token('<random>')
          : node,
      ),
  },
  {
    // The modules of Redis 8 are not planned (#654).
    what: 'connection id and loaded modules',
    applies: among('HELLO'),
    apply: reply => maskFields(reply, ['id', 'modules']),
  },
  {
    what: 'connection id',
    applies: among('CLIENT ID'),
    apply: reply => (reply.type === ':' ? token('<id>') : reply),
  },
  {
    what: 'ids, addresses, ages and buffer sizes of connections',
    applies: among('CLIENT LIST', 'CLIENT INFO'),
    apply: reply =>
      mapNodes(reply, node =>
        node.text
          ? {
              ...node,
              text: node.text.replace(
                /\b(id|addr|laddr|fd|age|idle|qbuf|qbuf-free|argv-mem|multi-mem|rbs|rbp|obl|oll|omem|tot-mem|events|tot-net-in|tot-net-out|tot-cmds|redir)=\S*/g,
                '$1=*',
              ),
            }
          : node,
      ),
  },
  {
    // Each side is asked at its own moment: whole seconds, half up.
    what: 'milliseconds left',
    applies: among('PTTL', 'HPTTL'),
    apply: reply =>
      mapNodes(reply, node =>
        node.type === ':' && Number(node.text) > 0
          ? token(`<${Math.round(Number(node.text) / 1000)}s>`)
          : node,
      ),
  },
  {
    what: 'idle times of consumers',
    applies: among('XINFO CONSUMERS', 'XINFO STREAM'),
    apply: reply => maskFields(reply, ['idle', 'inactive']),
  },
  {
    what: 'idle times of pending entries',
    applies: (name, args) => name === 'XPENDING' && args.length > 3,
    apply: reply =>
      mapNodes(reply, node =>
        node.items?.length === 4 && node.items[2].type === ':'
          ? {
              ...node,
              items: node.items.map((item, i) =>
                i === 2 ? token('<idle>') : item,
              ),
            }
          : node,
      ),
  },
  {
    what: 'the clock',
    applies: among('TIME'),
    apply: reply =>
      mapNodes(reply, node => (node.text ? token('<now>') : node)),
  },
]

/** More than the TTLs the cases set, and less than a day. */
const NEAR_NOW_MS = 3 * 3_600_000

/**
 * The current time wherever it shows: the deadline of a relative TTL, an ID
 * `XADD *` made.
 */
function maskNow(reply: Reply): Reply {
  return mapNodes(reply, node => {
    const id = node.type === '$' && /^(\d{13})(-\d+)$/.exec(node.text ?? '')
    if (id && Math.abs(Number(id[1]) - Date.now()) < NEAR_NOW_MS) {
      return token(`<now-ms>${id[2]}`)
    }
    if (node.type !== ':') return node
    const value = Number(node.text)
    const now = Date.now()
    if (Math.abs(value - now) < NEAR_NOW_MS) return token('<now-ms>')
    if (Math.abs(value - now / 1000) < NEAR_NOW_MS / 1000) return token('<now>')
    return node
  })
}

const CONTAINERS = new Set([
  'ACL',
  'CLIENT',
  'CLUSTER',
  'COMMAND',
  'CONFIG',
  'FUNCTION',
  'LATENCY',
  'MEMORY',
  'OBJECT',
  'PUBSUB',
  'SCRIPT',
  'SLOWLOG',
  'XGROUP',
  'XINFO',
])

/** `XINFO STREAM` for a container, `SET` for the rest; always uppercase. */
export function commandName(args: readonly string[]): string {
  const name = args[0]?.toUpperCase() ?? ''
  return CONTAINERS.has(name) && args.length > 1
    ? `${name} ${args[1].toUpperCase()}`
    : name
}

/** The command a script passes on: `EVAL <script> 0 <command...>`. */
export function effectiveArgs(args: readonly string[]): readonly string[] {
  return /^eval(_ro)?$/i.test(args[0] ?? '') && args.length > 3
    ? args.slice(3)
    : args
}

/** `reply` to `args` without its noise. */
export function maskNoise(args: readonly string[], reply: Reply): Reply {
  const inner = effectiveArgs(args)
  const name = commandName(inner)
  return NOISE_MASKS.filter(mask => mask.applies(name, inner)).reduce(
    (masked, mask) => mask.apply(masked),
    maskNow(reply),
  )
}
