/**
 * Regenerates `src/core/compatibility/command-docs-data.ts`: what `COMMAND
 * DOCS` answers for every command and subcommand of a real server, read from
 * the `src/commands/*.json` files the server generates its own command table
 * from (#520).
 *
 * It needs the source tree of one server per preset profile, each given as
 * `<preset>=<directory>`:
 *
 *   get() { mkdir -p "$2" && curl -sSfL "https://codeload.github.com/$1" |
 *     tar xz -C "$2" --strip-components=1 --wildcards '*\/src/commands/*.json'; }
 *   get redis/redis/tar.gz/refs/tags/7.0.15 /tmp/docs/redis-7.0
 *   get redis/redis/tar.gz/refs/tags/7.2.4 /tmp/docs/redis-7.2
 *   get redis/redis/tar.gz/refs/tags/7.4.4 /tmp/docs/redis-7.4
 *   get redis/redis/tar.gz/refs/tags/8.0.0 /tmp/docs/redis-8.0
 *   get valkey-io/valkey/tar.gz/refs/tags/8.0.0 /tmp/docs/valkey-8.0
 *   get valkey-io/valkey/tar.gz/refs/tags/9.0.0 /tmp/docs/valkey-9.0
 *   node --import tsx scripts/generate-command-docs.ts \
 *     redis-7.0=/tmp/docs/redis-7.0 redis-7.2=/tmp/docs/redis-7.2 \
 *     redis-7.4=/tmp/docs/redis-7.4 redis-8.0=/tmp/docs/redis-8.0 \
 *     valkey-8.0=/tmp/docs/valkey-8.0 valkey-9.0=/tmp/docs/valkey-9.0
 *
 * Use exactly these versions: they are the presets' own, and
 * tests-integration/compatibility/command-docs-gates.test.ts compares the
 * result with a live server of each. Redis 6.2 has neither the files nor
 * `COMMAND DOCS`. Every command of the server is written out, whether or not
 * this server registers it, so a new command finds its documentation here.
 * The fields are read as utils/generate-command-code.py does. Redis 7.2 is
 * written in full; every other version as the entries and fields that differ
 * from the version it is derived from (see `SOURCES` in command-docs.ts).
 */
import { execFileSync } from 'node:child_process'
import { readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import type {
  CommandDocumentation,
  CommandDocumentationArgument,
} from '../src/core/command-definition'
import type { CommandDocsChange } from '../src/core/compatibility/command-docs'

const OUTPUT = resolve(
  __dirname,
  '../src/core/compatibility/command-docs-data.ts',
)

// Each preset, the version it is read from, the constant it is written as and
// the preset it is a delta against (none for the base). Keep in step with
// `SOURCES` in command-docs.ts.
const PRESETS: Array<{
  preset: string
  version: string
  constant: string
  parent?: string
}> = [
  { preset: 'redis-7.2', version: 'redis 7.2.4', constant: 'REDIS_72' },
  {
    preset: 'redis-7.0',
    version: 'redis 7.0.15',
    constant: 'REDIS_70',
    parent: 'redis-7.2',
  },
  {
    preset: 'redis-7.4',
    version: 'redis 7.4.4',
    constant: 'REDIS_74',
    parent: 'redis-7.2',
  },
  {
    preset: 'redis-8.0',
    version: 'redis 8.0.0',
    constant: 'REDIS_80',
    parent: 'redis-7.4',
  },
  {
    preset: 'valkey-8.0',
    version: 'valkey 8.0.0',
    constant: 'VALKEY_80',
    parent: 'redis-7.2',
  },
  {
    preset: 'valkey-9.0',
    version: 'valkey 9.0.0',
    constant: 'VALKEY_90',
    parent: 'valkey-8.0',
  },
]

type JsonArgument = {
  name: string
  type: string
  display?: string
  key_spec_index?: number
  token?: string
  summary?: string
  since?: string
  deprecated_since?: string
  optional?: boolean
  multiple?: boolean
  multiple_token?: boolean
  arguments?: JsonArgument[]
}

type JsonCommand = {
  summary: string
  since: string
  group: string
  complexity?: string
  container?: string
  doc_flags?: string[]
  deprecated_since?: string
  replaced_by?: string
  history?: [string, string][]
  arguments?: JsonArgument[]
}

type Docs = Map<string, CommandDocumentation>

// The order the server replies them in (addReplyDocFlagsForCommand,
// addReplyFlagsForArg).
const DOC_FLAGS = ['deprecated', 'syscmd']
const ARGUMENT_FLAGS = ['optional', 'multiple', 'multiple_token'] as const

/** `value` without the fields that are undefined or an empty list. */
function present<T extends object>(value: T): T {
  return Object.fromEntries(
    Object.entries(value).filter(
      ([, field]) =>
        field !== undefined && !(Array.isArray(field) && field.length === 0),
    ),
  ) as T
}

function argument(json: JsonArgument): CommandDocumentationArgument {
  const name = json.name.toLowerCase()
  const display = json.display?.toLowerCase()
  return present({
    name,
    type: json.type,
    // COMMAND DOCS falls back to the name.
    displayText: display === name ? undefined : display,
    keySpecIndex: json.key_spec_index,
    // Pasted into a C string literal unescaped, so MIGRATE's `""` is empty.
    token: json.token?.toUpperCase().replaceAll('"', ''),
    summary: json.summary,
    since: json.since,
    deprecatedSince: json.deprecated_since,
    flags: ARGUMENT_FLAGS.filter(flag => json[flag]),
    arguments: json.arguments?.map(argument),
  })
}

function documentation(json: JsonCommand): CommandDocumentation {
  const docFlags = (json.doc_flags ?? []).map(flag => flag.toLowerCase())
  const unknown = docFlags.filter(flag => !DOC_FLAGS.includes(flag))
  if (unknown.length > 0) {
    throw new Error(`unexpected doc_flags ${unknown.join(' ')}`)
  }
  return present({
    summary: json.summary,
    since: json.since,
    // COMMAND_GROUP_STR in server.c: `sorted_set` is replied as `sorted-set`.
    group: json.group.replaceAll('_', '-'),
    complexity: json.complexity,
    docFlags: DOC_FLAGS.filter(flag => docFlags.includes(flag)),
    deprecatedSince: json.deprecated_since,
    replacedBy: json.replaced_by,
    history: json.history,
    arguments: json.arguments?.map(argument),
  })
}

function read(directory: string): Docs {
  const commands = join(directory, 'src/commands')
  const docs: Docs = new Map()
  for (const file of readdirSync(commands)) {
    if (!file.endsWith('.json')) {
      continue
    }
    const content = JSON.parse(
      readFileSync(join(commands, file), 'utf8'),
    ) as Record<string, JsonCommand>
    for (const [name, json] of Object.entries(content)) {
      // Only a server started as a sentinel has these.
      if (json.group === 'sentinel') {
        continue
      }
      const fullName = json.container ? `${json.container}|${name}` : name
      docs.set(fullName.toLowerCase(), documentation(json))
    }
  }
  return docs
}

function change(
  child: CommandDocumentation,
  parent: CommandDocumentation,
): CommandDocsChange | undefined {
  const fields = new Set([
    ...Object.keys(child),
    ...Object.keys(parent),
  ]) as Set<keyof CommandDocumentation>
  const changed: Record<string, unknown> = {}
  for (const field of fields) {
    if (JSON.stringify(child[field]) !== JSON.stringify(parent[field])) {
      changed[field] = child[field] ?? null
    }
  }
  return Object.keys(changed).length > 0 ? changed : undefined
}

function delta(docs: Docs, parent: Docs): Map<string, unknown> {
  const out = new Map<string, unknown>()
  for (const name of new Set([...parent.keys(), ...docs.keys()])) {
    const child = docs.get(name)
    const base = parent.get(name)
    const value = !child ? null : base ? change(child, base) : child
    if (value !== undefined) {
      out.set(name, value)
    }
  }
  return out
}

function literal(entries: Map<string, unknown>): string {
  const lines = [...entries]
    .sort(([a], [b]) => (a < b ? -1 : 1))
    .map(
      ([name, value]) => `  ${JSON.stringify(name)}: ${JSON.stringify(value)},`,
    )
  return `{\n${lines.join('\n')}\n}`
}

function main(): void {
  const directories = new Map(
    process.argv.slice(2).map(arg => arg.split('=', 2) as [string, string]),
  )
  if (PRESETS.some(({ preset }) => !directories.has(preset))) {
    console.error(
      `usage: generate-command-docs.ts ${PRESETS.map(({ preset }) => `${preset}=<source directory>`).join(' ')}`,
    )
    process.exit(1)
  }

  const versions = PRESETS.map(({ version }) => version).join(', ')
  const out: string[] = [
    `// Generated by scripts/generate-command-docs.ts from src/commands/*.json of ${versions}. Do not edit by hand.`,
    '// The texts are those of the servers: Redis up to 7.2, Copyright (c) 2006-2020, Salvatore Sanfilippo, and Valkey,',
    '// Copyright (c) 2024-present, Valkey contributors, both under the BSD 3-Clause License; REDIS_74 and REDIS_80 hold',
    '// what Redis 7.4 (RSALv2 / SSPLv1) and 8.0 (RSALv2 / SSPLv1 / AGPLv3) changed or added. See',
    '// THIRD_PARTY_NOTICES.md for the BSD texts and the license of each source.',
    "import type { CommandDocumentation } from '../command-definition'",
    "import type { CommandDocsDelta } from './command-docs'",
    '',
  ]
  const tables = new Map<string, Docs>()
  for (const { preset, constant, parent } of PRESETS) {
    const docs = read(directories.get(preset) as string)
    tables.set(preset, docs)
    out.push(
      parent
        ? `export const ${constant}: CommandDocsDelta = ${literal(delta(docs, tables.get(parent) as Docs))}`
        : `export const ${constant}: Readonly<Record<string, CommandDocumentation>> = ${literal(docs)}`,
      '',
    )
  }

  writeFileSync(OUTPUT, out.join('\n'))
  execFileSync('npx', ['prettier', '--write', OUTPUT], { stdio: 'inherit' })
  console.log(`wrote ${OUTPUT}`)
}

main()
