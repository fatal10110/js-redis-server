/**
 * Regenerates `tests/fixtures/command-info-redis-8.0.json`: the arity and
 * legacy first/last/step key positions real Redis 8.0 reports in
 * `COMMAND INFO` for every command and subcommand the mock registers at its
 * default (`redis-8.0`) profile (#370).
 *
 * Only `COMMAND INFO` is sent, so any Redis 8.0 server will do, e.g.
 *
 *   docker run -d --rm --name cmdinfo-80 -p 47480:6379 redis:8.0
 *   node --import tsx scripts/capture-command-info-fixture.ts 47480
 *
 * Subcommands the profile's gates hide (e.g. SCRIPT SHOW, Valkey only) are not
 * asked for. The script fails, writing nothing, if the server does not know any
 * other command the mock registers.
 */
import { writeFileSync } from 'node:fs'
import { resolve } from 'node:path'
import Redis from 'ioredis'
import { containerSubcommandExists } from '../src/core/compatibility/subcommand-gates'
import {
  createRedisCommandExecutor,
  resolveCompatibilityProfile,
} from '../src/internal'

export type CommandInfoReply = [string, number, unknown, number, number, number]

const PROFILE = 'redis-8.0'

const OUTPUT = resolve(
  __dirname,
  '../tests/fixtures/command-info-redis-8.0.json',
)

/** Every command and subcommand name to ask the server for. */
export function commandInfoNames(): string[] {
  const profile = resolveCompatibilityProfile(PROFILE)
  const executor = createRedisCommandExecutor({ compatibility: profile })
  const names: string[] = []
  for (const definition of executor.getCommandDefinitions()) {
    names.push(definition.name)
    for (const { name } of definition.introspection?.subcommands ?? []) {
      // `false` is a gated-off entry; `undefined` an unmodelled container.
      if (
        name &&
        containerSubcommandExists(
          definition.name,
          name.slice(definition.name.length + 1),
          profile,
        ) !== false
      ) {
        names.push(name)
      }
    }
  }
  return names
}

/** The fixture's text, from the `COMMAND INFO` reply to `names`. */
export function renderFixture(
  names: string[],
  infos: (CommandInfoReply | null)[],
): string {
  const entries: string[] = []
  for (const [i, name] of [...names.entries()].sort(([, a], [, b]) =>
    a.localeCompare(b),
  )) {
    const info = infos[i]
    if (!info) {
      throw new Error(`the server does not know ${name}`)
    }

    const layout = [info[1], info[3], info[4], info[5]]
    // The server's own spelling: a module's command is VADD, not vadd.
    entries.push(`  ${JSON.stringify(info[0])}: [${layout.join(', ')}]`)
  }

  return `{\n${entries.join(',\n')}\n}\n`
}

async function main(): Promise<void> {
  const port = Number(process.argv[2])
  if (!Number.isInteger(port)) {
    console.error('usage: capture-command-info-fixture.ts <port>')
    process.exit(1)
  }

  const names = commandInfoNames()
  const redis = new Redis({ port })
  try {
    const infos = (await redis.command(
      'INFO',
      ...names,
    )) as (CommandInfoReply | null)[]
    writeFileSync(OUTPUT, renderFixture(names, infos))
    console.log(`wrote ${names.length} commands to ${OUTPUT}`)
  } finally {
    redis.disconnect()
  }
}

if (require.main === module) {
  main().catch(err => {
    console.error(err)
    process.exit(1)
  })
}
