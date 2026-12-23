/**
 * Sends the same commands to a real server and to the mock, and prints the
 * replies that differ (#726). See docs/TEST-INTEGRATION.md.
 *
 *   docker run -d --rm --name differential -p 6399:6379 redis:7.2.4
 *   npm run test:differential -- --profile redis-7.2 --port 6399
 *
 * The server must be one of its own: every case empties it (FLUSHALL,
 * FUNCTION FLUSH) and sets its configuration.
 *
 *   --seed <n>     draw other cases (default 726, what CI runs)
 *   --cases <n>    how many to generate (default 1000)
 *   --only <text>  only the cases whose name contains the text
 *   --image <profile>  print the profile's docker image and exit
 */
import { setTimeout as sleep } from 'node:timers/promises'
import { parseArgs } from 'node:util'
import {
  resolveCompatibilityProfile,
  type CompatibilityProfile,
  type CompatibilitySpec,
} from '../../src/core/compatibility'
import { createRedisServer } from '../../src/mock'
import type { Case } from './case'
import { DiffConnection } from './connection'
import { generateCase, templates } from './generate'
import { keyspaceEventCases } from './keyspace-events'
import {
  knownFor,
  type Difference,
  type KnownDifference,
} from './known-differences'
import { DifferentialRunner } from './runner'
import { scenarios } from './scenarios'

const MAX_PRINTED = 60

export function dockerImage({ flavor, version }: CompatibilityProfile): string {
  return `${flavor === 'valkey' ? 'valkey/valkey' : 'redis'}:${version}`
}

export function allCases(
  profile: CompatibilityProfile,
  seed: number,
  generated: number,
): Case[] {
  const grammar = templates(profile)
  return [
    ...scenarios(profile),
    ...keyspaceEventCases(profile),
    ...Array.from({ length: generated }, (_, index) =>
      generateCase(profile, seed, index, grammar),
    ),
  ]
}

/** Waits for the server and checks it is the version the profile pins. */
async function checkServer(
  port: number,
  profile: CompatibilityProfile,
): Promise<void> {
  const deadline = Date.now() + 60_000
  let info = ''
  while (!info) {
    try {
      const connection = await DiffConnection.connect(port)
      const reply = await connection.call('INFO', 'server')
      connection.close()
      if (reply.type === '$') info = reply.text ?? ''
    } catch (error) {
      if (Date.now() > deadline) throw error
    }
    if (!info) {
      if (Date.now() > deadline) throw new Error(`no server on port ${port}`)
      await sleep(500)
    }
  }
  const field = profile.flavor === 'valkey' ? 'valkey_version' : 'redis_version'
  if (!info.includes(`\r\n${field}:${profile.version}\r\n`)) {
    throw new Error(
      `the server on port ${port} is not ${dockerImage(profile)}: ` +
        /(valkey|redis)_version:\S+/.exec(info)?.[0],
    )
  }
}

function printDifference(testCase: Case, difference: Difference): void {
  console.log(`\n--- ${testCase.name}, RESP${testCase.resp}`)
  for (const [at, { conn = 0, args }] of testCase.steps.entries()) {
    if (at > difference.step) break
    console.log(`  ${conn}> ${args.map(arg => JSON.stringify(arg)).join(' ')}`)
  }
  const { database } = difference
  console.log(
    `  differs${database ? ` in database ${database}` : ''}${difference.events ? ' in its events' : ''}: ${difference.args.map(arg => JSON.stringify(arg)).join(' ')}`,
  )
  console.log(`  real: ${difference.real}`)
  console.log(`  mock: ${difference.mock}`)
  if (difference.real === difference.mock) {
    console.log('  neither server answered: nothing after this is compared')
  }
}

async function main(): Promise<number> {
  const { values } = parseArgs({
    options: {
      profile: { type: 'string' },
      port: { type: 'string' },
      seed: { type: 'string', default: '726' },
      cases: { type: 'string', default: '1000' },
      only: { type: 'string' },
      image: { type: 'string' },
    },
  })
  if (values.image) {
    console.log(
      dockerImage(
        resolveCompatibilityProfile(values.image as CompatibilitySpec),
      ),
    )
    return 0
  }
  if (!values.profile || !values.port) {
    throw new Error(
      'usage: --profile <preset> --port <port of its real server>',
    )
  }
  const profile = resolveCompatibilityProfile(
    values.profile as CompatibilitySpec,
  )
  const port = Number(values.port)
  await checkServer(port, profile)

  const server = await createRedisServer({
    compatibility: values.profile as CompatibilitySpec,
  })
  const runner = await DifferentialRunner.create(profile, {
    real: port,
    mock: server.port,
  })
  const cases = allCases(profile, Number(values.seed), Number(values.cases))
  const selected = cases.filter(({ name }) => name.includes(values.only ?? ''))
  const seen = new Map<KnownDifference, number>()
  let found = 0
  try {
    for (const testCase of selected) {
      const { differences, known } = await runner.run(testCase)
      for (const { known: entry } of known) {
        seen.set(entry, (seen.get(entry) ?? 0) + 1)
      }
      for (const difference of differences) {
        if (++found <= MAX_PRINTED) printDifference(testCase, difference)
      }
    }
  } finally {
    runner.close()
    await server.close()
  }

  for (const [{ issue, what }, count] of seen) {
    console.log(`known: #${issue} ${what} (${count}x)`)
  }
  // Only the cases CI runs are sure to show every known difference.
  const complete =
    !values.only && values.seed === '726' && values.cases === '1000'
  const fixed = complete ? knownFor(profile).filter(it => !seen.has(it)) : []
  for (const { issue, what } of fixed) {
    console.log(
      `no case shows #${issue} (${what}) any more: remove it for ` +
        `${values.profile} from known-differences.ts`,
    )
  }
  console.log(
    `${values.profile}, seed ${values.seed}: ${selected.length} cases, ` +
      `${runner.commands} commands, ${found} unexpected differences`,
  )
  return found + fixed.length > 0 ? 1 : 0
}

if (require.main === module) {
  main().then(
    code => process.exit(code),
    error => {
      console.error(error)
      process.exit(2)
    },
  )
}
