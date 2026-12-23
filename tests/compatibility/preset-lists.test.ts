import { describe, test } from 'node:test'
import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import path from 'node:path'

import { createRedisCommandExecutor } from '../../src/commands'
import { ClientSession } from '../../src/core/client-session'
import { resolveCompatibilityProfile } from '../../src/core/compatibility'
import { COMPATIBILITY_PRESET_NAMES } from '../../src/core/compatibility/profile'
import { RedisServerState } from '../../src/state'

// Lists of the presets that cannot import COMPATIBILITY_PRESET_NAMES, or do
// not: adding a preset fails here until each of them has it.

const presets = [...COMPATIBILITY_PRESET_NAMES]

function read(file: string): string {
  return readFileSync(path.join(__dirname, '..', '..', file), 'utf8')
}

function matches(text: string, pattern: RegExp): string[] {
  return [...text.matchAll(pattern)].map(match => match.slice(1).join(' '))
}

const pinned = presets.map(name => {
  const { flavor, version } = resolveCompatibilityProfile(name)
  return { name, flavor, version }
})

describe('profile lists', () => {
  test('both mock integration scripts loop every preset', () => {
    const { scripts } = JSON.parse(read('package.json'))
    for (const script of ['compatibility', 'profiles']) {
      const loop = /for profile in ([^;]+);/.exec(
        scripts[`test:integration:${script}:mock`],
      )
      assert.deepStrictEqual(loop?.[1].split(' '), presets, script)
    }
  })

  test('CI runs a real server of every preset at its pinned version', () => {
    assert.deepStrictEqual(
      matches(
        read('.github/workflows/ci.yml'),
        /- profile: (\S+)\n\s+image: \S+:(\S+)\n/g,
      ),
      pinned.map(({ name, version }) => `${name} ${version}`),
    )
  })

  test('the differential CI job runs every preset', () => {
    const job = /^ {2}differential:\n([\s\S]*?)\n {4}steps:/m.exec(
      read('.github/workflows/ci.yml'),
    )?.[1]
    assert.deepStrictEqual(matches(job ?? '', /^ {10}- (\S+)$/gm), presets)
  })

  test('the probe tool pins every preset at its version', () => {
    const table = /^PROFILES = \{\n([\s\S]*?)^\}/m.exec(
      read('scripts/agent-tools/probe.py'),
    )?.[1]
    assert.deepStrictEqual(
      matches(table ?? '', /"([^"]+)": \("[^"]+", "([^"]+)"\)/g),
      pinned.map(({ name, version }) => `${name} ${version}`),
    )
  })

  test('the integration helpers name every preset', () => {
    const union = /type ProfileName =([\s\S]*?)\n\n/.exec(
      read('tests-integration/utils.ts'),
    )?.[1]
    assert.deepStrictEqual(matches(union ?? '', /'([^']+)'/g), presets)
  })

  test('the command table and docs generators cover every preset', () => {
    for (const script of ['capture-command-table', 'generate-command-docs']) {
      const list = /^const PRESETS[\s\S]*?^\]/m.exec(
        read(`scripts/${script}.ts`),
      )?.[0]
      assert.deepStrictEqual(
        matches(list ?? '', /preset: '([^']+)'/g).sort(),
        // Redis 6.2 has no COMMAND DOCS to generate.
        pinned
          .filter(
            ({ name }) =>
              script === 'capture-command-table' ||
              resolveCompatibilityProfile(name).has('command.docs'),
          )
          .map(({ name }) => name)
          .sort(),
        script,
      )
    }
  })

  test('the user docs list every preset', () => {
    for (const file of ['docs/API.md', 'docs/TESTING.md']) {
      const sentence = /Supported presets(?: are|:)([\s\S]*?)\. /.exec(
        read(file).replaceAll(/\.(\n)/g, '. '),
      )?.[1]
      assert.deepStrictEqual(
        matches(sentence ?? '', /`([^`]+)`/g),
        presets,
        file,
      )
    }
  })

  test('INFO reports the pinned version of every preset', async () => {
    for (const { name, flavor, version } of pinned) {
      const server = new RedisServerState({ compatibility: name })
      const session = new ClientSession({
        server,
        executor: createRedisCommandExecutor({ compatibility: server.profile }),
      })
      const result = await session.execute('info', [Buffer.from('server')])
      assert.ok(result && 'value' in result && result.value.kind === 'verbatim')
      const info = String(result.value.value)
      const field = flavor === 'valkey' ? 'valkey_version' : 'redis_version'
      assert.ok(info.includes(`\r\n${field}:${version}\r\n`), name)
    }
  })
})
