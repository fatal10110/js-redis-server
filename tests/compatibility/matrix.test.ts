import { describe, test } from 'node:test'
import assert from 'node:assert'
import { readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'

import {
  createRedisCommandRegistry,
  redisCommandDefinitions,
} from '../../src/commands'
import { standaloneClusterCommands } from '../../src/commands/cluster'
import {
  FEATURE_GATES,
  gateSatisfied,
  resolveCompatibilityProfile,
} from '../../src/core/compatibility'
import { COMPATIBILITY_PRESET_NAMES } from '../../src/core/compatibility/profile'
import { versionedContainerSubcommands } from '../../src/core/compatibility/subcommand-gates'

// docs/COMPATIBILITY-MATRIX.md is checked against the code. After changing a
// gate, a gated command or the preset list, rewrite its tables with
//   UPDATE_MATRIX=1 node --import tsx --test tests/compatibility/matrix.test.ts
// then put the implementation issue in the Issue cell of each new row.

const MATRIX = path.join(__dirname, '..', '..', 'docs/COMPATIBILITY-MATRIX.md')
const NOT_MODELLED = '## Not modelled'
const ISSUES = 'https://github.com/fatal10110/js-redis-server/issues/'

const presets = COMPATIBILITY_PRESET_NAMES
const profiles = presets.map(name => resolveCompatibilityProfile(name))

interface Section {
  title: string
  label: string
  /** Row name to one availability flag per preset. */
  rows: Map<string, boolean[]>
}

function sections(): Section[] {
  const registries = profiles.map(profile =>
    createRedisCommandRegistry([], profile),
  )
  const commands = [
    ...redisCommandDefinitions,
    ...standaloneClusterCommands,
  ].map(definition => [
    definition.name,
    registries.map(registry => registry.get(definition.name) !== undefined),
    definition.since ?? definition.until,
  ]) as Array<[string, boolean[], unknown]>

  const rows = (entries: Array<[string, boolean[]]>) =>
    new Map(entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))

  return [
    {
      title: '## Root commands',
      label: 'Command',
      // A command with a gate, or missing from a preset for any other reason.
      rows: rows(
        commands
          .filter(([, has, gate]) => gate !== undefined || has.includes(false))
          .map(([name, has]) => [name, has]),
      ),
    },
    {
      title: '## Container subcommands',
      label: 'Subcommand',
      rows: rows(
        versionedContainerSubcommands().map(([container, name, gate]) => [
          `${container} ${name}`,
          profiles.map(profile => gateSatisfied(gate, profile)),
        ]),
      ),
    },
    {
      title: '## Behavior gates',
      label: 'Feature id',
      rows: rows(
        Object.keys(FEATURE_GATES).map(id => [
          id,
          profiles.map(profile =>
            profile.has(id as keyof typeof FEATURE_GATES),
          ),
        ]),
      ),
    },
  ]
}

/** The cells of every table row of a markdown text, header rows included. */
function tableRows(text: string): string[][] {
  return text
    .split('\n')
    .filter(line => line.startsWith('|') && !/^\|[\s:|-]+$/.test(line))
    .map(line =>
      line
        .slice(1, -1)
        .split('|')
        .map(cell => cell.trim()),
    )
}

function sectionText(text: string, title: string): string {
  const start = text.indexOf(`\n${title}\n`)
  assert.ok(start >= 0, `${title} is missing`)
  const end = text.indexOf('\n## ', start + 1)
  return text.slice(start, end < 0 ? undefined : end)
}

function issueCells(text: string): Map<string, string> {
  return new Map(tableRows(text).map(row => [row[0], row[row.length - 1]]))
}

function expectedRows(
  section: Section,
  issues: Map<string, string>,
): string[][] {
  return [
    [section.label, ...presets, 'Issue'],
    ...[...section.rows].map(([name, has]) => [
      `\`${name}\``,
      ...has.map(flag => (flag ? 'yes' : '-')),
      issues.get(`\`${name}\``) ?? 'TODO',
    ]),
  ]
}

function markdownRow(cells: string[]): string {
  return `| ${cells.join(' | ')} |`
}

function rewrite(text: string): string {
  let result = text
  for (const section of sections()) {
    const old = sectionText(result, section.title)
    const [header, ...body] = expectedRows(section, issueCells(old))
    const table = [header, header.map(() => '---'), ...body]
      .map(markdownRow)
      .join('\n')
    const prose = old.slice(0, old.indexOf('\n|')).trimEnd()
    result = result.replace(old, () => `${prose}\n\n${table}\n`)
  }
  return result
}

if (process.env.UPDATE_MATRIX) {
  writeFileSync(MATRIX, rewrite(readFileSync(MATRIX, 'utf8')))
}
const matrix = readFileSync(MATRIX, 'utf8')

const isIssueLinks = (cell: string) =>
  cell
    .split(', ')
    .every(link => new RegExp(`^\\[#(\\d+)\\]\\(${ISSUES}\\1\\)$`).test(link))

describe('docs/COMPATIBILITY-MATRIX.md', () => {
  test('names every preset with its pinned version', () => {
    assert.deepStrictEqual(
      tableRows(sectionText(matrix, '## Profiles')).slice(1),
      presets.map((name, index) => [`\`${name}\``, profiles[index].version]),
    )
  })

  for (const section of sections()) {
    test(`${section.title.slice(3)} match the code`, () => {
      const text = sectionText(matrix, section.title)
      assert.deepStrictEqual(
        tableRows(text),
        expectedRows(section, issueCells(text)),
      )
    })
  }

  test('links an issue or says out of scope on every row', () => {
    const rows = [...sections().map(s => s.title), NOT_MODELLED].flatMap(
      title => tableRows(sectionText(matrix, title)).slice(1),
    )
    const unlinked = rows.filter(row => {
      const cell = row[row.length - 1]
      return cell !== 'out of scope' && !isIssueLinks(cell)
    })
    assert.deepStrictEqual(unlinked, [])
  })
})
