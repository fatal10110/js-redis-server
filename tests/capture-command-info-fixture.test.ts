import { describe, test } from 'node:test'
import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import {
  commandInfoNames,
  renderFixture,
  type CommandInfoReply,
} from '../scripts/capture-command-info-fixture'

const fixture = readFileSync(
  resolve(__dirname, 'fixtures/command-info-redis-8.0.json'),
  'utf8',
)

// What Redis 8.0 answers COMMAND INFO with: the snapshot's entry, or null.
function replies(names: string[]): (CommandInfoReply | null)[] {
  const layouts = new Map(
    Object.entries(JSON.parse(fixture) as Record<string, number[]>).map(
      ([name, layout]) => [name.toLowerCase(), { name, layout }],
    ),
  )
  return names.map(name => {
    const entry = layouts.get(name)
    if (!entry) {
      return null
    }
    const [arity, first, last, step] = entry.layout
    return [entry.name, arity, [], first, last, step]
  })
}

describe('capture-command-info-fixture script (#848)', () => {
  test('asks only for names Redis 8.0 has and rewrites the same fixture', () => {
    const names = commandInfoNames()
    assert.strictEqual(renderFixture(names, replies(names)), fixture)
  })

  test('fails on a command the profile serves and the server lacks', () => {
    const names = commandInfoNames()
    const infos = replies(names)
    infos[names.indexOf('script|load')] = null
    assert.throws(() => renderFixture(names, infos), {
      message: 'the server does not know script|load',
    })
  })
})
