import { describe, test } from 'node:test'
import assert from 'node:assert'
import * as commandApi from '../src/commands'
import * as coreApi from '../src/internal'
import * as publicApi from '../src'
import { CROSS_PROTOCOL_NAMES } from '../src/core/command-executor'

describe('public exports', () => {
  test('exports only the plural cluster command factory', () => {
    assert.strictEqual('createClusterCommands' in coreApi, true)
    assert.strictEqual('createClusterCommand' in coreApi, false)

    assert.strictEqual('createClusterCommands' in commandApi, true)
    assert.strictEqual('createClusterCommand' in commandApi, false)
  })

  test('command factories live on the core subpath, not the root barrel', () => {
    assert.strictEqual('createClusterCommands' in publicApi, false)
  })

  test('every command definition is exported from core by name', () => {
    const exported = new Set<unknown>(Object.values(coreApi))
    // POST and Host:, the guard against HTTP requests, are one generated pair.
    const missing = coreApi.redisCommandDefinitions
      .filter(definition => !exported.has(definition))
      .map(definition => definition.name)
      .filter(name => !CROSS_PROTOCOL_NAMES.has(name))

    assert.deepStrictEqual(
      missing,
      [],
      `re-export from src/commands/index.ts: ${missing.join(', ')}`,
    )
    assert.strictEqual(coreApi.hsetCommand.name, 'hset')
    assert.strictEqual(coreApi.lpushCommand.name, 'lpush')
    assert.strictEqual(coreApi.askingCommand.name, 'asking')
  })

  test('the feature gate table is exported next to gateSatisfied', () => {
    assert.strictEqual(publicApi.FEATURE_GATES, coreApi.FEATURE_GATES)
  })
})
