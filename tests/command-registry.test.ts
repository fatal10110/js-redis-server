import { test, describe } from 'node:test'
import assert from 'node:assert'
import {
  CommandRegistry,
  RedisResult,
  RedisValue,
  defineCommand,
  t,
} from '../src/internal'
import type { CommandDefinition, CommandFlag } from '../src/internal'

function makeCommand(
  name: string,
  flags: readonly CommandFlag[] = ['readonly'],
): CommandDefinition<Record<string, never>> {
  return defineCommand({
    name,
    schema: t.object({}),
    flags,
    keys: () => [],
    execute: () => RedisResult.create(RedisValue.simpleString(name)),
  })
}

describe('CommandRegistry', () => {
  test('registers and retrieves commands case-insensitively', () => {
    const registry = new CommandRegistry()
    const command = makeCommand('GET')

    registry.register(command)

    assert.strictEqual(registry.get('get'), command)
    assert.strictEqual(registry.get('GET'), command)
    assert.strictEqual(registry.get('Get'), command)
    assert.strictEqual(registry.get('nope'), undefined)
  })

  test('folds ASCII only, never a non-ASCII look-alike (#382)', () => {
    const registry = new CommandRegistry()
    const keys = makeCommand('keys')
    const set = makeCommand('set')
    registry.registerAll([keys, set])

    assert.strictEqual(registry.get('KeYs'), keys)
    // U+212A KELVIN SIGN lowercases to 'k' under Unicode folding.
    assert.strictEqual(registry.get('\u212Aeys'), undefined)
    assert.strictEqual(registry.get('\u212AEYS'), undefined)
    // U+017F LATIN SMALL LETTER LONG S uppercases to 'S' but lowercases to
    // itself, so this never resolved even before #382 — a regression guard
    // against the lookup ever growing an upper-casing fold.
    assert.strictEqual(registry.get('\u017Fet'), undefined)
  })

  test('defineCommand lowercases the declared name', () => {
    assert.strictEqual(makeCommand('GeT').name, 'get')
    assert.strictEqual(makeCommand('get').name, 'get')
    assert.strictEqual(makeCommand('\u212AEYS').name, '\u212Aeys')
  })

  test('register stores the definition by reference, never a copy', () => {
    // Regression guard: `CommandDefinition` is an interface, so a class
    // instance is a legal definition. A registry that spread-copied its input
    // would strip the prototype and lose `keys`/`execute` entirely, and would
    // break identity for anything keying metadata off the definition object.
    // `defineCommand` refuses a class instance, so this one is registered
    // directly.
    class ClassCommand implements CommandDefinition<Record<string, never>> {
      readonly name = 'classcmd'
      readonly schema = t.object({})
      readonly flags: readonly CommandFlag[] = ['readonly']
      keys(): readonly Buffer[] {
        return []
      }
      execute() {
        return RedisResult.create(RedisValue.simpleString('CLASS'))
      }
    }

    const registry = new CommandRegistry()
    const definition = new ClassCommand()
    const metadata = new WeakMap<CommandDefinition<never>, string>()
    metadata.set(
      definition as unknown as CommandDefinition<never>,
      'policy-config',
    )

    registry.register(definition)

    const stored = registry.get('classcmd')
    assert.strictEqual(stored, definition)
    assert.strictEqual(typeof stored?.keys, 'function')
    assert.deepStrictEqual(stored?.keys(), [])
    assert.strictEqual(
      metadata.get(stored as unknown as CommandDefinition<never>),
      'policy-config',
    )
    assert.strictEqual(registry.getAll()[0], definition)
  })

  test('rejects a name that is already registered', () => {
    const registry = new CommandRegistry()
    const first = makeCommand('get')

    registry.register(first)

    assert.throws(
      () => registry.register(makeCommand('GET', ['write'])),
      new Error("Command 'get' is already registered"),
    )
    assert.strictEqual(registry.get('get'), first)
  })

  test('rejects a definition whose name is not lowercase (#365)', () => {
    const registry = new CommandRegistry()
    const definition = { ...makeCommand('get'), name: 'GeT' }

    assert.throws(
      () => registry.register(definition),
      new TypeError("Command name 'GeT' must be lowercase"),
    )
    assert.strictEqual(registry.get('get'), undefined)
  })

  test('registerAll preserves registered commands and names', () => {
    const registry = new CommandRegistry()
    const get = makeCommand('get')
    const set = makeCommand('set', ['write'])

    registry.registerAll([get, set])

    assert.deepStrictEqual(registry.getAll(), [get, set])
    assert.deepStrictEqual(
      registry.getAll().map(definition => definition.name),
      ['get', 'set'],
    )
  })
})
