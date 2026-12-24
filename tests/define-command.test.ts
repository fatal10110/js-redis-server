import { describe, test } from 'node:test'
import assert from 'node:assert'
import vm from 'node:vm'
import { RedisResult, RedisValue, defineCommand, t } from '../src/internal'
import type { CommandDefinition, CommandFlag } from '../src/internal'

type KeyArgs = { key: Buffer }

const schema = t.object({ key: t.key() })
const flags: readonly CommandFlag[] = ['readonly']
const reply = () => RedisResult.create(RedisValue.simpleString('OK'))

class ClassCommand implements CommandDefinition<KeyArgs> {
  readonly name = 'classcmd'
  readonly schema = schema
  readonly flags = flags
  keys(args: KeyArgs) {
    return [args.key]
  }
  execute() {
    return reply()
  }
}

/** Nothing on its prototype, so its type is the one of a literal. */
class FieldsCommand implements CommandDefinition<KeyArgs> {
  readonly name = 'fieldscmd'
  readonly schema = schema
  readonly flags = flags
  readonly keys = (args: KeyArgs) => [args.key]
  readonly execute = reply
}

const literal = () => ({
  name: 'GeT',
  schema,
  flags,
  keys: (args: KeyArgs) => [args.key],
  execute: reply,
})

/** `defineCommand` as an untyped caller sees it. */
const defineUntyped = defineCommand as unknown as (
  definition: unknown,
) => CommandDefinition<KeyArgs>

// The `@ts-expect-error` lines are checked by `tsc -p tsconfig.check.json`,
// which reports one that compiles.
describe('defineCommand (#390)', () => {
  test('rejects a class instance, at compile time and at run time', () => {
    const error = new TypeError(
      'defineCommand takes a plain object, got an instance of ClassCommand: register it with CommandRegistry.register instead',
    )

    // @ts-expect-error a class instance is no object literal
    assert.throws(() => defineCommand(new ClassCommand()), error)
    // The two forms only the run-time check catches.
    assert.throws(() => defineCommand<KeyArgs>(new ClassCommand()), error)
    assert.throws(
      () => defineCommand(new FieldsCommand()),
      /got an instance of FieldsCommand/,
    )
  })

  test('a definition held in a variable does not compile', () => {
    const held = literal()
    // @ts-expect-error a variable is no object literal
    const defined = defineCommand(held)

    assert.notStrictEqual(defined, held)
    assert.strictEqual(defineCommand({ ...held }).name, 'get')
  })

  test('an unknown property does not compile', () => {
    const defined = defineCommand({
      name: 'get',
      schema,
      flags,
      // @ts-expect-error misspelled `unannounced`
      unanounced: true,
      keys: args => [args.key],
      execute: reply,
    })

    assert.strictEqual(defined.name, 'get')
  })

  test('types the arguments of a literal from its schema', () => {
    const defined = defineCommand({
      name: 'get',
      schema,
      flags: ['readonly'],
      keys: args => {
        const key: Buffer = args.key
        return [key]
      },
      execute(args, ctx) {
        void ctx.server
        return RedisResult.create(RedisValue.bulkString(args.key))
      },
    })
    const typed: CommandDefinition<KeyArgs> = defined
    const key = Buffer.from('k')

    assert.deepStrictEqual(typed.keys({ key }), [key])
  })

  test('takes a plain object without a prototype or from another realm', () => {
    const bare: unknown = Object.assign(Object.create(null), literal())
    const foreign: unknown = Object.assign(
      vm.runInNewContext('({})') as object,
      literal(),
    )

    assert.strictEqual(defineUntyped(bare).name, 'get')
    assert.strictEqual(defineUntyped(foreign).name, 'get')
  })

  test('rejects any other value an untyped caller passes', () => {
    const inherited: unknown = Object.create(literal())
    class Bare extends (null as unknown as ObjectConstructor) {}
    const rootless: unknown = Object.create(Bare.prototype as object)

    for (const [value, got] of [
      [undefined, 'undefined'],
      [null, 'null'],
      [literal, 'function'],
      [[], 'an instance of Array'],
      [inherited, 'an object with a prototype of its own'],
      [rootless, 'an instance of Bare'],
    ] as const) {
      assert.throws(
        () => defineUntyped(value),
        (error: unknown) =>
          error instanceof TypeError &&
          error.message.startsWith(
            `defineCommand takes a plain object, got ${got}`,
          ),
        got,
      )
    }
  })
})
