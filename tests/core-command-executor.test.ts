import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  CommandExecutor,
  CommandRegistry,
  RedisCommandError,
  RedisResult,
  RedisServerState,
  RedisValue,
  createDefaultParkHandler,
  defineCommand,
  t,
} from '../src/internal'
import type { RedisExecutionContext } from '../src/internal'

function createContext(executor?: CommandExecutor): RedisExecutionContext {
  const server = new RedisServerState()
  const contextExecutor =
    executor ?? new CommandExecutor({ registry: new CommandRegistry() })
  return {
    db: server.getDatabase(0),
    server,
    session: {
      id: 'session-1',
      selectedDatabase: 0,
      mode: 'normal',
      protocolVersion: 2,
      usesSubscribedReplyMode: false,
      clusterReadOnly: false,
      attributes: { noTouch: false },
      setProtocolVersion: () => {},
      setClusterReadOnly: () => {},
      selectDatabase: () => {},
      beginTransaction: () => {},
      queueTransaction: () => {},
      drainTransaction: () => [],
      discardTransaction: () => {},
      markTransactionDirty: () => {},
      isTransactionDirty: () => false,
      executeTransaction: async () => RedisResult.create(RedisValue.array([])),
      watch: () => {},
      unwatch: () => {},
      isWatchDirty: () => false,
      hasExpiredWatch: () => false,
    } as unknown as RedisExecutionContext['session'],
    executor: contextExecutor,
    signal: new AbortController().signal,
    park: createDefaultParkHandler(),
  }
}

/**
 * A two-database server whose context exposes `db` as a live getter, plus a
 * command that switches the selected database part-way through and only then
 * writes — the shape of a `SELECT` queued inside MULTI (issue #94).
 */
function createSelectMidCommandFixture() {
  const server = new RedisServerState({ databaseCount: 2 })
  let selectedDatabase = 0

  const registry = new CommandRegistry()
  registry.register(
    defineCommand({
      name: 'select-then-write',
      schema: t.object({}),
      flags: ['write'],
      keys: () => [],
      execute: (_args, commandCtx) => {
        selectedDatabase = 1
        commandCtx.db.setString(Buffer.from('key'), Buffer.from('value'))
        return RedisResult.ok()
      },
    }),
  )

  const executor = new CommandExecutor({ registry })
  const ctx: RedisExecutionContext = {
    ...createContext(executor),
    get db() {
      return server.getDatabase(selectedDatabase)
    },
    server,
  }

  return { executor, ctx, server }
}

describe('new command executor core', () => {
  test('parses typed args, extracts keys, and executes command definitions', async () => {
    const setCommand = defineCommand({
      name: 'SET',
      schema: t.object({
        key: t.key(),
        value: t.bulk(),
      }),
      flags: ['write'],
      keys: args => [args.key],
      execute: args =>
        RedisResult.create(
          RedisValue.array([
            RedisValue.bulkString(args.key),
            RedisValue.bulkString(args.value),
          ]),
        ),
    })

    const registry = new CommandRegistry()
    registry.register(setCommand)
    const executor = new CommandExecutor({ registry })

    const plan = executor.plan('set', [
      Buffer.from('key'),
      Buffer.from('value'),
    ])
    assert.strictEqual(plan.definition.name, 'set')
    assert.deepStrictEqual(plan.keys, [Buffer.from('key')])

    const result = await executor.executePlan(plan, createContext())
    assert.ok(result instanceof RedisResult)
    assert.deepStrictEqual(
      result.value,
      RedisValue.array([
        RedisValue.bulkString(Buffer.from('key')),
        RedisValue.bulkString(Buffer.from('value')),
      ]),
    )
  })

  test('returns Redis error results for unknown commands and parser errors', async () => {
    const registry = new CommandRegistry()
    const executor = new CommandExecutor({ registry })

    const unknown = await executor.executeRaw(
      'MiSsInG',
      [Buffer.from('arg')],
      createContext(),
    )
    assert.ok(unknown instanceof RedisResult)
    assert.deepStrictEqual(
      unknown.value,
      RedisValue.error(
        "unknown command 'MiSsInG', with args beginning with: 'arg' ",
        'ERR',
      ),
    )

    registry.register(
      defineCommand({
        name: 'get',
        schema: t.object({
          key: t.key(),
        }),
        flags: ['readonly'],
        keys: args => [args.key],
        execute: () => RedisResult.nil(),
      }),
    )

    const wrongArity = await executor.executeRaw(
      'get',
      [Buffer.from('key'), Buffer.from('extra')],
      createContext(),
    )
    assert.ok(wrongArity instanceof RedisResult)
    assert.deepStrictEqual(
      wrongArity.value,
      RedisValue.error("wrong number of arguments for 'get' command", 'ERR'),
    )

    registry.register(
      defineCommand({
        name: 'get',
        schema: t.object({
          key: t.key(),
        }),
        flags: ['readonly'],
        keys: args => [args.key],
        execute: () => {
          throw new RedisCommandError('runtime failure')
        },
      }),
      { override: true },
    )

    const plan = executor.plan('get', [Buffer.from('key')])
    const runtimeError = await executor.executePlan(plan, createContext())
    assert.ok(runtimeError instanceof RedisResult)
    assert.deepStrictEqual(
      runtimeError.value,
      RedisValue.error('runtime failure', 'ERR'),
    )
  })

  test('lets policies short-circuit execution', async () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'del',
        schema: t.object({
          key: t.key(),
        }),
        flags: ['write'],
        keys: args => [args.key],
        execute: () => RedisResult.create(RedisValue.integer(1)),
      }),
    )

    const executor = new CommandExecutor({
      registry,
      policies: [
        {
          name: 'readonly',
          beforeExecute: plan =>
            plan.definition.flags.includes('write')
              ? RedisResult.error(
                  'You cannot write against a read only replica.',
                  'READONLY',
                )
              : undefined,
        },
      ],
    })

    const result = await executor.executeRaw(
      'del',
      [Buffer.from('key')],
      createContext(),
    )

    assert.ok(result instanceof RedisResult)
    assert.deepStrictEqual(
      result.value,
      RedisValue.error(
        'You cannot write against a read only replica.',
        'READONLY',
      ),
    )
  })

  test('uses monitor metadata instead of admin flags for visibility', async () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'info',
        schema: t.object({}),
        flags: ['readonly', 'admin'],
        keys: () => [],
        execute: () =>
          RedisResult.create(RedisValue.bulkString(Buffer.from(''))),
      }),
    )
    registry.register(
      defineCommand({
        name: 'config',
        schema: t.object({}),
        flags: ['admin'],
        monitor: { skip: true },
        keys: () => [],
        execute: () => RedisResult.ok(),
      }),
    )

    const executor = new CommandExecutor({ registry })
    const ctx = createContext(executor)
    const commands: string[] = []
    ctx.server.monitorFeed.subscribe(event => {
      commands.push(event.command.toString())
    })

    await executor.executeRaw('INFO', [], ctx)
    await executor.executeRaw('CONFIG', [], ctx)

    assert.deepStrictEqual(commands, ['INFO'])
  })

  test('skips monitor events for cluster pre-execution errors', async () => {
    const clusterErrorCodes = [
      'ASK',
      'CLUSTERDOWN',
      'CROSSSLOT',
      'MOVED',
      'TRYAGAIN',
    ]

    for (const code of clusterErrorCodes) {
      const registry = new CommandRegistry()
      registry.register(
        defineCommand({
          name: 'get',
          schema: t.object({
            key: t.key(),
          }),
          flags: ['readonly'],
          keys: args => [args.key],
          execute: () => assert.fail('cluster policy should short-circuit'),
        }),
      )

      const executor = new CommandExecutor({
        registry,
        policies: [
          {
            name: 'cluster',
            beforeExecute: () => {
              throw new RedisCommandError('cluster failure', code)
            },
          },
        ],
      })
      const ctx = createContext(executor)
      const commands: string[] = []
      ctx.server.monitorFeed.subscribe(event => {
        commands.push(event.command.toString())
      })

      const result = await executor.executeRaw('GET', [Buffer.from('key')], ctx)

      assert.ok(result instanceof RedisResult)
      assert.deepStrictEqual(
        result.value,
        RedisValue.error('cluster failure', code),
      )
      assert.deepStrictEqual(commands, [])
    }
  })

  test('keeps the live db getter when deriving the monitor context', async () => {
    // A MONITOR subscriber makes the executor derive a per-command context to
    // collect deferred events. That derivation must not snapshot `ctx.db`: a
    // queued `SELECT N` runs mid-EXEC and every later command has to resolve
    // the currently selected database at access time (issue #94).
    const { executor, ctx, server } = createSelectMidCommandFixture()
    server.monitorFeed.subscribe(() => {})

    assert.deepStrictEqual(
      await executor.executeRaw('select-then-write', [], ctx),
      RedisResult.ok(),
    )
    assert.strictEqual(
      server.getDatabase(0).getString(Buffer.from('key')),
      null,
    )
    assert.deepStrictEqual(
      server.getDatabase(1).getString(Buffer.from('key')),
      Buffer.from('value'),
    )
  })

  test('stamps mutation events with the originating command (#444)', async () => {
    // Keyspace notifications name write events after the command that caused
    // them. The name rides on the event itself, so it does not matter which
    // database the command started on (a mid-command SELECT, #359) — and a
    // mutation outside any command carries no name at all.
    const { executor, ctx, server } = createSelectMidCommandFixture()
    const commands: (string | undefined)[] = []
    server.getDatabase(1).subscribe(event => {
      if (event.type === 'write') commands.push(event.command)
    })

    await executor.executeRaw('select-then-write', [], ctx)
    assert.deepStrictEqual(
      executor.executePlanSync(executor.plan('select-then-write', []), ctx),
      RedisResult.ok(),
    )
    server.getDatabase(1).setString(Buffer.from('outside'), Buffer.from('v'))

    assert.deepStrictEqual(commands, [
      'select-then-write',
      'select-then-write',
      undefined,
    ])
  })

  test('keeps each command name across awaits, whatever order they resume in (#444)', async () => {
    // Two commands suspend and resume first-in-first-out — not LIFO, which a
    // save/restore tag on the database could not survive. Each write must
    // still carry its own command's name, and a command running while they
    // wait must not inherit either name.
    const gates = new Map<string, () => void>()
    const registry = new CommandRegistry()
    for (const name of ['first-waiter', 'second-waiter']) {
      registry.register(
        defineCommand({
          name,
          schema: t.object({}),
          flags: ['write'],
          keys: () => [],
          execute: async (_args, commandCtx) => {
            await new Promise<void>(resolve => gates.set(name, resolve))
            commandCtx.db.setString(Buffer.from(name), Buffer.from('v'))
            return RedisResult.ok()
          },
        }),
      )
    }
    registry.register(
      defineCommand({
        name: 'plain-write',
        schema: t.object({}),
        flags: ['write'],
        keys: () => [],
        execute: (_args, commandCtx) => {
          commandCtx.db.setString(Buffer.from('plain'), Buffer.from('v'))
          return RedisResult.ok()
        },
      }),
    )
    const executor = new CommandExecutor({ registry })
    const ctx = createContext(executor)
    const events: [string, string | undefined][] = []
    ctx.db.subscribe(event => {
      if (event.type === 'write') {
        events.push([event.key.toString(), event.command])
      }
    })

    const first = executor.executeRaw('first-waiter', [], ctx)
    const second = executor.executeRaw('second-waiter', [], ctx)
    await new Promise(resolve => setImmediate(resolve))
    await executor.executeRaw('plain-write', [], ctx)
    gates.get('first-waiter')!()
    await first
    gates.get('second-waiter')!()
    await second
    await executor.executeRaw('plain-write', [], ctx)

    assert.deepStrictEqual(events, [
      ['plain', 'plain-write'],
      ['first-waiter', 'first-waiter'],
      ['second-waiter', 'second-waiter'],
      ['plain', 'plain-write'],
    ])
  })

  test('supports open command registration and explicit overrides', () => {
    const registry = new CommandRegistry()
    const first = defineCommand({
      name: 'ping',
      schema: t.object({}),
      flags: ['readonly'],
      keys: () => [],
      execute: () => RedisResult.create(RedisValue.simpleString('PONG')),
    })
    const second = defineCommand({
      name: 'ping',
      schema: t.object({}),
      flags: ['readonly'],
      keys: () => [],
      execute: () => RedisResult.create(RedisValue.simpleString('CUSTOM')),
    })

    registry.register(first)
    assert.throws(() => registry.register(second), /already registered/)

    registry.register(second, { override: true })
    assert.strictEqual(registry.get('PING'), second)
  })

  test('supports async command results', async () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'async-ping',
        schema: t.object({}),
        flags: ['readonly'],
        keys: () => [],
        execute: async () =>
          RedisResult.create(RedisValue.simpleString('PONG')),
      }),
    )

    const executor = new CommandExecutor({ registry })
    const result = await executor.executeRaw('async-ping', [], createContext())

    assert.ok(result instanceof RedisResult)
    assert.deepStrictEqual(result.value, RedisValue.simpleString('PONG'))
  })

  test('executes sync plans through sync policy hooks', () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'ping',
        schema: t.object({}),
        flags: ['readonly'],
        keys: () => [],
        execute: () => assert.fail('policy should short-circuit'),
      }),
    )

    const executor = new CommandExecutor({
      registry,
      policies: [
        {
          name: 'observer',
          beforeExecute: () =>
            RedisResult.create(RedisValue.simpleString('POLICY-PONG')),
        },
      ],
    })

    assert.deepStrictEqual(
      executor.executePlanSync(
        executor.plan('ping', []),
        createContext(executor),
      ),
      RedisResult.create(RedisValue.simpleString('POLICY-PONG')),
    )
  })

  test('rejects async policy hooks in sync execution', () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'ping',
        schema: t.object({}),
        flags: ['readonly'],
        keys: () => [],
        execute: () => assert.fail('policy should be rejected first'),
      }),
    )

    const executor = new CommandExecutor({
      registry,
      policies: [
        {
          name: 'observer',
          beforeExecute: async () => undefined,
        },
      ],
    })

    assert.deepStrictEqual(
      executor.executePlanSync(
        executor.plan('ping', []),
        createContext(executor),
      ),
      RedisResult.error(
        "Execution policy 'observer' beforeExecute hook cannot run asynchronously from scripts",
        'ERR',
      ),
    )
  })

  test('returns Redis errors for async work in sync execution', () => {
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'async-ping',
        schema: t.object({}),
        flags: ['readonly'],
        keys: () => [],
        execute: async () =>
          RedisResult.create(RedisValue.simpleString('PONG')),
      }),
    )

    const executor = new CommandExecutor({ registry })

    assert.deepStrictEqual(
      executor.executePlanSync(
        executor.plan('async-ping', []),
        createContext(executor),
      ),
      RedisResult.error(
        'ASYNC-PING cannot run asynchronously from scripts',
        'ERR',
      ),
    )
  })

  test('does not start async command definitions in sync execution', async () => {
    let started = false
    let mutatedAfterError = false
    const registry = new CommandRegistry()
    registry.register(
      defineCommand({
        name: 'async-write',
        schema: t.object({}),
        flags: ['write'],
        keys: () => [],
        execute: async () => {
          started = true
          await Promise.resolve()
          mutatedAfterError = true
          return RedisResult.ok()
        },
      }),
    )

    const executor = new CommandExecutor({ registry })

    assert.deepStrictEqual(
      executor.executePlanSync(
        executor.plan('async-write', []),
        createContext(executor),
      ),
      RedisResult.error(
        'ASYNC-WRITE cannot run asynchronously from scripts',
        'ERR',
      ),
    )
    await Promise.resolve()
    assert.strictEqual(started, false)
    assert.strictEqual(mutatedAfterError, false)
  })

  test('parses bigint values and keeps safe integer parser strict', () => {
    const parsedBigInt = t
      .bigInteger()
      .parse([Buffer.from('9007199254740993')], 0, {
        commandName: 'big',
        profile: new RedisServerState().profile,
      })
    assert.strictEqual(parsedBigInt.value, 9007199254740993n)

    assert.throws(
      () =>
        t.integer().parse([Buffer.from('9007199254740993')], 0, {
          commandName: 'int',
          profile: new RedisServerState().profile,
        }),
      /integer or out of range/,
    )
  })

  test('park handler supports timeout and abort', async () => {
    const park = createDefaultParkHandler()
    const timeoutResult = await park({
      waitFor: new Promise<null>(() => {}),
      timeoutMs: 1,
      signal: new AbortController().signal,
    })

    assert.strictEqual(timeoutResult, null)

    const controller = new AbortController()
    const aborted = park({
      waitFor: new Promise<null>(() => {}),
      signal: controller.signal,
    })
    controller.abort()

    await assert.rejects(aborted, { name: 'AbortError' })
  })
})
