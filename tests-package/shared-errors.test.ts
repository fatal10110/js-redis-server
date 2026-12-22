import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { connect } from 'node:net'

// Every published bundle (root and `/core`, ESM and CJS) carries its own copy
// of the error classes. An error thrown by one copy has to be recognised by
// the others (#711). Run from source there is one copy of each class, so only
// the built package can show the difference.
//
// Requires `dist/` to exist; run via `npm run test:package` (which builds first).

type Root = typeof import('../src/index')
type Core = typeof import('../src/internal')
type ErrorClasses = Pick<Root, Extract<keyof Root, `${string}Error`>>

const require = createRequire(import.meta.url)
const { name: packageName } = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as { name: string }

const FORMATS = ['cjs', 'esm'] as const
type Format = (typeof FORMATS)[number]
const COPIES = ['root cjs', 'root esm', 'core cjs', 'core esm'] as const

let roots: Record<Format, Root>
let cores: Record<Format, Core>
let copies: Record<(typeof COPIES)[number], ErrorClasses>

before(async () => {
  roots = {
    cjs: require(packageName),
    esm: await import(packageName),
  }
  cores = {
    cjs: require(`${packageName}/core`),
    esm: await import(`${packageName}/core`),
  }
  copies = {
    'root cjs': roots.cjs,
    'root esm': roots.esm,
    'core cjs': cores.cjs,
    'core esm': cores.esm,
  }
})

const WRONGTYPE =
  'WRONGTYPE Operation against a key holding the wrong kind of value'

/** One real instance of each exported error class, by class name. */
function errorsOf(classes: ErrorClasses): Record<keyof ErrorClasses, Error> {
  return {
    ExecCommandAbortError: new classes.ExecCommandAbortError('reason'),
    NoAuthError: new classes.NoAuthError(),
    RedisAskError: new classes.RedisAskError(1, '127.0.0.1', 7000),
    RedisClusterDownError: new classes.RedisClusterDownError(),
    RedisCommandError: new classes.RedisCommandError('message'),
    RedisCrossSlotError: new classes.RedisCrossSlotError(),
    RedisMovedError: new classes.RedisMovedError(1, '127.0.0.1', 7000),
    RedisTryAgainError: new classes.RedisTryAgainError(),
    UnknownRedisCommandError: new classes.UnknownRedisCommandError('nope', []),
    UnknownSubcommandError: new classes.UnknownSubcommandError('message'),
    WrongNumberOfArgumentsError: new classes.WrongNumberOfArgumentsError('get'),
    WrongTypeRedisError: new classes.WrongTypeRedisError(),
  }
}

function encodeCommand(args: readonly string[]): string {
  const bulks = args.map(arg => `$${arg.length}\r\n${arg}\r\n`)
  return `*${args.length}\r\n${bulks.join('')}`
}

/** Pipelines `commands` and resolves with at least `length` reply bytes. */
function exchange(
  port: number,
  commands: readonly string[][],
  length: number,
): Promise<string> {
  return new Promise((resolve, reject) => {
    let received = ''
    const socket = connect(port, '127.0.0.1', () => {
      socket.write(commands.map(encodeCommand).join(''))
    })
    socket.on('data', chunk => {
      received += chunk.toString('latin1')
      if (received.length >= length) {
        socket.destroy()
        resolve(received)
      }
    })
    socket.on('error', reject)
    socket.on('end', () => reject(new Error(`closed after: ${received}`)))
  })
}

describe('error classes across the copies in the built package', () => {
  const pairs = COPIES.flatMap(from =>
    COPIES.filter(to => to !== from).map(to => [from, to] as const),
  )
  let names: (keyof ErrorClasses)[]

  before(() => {
    names = Object.keys(roots.cjs)
      .filter(name => name.endsWith('Error'))
      .sort() as (keyof ErrorClasses)[]
  })

  test('every exported error class is covered here', () => {
    assert.deepStrictEqual(names, Object.keys(errorsOf(roots.cjs)).sort())
  })

  for (const [from, to] of pairs) {
    test(`${to} tells apart the errors of ${from}`, () => {
      for (const [name, error] of Object.entries(errorsOf(copies[from]))) {
        const matching = names.filter(
          candidate => error instanceof copies[to][candidate],
        )
        assert.deepStrictEqual(
          matching,
          [...new Set([name, 'RedisCommandError'])].sort(),
          name,
        )
      }
    })
  }

  test('core recognises the parse error of its other format', () => {
    const error = new cores.cjs.Resp2ParseError('message')
    assert.ok(error instanceof cores.esm.Resp2ParseError)
    assert.ok(!(error instanceof cores.esm.RedisCommandError))
  })

  test("a consumer's subclass matches its own instances only", () => {
    class CustomError extends cores.esm.RedisCommandError {}
    const custom = new CustomError('message')
    assert.ok(custom instanceof CustomError)
    assert.ok(custom instanceof roots.cjs.RedisCommandError)
    assert.ok(!(custom instanceof roots.cjs.WrongTypeRedisError))

    const other = new roots.cjs.RedisCommandError('message')
    assert.ok(!(other instanceof CustomError))
  })

  test('anything else is not a RedisCommandError', () => {
    const lookalike = Object.assign(new Error('message'), { code: 'ERR' })
    for (const value of [lookalike, {}, null, undefined, 'ERR message']) {
      assert.ok(!((value as unknown) instanceof roots.cjs.RedisCommandError))
    }
  })
})

for (const rootFormat of FORMATS) {
  for (const coreFormat of FORMATS) {
    describe(`${rootFormat} root state on a ${coreFormat} core executor`, () => {
      let root: Root
      let core: Core
      let mock: Awaited<ReturnType<Root['createRedisMock']>>
      let executor: ReturnType<Core['createRedisCommandExecutor']>

      before(async () => {
        root = roots[rootFormat]
        core = cores[coreFormat]
        mock = await root.createRedisMock()
        executor = core.createRedisCommandExecutor()
      })

      after(() => mock.close())

      test('InMemoryRedisClient gets the real error replies', async () => {
        const client = new root.InMemoryRedisClient({
          server: mock.state,
          executor,
        })
        const isWrongType = (err: unknown) => {
          assert.ok(err instanceof root.WrongTypeRedisError)
          assert.strictEqual(err.message, WRONGTYPE)
          return true
        }

        await client.command('SET', 'k', 'v')
        await assert.rejects(client.command('LPUSH', 'k', 'x'), isWrongType)
        await assert.rejects(
          client.command(
            'EVAL',
            "return redis.pcall('lpush', KEYS[1], 'x')",
            1,
            'k',
          ),
          isWrongType,
        )

        await client.command('MULTI')
        await client.command('SET', 'a', '1')
        await client.command('LPUSH', 'k', 'x')
        const [set, push] = (await client.command('EXEC')) as unknown[]
        assert.strictEqual(set, 'OK')
        assert.ok(isWrongType(push))
        assert.strictEqual(await client.command('GET', 'a'), '1')
        client.close()
      })

      test('Resp2Server answers the bytes a real server does', async () => {
        const server = new core.Resp2Server({ server: mock.state, executor })
        await server.listen(0)
        try {
          const expected = [
            '+OK',
            `-${WRONGTYPE}`,
            '+OK',
            '+QUEUED',
            '+QUEUED',
            '*2',
            '+OK',
            `-${WRONGTYPE}`,
            `-${WRONGTYPE}`,
            '',
          ].join('\r\n')
          const replies = await exchange(
            server.getPort(),
            [
              ['SET', 'k', 'v'],
              ['LPUSH', 'k', 'x'],
              ['MULTI'],
              ['SET', 'a', '1'],
              ['LPUSH', 'k', 'x'],
              ['EXEC'],
              ['EVAL', "return redis.pcall('lpush', KEYS[1], 'x')", '1', 'k'],
            ],
            expected.length,
          )
          assert.strictEqual(replies, expected)
        } finally {
          await server.close()
        }
      })
    })
  }
}

for (const [from, to] of [
  ['cjs', 'esm'],
  ['esm', 'cjs'],
] as const) {
  test(`a command defined with ${from} core runs on a ${to} core executor`, async () => {
    const { defineCommand, t, RedisResult, RedisValue } = cores[from]
    const client = new roots[to].InMemoryRedisClient({
      server: new cores[to].RedisServerState(),
      executor: cores[to].createRedisCommandExecutor({
        extraCommands: [
          defineCommand({
            name: 'custom',
            schema: t.object({ mode: t.keyword('ON'), count: t.integer() }),
            flags: ['readonly'],
            keys: () => [],
            execute: () => RedisResult.create(RedisValue.simpleString('OK')),
          }),
        ],
      }),
    })

    assert.strictEqual(await client.command('CUSTOM', 'ON', '1'), 'OK')
    await assert.rejects(client.command('CUSTOM', 'ON'), {
      message: "ERR wrong number of arguments for 'custom' command",
    })
    await assert.rejects(client.command('CUSTOM', 'OFF', '1'), {
      message: 'ERR syntax error',
    })
    await assert.rejects(client.command('CUSTOM', 'ON', 'x'), {
      message: 'ERR value is not an integer or out of range',
    })
    client.close()
  })
}
