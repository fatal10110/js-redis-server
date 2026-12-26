import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import {
  RawRedisConnection,
  respText,
} from '../tests-integration/raw-tcp/raw-connection'
import { commandFrame } from '../tests-integration/utils'

// What PFDEBUG SIMD switched, the addresses DEBUG OBJECT prints, MIGRATE's
// cached sockets (#902) and the ready keys blocked clients are served from
// (#969) belong to the `RedisServerState`, whichever copy of the package runs
// the command. See config-shared-state.test.ts for why only the built package
// can show the difference.
//
// Requires `dist/` to exist; run via `npm run test:package` (which builds first).

type Root = typeof import('../src/index')
type Core = typeof import('../src/internal')

const require = createRequire(import.meta.url)
const { name: packageName } = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as { name: string }

const FORMATS = ['cjs', 'esm'] as const
// PFDEBUG SIMD is there from Redis 8.0.
const compatibility = 'redis-8.0'

async function load<T>(
  format: (typeof FORMATS)[number],
  path: string,
): Promise<T> {
  return format === 'cjs' ? require(path) : await import(path)
}

async function run(
  connection: RawRedisConnection,
  ...args: string[]
): Promise<string> {
  connection.write(commandFrame(...args))
  return (await connection.readRawFrame()).toString()
}

/** Send a blocking command and wait until CLIENT LIST shows it blocked. */
async function block(
  connection: RawRedisConnection,
  observer: RawRedisConnection,
  ...args: string[]
): Promise<void> {
  const id = (await run(connection, 'CLIENT', 'ID')).slice(1, -2)
  connection.write(commandFrame(...args))

  const deadline = Date.now() + 5000
  for (;;) {
    observer.write(commandFrame('CLIENT', 'LIST'))
    const line = respText(await observer.readFrame())
      .split('\n')
      .find(entry => entry.startsWith(`id=${id} `))
    if (line && / flags=\w*b/.test(line)) return
    assert.ok(Date.now() < deadline, `${args.join(' ')} never blocked`)
    await delay(10)
  }
}

for (const rootFormat of FORMATS) {
  for (const coreFormat of FORMATS) {
    describe(`a ${rootFormat} root mock and a ${coreFormat} core server on its state`, () => {
      let mock: Awaited<ReturnType<Root['createRedisMock']>>
      let target: Awaited<ReturnType<Root['createRedisMock']>>
      let server: InstanceType<Core['Resp2Server']>
      let onRoot: RawRedisConnection
      let onCore: RawRedisConnection
      let onTarget: RawRedisConnection
      let writer: RawRedisConnection

      before(async () => {
        const root = await load<Root>(rootFormat, packageName)
        const core = await load<Core>(coreFormat, `${packageName}/core`)
        mock = await root.createRedisMock({
          compatibility,
          enableDebugCommand: 'yes',
        })
        target = await root.createRedisMock({ compatibility })
        server = new core.Resp2Server({
          server: mock.state,
          executor: core.createRedisCommandExecutor({ compatibility }),
        })
        await server.listen(0)
        onRoot = await RawRedisConnection.connect('127.0.0.1', mock.port)
        onCore = await RawRedisConnection.connect('127.0.0.1', server.getPort())
        onTarget = await RawRedisConnection.connect('127.0.0.1', target.port)
        writer = await RawRedisConnection.connect('127.0.0.1', mock.port)
      })

      after(async () => {
        onRoot?.close()
        onCore?.close()
        onTarget?.close()
        writer?.close()
        await server?.close()
        await mock?.close()
        await target?.close()
      })

      test('PFDEBUG SIMD on one reports what the other set', async () => {
        for (const [setter, reader] of [
          [onRoot, onCore],
          [onCore, onRoot],
        ]) {
          for (const [value, state] of [
            ['OFF', '+disabled\r\n'],
            ['ON', '+enabled\r\n'],
          ]) {
            assert.strictEqual(
              await run(setter, 'PFDEBUG', 'SIMD', value),
              state,
            )
            // Anything else gets an error, then the state.
            assert.strictEqual(
              await run(reader, 'PFDEBUG', 'SIMD', 'x'),
              '-ERR Argument must be ON or OFF\r\n',
            )
            assert.strictEqual((await reader.readRawFrame()).toString(), state)
          }
        }
      })

      test('DEBUG OBJECT prints one address per value on both', async () => {
        const address = async (connection: RawRedisConnection, key: string) => {
          const reply = await run(connection, 'DEBUG', 'OBJECT', key)
          const match = /^\+Value at:(0x[0-9a-f]+) /.exec(reply)
          assert.ok(match, reply)
          return match[1]
        }
        await run(onRoot, 'MSET', 'k1', 'a', 'k2', 'b')

        const first = await address(onRoot, 'k1')
        const second = await address(onCore, 'k2')
        assert.notStrictEqual(first, second)
        assert.strictEqual(await address(onCore, 'k1'), first)
        assert.strictEqual(await address(onRoot, 'k2'), second)
      })

      test('MIGRATE on both uses one connection to the target', async () => {
        await run(onRoot, 'MSET', 'm1', 'a', 'm2', 'b')
        for (const [connection, key] of [
          [onRoot, 'm1'],
          [onCore, 'm2'],
        ] as const) {
          assert.strictEqual(
            await run(
              connection,
              ...[
                'MIGRATE',
                '127.0.0.1',
                String(target.port),
                key,
                '0',
                '5000',
              ],
            ),
            '+OK\r\n',
          )
        }
        assert.strictEqual(await run(onTarget, 'EXISTS', 'm1', 'm2'), ':2\r\n')
        const clients = await run(onTarget, 'CLIENT', 'LIST')
        // This connection and the cached one.
        assert.strictEqual(clients.match(/\bid=/g)?.length, 2, clients)
      })

      for (const firstOn of ['root', 'core'] as const) {
        test(`a ready key goes to the client that blocked on it first, on the ${firstOn} server`, async () => {
          const [first, second] =
            firstOn === 'root' ? [onRoot, onCore] : [onCore, onRoot]
          const k1 = `ready:1:${firstOn}`
          const k2 = `ready:2:${firstOn}`
          const served = (value: string) =>
            `*2\r\n$${k1.length}\r\n${k1}\r\n$${value.length}\r\n${value}\r\n`
          await block(first, writer, 'BLPOP', k1, '0')
          await block(second, writer, 'BLPOP', k2, k1, '0')

          // `k2` wakes the second client before the first one is woken, and is
          // empty again by the time either is served.
          await run(writer, 'MULTI')
          await run(writer, 'RPUSH', k2, 'x')
          await run(writer, 'LPOP', k2)
          await run(writer, 'RPUSH', k1, 'v')
          assert.strictEqual(
            await run(writer, 'EXEC'),
            '*3\r\n:1\r\n$1\r\nx\r\n:1\r\n',
          )
          // For the client still blocked.
          await run(writer, 'RPUSH', k1, 'later')

          const replies = {
            first: (await first.readRawFrame()).toString(),
            second: (await second.readRawFrame()).toString(),
          }
          assert.deepStrictEqual(replies, {
            first: served('v'),
            second: served('later'),
          })
        })
      }
    })
  }
}
