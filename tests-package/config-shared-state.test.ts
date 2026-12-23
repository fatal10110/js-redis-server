import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { RawRedisConnection } from '../tests-integration/raw-tcp/raw-connection'
import { commandFrame } from '../tests-integration/utils'

// The root and `/core` bundles, ESM and CJS, each carry their own copy of
// every module. A value CONFIG SET stores belongs to the `RedisServerState`,
// so every copy has to go by it (#811). Run from source there is one copy of
// each module, so only the built package can show the difference.
//
// Requires `dist/` to exist; run via `npm run test:package` (which builds first).

type Root = typeof import('../src/index')
type Core = typeof import('../src/internal')

const require = createRequire(import.meta.url)
const { name: packageName } = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as { name: string }

const FORMATS = ['cjs', 'esm'] as const

async function load<T>(
  format: (typeof FORMATS)[number],
  path: string,
): Promise<T> {
  return format === 'cjs' ? require(path) : await import(path)
}

function bulk(text: string): string {
  return `$${text.length}\r\n${text}\r\n`
}

for (const rootFormat of FORMATS) {
  for (const coreFormat of FORMATS) {
    describe(`CONFIG of a ${rootFormat} root mock and a ${coreFormat} core server on its state`, () => {
      let mock: Awaited<ReturnType<Root['createRedisMock']>>
      let server: InstanceType<Core['Resp2Server']>
      let onRoot: RawRedisConnection
      let onCore: RawRedisConnection

      async function run(
        connection: RawRedisConnection,
        ...args: string[]
      ): Promise<string> {
        connection.write(commandFrame(...args))
        return (await connection.readRawFrame()).toString()
      }

      async function configSet(
        connection: RawRedisConnection,
        ...args: string[]
      ): Promise<void> {
        assert.strictEqual(
          await run(connection, 'CONFIG', 'SET', ...args),
          '+OK\r\n',
        )
      }

      function configGet(
        connection: RawRedisConnection,
        param: string,
      ): Promise<string> {
        return run(connection, 'CONFIG', 'GET', param)
      }

      /** Both ways round: who sets a value, and who has to see it. */
      const directions = () =>
        [
          [onRoot, onCore],
          [onCore, onRoot],
        ] as const

      before(async () => {
        const root = await load<Root>(rootFormat, packageName)
        const core = await load<Core>(coreFormat, `${packageName}/core`)
        mock = await root.createRedisMock()
        server = new core.Resp2Server({
          server: mock.state,
          executor: core.createRedisCommandExecutor(),
        })
        await server.listen(0)
        onRoot = await RawRedisConnection.connect('127.0.0.1', mock.port)
        onCore = await RawRedisConnection.connect('127.0.0.1', server.getPort())
      })

      afterEach(() => mock.reset())

      after(async () => {
        onRoot?.close()
        onCore?.close()
        await server?.close()
        await mock?.close()
      })

      test('CONFIG GET on one replies what the other set', async () => {
        for (const [setter, reader] of directions()) {
          for (const policy of ['allkeys-lru', 'volatile-ttl']) {
            await configSet(setter, 'maxmemory-policy', policy)
            assert.strictEqual(
              await configGet(reader, 'maxmemory-policy'),
              `*2\r\n${bulk('maxmemory-policy')}${bulk(policy)}`,
            )
          }
        }
      })

      test('INFO on one reports what the other set', async () => {
        for (const [index, [setter, reader]] of directions().entries()) {
          const bytes = String(1048576 * (index + 1))
          const policy = ['allkeys-lfu', 'allkeys-random'][index]
          await configSet(setter, 'maxmemory', bytes)
          await configSet(setter, 'maxmemory-policy', policy)
          const info = await run(reader, 'INFO', 'memory')
          assert.ok(info.includes(`\r\nmaxmemory:${bytes}\r\n`), info)
          assert.ok(info.includes(`\r\nmaxmemory_policy:${policy}\r\n`), info)
        }
      })

      test('commands on one go by what the other set', async () => {
        for (const [index, [setter, reader]] of directions().entries()) {
          const set = `set-${index}`
          const zset = `zset-${index}`
          const hash = `hash-${index}`
          const hll = `hll-${index}`
          await configSet(setter, 'set-max-intset-entries', '1')
          await configSet(setter, 'set-max-listpack-entries', '1')
          await configSet(setter, 'zset-max-listpack-entries', '1')
          await configSet(setter, 'hash-max-listpack-entries', '1')
          await configSet(setter, 'hll-sparse-max-bytes', '0')
          await configSet(setter, 'appendonly', 'yes')
          assert.strictEqual(
            await run(reader, 'WAITAOF', '1', '0', '0'),
            '*2\r\n:1\r\n:0\r\n',
          )
          await run(reader, 'SADD', set, '1', '2')
          await run(reader, 'ZADD', zset, '1', 'a', '2', 'b')
          await run(reader, 'HSET', hash, 'a', '1', 'b', '2')
          await run(reader, 'PFADD', hll, 'a')
          for (const [key, encoding] of [
            [set, 'hashtable'],
            [zset, 'skiplist'],
            [hash, 'hashtable'],
          ]) {
            assert.strictEqual(
              await run(reader, 'OBJECT', 'ENCODING', key),
              bulk(encoding),
              key,
            )
          }
          // The header and 16384 six-bit registers of a dense HyperLogLog.
          assert.strictEqual(await run(reader, 'STRLEN', hll), ':12304\r\n')
          await mock.reset()
        }
      })

      test('reset() of the mock restores what the core server set', async () => {
        const defaults = await configGet(onCore, 'maxmemory-policy')
        await configSet(onCore, 'maxmemory-policy', 'allkeys-lru')
        assert.notStrictEqual(
          await configGet(onCore, 'maxmemory-policy'),
          defaults,
        )
        await mock.reset()
        for (const connection of [onRoot, onCore]) {
          assert.strictEqual(
            await configGet(connection, 'maxmemory-policy'),
            defaults,
          )
        }
      })
    })
  }
}
