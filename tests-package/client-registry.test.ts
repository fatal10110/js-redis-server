import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { RawRedisConnection } from '../tests-integration/raw-tcp/raw-connection'
import { commandFrame } from '../tests-integration/utils'

// The root and `/core` bundles, ESM and CJS, each carry their own copy of
// every module. Clients of one `RedisServerState` have to look the same
// whichever copy runs their commands (#767). Run from source there is one copy
// of each module, so only the built package can show the difference.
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

/** The CLIENT LIST line of client `id`, as a field map. */
function clientLine(list: string, id: string): Map<string, string> {
  const lines = list.split(/\r?\n/).filter(line => line.startsWith(`id=${id} `))
  assert.strictEqual(lines.length, 1, `one line for id ${id} in ${list}`)
  return new Map(
    lines[0].split(' ').map(field => {
      const at = field.indexOf('=')
      return [field.slice(0, at), field.slice(at + 1)]
    }),
  )
}

for (const rootFormat of FORMATS) {
  for (const coreFormat of FORMATS) {
    describe(`clients of a ${rootFormat} root mock and a ${coreFormat} core server on its state`, () => {
      let root: Root
      let core: Core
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

      async function clientId(connection: RawRedisConnection): Promise<string> {
        const reply = await run(connection, 'CLIENT', 'ID')
        assert.match(reply, /^:\d+\r\n$/)
        return reply.slice(1, -2)
      }

      before(async () => {
        root = await load<Root>(rootFormat, packageName)
        core = await load<Core>(coreFormat, `${packageName}/core`)
        mock = await root.createRedisMock()
        server = new core.Resp2Server({
          server: mock.state,
          executor: core.createRedisCommandExecutor(),
        })
        await server.listen(0)
        onRoot = await RawRedisConnection.connect('127.0.0.1', mock.port)
        onCore = await RawRedisConnection.connect('127.0.0.1', server.getPort())
      })

      after(async () => {
        onRoot?.close()
        onCore?.close()
        await server?.close()
        await mock?.close()
      })

      test('ids are distinct and the same to both', async () => {
        const rootId = await clientId(onRoot)
        const coreId = await clientId(onCore)
        assert.notStrictEqual(rootId, coreId)

        for (const connection of [onRoot, onCore]) {
          const list = await run(connection, 'CLIENT', 'LIST')
          clientLine(list, rootId)
          clientLine(list, coreId)
        }
      })

      test('names, library and flags set on one show on the other', async () => {
        for (const [setter, reader, label] of [
          [onRoot, onCore, 'root'],
          [onCore, onRoot, 'core'],
        ] as const) {
          const id = await clientId(setter)
          for (const args of [
            ['SETNAME', `on-${label}`],
            ['SETINFO', 'LIB-NAME', `lib-${label}`],
            ['SETINFO', 'LIB-VER', '1.2'],
            ['NO-EVICT', 'ON'],
            ['NO-TOUCH', 'ON'],
          ]) {
            assert.strictEqual(await run(setter, 'CLIENT', ...args), '+OK\r\n')
          }

          const line = clientLine(await run(reader, 'CLIENT', 'LIST'), id)
          assert.strictEqual(line.get('name'), `on-${label}`)
          assert.strictEqual(line.get('lib-name'), `lib-${label}`)
          assert.strictEqual(line.get('lib-ver'), '1.2')
          assert.strictEqual(line.get('flags'), 'eT')
          assert.strictEqual(await run(setter, 'RESET'), '+RESET\r\n')
        }
      })

      test('a client blocked on one is blocked to the other', async () => {
        for (const [blocked, reader] of [
          [onRoot, onCore],
          [onCore, onRoot],
        ] as const) {
          const id = await clientId(blocked)
          blocked.write(commandFrame('BLPOP', 'queue', '0'))
          // The two connections are served independently: wait for the block.
          let flags: string | undefined
          for (let i = 0; i < 100 && flags !== 'b'; i++) {
            const list = await run(reader, 'CLIENT', 'LIST')
            flags = clientLine(list, id).get('flags')
          }
          assert.strictEqual(flags, 'b')
          assert.match(
            await run(reader, 'INFO', 'clients'),
            /\r\nblocked_clients:1\r\n/,
          )

          assert.strictEqual(await run(reader, 'RPUSH', 'queue', 'x'), ':1\r\n')
          assert.strictEqual(
            (await blocked.readRawFrame()).toString(),
            '*2\r\n$5\r\nqueue\r\n$1\r\nx\r\n',
          )
        }
      })

      test('CLIENT REPLY set by a core executor drops the replies of a root session', async () => {
        const client = new root.InMemoryRedisClient({
          server: mock.state,
          executor: core.createRedisCommandExecutor(),
        })
        try {
          await client.command('CLIENT', 'REPLY', 'SKIP')
          assert.strictEqual(await client.command('PING'), undefined)
          assert.strictEqual(await client.command('PING'), 'PONG')

          await client.command('CLIENT', 'REPLY', 'OFF')
          assert.strictEqual(await client.command('PING'), undefined)
          assert.strictEqual(await client.command('PING'), undefined)
          assert.strictEqual(
            await client.command('CLIENT', 'REPLY', 'ON'),
            'OK',
          )
        } finally {
          client.close()
        }
      })
    })
  }
}
