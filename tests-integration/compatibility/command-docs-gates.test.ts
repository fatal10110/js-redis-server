import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import type {
  CommandDocumentation,
  CommandDocumentationArgument,
} from '../../src/core/command-definition'
import { resolveCompatibilityProfile } from '../../src/core/compatibility'
import { commandDocsEntry } from '../../src/core/compatibility/command-docs'
import { expectReply } from '../raw-tcp/helpers'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'

/**
 * COMMAND DOCS by profile (#520): the reply for every command and subcommand
 * the server lists, byte for byte, in RESP2 and RESP3. The expected bytes are
 * built here from the generated documentation (command-docs-data.ts), in the
 * field order of addReplyCommandDocs and addReplyCommandArgList
 * (redis@8.0.0:src/server.c:4901-4959, 5160-5229). Against a real server the
 * same test therefore checks the generated data. Module commands (redis 8.0
 * bundles some) are left out: this server has none.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const docs72 = !legacy && profile !== 'redis-7.0'
const resolvedProfile = resolveCompatibilityProfile(profile)

type Protocol = 2 | 3
type Field = [name: string, value: string]

const bulk = (text: string): string =>
  `$${Buffer.byteLength(text)}\r\n${text}\r\n`

const array = (items: readonly string[]): string =>
  `*${items.length}\r\n${items.join('')}`

const set = (items: readonly string[], protocol: Protocol): string =>
  `${protocol === 3 ? '~' : '*'}${items.length}\r\n${items.join('')}`

const map = (fields: readonly Field[], protocol: Protocol): string =>
  `${mapHeader(fields.length, protocol)}${pairs(fields)}`

const mapHeader = (size: number, protocol: Protocol): string =>
  protocol === 3 ? `%${size}\r\n` : `*${size * 2}\r\n`

const pairs = (fields: readonly Field[]): string =>
  fields.map(([name, value]) => bulk(name) + value).join('')

const statuses = (values: readonly string[], protocol: Protocol): string =>
  set(
    values.map(value => `+${value}\r\n`),
    protocol,
  )

function textFields(
  fields: readonly [name: string, value: string | undefined][],
): Field[] {
  return fields.flatMap(([name, value]) =>
    value === undefined ? [] : [[name, bulk(value)] as Field],
  )
}

function argumentBytes(
  arg: CommandDocumentationArgument,
  protocol: Protocol,
): string {
  const nested = arg.type === 'oneof' || arg.type === 'block'
  const fields = textFields([
    ['name', arg.name],
    ['type', arg.type],
    [
      'display_text',
      docs72 && !nested ? (arg.displayText ?? arg.name) : undefined,
    ],
  ])
  if (arg.keySpecIndex !== undefined) {
    fields.push(['key_spec_index', `:${arg.keySpecIndex}\r\n`])
  }
  fields.push(
    ...textFields([
      ['token', arg.token],
      ['summary', arg.summary],
      ['since', arg.since],
      ['deprecated_since', arg.deprecatedSince],
    ]),
  )
  if (arg.flags) {
    fields.push(['flags', statuses(arg.flags, protocol)])
  }
  if (nested) {
    const items = arg.arguments ?? []
    fields.push([
      'arguments',
      array(items.map(a => argumentBytes(a, protocol))),
    ])
  }
  return map(fields, protocol)
}

function docsFields(docs: CommandDocumentation, protocol: Protocol): Field[] {
  const fields = textFields([
    ['summary', docs.summary],
    ['since', docs.since],
    ['group', docs.group],
    ['complexity', docs.complexity],
  ])
  if (docs.docFlags) {
    fields.push(['doc_flags', statuses(docs.docFlags, protocol)])
  }
  fields.push(
    ...textFields([
      ['deprecated_since', docs.deprecatedSince],
      ['replaced_by', docs.replacedBy],
    ]),
  )
  if (docs.history) {
    const entries = docs.history.map(entry => array(entry.map(bulk)))
    fields.push(['history', set(entries, protocol)])
  }
  if (docs.arguments) {
    const items = docs.arguments.map(arg => argumentBytes(arg, protocol))
    fields.push(['arguments', array(items)])
  }
  return fields
}

describe(`COMMAND DOCS by profile (${profile}, ${testRunner.getBackendName()})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) {
      connection.close()
    }
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(protocol: Protocol): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    if (protocol === 3) {
      connection.write(commandFrame('HELLO', '3'))
      await connection.readFrame()
    }
    return connection
  }

  /** Every command and `container|subcommand` but those of a module. */
  async function listedNames(conn: RawRedisConnection): Promise<string[]> {
    conn.write(commandFrame('COMMAND', 'LIST'))
    const names = (await conn.readFrame()) as unknown[]
    conn.write(commandFrame('COMMAND', 'DOCS'))
    const docs = (await conn.readFrame()) as Map<unknown, Map<unknown, unknown>>
    const modules = new Set<string>()
    for (const [name, entry] of docs) {
      if ([...entry.keys()].some(field => respText(field) === 'module')) {
        modules.add(respText(name))
      }
    }
    return names
      .map(respText)
      .filter(name => !modules.has(name.split('|')[0]))
      .sort()
  }

  if (legacy) {
    test('is an unknown subcommand', async () => {
      const conn = await connect(2)
      const error =
        "-ERR Unknown subcommand or wrong number of arguments for 'DOCS'. Try COMMAND HELP.\r\n"
      await expectReply(conn, ['COMMAND', 'DOCS'], error)
      await expectReply(conn, ['COMMAND', 'DOCS', 'ping'], error)
    })
    return
  }

  for (const protocol of [2, 3] as const) {
    test(`documents every command (RESP${protocol})`, async () => {
      const names = await listedNames(await connect(3))
      assert.ok(names.length > 200)

      const conn = await connect(protocol)
      for (const name of names) {
        const docs = commandDocsEntry(name, resolvedProfile)
        assert.ok(docs, `no documentation for ${name}`)
        const fields = docsFields(docs, protocol)
        const nested = names.filter(other => other.startsWith(`${name}|`))
        const size = fields.length + (nested.length > 0 ? 1 : 0)
        let expected =
          mapHeader(1, protocol) +
          bulk(name) +
          mapHeader(size, protocol) +
          pairs(fields)

        conn.write(commandFrame('COMMAND', 'DOCS', name))
        let reply = (await conn.readRawFrame()).toString()
        if (nested.length > 0) {
          // A real server lists the subcommands in the order of a hash table.
          expected += bulk('subcommands') + mapHeader(nested.length, protocol)
          reply = reply.slice(0, expected.length)
        }
        assert.strictEqual(reply, expected)
      }
    })
  }

  test('nests the subcommands and lists only root commands', async () => {
    const conn = await connect(3)
    const names = await listedNames(conn)
    const docsOf = async (...args: string[]) => {
      conn.write(commandFrame('COMMAND', 'DOCS', ...args))
      const reply = (await conn.readFrame()) as Map<unknown, unknown>
      return new Map([...reply].map(([name, docs]) => [respText(name), docs]))
    }

    const all = await docsOf()
    conn.write(commandFrame('COMMAND', 'COUNT'))
    assert.strictEqual(all.size, await conn.readFrame())

    const roots = names.filter(name => !name.includes('|'))
    assert.ok(roots.every(name => all.has(name)))
    assert.ok([...all.keys()].every(name => !name.includes('|')))
    for (const name of roots) {
      assert.deepStrictEqual(all.get(name), (await docsOf(name)).get(name))

      const nested = names.filter(other => other.startsWith(`${name}|`))
      const docs = all.get(name) as Map<unknown, Map<unknown, unknown>>
      const entry = [...docs].find(([key]) => respText(key) === 'subcommands')
      const subcommands = new Map(
        [...(entry?.[1] ?? [])].map(([key, value]) => [respText(key), value]),
      )
      assert.deepStrictEqual([...subcommands.keys()].sort(), nested)
      if (nested.length > 0) {
        assert.deepStrictEqual(subcommands, await docsOf(...subcommands.keys()))
      }
    }
  })

  // The literal bytes, so that one check does not depend on the data.
  const ping = (protocol: Protocol): string =>
    bulk('ping') +
    map(
      [
        [
          'summary',
          bulk(
            docs72
              ? "Returns the server's liveliness response."
              : 'Ping the server',
          ),
        ],
        ['since', bulk('1.0.0')],
        ['group', bulk('connection')],
        ['complexity', bulk('O(1)')],
        [
          'arguments',
          docs72
            ? `*1\r\n${protocol === 3 ? '%4' : '*8'}\r\n$4\r\nname\r\n$7\r\nmessage\r\n$4\r\ntype\r\n$6\r\nstring\r\n$12\r\ndisplay_text\r\n$7\r\nmessage\r\n$5\r\nflags\r\n${protocol === 3 ? '~' : '*'}1\r\n+optional\r\n`
            : `*1\r\n${protocol === 3 ? '%3' : '*6'}\r\n$4\r\nname\r\n$7\r\nmessage\r\n$4\r\ntype\r\n$6\r\nstring\r\n$5\r\nflags\r\n${protocol === 3 ? '~' : '*'}1\r\n+optional\r\n`,
        ],
      ],
      protocol,
    )

  test('the exact reply for PING, however it is asked for', async () => {
    const conn = await connect(2)
    const reply = `*2\r\n${ping(2)}`
    await expectReply(conn, ['COMMAND', 'DOCS', 'ping'], reply)
    await expectReply(conn, ['command', 'docs', 'PiNg'], reply)
    // Unknown names are skipped, repeated ones repeated.
    await expectReply(
      conn,
      ['COMMAND', 'DOCS', 'nosuch', 'ping', 'client|no', 'ping|x', 'PING'],
      `*4\r\n${ping(2)}${ping(2)}`,
    )
    await expectReply(conn, ['COMMAND', 'DOCS', 'nosuch'], '*0\r\n')
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('COMMAND', 'DOCS', 'ping')", '0'],
      reply,
    )
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['COMMAND', 'DOCS', 'ping'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${reply}`)

    const resp3 = await connect(3)
    await expectReply(resp3, ['COMMAND', 'DOCS', 'ping'], `%1\r\n${ping(3)}`)
  })

  test('the deprecation of GETSET', async () => {
    const conn = await connect(3)
    const deprecated = profile !== 'valkey-9.0'
    conn.write(commandFrame('COMMAND', 'DOCS', 'getset'))
    const reply = (await conn.readRawFrame()).toString()
    assert.strictEqual(
      reply.includes(
        '$9\r\ndoc_flags\r\n~1\r\n+deprecated\r\n' +
          '$16\r\ndeprecated_since\r\n$5\r\n6.2.0\r\n' +
          '$11\r\nreplaced_by\r\n$30\r\n`SET` with the `!GET` argument\r\n',
      ),
      deprecated,
    )
  })
})
