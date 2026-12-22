import { describe, test } from 'node:test'
import assert from 'node:assert'
import { once } from 'node:events'
import { connect } from 'node:net'
import type { Duplex } from 'node:stream'
import {
  RedisResult,
  RedisServerState,
  RedisValue,
  createRedisCommandExecutor,
  encodeRedisResult,
} from '../src/internal'
import { encodeRedisResultChunks } from '../src/core/resp-encoder'
import { createVirtualConnection } from '../src/core/transports/virtual-connection'
import { createRedisServer } from '../src/mock'
import { commandFrame } from './shared-test-helpers'

/**
 * Replies to a negative SRANDMEMBER / HRANDFIELD / ZRANDMEMBER count are drawn
 * while they are written, so no count exhausts memory (#706).
 */
const ENDLESS = Number.MAX_SAFE_INTEGER
const LEAST_COUNT = '-9223372036854775807'
const CHUNK = 64 * 1024

const bulk = (text: string) => RedisValue.bulkString(Buffer.from(text))

/** The first `count` chunks of a reply, which need not end. */
function firstChunks(
  value: RedisValue,
  count: number,
  version: 2 | 3 = 2,
): string[] {
  const chunks: string[] = []
  const result = RedisResult.create(value)
  for (const chunk of encodeRedisResultChunks(result, { version })) {
    chunks.push(chunk.toString())
    if (chunks.length === count) break
  }
  return chunks
}

/** Read at least `bytes` from `socket`; resolves to the first chunk's text. */
async function readAtLeast(socket: Duplex, bytes: number): Promise<string> {
  let head = ''
  let size = 0
  while (size < bytes) {
    const [chunk] = (await once(socket, 'data')) as [Buffer]
    head ||= chunk.toString('latin1', 0, 64)
    size += chunk.length
  }
  return head
}

describe('random picks replies', () => {
  test('are encoded chunk by chunk, however many there are', () => {
    const picks = RedisValue.randomPicks([bulk('a')], ENDLESS)
    const [header, ...chunks] = firstChunks(picks, 4)

    assert.strictEqual(header, `*${ENDLESS}\r\n`)
    for (const chunk of chunks) {
      assert.ok(chunk.length >= CHUNK && chunk.length < CHUNK + 7)
      assert.match(chunk, /^(\$1\r\na\r\n)+$/)
    }
  })

  test('stay chunked as a reply inside EXEC', () => {
    const exec = RedisValue.array([
      RedisValue.integer(1),
      RedisValue.randomPicks([bulk('a')], ENDLESS),
    ])
    const chunks = firstChunks(exec, 4)

    assert.deepStrictEqual(chunks.slice(0, 3), [
      '*2\r\n',
      ':1\r\n',
      `*${ENDLESS}\r\n`,
    ])
    assert.match(chunks[3], /^(\$1\r\na\r\n)+$/)
  })

  test('nest pairs on RESP3 and flatten them on RESP2', () => {
    const pairs = RedisValue.randomPairs([[bulk('m'), RedisValue.double(1)]], 2)
    assert.strictEqual(
      firstChunks(pairs, 9).join(''),
      `*4\r\n${'$1\r\nm\r\n$1\r\n1\r\n'.repeat(2)}`,
    )
    assert.strictEqual(
      firstChunks(pairs, 9, 3).join(''),
      `*2\r\n${'*2\r\n$1\r\nm\r\n,1\r\n'.repeat(2)}`,
    )
  })

  test('are written whole by encodeRedisResult()', () => {
    const picks = RedisValue.randomPicks([bulk('a'), bulk('b')], 50_000)
    const encoded = encodeRedisResult(RedisResult.create(picks))
    assert.strictEqual(encoded.length, '*50000\r\n'.length + 50_000 * 7)
  })

  test('share their members when a reader takes them all', () => {
    const choices = [bulk('a'), bulk('b')]
    const picks = RedisValue.randomPicks(choices, 1000)
    assert.ok(picks.kind === 'array')
    assert.strictEqual(picks.items.length, 1000)
    assert.strictEqual(picks.items, picks.items)
    assert.deepStrictEqual(new Set(picks.items), new Set(choices))
  })
})

describe('an endless random picks reply', () => {
  test('leaves the server serving others, and ends with its client', async () => {
    const server = await createRedisServer()
    try {
      const other = connect(server.port, server.host)
      other.write(commandFrame('SADD', 's', 'a', 'b'))
      assert.strictEqual(await readAtLeast(other, 4), ':2\r\n')

      for (const command of [
        [commandFrame('SRANDMEMBER', 's', LEAST_COUNT)],
        [
          commandFrame('MULTI'),
          commandFrame('SRANDMEMBER', 's', LEAST_COUNT),
          commandFrame('EXEC'),
        ],
      ]) {
        const client = connect(server.port, server.host)
        client.write(Buffer.concat(command))
        const head = await readAtLeast(client, 8 * 1024 * 1024)
        assert.doesNotMatch(head, /-ERR/)
        client.pause()

        other.write(commandFrame('PING'))
        assert.strictEqual(await readAtLeast(other, 7), '+PONG\r\n')
        client.destroy()
      }

      // Neither reply keeps its session once the client is gone.
      const deadline = Date.now() + 5000
      for (;;) {
        other.write(commandFrame('INFO', 'clients'))
        const [info] = (await once(other, 'data')) as [Buffer]
        if (info.includes('connected_clients:1\r\n')) break
        assert.ok(Date.now() < deadline, info.toString())
      }
      other.destroy()
    } finally {
      await server.close()
    }
  })

  test('gives the event loop its turn on the in-process wire', async () => {
    const connection = createVirtualConnection({
      state: new RedisServerState(),
      executor: createRedisCommandExecutor(),
    })
    const client = connection.clientSocket
    client.write(commandFrame('SADD', 's', 'a', 'b'))
    assert.strictEqual(await readAtLeast(client, 4), ':2\r\n')

    client.resume()
    client.write(commandFrame('SRANDMEMBER', 's', LEAST_COUNT))
    await new Promise(resolve => setTimeout(resolve, 20))
    client.destroy()
    await connection.done
  })
})
