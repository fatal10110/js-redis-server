import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { needsCluster, TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

// #712: the wire types of CLUSTER INFO / NODES / SLOTS. Probed on one-node
// clusters of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0:
// - INFO and NODES are verbatim strings (`txt`), a bulk string at RESP2;
// - a SLOTS node entry has a metadata map from redis 7.0.0 (cluster.c
//   addNodeToNodeReply), an empty array at RESP2; 6.2 stops at the node id.
//
// To run it against another real server than CI's cluster, point
// REDIS_CLUSTER_PORTS at one node that has slots.

const testRunner = new TestRunner()

const suite = `CLUSTER reply types (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  for (const version of [2, 3] as const) {
    describe(`RESP${version}`, () => {
      let conn: RawRedisConnection

      before(async () => {
        const ports = await testRunner.setupRawCluster()
        conn = await RawRedisConnection.connect('127.0.0.1', ports[0])
        await reply('HELLO', String(version))
      })

      after(() => conn?.close())

      async function reply(...args: string[]): Promise<string> {
        conn.write(commandFrame(...args))
        return (await conn.readRawFrame()).toString()
      }

      /** Asserts `frame` is the text reply whose body starts with `body`. */
      function assertText(frame: string, body: RegExp): void {
        const header = version === 3 ? /^=(\d+)\r\ntxt:/ : /^\$(\d+)\r\n/
        const match = header.exec(frame)
        assert.ok(match, frame)
        const payload = frame.slice(frame.indexOf('\r\n') + 2, -2)
        assert.strictEqual(Buffer.byteLength(payload), Number(match[1]))
        assert.match(frame.slice(match[0].length), body)
      }

      test('CLUSTER INFO', async () => {
        assertText(await reply('CLUSTER', 'INFO'), /^cluster_state:/)
      })

      test('CLUSTER NODES', async () => {
        assertText(await reply('CLUSTER', 'NODES'), /^\S+ \S*:\d+@\d+/)
      })

      test('CLUSTER INFO inside MULTI', async () => {
        await reply('MULTI')
        assert.strictEqual(await reply('CLUSTER', 'INFO'), '+QUEUED\r\n')
        const exec = await reply('EXEC')
        assert.ok(exec.startsWith('*1\r\n'), exec)
        assertText(exec.slice(4), /^cluster_state:/)
      })

      test('CLUSTER SLOTS node entries', async () => {
        const frame = await reply('CLUSTER', 'SLOTS')
        const metadata =
          activeProfile === 'redis-6.2'
            ? ''
            : version === 3
              ? '%0\r\n'
              : '*0\r\n'
        const length = activeProfile === 'redis-6.2' ? 3 : 4
        const bulk = '\\$\\d+\\r\\n[^\\r]*\\r\\n'
        const node = `\\*${length}\\r\\n${bulk}:\\d+\\r\\n${bulk}${metadata.replace('*', '\\*')}`
        assert.match(
          frame,
          new RegExp(
            `^\\*\\d+\\r\\n(\\*\\d+\\r\\n:\\d+\\r\\n:\\d+\\r\\n(${node})+)+$`,
          ),
        )
      })
    })
  }

  after(() => testRunner.cleanup())
})
