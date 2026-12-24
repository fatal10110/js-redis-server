import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * The vector set commands (#347) but VSIM (vsim.test.ts), VLINKS
 * (vlinks.test.ts) and VISMEMBER (vismember.test.ts), captured from
 * redis-server 8.0.0, the only profile that has them. VINFO's max-level is random on a real server and its uids depend on what
 * ran before, so those are not compared. A count of INT64_MIN for VRANDMEMBER
 * crashes a real 8.0.0: never send it here.
 */
const testRunner = new TestRunner()

const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const BAD_VECTOR = '-ERR invalid vector specification\r\n'
const BAD_OPTION = '-ERR invalid option after element\r\n'
const OK = '+OK\r\n'

const arity = (name: string) =>
  `-ERR wrong number of arguments for '${name}' command\r\n`
const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`
const bulks = (...texts: string[]) =>
  `*${texts.length}\r\n${texts.map(bulk).join('')}`

function floats(...values: number[]): Buffer {
  const blob = Buffer.alloc(values.length * 4)
  values.forEach((value, i) => blob.writeFloatLE(value, i * 4))
  return blob
}

describe(
  `vector sets (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile !== 'redis-8.0' && 'Redis 8.0 only' },
  () => {
    let conn: RawRedisConnection
    let resp3: RawRedisConnection
    let port: number

    before(async () => {
      port = await testRunner.setupRawStandalone()
      conn = await RawRedisConnection.connect('127.0.0.1', port)
      resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      await reply3('HELLO', '3')
    })

    after(async () => {
      conn?.close()
      resp3?.close()
      await testRunner.cleanup()
    })

    async function exchange(
      on: RawRedisConnection,
      args: (string | Buffer)[],
    ): Promise<string> {
      on.write(commandFrame(...args))
      return (await on.readRawFrame()).toString('latin1')
    }
    const reply = (...args: (string | Buffer)[]) => exchange(conn, args)
    const reply3 = (...args: (string | Buffer)[]) => exchange(resp3, args)

    const fresh = () => `vset:${randomKey()}`

    /** A new key with element `a` = [1, 2, 3], and `options`. */
    async function sample(...options: string[]): Promise<string> {
      const key = fresh()
      assert.strictEqual(
        await reply('VADD', key, 'VALUES', '3', '1', '2', '3', 'a', ...options),
        ':1\r\n',
      )
      return key
    }

    async function string(): Promise<string> {
      const key = fresh()
      assert.strictEqual(await reply('SET', key, 'x'), OK)
      return key
    }

    /** VINFO by field, on RESP2. */
    async function info(key: string): Promise<Record<string, string>> {
      const [header, ...parts] = (await reply('VINFO', key)).split('\r\n')
      assert.strictEqual(header, '*18')
      const fields: Record<string, string> = {}
      for (let i = 0; i < 18; i += 2) fields[parts[i]] = parts[i + 1]
      return fields
    }

    describe('VADD', () => {
      test('adds an element once and replaces its vector after that', async () => {
        const key = fresh()
        const add = (...values: string[]) => [
          'VADD',
          key,
          'VALUES',
          '2',
          ...values,
          'a',
        ]
        assert.strictEqual(await reply(...add('3', '4')), ':1\r\n')
        assert.strictEqual(await reply(...add('4', '3')), ':0\r\n')
        assert.strictEqual(await reply('VCARD', key), ':1\r\n')
        assert.strictEqual(
          await reply('VEMB', key, 'a'),
          bulks('4', '2.992125988006592'),
        )
        assert.strictEqual(await reply3(...add('1', '1')), '#f\r\n')
        assert.strictEqual(
          await reply3('VADD', key, 'VALUES', '2', '1', '1', 'b'),
          '#t\r\n',
        )
      })

      test('takes an FP32 blob', async () => {
        const key = fresh()
        const add = (blob: Buffer | string) =>
          reply('VADD', key, 'fp32', blob, 'a', 'NOQUANT')
        assert.strictEqual(await add(''), BAD_VECTOR)
        assert.strictEqual(await add('12345'), BAD_VECTOR)
        assert.strictEqual(await add(floats(1, 2, 3)), ':1\r\n')
        assert.strictEqual(await reply('VEMB', key, 'a'), bulks('1', '2', '3'))
      })

      test('refuses a malformed vector before anything else', async () => {
        const key = await string()
        for (const args of [
          ['VALUES', '0', '1', 'a'],
          ['VALUES', 'x', '1', 'a'],
          ['VALUES', '+1', '1', 'a'],
          ['VALUES', '3', '1', '2'],
          ['VALUES', '1', 'abc', 'a'],
          ['VALUES', '1', 'nan', 'a'],
          ['VALUES', '1', ' 1', 'a'],
          ['VALUES', '1', '1e400', 'a'],
          ['CAS', 'VALUES', '1', '1', 'a'],
          ['FP16', '1', 'a'],
          ['REDUCE', '0', 'VALUES', '1', '1', 'a'],
          ['REDUCE', 'x', 'VALUES', '1', '1', 'a'],
          ['REDUCE', '2', 'FP32'],
        ]) {
          assert.strictEqual(await reply('VADD', key, ...args), BAD_VECTOR)
        }
      })

      test('refuses a missing element as a wrong number of arguments', async () => {
        const key = fresh()
        for (const args of [
          [],
          [key],
          [key, 'VALUES', '1'],
          [key, 'VALUES', '2', '1', '2'],
          [key, 'REDUCE', '2', 'VALUES', '1', '1'],
        ]) {
          assert.strictEqual(await reply('vadd', ...args), arity('VADD'))
        }
      })

      test('checks its options before the type of the key', async () => {
        const key = await string()
        const add = (...options: string[]) =>
          reply('VADD', key, 'VALUES', '1', '1', 'a', ...options)
        for (const ef of ['0', '-1', '1000001', 'x']) {
          assert.strictEqual(await add('EF', ef), '-ERR invalid EF\r\n')
        }
        for (const m of ['3', '4097', 'x']) {
          assert.strictEqual(await add('M', m), '-ERR invalid M\r\n')
        }
        for (const option of ['EF', 'M', 'SETATTR', 'FOO']) {
          assert.strictEqual(await add(option), BAD_OPTION)
        }
        assert.strictEqual(
          await add('cas', 'ef', '1000000', 'm', '4096', 'setattr', 'x', 'bin'),
          WRONG_TYPE,
        )
      })

      test('lets the last of repeated options win', async () => {
        const key = await sample('BIN', 'Q8', 'NOQUANT', 'M', '4', 'M', '8')
        const fields = await info(key)
        assert.strictEqual(fields['+quant-type'], '+f32')
        assert.strictEqual(fields['+hnsw-m'], ':8')
      })

      test('refuses what does not match the existing set', async () => {
        const key = await sample()
        const add = (dim: number, ...options: string[]) =>
          reply(
            'VADD',
            key,
            'VALUES',
            String(dim),
            ...Array.from({ length: dim }, () => '1'),
            'b',
            ...options,
          )
        assert.strictEqual(
          await add(2, 'NOQUANT', 'M', '8'),
          '-ERR asked quantization mismatch with existing vector set\r\n',
        )
        assert.strictEqual(
          await add(2, 'M', '8'),
          '-ERR asked M value mismatch with existing vector set\r\n',
        )
        assert.strictEqual(
          await add(2),
          '-ERR Vector dimension mismatch - got 2 but set has 3\r\n',
        )
        assert.strictEqual(
          await reply(
            ...['VADD', key, 'REDUCE', '3', 'VALUES', '3', '1', '1', '1', 'b'],
          ),
          '-ERR cannot add projection to existing set without projection\r\n',
        )
        assert.strictEqual(await reply('VCARD', key), ':1\r\n')
      })

      test('projects with REDUCE', async () => {
        const key = fresh()
        const add = (reduce: string[], ...values: string[]) =>
          reply(
            ...['VADD', key, ...reduce, 'VALUES', String(values.length)],
            ...values,
            ...['a', 'NOQUANT'],
          )
        const reduce = ['REDUCE', '2']
        assert.strictEqual(await add(reduce, '1', '2', '3', '4'), ':1\r\n')
        assert.strictEqual(await reply('VEMB', key, 'a'), bulks('5', '-1'))
        assert.strictEqual(await reply('VDIM', key), ':2\r\n')
        assert.strictEqual((await info(key))['+projection-input-dim'], ':4')
        assert.strictEqual(
          await add([], '1', '2'),
          '-ERR Vector dimension mismatch - got 2 but set has 2\r\n',
        )
        assert.strictEqual(
          await add(['REDUCE', '3'], '1', '2', '3', '4'),
          '-ERR Vector dimension mismatch - got 4 but set has 2\r\n',
        )
        assert.strictEqual(
          await add(reduce, '1', '2'),
          '-ERR Input dimension mismatch for projection - got 2 but projection expects 4\r\n',
        )
        assert.strictEqual(
          await reply(
            ...['VADD', fresh(), 'REDUCE', '5', 'VALUES', '2', '1', '2', 'a'],
          ),
          ':1\r\n',
        )
      })
    })

    describe('VEMB', () => {
      const vector = ['5', '0.1', '-3', '2.5', '7', '-0.33']
      const cases: [string, string, string][] = [
        [
          'Q8',
          bulks(
            '0.11023622006177902',
            '-2.9763779640197754',
            '2.4803149700164795',
            '7',
            '-0.33070868253707886',
          ),
          `*4\r\n+int8\r\n${bulk('\x02\xca-\x7f\xfa')}` +
            `${bulk('8.02302360534668')}${bulk('0.8724890351295471')}`,
        ],
        [
          'NOQUANT',
          bulks(
            '0.10000000149011612',
            '-3',
            '2.5',
            '7',
            '-0.33000001311302185',
          ),
          `*3\r\n+f32\r\n${bulk(
            'Y6L<\xf3r\xbf\xbeu\x8a\x9f>q[_?\xa3y(\xbd',
          )}${bulk('8.02302360534668')}`,
        ],
        [
          'BIN',
          bulks('1', '-1', '1', '1', '-1'),
          `*3\r\n+bin\r\n${bulk('\r\0\0\0\0\0\0\0')}` +
            `${bulk('8.02302360534668')}`,
        ],
      ]
      for (const [quantization, decoded, raw] of cases) {
        test(`replies a ${quantization} vector`, async () => {
          const key = fresh()
          await reply('VADD', key, 'VALUES', ...vector, 'a', quantization)
          assert.strictEqual(await reply('VEMB', key, 'a'), decoded)
          assert.strictEqual(await reply('VEMB', key, 'a', 'raw', 'RAW'), raw)
        })
      }

      test('replies doubles on RESP3', async () => {
        const key = fresh()
        await reply('VADD', key, 'VALUES', '2', '1', '1', 'a')
        assert.strictEqual(
          await reply3('VEMB', key, 'a'),
          '*2\r\n,0.9999999403953552\r\n,0.9999999403953552\r\n',
        )
        assert.strictEqual(
          await reply3('VEMB', key, 'a', 'RAW'),
          '*4\r\n+int8\r\n$2\r\n\x7f\x7f\r\n,1.4142135381698608\r\n,0.7071067690849304\r\n',
        )
      })

      test('handles zero and infinite vectors', async () => {
        const key = fresh()
        await reply('VADD', key, 'VALUES', '2', '0', '0', 'zero')
        await reply('VADD', key, 'VALUES', '2', 'inf', '1', 'inf')
        assert.strictEqual(await reply('VEMB', key, 'zero'), bulks('0', '0'))
        assert.strictEqual(
          await reply('VEMB', key, 'zero', 'RAW'),
          `*4\r\n+int8\r\n${bulk('\0\0')}${bulk('1')}${bulk('0')}`,
        )
        assert.strictEqual(await reply('VEMB', key, 'inf'), bulks('nan', 'nan'))
        assert.strictEqual(
          await reply('VEMB', key, 'inf', 'RAW'),
          `*4\r\n+int8\r\n${bulk('\0\0')}${bulk('inf')}${bulk('0')}`,
        )
      })

      test('checks its options first, then the key', async () => {
        const key = await string()
        assert.strictEqual(await reply('VEMB', key), arity('VEMB'))
        assert.strictEqual(
          await reply('VEMB', key, 'a', 'RAW', 'x'),
          '-ERR invalid option\r\n',
        )
        assert.strictEqual(await reply('VEMB', key, 'a'), WRONG_TYPE)
        assert.strictEqual(await reply('VEMB', fresh(), 'a'), '$-1\r\n')
        assert.strictEqual(await reply('VEMB', await sample(), 'x'), '$-1\r\n')
        assert.strictEqual(await reply3('VEMB', fresh(), 'a'), '_\r\n')
      })
    })

    test('VREM removes an element, and the key with the last one', async () => {
      const key = await sample()
      await reply('VADD', key, 'VALUES', '3', '1', '1', '1', 'b')
      assert.strictEqual(await reply('VREM', key, 'x'), ':0\r\n')
      assert.strictEqual(await reply('VREM', key, 'b'), ':1\r\n')
      assert.strictEqual(await reply3('VREM', key, 'b'), '#f\r\n')
      assert.strictEqual(await reply('VCARD', key), ':1\r\n')
      assert.strictEqual(await reply3('VREM', key, 'a'), '#t\r\n')
      assert.strictEqual(await reply('EXISTS', key), ':0\r\n')
      assert.strictEqual(await reply('VREM', key, 'a'), ':0\r\n')
      assert.strictEqual(await reply('VREM', await string(), 'a'), WRONG_TYPE)
      assert.strictEqual(await reply('VREM', key), arity('VREM'))
      assert.strictEqual(await reply('VREM', key, 'a', 'b'), arity('VREM'))
    })

    test('VCARD and VDIM', async () => {
      const key = await sample()
      assert.strictEqual(await reply('VCARD', key), ':1\r\n')
      assert.strictEqual(await reply('VDIM', key), ':3\r\n')
      assert.strictEqual(await reply('VCARD', fresh()), ':0\r\n')
      assert.strictEqual(
        await reply('VDIM', fresh()),
        '-ERR key does not exist\r\n',
      )
      for (const name of ['VCARD', 'VDIM']) {
        assert.strictEqual(await reply(name, await string()), WRONG_TYPE)
        assert.strictEqual(await reply(name), arity(name))
        assert.strictEqual(await reply(name, key, 'x'), arity(name))
      }
    })

    test('attributes are kept verbatim, and removed by an empty string', async () => {
      const key = await sample('SETATTR', 'notjson')
      const update = (...options: string[]) =>
        reply('VADD', key, 'VALUES', '3', '3', '2', '1', 'a', ...options)
      const attributes = () => reply('VGETATTR', key, 'a')
      const count = async () => (await info(key))['+attributes-count']

      assert.strictEqual(await attributes(), bulk('notjson'))
      assert.strictEqual(await update(), ':0\r\n')
      assert.strictEqual(await attributes(), bulk('notjson'))
      assert.strictEqual(await update('SETATTR', '{"x":1}'), ':0\r\n')
      assert.strictEqual(await attributes(), bulk('{"x":1}'))
      assert.strictEqual(await count(), ':1')
      assert.strictEqual(await update('SETATTR', ''), ':0\r\n')
      assert.strictEqual(await attributes(), '$-1\r\n')
      assert.strictEqual(await count(), ':0')

      assert.strictEqual(await reply('VSETATTR', key, 'a', 'y'), ':1\r\n')
      assert.strictEqual(await reply3('VSETATTR', key, 'a', 'y'), '#t\r\n')
      assert.strictEqual(await attributes(), bulk('y'))
      assert.strictEqual(await reply('VSETATTR', key, 'a', ''), ':1\r\n')
      assert.strictEqual(await reply3('VGETATTR', key, 'a'), '_\r\n')

      assert.strictEqual(await reply3('VSETATTR', key, 'x', 'y'), '#f\r\n')
      assert.strictEqual(await reply('VSETATTR', fresh(), 'x', 'y'), ':0\r\n')
      assert.strictEqual(await reply('VGETATTR', key, 'x'), '$-1\r\n')
      assert.strictEqual(await reply('VGETATTR', fresh(), 'x'), '$-1\r\n')
      const other = await string()
      assert.strictEqual(await reply('VSETATTR', other, 'a', 'y'), WRONG_TYPE)
      assert.strictEqual(await reply('VGETATTR', other, 'a'), WRONG_TYPE)
      assert.strictEqual(await reply('VSETATTR', key, 'a'), arity('VSETATTR'))
      assert.strictEqual(await reply('VGETATTR', key), arity('VGETATTR'))
    })

    test('a new element keeps the empty attributes it is given', async () => {
      const key = await sample('SETATTR', '')
      assert.strictEqual(await reply('VGETATTR', key, 'a'), bulk(''))
      assert.strictEqual((await info(key))['+attributes-count'], ':1')
    })

    test('VRANDMEMBER', async () => {
      const key = await sample()
      await reply('VADD', key, 'VALUES', '3', '1', '1', '1', 'b')
      const both = [bulks('a', 'b'), bulks('b', 'a')]
      assert.ok(
        [bulk('a'), bulk('b')].includes(await reply('VRANDMEMBER', key)),
      )
      assert.ok(both.includes(await reply('VRANDMEMBER', key, '2')))
      assert.ok(both.includes(await reply3('VRANDMEMBER', key, '10')))
      assert.match(
        await reply('VRANDMEMBER', key, '-5'),
        /^\*5\r\n(\$1\r\n[ab]\r\n){5}$/,
      )

      assert.strictEqual(await reply('VRANDMEMBER', fresh()), '$-1\r\n')
      assert.strictEqual(await reply3('VRANDMEMBER', fresh()), '_\r\n')
      assert.strictEqual(await reply('VRANDMEMBER', fresh(), '2'), '*0\r\n')
      const other = await string()
      assert.strictEqual(await reply('VRANDMEMBER', other, '0'), '*0\r\n')
      assert.strictEqual(await reply('VRANDMEMBER', other, '1'), WRONG_TYPE)
      for (const count of ['x', '1.5', '9223372036854775808']) {
        assert.strictEqual(
          await reply('VRANDMEMBER', other, count),
          '-ERR COUNT value is not an integer\r\n',
        )
      }
      assert.strictEqual(
        await reply('VRANDMEMBER', key, '1', '2'),
        arity('VRANDMEMBER'),
      )
    })

    test('VINFO', async () => {
      const key = await sample('SETATTR', '{}')
      const stable = (text: string) =>
        text.replace(/\+(max-level|vset-uid)\r\n:\d+/g, '+$1\r\n:N')
      const body =
        '+quant-type\r\n+int8\r\n+hnsw-m\r\n:16\r\n+vector-dim\r\n:3\r\n' +
        '+projection-input-dim\r\n:0\r\n+size\r\n:1\r\n+max-level\r\n:N\r\n' +
        '+attributes-count\r\n:1\r\n+vset-uid\r\n:N\r\n' +
        '+hnsw-max-node-uid\r\n:1\r\n'
      assert.strictEqual(stable(await reply('VINFO', key)), `*18\r\n${body}`)
      assert.strictEqual(stable(await reply3('VINFO', key)), `%9\r\n${body}`)

      // Replacing a vector makes a new node.
      await reply('VADD', key, 'VALUES', '3', '1', '1', '1', 'a')
      assert.strictEqual((await info(key))['+hnsw-max-node-uid'], ':2')

      assert.strictEqual(await reply('VINFO', fresh()), '*-1\r\n')
      assert.strictEqual(await reply3('VINFO', fresh()), '_\r\n')
      assert.strictEqual(await reply('VINFO', await string()), WRONG_TYPE)
      assert.strictEqual(await reply('VINFO'), arity('VINFO'))
    })

    describe('as a key', () => {
      test('TYPE, OBJECT ENCODING, SCAN and commands of other types', async () => {
        const key = await sample()
        assert.strictEqual(await reply('TYPE', key), '+vectorset\r\n')
        assert.strictEqual(await reply('OBJECT', 'ENCODING', key), bulk('raw'))
        assert.strictEqual(await reply('SORT', key), WRONG_TYPE)
        assert.strictEqual(await reply('GET', key), WRONG_TYPE)

        const found: string[] = []
        let cursor = '0'
        do {
          const page = await reply(
            ...['SCAN', cursor, 'MATCH', key, 'TYPE', 'VectorSet'],
          )
          const parts = page.split('\r\n')
          cursor = parts[2]
          if (parts.includes(key)) found.push(key)
        } while (cursor !== '0')
        assert.deepStrictEqual(found, [key])
      })

      test('MEMORY USAGE', async () => {
        // Keys of one length: `vset:` and a UUID.
        const usage = async (key: string) =>
          Number((await reply('MEMORY', 'USAGE', key)).slice(1))
        const key = await sample()
        const one = await usage(key)
        await reply('VADD', key, 'VALUES', '3', '1', '1', '1', 'b')
        assert.strictEqual((await usage(key)) - one, 686)
        await reply('VSETATTR', key, 'a', 'x'.repeat(50))
        assert.strictEqual((await usage(key)) - one, 686 + 72)
      })

      test('RENAME, EXPIRE, TTL and DEL', async () => {
        const [key, renamed] = [await sample(), fresh()]
        assert.strictEqual(await reply('RENAME', key, renamed), OK)
        assert.strictEqual(await reply('VCARD', renamed), ':1\r\n')
        assert.strictEqual(await reply('EXPIRE', renamed, '100'), ':1\r\n')
        await reply('VADD', renamed, 'VALUES', '3', '1', '1', '1', 'b')
        assert.match(await reply('TTL', renamed), /^:(99|100)\r\n$/)
        assert.strictEqual(await reply('PEXPIRE', renamed, '0'), ':1\r\n')
        assert.strictEqual(await reply('VCARD', renamed), ':0\r\n')
        assert.strictEqual(await reply('DEL', await sample()), ':1\r\n')
      })

      test('COPY is not supported', async () => {
        const [key, target] = [await sample(), await string()]
        const refused = '-ERR not supported for this module key\r\n'
        assert.strictEqual(await reply('COPY', key, fresh()), refused)
        assert.strictEqual(await reply('COPY', key, target), ':0\r\n')
        assert.strictEqual(await reply('COPY', key, target, 'REPLACE'), refused)
        assert.strictEqual(await reply('GET', target), bulk('x'))
      })

      test('DUMP and RESTORE', async () => {
        const key = await sample('SETATTR', '{}')
        await reply('VADD', key, 'VALUES', '3', '1', '-1', '1', '12')
        conn.write(commandFrame('DUMP', key))
        const frame = await conn.readRawFrame()
        const payload = frame.subarray(frame.indexOf('\r\n') + 2, -2)
        const copy = fresh()
        assert.strictEqual(await reply('RESTORE', copy, '0', payload), OK)
        assert.strictEqual(await reply('VCARD', copy), ':2\r\n')
        for (const element of ['a', '12']) {
          for (const query of [
            ['VEMB', element, 'RAW'],
            ['VGETATTR', element],
          ]) {
            const [name, ...rest] = query
            assert.strictEqual(
              await reply(name, copy, ...rest),
              await reply(name, key, ...rest),
            )
          }
        }
      })

      test('RESTORE reads a payload of a real server', async () => {
        // Redis 8.0.0: two linked Q8 elements, b with attributes.
        const payload = Buffer.from(
          '\x07\x81\xbd\xe7-\xa2\xbb\x1e\xb4\x00\x02\x05\x02\x02\x02P\x01' +
            '\x02\x02\x05\x01b\x05\x07{"x":1}\x05\x05\x7f\x7f\x7f\x7f\x7f' +
            '\x02\x08\x02\x02\x02\x01\x02\x01\x02 \x02\x01\x02\x00\x02\x10' +
            '\x02\x81>\xe4\xf9.@\x0f\x1b\xbd\x05\x01a\x05\x00\x05\x05\x02' +
            '\xca-\x7f\xfa\x02\x06\x02\x01\x02\x00\x02\x01\x02 \x02\x02\x02' +
            '\x81?_[qA\x00^N\x00\x0c\x007!\x0c\xf2(WQ\x94',
          'latin1',
        )
        const key = fresh()
        assert.strictEqual(await reply('RESTORE', key, '0', payload), OK)
        assert.strictEqual(await reply('VGETATTR', key, 'b'), bulk('{"x":1}'))
        assert.strictEqual(await reply('VGETATTR', key, 'a'), '$-1\r\n')
        assert.strictEqual(
          await reply('VEMB', key, 'a', 'RAW'),
          `*4\r\n+int8\r\n${bulk('\x02\xca-\x7f\xfa')}` +
            `${bulk('8.02302360534668')}${bulk('0.8724890351295471')}`,
        )
        assert.strictEqual((await info(key))['+hnsw-max-node-uid'], ':2')
      })
    })

    test('announces only a new key and a missed read', async () => {
      const [key, missing] = [fresh(), fresh()]
      const subscriber = await RawRedisConnection.connect('127.0.0.1', port)
      const channels = [key, missing].map(name => `__keyspace@0__:${name}`)
      try {
        for (const channel of channels) {
          await exchange(subscriber, ['SUBSCRIBE', channel])
        }
        assert.strictEqual(
          await reply('CONFIG', 'SET', 'notify-keyspace-events', 'KAnm'),
          OK,
        )
        for (const args of [
          ['VADD', key, 'VALUES', '1', '1', 'a'],
          ['VADD', key, 'VALUES', '1', '2', 'a'],
          ['VSETATTR', key, 'a', 'x'],
          ['EXPIRE', key, '100'],
          ['VREM', key, 'a'],
          ['VREM', missing, 'a'],
          ['VSETATTR', missing, 'a', 'x'],
          ['VRANDMEMBER', missing, '0'],
          ['VEMB', missing, 'a', 'bad'],
          ['VEMB', missing, 'a'],
          ['VRANDMEMBER', missing, '1'],
          ['VSIM', missing, 'ELE'],
          ['VSIM', missing, 'bad', 'x'],
        ]) {
          await reply(...args)
        }
        await reply('PUBLISH', channels[1], 'done')

        const events: string[] = []
        while (events.at(-1) !== 'missing done') {
          const parts = (await subscriber.readRawFrame())
            .toString()
            .split('\r\n')
          events.push(
            `${parts[4] === channels[0] ? 'key' : 'missing'} ${parts[6]}`,
          )
        }
        assert.deepStrictEqual(events, [
          'key new',
          'key expire',
          'missing keymiss',
          'missing keymiss',
          'missing keymiss',
          'missing done',
        ])
      } finally {
        await reply('CONFIG', 'SET', 'notify-keyspace-events', '')
        subscriber.close()
      }
    })

    describe('WATCH', () => {
      async function aborts(
        key: string,
        ...command: string[]
      ): Promise<boolean> {
        await reply('WATCH', key)
        await reply(...command)
        await reply('MULTI')
        await reply('PING')
        return (await reply('EXEC')) === '*-1\r\n'
      }

      test('a write command touches its key even when it changes nothing', async () => {
        const [key, other] = [await sample(), await string()]
        const missing = fresh()
        for (const [watched, ...command] of [
          [key, 'VADD', key, 'VALUES', '3', '1', '1', '1', 'a'],
          [key, 'VADD', key, 'VALUES', '1', '1', 'a'],
          [key, 'VREM', key, 'x'],
          [key, 'VSETATTR', key, 'x', 'y'],
          [key, 'VSETATTR', key, 'a', 'y'],
          [missing, 'VREM', missing, 'x'],
          [missing, 'VSETATTR', missing, 'x', 'y'],
          [other, 'VADD', other, 'VALUES', '1', '1', 'a'],
          [other, 'VREM', other, 'a'],
        ]) {
          assert.ok(await aborts(watched, ...command), command.join(' '))
        }
      })

      test('a refused argument and a read do not', async () => {
        const key = await sample()
        for (const command of [
          ['VADD', key, 'VALUES', '1', 'x', 'a'],
          ['VREM', key],
          ['VEMB', key, 'a'],
          ['VINFO', key],
        ]) {
          assert.ok(!(await aborts(key, ...command)), command.join(' '))
        }
      })
    })

    test('MULTI queues bad arguments, which fail at EXEC', async () => {
      const key = fresh()
      assert.strictEqual(await reply('MULTI'), OK)
      for (const args of [
        ['VADD', key, 'FOO'],
        ['VCARD'],
        ['VADD', key, 'VALUES', '1', '1', 'a', 'CAS'],
      ]) {
        assert.strictEqual(await reply(...args), '+QUEUED\r\n')
      }
      assert.strictEqual(
        await reply('EXEC'),
        `*3\r\n${arity('VADD')}${arity('VCARD')}:1\r\n`,
      )
    })

    test('scripts', async () => {
      const key = fresh()
      const script =
        "return {redis.call('vadd', KEYS[1], 'VALUES', '1', '2', 'a'), " +
        "redis.call('vemb', KEYS[1], 'a'), redis.pcall('vcard')}"
      assert.strictEqual(
        await reply('EVAL', script, '1', key),
        `*3\r\n:1\r\n${bulks('2')}${arity('VCARD')}`,
      )
    })

    describe('COMMAND', () => {
      const keySpec =
        '*6\r\n$5\r\nflags\r\n*3\r\n+RW\r\n+access\r\n+update\r\n' +
        '$12\r\nbegin_search\r\n*4\r\n$4\r\ntype\r\n$5\r\nindex\r\n' +
        '$4\r\nspec\r\n*2\r\n$5\r\nindex\r\n:1\r\n' +
        '$9\r\nfind_keys\r\n*4\r\n$4\r\ntype\r\n$5\r\nrange\r\n' +
        '$4\r\nspec\r\n*6\r\n$7\r\nlastkey\r\n:0\r\n$7\r\nkeystep\r\n:1\r\n' +
        '$5\r\nlimit\r\n:0\r\n'
      const FLAGS: Record<string, string[]> = {
        VADD: ['write', 'denyoom', 'module'],
        VREM: ['write', 'module'],
        VCARD: ['readonly', 'module', 'fast'],
        VDIM: ['readonly', 'module', 'fast'],
        VEMB: ['readonly', 'module', 'fast'],
        VGETATTR: ['readonly', 'module', 'fast'],
        VSETATTR: ['write', 'module', 'fast'],
        VRANDMEMBER: ['readonly', 'module'],
        VINFO: ['readonly', 'module', 'fast'],
      }

      for (const [name, flags] of Object.entries(FLAGS)) {
        test(`INFO and DOCS ${name}`, async () => {
          assert.strictEqual(
            await reply('COMMAND', 'INFO', name.toLowerCase()),
            `*1\r\n*10\r\n${bulk(name)}:-1\r\n` +
              `*${flags.length}\r\n${flags.map(flag => `+${flag}\r\n`).join('')}` +
              `:1\r\n:1\r\n:1\r\n*0\r\n*0\r\n*1\r\n${keySpec}*0\r\n`,
          )
          assert.strictEqual(
            await reply('COMMAND', 'DOCS', name),
            `*2\r\n${bulk(name)}${bulks('group', 'module', 'module', 'vectorset')}`,
          )
        })
      }

      test('LIST and GETKEYS', async () => {
        assert.strictEqual(
          await reply(...'COMMAND LIST FILTERBY PATTERN vad*'.split(' ')),
          bulks('VADD'),
        )
        assert.strictEqual(
          await reply(...'COMMAND GETKEYS vadd k VALUES 1 1 a'.split(' ')),
          bulks('k'),
        )
        const names = await reply(
          ...'COMMAND LIST FILTERBY MODULE VectorSet'.split(' '),
        )
        for (const name of Object.keys(FLAGS)) {
          assert.ok(names.includes(bulk(name)), name)
        }
        assert.strictEqual(
          await reply(...'COMMAND LIST FILTERBY MODULE nope'.split(' ')),
          '*0\r\n',
        )
      })
    })

    test('CLIENT LIST names the command as the table does', async () => {
      const id = (await reply3('CLIENT', 'ID')).slice(1, -2)
      await reply3('vcard', fresh())
      assert.match(await reply('CLIENT', 'LIST', 'ID', id), / cmd=VCARD /)
    })
  },
)
