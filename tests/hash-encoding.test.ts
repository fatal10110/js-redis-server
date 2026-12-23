import { describe, test } from 'node:test'
import assert from 'node:assert'
import { createInMemoryClient, seedStandalone } from '../src'
import { RedisServerState, createHashData } from '../src/internal'
import {
  DEFAULT_HASH_ENCODING_RULES,
  hashEncoding,
  prepareHashForAdd,
  prepareHashForFieldTtl,
  writeHashField,
  type HashEncodingRules,
} from '../src/state/hash-encoding'

// A small hash is a listpack, which HSCAN answers whole, and a large one a
// hashtable, which it pages (#657). The wire behavior is pinned per profile in
// tests-integration/compatibility/scan-iteration.test.ts; these cover the
// configured limits, which a shared real server cannot be probed for.

function pair(field: string, value = '1') {
  return { field: Buffer.from(field), value: Buffer.from(value) }
}

describe('hash encoding helpers', () => {
  const rules: HashEncodingRules = {
    ...DEFAULT_HASH_ENCODING_RULES,
    maxEntries: 2,
    maxValue: 3,
  }

  test('a hash past the entry limit is a hashtable, and stays one', () => {
    const hash = createHashData()
    writeHashField(hash, pair('a'), rules)
    writeHashField(hash, pair('b'), rules)
    writeHashField(hash, pair('b', '2'), rules)
    assert.strictEqual(hashEncoding(hash), 'listpack')
    writeHashField(hash, pair('c'), rules)
    assert.strictEqual(hashEncoding(hash), 'hashtable')
    hash.fields.clear()
    writeHashField(hash, pair('a'), rules)
    assert.strictEqual(hashEncoding(hash), 'hashtable')
  })

  test('a long field or value converts on write only from 7.0', () => {
    for (const long of [pair('long'), pair('a', 'long')]) {
      const hash = createHashData()
      writeHashField(hash, long, rules)
      assert.strictEqual(hashEncoding(hash), 'hashtable')

      const legacy = createHashData()
      writeHashField(legacy, long, { ...rules, lengthCheckOnWrite: false })
      assert.strictEqual(hashEncoding(legacy), 'listpack')
    }
  })

  test('the pair count converts up front only from 7.2', () => {
    const pairs = [pair('a'), pair('a'), pair('a')]
    const hash = createHashData()
    prepareHashForAdd(hash, pairs, rules)
    assert.strictEqual(hashEncoding(hash), 'hashtable')

    const legacy = createHashData()
    prepareHashForAdd(legacy, pairs, { ...rules, sizeHint: false })
    assert.strictEqual(hashEncoding(legacy), 'listpack')
  })

  test('a listpackex past the entry limit is a hashtable', () => {
    const hash = createHashData()
    prepareHashForFieldTtl(hash, { ...rules, fieldTtlHashtable: true })
    assert.strictEqual(hashEncoding(hash), 'listpack')
    prepareHashForFieldTtl(hash, rules)
    assert.strictEqual(hashEncoding(hash), 'listpackex')
    for (const field of ['a', 'b']) writeHashField(hash, pair(field), rules)
    assert.strictEqual(hashEncoding(hash), 'listpackex')
    writeHashField(hash, pair('c'), rules)
    assert.strictEqual(hashEncoding(hash), 'hashtable')
    prepareHashForFieldTtl(hash, rules)
    assert.strictEqual(hashEncoding(hash), 'hashtable')
  })
})

describe('hash encoding through the server', () => {
  test('CONFIG SET limits apply from the next write', async () => {
    const client = await createInMemoryClient()
    try {
      await client.command('HSET', 'h', 'a', '1', 'b', '2', 'c', '3')
      await client.command('SADD', 's', 'a', 'b', 'c')
      await client.command('CONFIG', 'SET', 'hash-max-listpack-entries', '2')
      await client.command('CONFIG', 'SET', 'set-max-listpack-entries', '2')
      for (const [scan, key] of [
        ['HSCAN', 'h'],
        ['SSCAN', 's'],
      ]) {
        const [cursor] = (await client.command(
          scan,
          key,
          '0',
          'COUNT',
          '1',
        )) as [string]
        assert.strictEqual(String(cursor), '0', scan)
      }

      await client.command('HSET', 'h', 'a', '2')
      await client.command('SADD', 's', 'd')
      for (const [scan, key] of [
        ['HSCAN', 'h'],
        ['SSCAN', 's'],
      ]) {
        const [cursor] = (await client.command(
          scan,
          key,
          '0',
          'COUNT',
          '1',
        )) as [string]
        assert.notStrictEqual(String(cursor), '0', scan)
      }
    } finally {
      await client.close()
    }
  })

  test('a seeded hash past the limit is a hashtable', async () => {
    const state = new RedisServerState()
    const value = Object.fromEntries(
      Array.from({ length: 513 }, (_, i) => [`f${i}`, i]),
    )
    await seedStandalone(state, [
      { key: 'large', type: 'hash', value },
      { key: 'small', type: 'hash', value: { a: 1 } },
    ])
    const large = state.getDatabase(0).getHash(Buffer.from('large'))
    const small = state.getDatabase(0).getHash(Buffer.from('small'))
    assert.strictEqual(hashEncoding(large!), 'hashtable')
    assert.strictEqual(hashEncoding(small!), 'listpack')
  })
})
