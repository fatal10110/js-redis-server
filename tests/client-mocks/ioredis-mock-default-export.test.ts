import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire, Module } from 'node:module'
import type { Redis } from 'ioredis'
import { createIoredisMock } from '../../src/client-mocks/ioredis-mock'

// Own file on purpose: `node --test` runs each file in a fresh process, and the
// stub below must be in place before anything else loads the real `ioredis`.
//
// It stands in for ioredis 5.0.0 (#757): the module itself is the client class,
// with `default`, `Cluster` and `AbstractConnector` on it and no `Redis` export
// (`built/index.js`: `exports = module.exports = require('./Redis').default`).

const mockRequire = createRequire(
  require.resolve('../../src/client-mocks/ioredis-mock'),
)
const ioredisPath = mockRequire.resolve('ioredis')
const installed = mockRequire('ioredis') as typeof import('ioredis')

class LegacyRedis extends installed.Redis {
  static readonly default = LegacyRedis
  static readonly Cluster = installed.Cluster
  static readonly AbstractConnector = installed.AbstractConnector
}

// A real `Module`: Node 22.6 reads its `path` when it is `import()`ed.
mockRequire.cache[ioredisPath] = Object.assign(new Module(ioredisPath), {
  filename: ioredisPath,
  loaded: true,
  exports: LegacyRedis,
})

test('an ioredis with no `Redis` export is built from its default export', async () => {
  const redis = (await createIoredisMock()) as Redis
  try {
    assert.ok(redis instanceof LegacyRedis)
    assert.strictEqual(await redis.set('k', 'v'), 'OK')
    assert.strictEqual(await redis.get('k'), 'v')
  } finally {
    await redis.quit()
  }
})
