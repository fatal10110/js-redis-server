import { describe, test } from 'node:test'
import assert from 'node:assert'
import { parseArgs } from '../src/cli'

describe('CLI argument parsing', () => {
  test('uses defaults with no args', () => {
    const options = parseArgs([])
    assert.strictEqual(options.mode, 'single')
    assert.strictEqual(options.port, 6379)
    assert.strictEqual(options.masters, 3)
    assert.strictEqual(options.slaves, 0)
    assert.strictEqual(options.basePort, 30000)
    assert.strictEqual(options.host, undefined)
    assert.strictEqual(options.debug, false)
  })

  test('parses cluster mode and options', () => {
    const options = parseArgs([
      '--cluster',
      '--masters',
      '4',
      '--slaves',
      '2',
      '--base-port',
      '31000',
    ])
    assert.strictEqual(options.mode, 'cluster')
    assert.strictEqual(options.masters, 4)
    assert.strictEqual(options.slaves, 2)
    assert.strictEqual(options.basePort, 31000)
  })

  test('parses debug flag with --debug', () => {
    const options = parseArgs(['--debug'])
    assert.strictEqual(options.debug, true)
  })

  test('parses debug flag with -d', () => {
    const options = parseArgs(['-d'])
    assert.strictEqual(options.debug, true)
  })

  test('parses debug flag with other options', () => {
    const options = parseArgs(['--cluster', '--debug', '--masters', '5'])
    assert.strictEqual(options.debug, true)
    assert.strictEqual(options.mode, 'cluster')
    assert.strictEqual(options.masters, 5)
  })

  test('parses compatibility profile', () => {
    const options = parseArgs(['--compat', 'redis-6.2'])
    assert.strictEqual(options.compatibility, 'redis-6.2')
  })

  test('parses the bind host in both modes', () => {
    assert.strictEqual(parseArgs(['--host', '0.0.0.0']).host, '0.0.0.0')
    assert.strictEqual(parseArgs(['--cluster', '--host', '::1']).host, '::1')
  })

  test('rejects invalid values', () => {
    assert.throws(() => parseArgs(['--port', 'abc']), /Invalid value/)
    assert.throws(() => parseArgs(['--mode', 'bad']), /Invalid mode/)
    assert.throws(() => parseArgs(['--compat']), /Missing value/)
    assert.throws(() => parseArgs(['--host']), /Missing value for --host/)
  })
})
