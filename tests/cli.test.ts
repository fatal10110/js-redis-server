import { describe, test } from 'node:test'
import assert from 'node:assert'
import { spawnSync } from 'node:child_process'
import { resolve } from 'node:path'
import { parseArgs } from '../src/cli'

function runCli(...args: string[]) {
  return spawnSync(
    process.execPath,
    [
      '--import',
      'tsx',
      '--no-warnings',
      resolve(__dirname, '../src/cli.ts'),
      ...args,
    ],
    { cwd: resolve(__dirname, '..'), encoding: 'utf8', timeout: 30_000 },
  )
}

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

  test('parses --enable-debug-command', () => {
    assert.strictEqual(parseArgs([]).enableDebugCommand, undefined)
    assert.strictEqual(
      parseArgs(['--enable-debug-command', 'local']).enableDebugCommand,
      'local',
    )
    assert.throws(() => parseArgs(['--enable-debug-command', 'on']), {
      message: 'Invalid value for --enable-debug-command: on',
    })
  })

  test('parses --requirepass and --lua-instruction-limit', () => {
    assert.strictEqual(parseArgs([]).requirepass, undefined)
    assert.strictEqual(parseArgs([]).luaInstructionLimit, undefined)
    const options = parseArgs([
      '--requirepass',
      'pw',
      '--lua-instruction-limit',
      '5000',
    ])
    assert.strictEqual(options.requirepass, 'pw')
    assert.strictEqual(options.luaInstructionLimit, 5000)
    assert.throws(() => parseArgs(['--requirepass']), /Missing value/)
    assert.throws(
      () => parseArgs(['--lua-instruction-limit', '1e3']),
      /Invalid value/,
    )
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

  test('a number is plain decimal digits (#718)', () => {
    for (const flag of ['--port', '--base-port', '--masters', '--slaves']) {
      for (const value of ['1e3', '0x1F90', ' 7777 ', '7777.0', '+7777']) {
        assert.throws(() => parseArgs([flag, value]), {
          message: `Invalid value for ${flag}: ${value}`,
        })
      }
    }
    assert.strictEqual(parseArgs(['--port', '0']).port, 0)
    assert.strictEqual(parseArgs(['--port', '7777']).port, 7777)
  })

  test('--mode without a value says so (#718)', () => {
    assert.throws(() => parseArgs(['--mode']), {
      message: 'Missing value for --mode',
    })
  })
})

describe('CLI errors (#718)', () => {
  const cases: Array<[string[], string]> = [
    [['--port', '1e3'], 'Invalid value for --port: 1e3'],
    [['--port', '70000'], 'Invalid port 70000'],
    [['--cluster', '--masters', '0'], 'Invalid masters count 0'],
    [['--nope'], 'Unknown argument "--nope"'],
  ]
  for (const [args, message] of cases) {
    test(`${args.join(' ')} prints the message alone and exits 1`, () => {
      const run = runCli(...args)
      assert.strictEqual(run.stderr, `${message}\n`)
      assert.strictEqual(run.stdout, '')
      assert.strictEqual(run.status, 1)
    })
  }

  test('--debug keeps the stack trace', () => {
    const run = runCli('--debug', '--nope')
    assert.match(run.stderr, /^Error: Unknown argument "--nope"\n\s+at /)
    assert.strictEqual(run.status, 1)
  })
})
