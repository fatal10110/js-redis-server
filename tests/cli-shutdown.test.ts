import { describe, test } from 'node:test'
import assert from 'node:assert'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { connect } from 'node:net'
import path from 'node:path'
import { commandFrame } from './shared-test-helpers'

const CLI = path.join(__dirname, '..', 'src', 'cli.ts')

/** Start the CLI on free ports; resolves with the first address it logs. */
async function startCli(...args: string[]) {
  const child = spawn(
    process.execPath,
    ['--import', 'tsx', '--no-warnings', CLI, ...args],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  )
  const output = { stdout: '', stderr: '' }
  child.stderr.on('data', chunk => (output.stderr += chunk))
  child.stdout.on('data', chunk => (output.stdout += chunk))
  const exited = once(child, 'exit') as Promise<[number | null, string | null]>

  const loggedAddress = () => output.stdout.match(/ (\S+):(\d+)[,\n]/)
  while (!loggedAddress()) {
    await Promise.race([
      once(child.stdout, 'data'),
      exited.then(() => {
        throw new Error(`the CLI exited early: ${output.stderr}`)
      }),
    ])
  }
  const [, host, port] = loggedAddress()!
  return { child, output, exited, host, port: Number(port) }
}

describe('CLI shutdown and host', () => {
  const cases: { name: string; args: string[]; signal: NodeJS.Signals }[] = [
    { name: 'single', args: ['--port', '0'], signal: 'SIGINT' },
    {
      name: 'cluster',
      args: ['--cluster', '--masters', '1', '--base-port', '0'],
      signal: 'SIGTERM',
    },
  ]

  for (const { name, args, signal } of cases) {
    test(
      `${name}: one ${signal} ends the process with a client connected`,
      {
        timeout: 30_000,
        skip: process.platform === 'win32' && 'no POSIX signals',
      },
      async () => {
        const cli = await startCli(...args)
        try {
          const client = connect(cli.port, '127.0.0.1')
          // A reply proves the server accepted it, not just the kernel.
          client.write(commandFrame('PING'))
          await once(client, 'data')
          const ended = once(client, 'close')
          client.resume()

          cli.child.kill(signal)
          assert.deepStrictEqual(await cli.exited, [0, null])
          assert.strictEqual(cli.output.stderr, '')
          await ended
        } finally {
          cli.child.kill('SIGKILL')
        }
      },
    )
  }

  test('--host is bound and logged', { timeout: 30_000 }, async () => {
    const cli = await startCli('--port', '0', '--host', '0.0.0.0')
    try {
      assert.strictEqual(cli.host, '0.0.0.0')
    } finally {
      cli.child.kill('SIGKILL')
      await cli.exited
    }
  })
})
