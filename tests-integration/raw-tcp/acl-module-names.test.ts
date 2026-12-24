import assert from 'node:assert'
import { createHash } from 'node:crypto'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * An ACL refusal names a module's command as the module registered it (#922):
 * the vector set commands in upper case, however the client typed them.
 * Captured from redis-server 8.0.0, the only profile that has them.
 */
const testRunner = new TestRunner()

const RULES =
  'on nopass ~* +acl +auth +hello +multi +exec +eval +config|resetstat'

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`

describe(
  `ACL refusals of module commands (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile !== 'redis-8.0' && 'Redis 8.0 only' },
  () => {
    const user = `acl-module-names-${randomKey()}`
    let admin: RawRedisConnection
    let conn: RawRedisConnection
    let resp3: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      admin = await RawRedisConnection.connect('127.0.0.1', port)
      conn = await RawRedisConnection.connect('127.0.0.1', port)
      resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      assert.strictEqual(await setUser(RULES), '+OK\r\n')
      assert.strictEqual(await reply('AUTH', user, 'any'), '+OK\r\n')
      const hello = await exchange(resp3, ['HELLO', '3', 'AUTH', user, 'any'])
      assert.ok(hello.startsWith('%'), hello)
    })

    after(async () => {
      if (admin) {
        await exchange(admin, ['ACL', 'DELUSER', user])
      }
      admin?.close()
      conn?.close()
      resp3?.close()
      await testRunner.cleanup()
    })

    async function exchange(
      on: RawRedisConnection,
      args: string[],
    ): Promise<string> {
      on.write(commandFrame(...args))
      return (await on.readRawFrame()).toString('latin1')
    }
    const reply = (...args: string[]) => exchange(conn, args)
    const setUser = (rules: string) =>
      exchange(admin, ['ACL', 'SETUSER', user, ...rules.split(' ')])

    const refusal = (command: string) =>
      `User ${user} has no permissions to run the '${command}' command`
    const noPerm = (command: string) => `-NOPERM ${refusal(command)}\r\n`

    test('NOPERM', async () => {
      for (const on of [conn, resp3]) {
        for (const [typed, ...args] of [
          ['VISMEMBER', 'k', 'a'],
          ['vismember', 'k', 'a'],
          ['vGetAttr', 'k', 'a'],
          ['vadd', 'k', 'VALUES', '1', '1', 'a'],
          ['vcard', 'k'],
        ]) {
          assert.strictEqual(
            await exchange(on, [typed, ...args]),
            noPerm(typed.toUpperCase()),
          )
        }
        assert.strictEqual(await exchange(on, ['GET', 'k']), noPerm('get'))
        assert.strictEqual(
          await exchange(on, ['CONFIG', 'GET', 'port']),
          noPerm('config|get'),
        )
      }
    })

    test('NOPERM of a command MULTI would queue', async () => {
      assert.strictEqual(await reply('MULTI'), '+OK\r\n')
      assert.strictEqual(await reply('vcard', 'k'), noPerm('VCARD'))
      assert.strictEqual(
        await reply('EXEC'),
        '-EXECABORT Transaction discarded because of previous errors.\r\n',
      )
    })

    test('ACL DRYRUN', async () => {
      const dryRun = (...args: string[]) =>
        reply('ACL', 'DRYRUN', user, ...args)
      assert.strictEqual(await dryRun('vcard', 'k'), bulk(refusal('VCARD')))
      assert.strictEqual(
        await dryRun('VSIM', 'k', 'ELE', 'a'),
        bulk(refusal('VSIM')),
      )
      assert.strictEqual(await dryRun('GET', 'k'), bulk(refusal('get')))
    })

    test('the object of ACL LOG', async () => {
      assert.strictEqual(await reply('vdim', 'k'), noPerm('VDIM'))
      // The log is the server's: other test files may add to it.
      const log = await exchange(admin, ['ACL', 'LOG', '100'])
      const entry =
        bulk('object') + bulk('VDIM') + bulk('username') + bulk(user)
      assert.ok(log.includes(entry), log)
    })

    test('from a script', async () => {
      const inScript = `-ERR ACL failure in script: ${refusal('VCARD')}`
      assert.strictEqual(
        await reply('EVAL', "return redis.pcall('vcard', 'k')", '0'),
        `${inScript}\r\n`,
      )
      const script = "return redis.call('vcard', 'k')"
      const sha = createHash('sha1').update(script).digest('hex')
      assert.strictEqual(
        await reply('EVAL', script, '0'),
        `${inScript} script: ${sha}, on @user_script:1.\r\n`,
      )
    })

    test('rules match and are listed in lower case', async () => {
      assert.strictEqual(await setUser('+VISMEMBER -VCARD'), '+OK\r\n')
      assert.strictEqual(await reply('VISMEMBER', randomKey(), 'a'), ':0\r\n')
      assert.strictEqual(await reply('VCARD', 'k'), noPerm('VCARD'))

      const rules =
        '-@all +acl +auth +hello +multi +exec +eval +config|resetstat +vismember -vcard'
      const described = await exchange(admin, ['ACL', 'GETUSER', user])
      assert.ok(described.includes(bulk('commands') + bulk(rules)), described)
      const list = await exchange(admin, ['ACL', 'LIST'])
      const line = list.split('\r\n').find(l => l.startsWith(`user ${user} `))
      assert.ok(line?.endsWith(` ${rules}`), line)
    })
  },
)
