import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import clusterKeySlot from 'cluster-key-slot'
import { needsCluster, TestRunner } from '../test-config'
import {
  activeProfile,
  commandFrame,
  keyInAnotherSlot,
  randomKey,
} from '../utils'
import { RawRedisConnection, respText } from './raw-connection'
import { expectReply, rawSlotOwner } from './helpers'

// CLUSTER ADDSLOTS, DELSLOTS and the like (#960), all on the master of a random
// slot, which gets it back. The other nodes are not asked: a real one goes on
// taking this master for the owner. Run against one-node clusters of redis
// 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0; the replies of 6.2.14
// were probed.

const testRunner = new TestRunner()
const is62 = activeProfile === 'redis-6.2'

const OK = '+OK\r\n'
const INVALID = '-ERR Invalid or out of range slot\r\n'

const suite = `Raw TCP CLUSTER slot assignment (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, needsCluster, () => {
  let key: string
  let other: string
  let slot: string
  let conn: RawRedisConnection

  before(async () => {
    const ports = await testRunner.setupRawCluster({ masters: 3 })
    key = `{assign:${randomKey()}}key`
    slot = String(clusterKeySlot(key))
    const { port } = await rawSlotOwner(ports, key)
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    // A key of the same master in another slot.
    for (;;) {
      other = keyInAnotherSlot(key, () => `{assign:${randomKey()}}key`)
      if ((await rawSlotOwner(ports, other)).port === port) break
    }
  })

  afterEach(async () => {
    // Give the slot back, whatever a failed test left.
    conn.write(commandFrame('CLUSTER', 'ADDSLOTS', slot))
    await conn.readRawFrame()
    await reply('DEL', key)
    await reply('DEL', other)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  const reply = async (...command: string[]): Promise<string> => {
    conn.write(commandFrame(...command))
    return (await conn.readRawFrame()).toString()
  }
  const expect = (command: string, expected: string) =>
    expectReply(conn, command.split(' '), expected)

  test('refusals', async () => {
    const busy = `-ERR Slot ${slot} is already busy\r\n`
    const twice = `-ERR Slot ${slot} specified multiple times\r\n`
    await expect(`CLUSTER ADDSLOTS ${slot}`, busy)
    await expect(`CLUSTER ADDSLOTS ${slot} x`, is62 ? busy : INVALID)
    await expect('CLUSTER ADDSLOTS 16384', INVALID)
    await expect(`CLUSTER DELSLOTS ${slot} ${slot}`, twice)
    await expect('CLUSTER DELSLOTS -1', INVALID)
    const integer = '-ERR value is not an integer or out of range\r\n'
    await expect('CLUSTER SET-CONFIG-EPOCH x', integer)
    await expect(
      'CLUSTER SET-CONFIG-EPOCH -1',
      '-ERR Invalid config epoch specified: -1\r\n',
    )
    await expectReply(conn, ['SET', key, 'v'], OK)
    await expect(
      'CLUSTER FLUSHSLOTS',
      '-ERR DB must be empty to perform CLUSTER FLUSHSLOTS.\r\n',
    )
    if (is62) return
    await expect(`CLUSTER ADDSLOTSRANGE ${slot} ${slot}`, busy)
    await expect(`CLUSTER DELSLOTSRANGE ${slot} ${slot} ${slot} ${slot}`, twice)
    await expect(
      'CLUSTER DELSLOTSRANGE 9 8',
      '-ERR start slot number 9 is greater than end slot number 8\r\n',
    )
  })

  test('wrong argument counts', async () => {
    for (const command of [
      'AddSlots',
      'DELSLOTS',
      'ADDSLOTSRANGE 1',
      'DelSlotsRange 1 2 3',
      'FLUSHSLOTS x',
      'BUMPEPOCH x',
      'SAVECONFIG x',
      'SET-CONFIG-EPOCH',
    ]) {
      const [name] = command.split(' ')
      await expect(
        `CLUSTER ${command}`,
        is62
          ? `-ERR Unknown subcommand or wrong number of arguments for '${name}'. Try CLUSTER HELP.\r\n`
          : `-ERR wrong number of arguments for 'cluster|${name.toLowerCase()}' command\r\n`,
      )
    }
  })

  test('BUMPEPOCH and SAVECONFIG', async () => {
    const epoch = /^\+(?:BUMPED|STILL) (\d+)\r\n$/.exec(
      await reply('CLUSTER', 'BUMPEPOCH'),
    )
    assert.ok(epoch)
    await expect('CLUSTER BUMPEPOCH', `+STILL ${epoch[1]}\r\n`)
    await expect('CLUSTER SAVECONFIG', OK)
  })

  for (const command of is62 ? ['SLOTS'] : ['SLOTS', 'SLOTSRANGE']) {
    test(`DEL${command} takes the cluster down, ADD${command} brings it up`, async () => {
      const range = command === 'SLOTS' ? slot : `${slot} ${slot}`
      const state = async () => {
        conn.write(commandFrame('CLUSTER', 'INFO'))
        const lines = respText(await conn.readFrame()).split('\r\n')
        return lines.slice(0, 3).map(line => line.split(':')[1])
      }

      await expect(`SET ${key} v`, OK)
      await expect(`SET ${other} v`, OK)
      await expect(`CLUSTER DEL${command} ${range}`, OK)
      await expect(
        `CLUSTER DEL${command} ${range}`,
        `-ERR Slot ${slot} is already unassigned\r\n`,
      )
      await expect(`GET ${key}`, '-CLUSTERDOWN Hash slot not served\r\n')
      await expect(`GET ${other}`, '-CLUSTERDOWN The cluster is down\r\n')
      assert.deepStrictEqual(await state(), ['fail', '16383', '16383'])
      await expect(`CLUSTER COUNTKEYSINSLOT ${slot}`, ':1\r\n')

      await expect(`CLUSTER ADD${command} ${range}`, OK)
      assert.deepStrictEqual(await state(), ['ok', '16384', '16384'])
      await expect(`GET ${key}`, '$1\r\nv\r\n')
      await expect(`GET ${other}`, '$1\r\nv\r\n')
    })
  }
})
