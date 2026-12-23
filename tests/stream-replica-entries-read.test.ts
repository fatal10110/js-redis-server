import { describe, test } from 'node:test'
import assert from 'node:assert'
import { buildClusterNodes } from '../src/cluster'
import { ClientSession } from '../src/internal'

// #814: what only an in-process cluster can do to a replica's read counter.
// tests-integration/compatibility/replica-entries-read.test.ts has the
// commands. Checked against a master and a replica of redis 7.0.15 and 7.2.4.

const name = '{repl}:s'
const key = Buffer.from(name)

function setup(delayMs?: number) {
  const { nodes, replicationLinks } = buildClusterNodes({
    masters: 1,
    replicasPerMaster: 1,
    basePort: 0,
    compatibility: 'redis-7.2',
    replicaUpdateDelayMs: delayMs,
  })
  const master = nodes.find(node => node.role === 'master')
  const replica = nodes.find(node => node.role === 'replica')
  assert.ok(master && replica)
  const session = new ClientSession({
    server: master.state,
    executor: master.executor,
  })
  const counts = (node: typeof master) =>
    node.state.getDatabase(0).getStream(key)?.groups.get('67')?.entriesRead
  return {
    links: replicationLinks,
    async run(line: string) {
      const [command, ...args] = line.split(' ')
      const { value } = await session.execute(
        command,
        args.map(arg => Buffer.from(arg)),
      )
      assert.notStrictEqual(value.kind, 'error', line)
    },
    entriesRead: () => [counts(master), counts(replica)],
    close() {
      for (const link of replicationLinks) link.close()
      for (const node of nodes) node.state.close()
    },
  }
}

const readOne = `xreadgroup GROUP g c COUNT 1 STREAMS ${name} >`

async function seed(run: (line: string) => Promise<void>) {
  for (const id of ['1-1', '2-1', '3-1']) await run(`xadd ${name} ${id} f v`)
  await run(`xgroup CREATE ${name} g 0 ENTRIESREAD 0`)
}

describe("a replica's entries-read (redis-7.2)", () => {
  test('a full resync brings the count of the master', async () => {
    const { links, run, entriesRead, close } = setup()
    try {
      await seed(run)
      await run(readOne)
      assert.deepStrictEqual(entriesRead(), [1n, 0n])

      links.forEach(link => link.close())
      links.forEach(link => link.reopen())
      assert.deepStrictEqual(entriesRead(), [1n, 1n])
      await run(`xadd ${name} 4-1 f v`)
      assert.deepStrictEqual(entriesRead(), [1n, 1n])
      await run(readOne)
      assert.deepStrictEqual(entriesRead(), [2n, 1n])
    } finally {
      close()
    }
  })

  test('a delayed replica has the count as of each change', async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { run, entriesRead, close } = setup(20)
    try {
      await seed(run)
      await run(readOne)
      t.mock.timers.tick(10)
      await run(`xgroup SETID ${name} g 2-1 ENTRIESREAD 2`)
      t.mock.timers.tick(10)
      assert.deepStrictEqual(entriesRead(), [2n, 0n])
      t.mock.timers.tick(10)
      assert.deepStrictEqual(entriesRead(), [2n, 2n])
    } finally {
      close()
    }
  })
})
