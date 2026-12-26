import { describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'
import { ClientSession, type RedisValue } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

// #752: a replica announces the command its master propagated, under its own
// notify-keyspace-events. Every row was captured from a real master and its
// replica: redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0.

const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const
type Profile = (typeof PROFILES)[number]
const from = (first: Profile) => PROFILES.slice(PROFILES.indexOf(first))

function show(value: RedisValue): unknown {
  switch (value.kind) {
    case 'error':
      return `-${value.code ? `${value.code} ` : ''}${value.message}`
    case 'simple-string':
      return `+${value.value}`
    case 'bulk-string':
      return value.value === null ? null : value.value.toString()
    case 'integer':
      return Number(value.value)
    case 'null':
    case 'null-array':
      return null
    case 'array':
      return value.items.map(show)
    case 'map':
      return value.entries.flat().map(show)
    default:
      return JSON.stringify(value)
  }
}

/** Keys are written `{r}k`, so that one slot has them all; shown as `k`. */
function createShard(
  compatibility: Profile,
  { delayMs = 0, flags }: { delayMs?: number; flags?: [string, string] } = {},
) {
  const { nodes, replicationLinks } = buildClusterNodes({
    masters: 1,
    replicasPerMaster: 1,
    basePort: 7000,
    compatibility,
    replicaUpdateDelayMs: delayMs,
  })
  const all = compatibility === 'redis-6.2' ? 'EAm' : 'EAmn'
  const [master, replica] = nodes.map((node, index) => {
    const session = new ClientSession({
      server: node.state,
      executor: node.executor,
    })
    const run = async (...args: string[]) => {
      const [name, ...rest] = args.map(arg => Buffer.from(arg))
      return show((await session.execute(name, rest)).value)
    }
    const events: string[] = []
    const broker = node.state.pubsubBroker
    const publish = broker.publish.bind(broker)
    broker.publish = (channel, message) => {
      const event = channel.toString().replace('__keyevent@0__:', '')
      events.push(`${event}(${message.toString().replace('{r}', '')})`)
      return publish(channel, message)
    }
    return {
      run,
      state: node.state,
      start: async () => {
        const value = flags?.[index] ?? all
        const reply = await run(
          'CONFIG',
          'SET',
          'notify-keyspace-events',
          value,
        )
        assert.strictEqual(reply, '+OK')
        if (index === 1) await run('READONLY')
      },
      /** The events published since the last call. */
      events: () => events.splice(0).join(' '),
    }
  })
  return {
    master,
    replica,
    replicationLinks,
    start: async () => {
      await master.start()
      await replica.start()
    },
    close() {
      for (const link of replicationLinks) link.close()
      for (const node of nodes) node.state.close()
    },
  }
}

type Shard = ReturnType<typeof createShard>

async function withShard(
  profile: Profile,
  run: (shard: Shard) => Promise<void>,
  options?: Parameters<typeof createShard>[1],
): Promise<void> {
  const shard = createShard(profile, options)
  try {
    await shard.start()
    await run(shard)
  } finally {
    shard.close()
  }
}

/**
 * One command line on the master (`_k` is the key `{r}k`) and what the replica
 * publishes: SAME for the master's own events.
 */
type Row = readonly [line: string, replica: string]
const SAME = '='

async function assertRows(
  { master, replica }: Shard,
  profile: Profile,
  rows: readonly Row[],
): Promise<void> {
  for (const [line, expected] of rows) {
    const args = line
      .split(' ')
      .map(arg => (arg.startsWith('_') ? `{r}${arg.slice(1)}` : arg))
    const reply = await master.run(...args)
    assert.ok(!String(reply).startsWith('-'), `${line}: ${String(reply)}`)
    const own = master.events()
    if (expected === SAME) assert.notStrictEqual(own, '', line)
    assert.strictEqual(
      replica.events(),
      expected === SAME
        ? own
        : profile === 'redis-6.2'
          ? expected.replace(/new\(\w+\) /g, '')
          : expected,
      `${profile}: ${line}`,
    )
  }
}

const times = (count: number, event: string) =>
  Array(count).fill(event).join(' ')

for (const profile of PROFILES) {
  const isValkey = profile.startsWith('valkey')
  const from70 = profile !== 'redis-6.2'
  const from72 = from70 && profile !== 'redis-7.0'
  const setsGroupId = from72 && profile !== 'redis-7.2'

  describe(`replica keyspace events (${profile})`, () => {
    test('are those of the master for a command propagated as it is', async () => {
      await withShard(profile, shard =>
        assertRows(shard, profile, [
          ['SET _k v', 'new(k) set(k)'],
          ['SET _k w EX 100', 'set(k) expire(k)'],
          ['PERSIST _k', 'persist(k)'],
          ['EXPIRE _k 100', 'expire(k)'],
          ['GETEX _k PERSIST', SAME],
          ['APPEND _k x', SAME],
          ['DEL _k', 'del(k)'],
          ['MSET _a 1 _b 2', 'new(a) set(a) new(b) set(b)'],
          ['INCR _a', 'incrby(a)'],
          ['RENAME _a _b', 'new(b) rename_from(a) rename_to(b)'],
          ['COPY _b _c', SAME],
          ['DEL _b _c', SAME],
          ['RPUSH _l 1 2 3', 'new(l) rpush(l)'],
          ['LMOVE _l _l2 LEFT RIGHT', SAME],
          ['LPOP _l', 'lpop(l)'],
          ['LPOP _l', 'lpop(l) del(l)'],
          ['HSET _h f v', SAME],
          ['HDEL _h f', 'hdel(h) del(h)'],
          ['SADD _s 1 2', SAME],
          ['SMOVE _s _s2 1', SAME],
          ['SORT _s STORE _so', SAME],
          ['ZADD _z 1 a 2 b', SAME],
          ['ZINCRBY _z 1 a', 'zincr(z)'],
          ['ZPOPMIN _z 5', SAME],
          ['GEOADD _g 1 1 m', SAME],
          ['PFADD _pf a', SAME],
          ['PFCOUNT _pf', ''],
          ['XADD _x 1-1 f v', 'new(x) xadd(x)'],
          ['XADD _x MAXLEN 1 2-1 f v', 'xadd(x) xtrim(x)'],
          ['XGROUP CREATE _x g 0', 'xgroup-create(x)'],
          ['XGROUP CREATECONSUMER _x g c', 'xgroup-createconsumer(x)'],
          ['XSETID _x 5-5', 'xsetid(x)'],
          ['XGROUP DESTROY _x g', SAME],
          [
            'EVAL return{redis.call("set",KEYS[1],1),redis.call("del",KEYS[1])} 1 _e',
            'new(e) set(e) del(e)',
          ],
          ['GET _missing', ''],
          ['FLUSHALL', ''],
        ]),
      )
    })

    test('are those of the command the master rewrote it to', async () => {
      const srem = (count: number) =>
        from72 ? 'srem(st)' : times(count, 'srem(st)')
      await withShard(profile, shard =>
        assertRows(shard, profile, [
          ['INCRBYFLOAT _f 1.5', 'new(f) set(f)'],
          ['HINCRBYFLOAT _h f 1.5', 'new(h) hset(h)'],
          ['SADD _st a b c d e f', SAME],
          ['SPOP _st', 'srem(st)'],
          ['SPOP _st 3', srem(3)],
          ['SPOP _st 9', 'del(st)'],
          ['SADD _st a', SAME],
          ['SPOP _st', 'srem(st) del(st)'],
          ['SADD _st a', SAME],
          ['EVAL return(redis.call("spop",KEYS[1])) 1 _st', 'srem(st) del(st)'],
          ['SET _k v', SAME],
          ['EXPIRE _k -1', 'del(k)'],
          ['SET _k v', SAME],
          ['GETEX _k PXAT 1', 'del(k)'],
        ]),
      )
    })

    test('SPOP propagates at most 1024 members at once from 7.2', async () => {
      await withShard(profile, async shard => {
        const members = Array.from({ length: 2000 }, (_, i) => `m${i}`)
        await shard.master.run('SADD', '{r}st', ...members)
        shard.replica.events()
        await shard.master.run('SPOP', '{r}st', '1500')
        assert.strictEqual(
          shard.replica.events(),
          times(from72 ? 2 : 1500, 'srem(st)'),
        )
      })
    })

    test('follow what XREADGROUP, XCLAIM and XAUTOCLAIM propagate', async () => {
      const created = from70 ? 'xgroup-createconsumer(x)' : ''
      const setId = setsGroupId ? 'xgroup-setid(x)' : ''
      const both = [created, setId].filter(Boolean).join(' ')
      await withShard(profile, async shard => {
        const consumers = async (node: Shard['master']) =>
          (
            (await node.run('XINFO', 'CONSUMERS', '{r}x', 'g')) as string[][]
          ).map(consumer => consumer[1])
        await assertRows(shard, profile, [
          ['XADD _x 1-1 f v', SAME],
          ['XADD _x 2-1 f v', SAME],
          ['XGROUP CREATE _x g 0', SAME],
          // A consumer of a NOACK read is propagated, whatever it reads.
          [
            'XREADGROUP GROUP g n0 NOACK STREAMS _x 0',
            'xgroup-createconsumer(x)',
          ],
          ['XREADGROUP GROUP g n1 COUNT 1 STREAMS _x >', both],
          // Any other one is once an entry goes to it.
          ['XREADGROUP GROUP g n2 STREAMS _x 0', ''],
        ])
        assert.deepStrictEqual(await consumers(shard.master), [
          'n0',
          'n1',
          'n2',
        ])
        assert.deepStrictEqual(await consumers(shard.replica), ['n0', 'n1'])
        await assertRows(shard, profile, [
          ['XREADGROUP GROUP g n2 STREAMS _x >', both],
        ])
        assert.deepStrictEqual(await consumers(shard.replica), [
          'n0',
          'n1',
          'n2',
        ])
        await assertRows(shard, profile, [
          ['XCLAIM _x g h1 0 99-1 LASTID 9-9', 'xgroup-setid(x)'],
          ['XCLAIM _x g h1 0 99-1 LASTID 9-9', ''],
          ['XCLAIM _x g h1 0 99-1 1-1 LASTID 10-9', created],
          ['XCLAIM _x g h2 0 1-1 JUSTID', created],
          ['XCLAIM _x g h3 9999999 1-1', ''],
          ['XAUTOCLAIM _x g h4 9999999 0', ''],
          ['XAUTOCLAIM _x g h4 0 0', created],
          ['XADD _x 20-1 f v', SAME],
          ['XREADGROUP GROUP g n1 STREAMS _x >', setId],
          ['XADD _x 21-1 f v', SAME],
          ['XREADGROUP GROUP g n1 NOACK STREAMS _x >', 'xgroup-setid(x)'],
          ['XACK _x g 20-1', ''],
          ['XDEL _x 1-1', 'xdel(x)'],
        ])
        if (from70) {
          await assertRows(shard, profile, [
            ['XCLAIM _x g h5 0 1-1', ''],
            ['XDEL _x 2-1', SAME],
            ['XAUTOCLAIM _x g h6 0 0', ''],
          ])
        }
      })
    })

    test('XGROUP DELCONSUMER is silent for a consumer not propagated', async () => {
      await withShard(profile, async shard => {
        await assertRows(shard, profile, [
          ['XADD _x 1-1 f v', SAME],
          ['XGROUP CREATE _x g 0', SAME],
          ['XREADGROUP GROUP g idle STREAMS _x 0', ''],
        ])
        await shard.master.run('XGROUP', 'DELCONSUMER', '{r}x', 'g', 'idle')
        assert.strictEqual(shard.master.events(), 'xgroup-delconsumer(x)')
        // 6.2 publishes it whether the consumer exists or not.
        assert.strictEqual(
          shard.replica.events(),
          from70 ? '' : 'xgroup-delconsumer(x)',
        )
        await assertRows(shard, profile, [
          [
            'XREADGROUP GROUP g c NOACK STREAMS _x 0',
            'xgroup-createconsumer(x)',
          ],
          ['XGROUP DELCONSUMER _x g c', 'xgroup-delconsumer(x)'],
        ])
      })
    })

    test('XGROUP DELCONSUMER of a missing consumer', async () => {
      await withShard(profile, async shard => {
        await assertRows(shard, profile, [
          ['XGROUP CREATE _x g 0 MKSTREAM', SAME],
        ])
        for (let i = 0; i < 2; i++) {
          await shard.master.run('XGROUP', 'DELCONSUMER', '{r}x', 'g', 'none')
          const events = from70 ? '' : 'xgroup-delconsumer(x)'
          assert.strictEqual(shard.master.events(), events)
          assert.strictEqual(shard.replica.events(), events)
        }
      })
    })

    test('RENAME deletes an expired destination first', async () => {
      await withShard(profile, async ({ master, replica }) => {
        // No active expiry: RENAME is what finds `e` expired.
        master.state.close()
        await master.run('SET', '{r}e', 'v', 'PX', '20')
        await master.run('SET', '{r}k', 'v')
        await sleep(40)
        master.events()
        replica.events()
        await master.run('RENAME', '{r}k', '{r}e')
        const renamed = `${from70 ? 'new(e) ' : ''}rename_from(k) rename_to(e)`
        assert.strictEqual(master.events(), `expired(e) ${renamed}`)
        assert.strictEqual(replica.events(), `del(e) ${renamed}`)
      })
    })

    test('KEYS leaves an expired key in place', async () => {
      await withShard(profile, async ({ master, replica }) => {
        master.state.close()
        await master.run('SET', '{r}k', 'v', 'PX', '20')
        await sleep(40)
        master.events()
        replica.events()
        assert.deepStrictEqual(await master.run('KEYS', '*'), [])
        assert.strictEqual(
          master.state.getDatabase(0).storedEntries().length,
          1,
        )
        assert.strictEqual(master.events() + replica.events(), '')
      })
    })

    test('keymiss comes with a command that is propagated', async () => {
      // 6.2 looks the sources of these up for writing.
      const store = from70 ? 'keymiss(none) ' : ''
      await withShard(profile, async shard => {
        // No active expiry: the BITOP below is what finds `e` expired.
        shard.master.state.close()
        await assertRows(shard, profile, [
          ['SET _b1 abc', SAME],
          ['SADD _s1 a', SAME],
          ['ZADD _z 1 a', SAME],
          ['PFADD _p1 a', SAME],
          [
            'BITOP OR _k _none _b1 _none2',
            'keymiss(none) keymiss(none2) new(k) set(k)',
          ],
          ['BITOP OR _k _none _none2', 'keymiss(none) keymiss(none2) del(k)'],
          // Nothing changed, so nothing is propagated.
          ['BITOP OR _k _none _none2', ''],
          ['PFMERGE _p2 _p1', 'keymiss(p2) new(p2) pfadd(p2)'],
          ['PFMERGE _p2 _none _p1', 'keymiss(none) pfadd(p2)'],
          ['SUNIONSTORE _k _none _s1', `${store}new(k) sunionstore(k)`],
          ['SDIFFSTORE _k _s1 _none', `${store}sdiffstore(k)`],
          ['SINTERSTORE _k _none _s1', `${store}del(k)`],
          ['SINTERSTORE _k _none _s1', ''],
          ['ZUNIONSTORE _k 2 _z _none', `${store}new(k) zunionstore(k)`],
          ['ZINTERSTORE _k 2 _z _none', `${store}del(k)`],
          ['ZRANGESTORE _k _z 0 -1', SAME],
          ['ZRANGESTORE _k _none 0 -1', `${store}del(k)`],
          ['SET _k v', SAME],
          ['ZDIFFSTORE _k 2 _none _z', `${store}del(k)`],
          ['SET _k v', SAME],
          ['GEORADIUS _none 1 1 10 km STORE _k', 'keymiss(none) del(k)'],
          ['SET _k v', SAME],
          [
            'GEOSEARCHSTORE _k _none FROMLONLAT 1 1 BYRADIUS 1 m',
            'keymiss(none) del(k)',
          ],
          ['SET _k v', SAME],
          ['SORT _none STORE _k', `${store}del(k)`],
          // Propagated as a plain SET.
          ['SET _n1 v GET', 'new(n1) set(n1)'],
          ['GETSET _n2 v', 'new(n2) set(n2)'],
          ['GETDEL _none', ''],
          [
            "EVAL redis.call('get','{r}none')redis.call('bitop','or',KEYS[1],'{r}none','{r}b1')redis.call('set',KEYS[1],1) 1 _k",
            'keymiss(none) new(k) set(k) set(k)',
          ],
          ['SET _e v PX 1', SAME],
        ])
        await sleep(20)
        // The expired key's DEL comes ahead of the command.
        await assertRows(shard, profile, [
          [
            'BITOP OR _k _none _e _b1',
            'del(e) keymiss(none) keymiss(e) set(k)',
          ],
        ])
        assert.strictEqual(await shard.replica.run('GET', '{r}k'), 'abc')
      })
    })

    test("a replica's keymiss needs its own flag only", async () => {
      await withShard(
        profile,
        async ({ master, replica }) => {
          await master.run('SET', '{r}b1', 'abc')
          await master.run('BITOP', 'OR', '{r}k', '{r}none', '{r}b1')
          assert.strictEqual(master.events(), 'set(b1) set(k)')
          assert.strictEqual(replica.events(), 'keymiss(none)')
        },
        { flags: ['EA', 'Em'] },
      )
    })

    test('an expired key is deleted by the master only', async t => {
      // Time moves only by `tick`: however slow the run, `k` is live at WATCH.
      t.mock.timers.enable({ apis: ['Date'], now: Date.now() })
      await withShard(profile, async ({ master, replica }) => {
        // Stop the active expiry of the master: only its reads expire a key.
        master.state.close()
        await master.run('SET', '{r}k', 'v', 'PX', '20')
        await master.run('SET', '{r}live', 'v')
        const watcher = await replica.run('WATCH', '{r}k')
        assert.strictEqual(watcher, '+OK')
        t.mock.timers.tick(40)
        replica.events()

        assert.strictEqual(await replica.run('DBSIZE'), 2)
        assert.deepStrictEqual(await replica.run('KEYS', '*'), ['{r}live'])
        assert.deepStrictEqual(await replica.run('SCAN', '0'), [
          '0',
          ['{r}live'],
        ])
        assert.strictEqual(await replica.run('RANDOMKEY'), '{r}live')
        assert.strictEqual(replica.events(), '')
        assert.strictEqual(await replica.run('GET', '{r}k'), null)
        assert.strictEqual(await replica.run('EXISTS', '{r}k'), 0)
        assert.strictEqual(replica.events(), 'keymiss(k) keymiss(k)')

        await replica.run('MULTI')
        await replica.run('PING')
        assert.strictEqual(await replica.run('EXEC'), null)

        master.events()
        assert.strictEqual(await master.run('SET', '{r}k', 'w'), '+OK')
        const written = from70 ? 'new(k) set(k)' : 'set(k)'
        assert.strictEqual(master.events(), `expired(k) ${written}`)
        assert.strictEqual(replica.events(), `del(k) ${written}`)
        assert.strictEqual(await replica.run('GET', '{r}k'), 'w')
      })
    })

    test('only its own flags count', async () => {
      const set = from70 ? 'new(k) set(k)' : 'set(k)'
      const all = from70 ? 'EAn' : 'EA'
      await withShard(
        profile,
        async ({ master, replica }) => {
          await master.run('SET', '{r}k', 'v')
          assert.strictEqual(master.events(), '')
          assert.strictEqual(replica.events(), set)
        },
        { flags: ['', all] },
      )
      await withShard(
        profile,
        async ({ master, replica }) => {
          await master.run('SET', '{r}k', 'v')
          assert.strictEqual(master.events(), set)
          assert.strictEqual(replica.events(), '')
        },
        { flags: [all, ''] },
      )
    })

    test('a resync announces nothing', async () => {
      await withShard(
        profile,
        async ({ master, replica, replicationLinks }) => {
          await master.run('SET', '{r}k', 'v', 'EX', '100')
          replicationLinks.forEach(link => link.close())
          await master.run('SET', '{r}j', 'v')
          replica.events()
          replicationLinks.forEach(link => link.reopen())
          assert.strictEqual(replica.events(), '')
          assert.strictEqual(await replica.run('GET', '{r}j'), 'v')
        },
      )
    })
  })

  if (
    profile === 'redis-7.4' ||
    profile === 'redis-8.0' ||
    profile === 'valkey-9.0'
  ) {
    // Redis propagates one HDEL per field, Valkey one for them all.
    const hdel = (key: string, count: number) =>
      times(isValkey ? 1 : count, `hdel(${key})`)

    test(`replica events of hash field expiry (${profile})`, async () => {
      await withShard(profile, async shard => {
        const { master, replica } = shard
        await assertRows(shard, profile, [
          ['HSET _h a 1 b 2 c 3 d 4', SAME],
          ['HEXPIRE _h 100 FIELDS 1 a', 'hexpire(h)'],
          ['HPERSIST _h FIELDS 1 a', 'hpersist(h)'],
          ['HEXPIRE _h 0 FIELDS 2 a nofield', hdel('h', 1)],
          ['HEXPIRE _h 0 FIELDS 3 b c d', `${hdel('h', 3)} del(h)`],
          ['HSET _e a 1 b 2 c 3', SAME],
          ['HPEXPIRE _e 30 FIELDS 2 a b', 'hexpire(e)'],
        ])
        master.state.close()
        await sleep(60)
        // Expired fields are gone for a read, but the replica keeps them.
        assert.strictEqual(await replica.run('HGET', '{r}e', 'a'), null)
        assert.deepStrictEqual(await replica.run('HKEYS', '{r}e'), ['c'])
        assert.strictEqual(replica.events(), '')
        master.state.sweepExpired()
        assert.strictEqual(master.events(), 'hexpired(e)')
        assert.strictEqual(replica.events(), hdel('e', 2))

        await master.run('HPEXPIRE', '{r}e', '20', 'FIELDS', '1', 'c')
        await sleep(40)
        assert.strictEqual(await replica.run('EXISTS', '{r}e'), 1)
        replica.events()
        master.state.sweepExpired()
        assert.strictEqual(replica.events(), 'hdel(e) del(e)')
        assert.strictEqual(await replica.run('EXISTS', '{r}e'), 0)
      })
    })

    if (profile !== 'redis-7.4') {
      test(`replica events of HGETEX and HSETEX (${profile})`, async () => {
        await withShard(profile, shard =>
          assertRows(shard, profile, [
            ['HSET _h a 1 b 2 c 3', SAME],
            ['HGETEX _h EX 200 FIELDS 1 a', 'hexpire(h)'],
            ['HGETEX _h PXAT 1 FIELDS 2 a b', hdel('h', 2)],
            ['HGETEX _h PXAT 1 FIELDS 2 c nofield', 'hdel(h) del(h)'],
            ['HSETEX _h PXAT 1 FIELDS 1 a 1', ''],
            ['HSET _h x 1 y 1 z 1', 'new(h) hset(h)'],
            ['HSETEX _h PXAT 1 FIELDS 1 a 1', ''],
            ['HSETEX _h PXAT 1 FIELDS 2 z 1 a 1', 'hdel(h)'],
            ['HSETEX _h PXAT 1 FIELDS 2 x 1 y 1', `${hdel('h', 2)} del(h)`],
            ['HSETEX _h EX 100 FIELDS 1 a 1', 'new(h) hset(h) hexpire(h)'],
          ]),
        )
      })
    }
  }
}

test('a replica does not get an empty hash of HSETEX', async () => {
  await withShard('valkey-9.0', async shard => {
    await assertRows(shard, 'valkey-9.0', [
      ['SET _str abc', 'new(str) set(str)'],
      ['HSETEX _o EX 0 FIELDS 1 f 1', ''],
      ['RENAME _o _o2', ''],
      ['COPY _o2 _o3', ''],
      ['EXPIRE _o3 100', ''],
      ['RENAMENX _o3 _o4', ''],
      ['HSETEX _o2 EX 100 FIELDS 1 a 1', 'new(o2) hset(o2) hexpire(o2)'],
      ['DEL _o4', ''],
      ['HSETEX _w EX 0 FIELDS 1 f 1', ''],
      ['HMGET _w f', ''],
      ['HSET _w a 1', 'new(w) hset(w)'],
      ['SADD _s 1', SAME],
    ])
    // A write that replaces the empty hash adds the key on the replica.
    for (const [write, expected] of [
      ['SET _e v', 'new(e) set(e)'],
      ['SETEX _e 100 v', 'new(e) set(e) expire(e)'],
      ['SUNIONSTORE _e _s', 'new(e) sunionstore(e)'],
      ['BITOP NOT _e _str', 'new(e) set(e)'],
      ['COPY _str _e REPLACE', 'new(e) copy_to(e)'],
      ['RENAME _str _e', 'new(e) rename_from(str) rename_to(e)'],
    ]) {
      await assertRows(shard, 'valkey-9.0', [
        ['SET _str abc', 'set(str)'],
        ['HSETEX _e EX 0 FIELDS 1 f 1', ''],
        [write, expected],
        ['DEL _e', 'del(e)'],
      ])
    }

    const { master, replica, replicationLinks } = shard
    await master.run('HSETEX', '{r}e', 'EX', '0', 'FIELDS', '1', 'f', '1')
    replicationLinks.forEach(link => link.close())
    replicationLinks.forEach(link => link.reopen())
    assert.strictEqual(await master.run('EXISTS', '{r}e'), 1)
    assert.strictEqual(await replica.run('EXISTS', '{r}e', '{r}o2'), 1)
  })
})

test('a key created for a BITFIELD that FAILs is not propagated', async () => {
  for (const profile of from('redis-7.0')) {
    await withShard(profile, async shard => {
      await assertRows(shard, profile, [
        ['BITFIELD _b OVERFLOW FAIL INCRBY u2 0 9', ''],
      ])
    })
  }
})

test('replica events come after replicaUpdateDelayMs, in order', async () => {
  await withShard(
    'redis-8.0',
    async ({ master, replica }) => {
      await master.run('SET', '{r}k', 'v', 'EX', '100')
      await master.run('INCRBYFLOAT', '{r}f', '1')
      await master.run('DEL', '{r}k')
      assert.strictEqual(replica.events(), '')
      await sleep(60)
      assert.strictEqual(
        replica.events(),
        'new(k) set(k) expire(k) new(f) set(f) del(k)',
      )
    },
    { delayMs: 20 },
  )
})
