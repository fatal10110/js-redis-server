import type { CompatibilityProfile } from '../../src/core/compatibility'
import type { Case } from './case'
import { SEED_COMMANDS, templates } from './generate'

/**
 * The keyspace-event conformance table: for each command, inputs that show
 * every event it publishes, those that show it publishes none (a write that
 * changes nothing, a refused one), and the `del` of a key it empties. Each
 * line starts from the seed keyspace; `|` separates commands, spaces their
 * arguments. The events themselves are not written down: both servers are
 * asked. tests/differential/generate.test.ts fails while a write command
 * has no row.
 */
export const KEYSPACE_EVENT_TABLE: Readonly<Record<string, readonly string[]>> =
  {
    // Strings
    APPEND: ['APPEND str x', 'APPEND none x', 'APPEND none ""'],
    DECR: ['DECR num', 'DECR none', 'DECR str'],
    DECRBY: ['DECRBY num 2', 'DECRBY none 2'],
    DELIFEQ: ['DELIFEQ num 10', 'DELIFEQ num 11', 'DELIFEQ none 1'],
    GET: ['GET str', 'GET none', 'GET list'],
    GETDEL: ['GETDEL str', 'GETDEL none'],
    GETEX: [
      'GETEX str',
      'GETEX str EX 100',
      'GETEX float PERSIST',
      'GETEX str PERSIST',
      'GETEX str EXAT 1',
      'GETEX none EX 100',
    ],
    GETSET: ['GETSET str x', 'GETSET none x'],
    INCR: ['INCR num', 'INCR none'],
    INCRBY: ['INCRBY num 5', 'INCRBY num 0'],
    INCRBYFLOAT: ['INCRBYFLOAT num 1.5', 'INCRBYFLOAT none 1'],
    MSET: ['MSET str 1 none 2'],
    MSETNX: ['MSETNX none 1 none2 2', 'MSETNX none 1 str 2'],
    PSETEX: ['PSETEX str 100000 x'],
    SET: [
      'SET str x',
      'SET none x',
      'SET str x EX 100',
      'SET str x KEEPTTL',
      'SET str x NX',
      'SET none x XX',
      'SET none x GET',
      'SET none x XX GET',
      'SET list x',
      'SET str x PXAT 1',
    ],
    SETEX: ['SETEX str 100 x'],
    SETNX: ['SETNX none x', 'SETNX str x'],
    SETRANGE: [
      'SETRANGE str 2 x',
      'SETRANGE none 2 x',
      'SETRANGE none 2 ""',
      'SETRANGE str 0 ""',
    ],
    // Bitmaps, HyperLogLog
    BITFIELD: [
      'BITFIELD bits SET u8 0 5',
      'BITFIELD none INCRBY u8 0 5',
      'BITFIELD none GET u8 0',
      'BITFIELD bits OVERFLOW FAIL INCRBY u8 0 300',
    ],
    BITOP: [
      'BITOP AND none str bits',
      'BITOP NOT str bits',
      'BITOP OR str none none2',
      'BITOP OR none none none2',
    ],
    SETBIT: ['SETBIT bits 7 0', 'SETBIT bits 7 1', 'SETBIT none 7 0'],
    PFADD: ['PFADD hll d', 'PFADD hll a', 'PFADD none', 'PFADD none a'],
    PFCOUNT: ['PFCOUNT hll', 'PFCOUNT none', 'PFCOUNT hll none'],
    PFDEBUG: ['PFDEBUG TODENSE hll', 'PFDEBUG GETREG hll'],
    PFMERGE: ['PFMERGE none hll', 'PFMERGE hll', 'PFMERGE hll none'],
    // Generic
    COPY: [
      'COPY str none',
      'COPY str num',
      'COPY str num REPLACE',
      'COPY none none2',
    ],
    DEL: ['DEL str', 'DEL none', 'DEL str none list'],
    EXPIRE: [
      'EXPIRE str 100',
      'EXPIRE none 100',
      'EXPIRE str -1',
      'EXPIRE float 100 NX',
      'EXPIRE float 5000 GT',
    ],
    EXPIREAT: ['EXPIREAT str 4102444800', 'EXPIREAT str 1'],
    MOVE: ['MOVE str 1', 'MOVE none 1', 'MOVE str 0'],
    PERSIST: ['PERSIST float', 'PERSIST str', 'PERSIST none'],
    PEXPIRE: ['PEXPIRE str 100000', 'PEXPIRE str 0'],
    PEXPIREAT: ['PEXPIREAT str 4102444800000', 'PEXPIREAT str 1'],
    RENAME: [
      'RENAME str none',
      'RENAME str num',
      'RENAME str str',
      'RENAME none none2',
      'RENAME str list',
    ],
    RENAMENX: ['RENAMENX str none', 'RENAMENX str num', 'RENAMENX str str'],
    RESTORE: [
      'RESTORE none 0 bad',
      'RESTORE str 0 bad',
      // DUMP of the string `a` on 6.2, which every later version reads.
      'RESTORE none 0 \\x00\\x01\\x61\\x09\\x00\\x6f\\x0c\\xbe\\x57\\xdb\\xb0\\x1e\\x05',
      'RESTORE str 0 \\x00\\x01\\x61\\x09\\x00\\x6f\\x0c\\xbe\\x57\\xdb\\xb0\\x1e\\x05 REPLACE',
    ],
    SORT: [
      'SORT nums STORE none',
      'SORT nums STORE str',
      'SORT none STORE str',
      'SORT none STORE none2',
      'SORT none',
    ],
    TOUCH: ['TOUCH str none'],
    UNLINK: ['UNLINK str', 'UNLINK none'],
    EXISTS: ['EXISTS str none'],
    TTL: ['TTL str', 'TTL none'],
    // Refused before the lookup, so no keymiss.
    GETBIT: ['GETBIT none x', 'GETBIT none 1'],
    TYPE: ['TYPE str', 'TYPE none'],
    // Lists
    BLMOVE: [
      'BLMOVE list nums LEFT RIGHT 0.01',
      'BLMOVE none nums LEFT RIGHT 0.01',
    ],
    BLMPOP: [
      'BLMPOP 0.01 1 list LEFT COUNT 2',
      'BLMPOP 0.01 1 list LEFT COUNT 10',
      'BLMPOP 0.01 1 none LEFT',
    ],
    BLPOP: ['BLPOP list 0.01', 'BLPOP none nums 0.01', 'BLPOP none 0.01'],
    BRPOP: ['BRPOP list 0.01', 'BRPOP none 0.01'],
    BRPOPLPUSH: ['BRPOPLPUSH list nums 0.01', 'BRPOPLPUSH list none 0.01'],
    LINSERT: ['LINSERT list BEFORE b x', 'LINSERT list BEFORE nope x'],
    LMOVE: [
      'LMOVE list nums LEFT RIGHT',
      'LMOVE list list LEFT RIGHT',
      'LMOVE none nums LEFT RIGHT',
      'RPUSH none x | LMOVE none list LEFT LEFT',
    ],
    LMPOP: ['LMPOP 1 list LEFT COUNT 2', 'LMPOP 2 none list RIGHT COUNT 10'],
    LPOP: ['LPOP list', 'LPOP list 10', 'LPOP list 0', 'LPOP none'],
    LPUSH: ['LPUSH list x', 'LPUSH none x y'],
    LPUSHX: ['LPUSHX list x', 'LPUSHX none x'],
    LREM: ['LREM list 0 a', 'LREM list 0 nope', 'RPUSH none x | LREM none 0 x'],
    LSET: ['LSET list 0 x', 'LSET list 99 x', 'LSET none 0 x'],
    LTRIM: ['LTRIM list 1 2', 'LTRIM list 0 -1', 'LTRIM list 5 1'],
    RPOP: ['RPOP list', 'RPOP list 10'],
    RPOPLPUSH: [
      'RPOPLPUSH list nums',
      'RPOPLPUSH list list',
      'RPUSH none x | RPOPLPUSH none none2',
    ],
    RPUSH: ['RPUSH list x', 'RPUSH none x', 'RPUSH str x'],
    RPUSHX: ['RPUSHX list x', 'RPUSHX none x'],
    // Sets
    SADD: ['SADD set d', 'SADD set a', 'SADD none a b'],
    SDIFFSTORE: [
      'SDIFFSTORE none set ints',
      'SDIFFSTORE str set set',
      'SDIFFSTORE none set set',
    ],
    SINTERSTORE: [
      'SINTERSTORE none set set',
      'SINTERSTORE str set ints',
      'SINTERSTORE none set none2',
    ],
    SMOVE: [
      'SMOVE set ints a',
      'SMOVE set ints nope',
      'SMOVE set set a',
      'SADD ints a | SMOVE set ints a',
      'SADD none x | SMOVE none none2 x',
    ],
    SPOP: ['SPOP set 10', 'SPOP set 0', 'SPOP none', 'SADD none x | SPOP none'],
    SREM: ['SREM set a', 'SREM set nope', 'SREM set a b c'],
    SUNIONSTORE: ['SUNIONSTORE none set ints', 'SUNIONSTORE str none none2'],
    // Sorted sets
    BZMPOP: [
      'BZMPOP 0.01 1 zset MIN',
      'BZMPOP 0.01 1 zset MAX COUNT 10',
      'BZMPOP 0.01 1 none MIN',
    ],
    BZPOPMAX: ['BZPOPMAX zset 0.01', 'BZPOPMAX none 0.01'],
    BZPOPMIN: ['BZPOPMIN zset 0.01', 'ZADD none 1 a | BZPOPMIN none 0.01'],
    ZADD: [
      'ZADD zset 1 x',
      'ZADD zset 1 a',
      'ZADD zset 9 a',
      'ZADD zset INCR 1 a',
      'ZADD zset XX 1 x',
      'ZADD zset NX INCR 1 a',
      'ZADD none XX 1 x',
    ],
    ZDIFFSTORE: ['ZDIFFSTORE none 2 zset lex', 'ZDIFFSTORE str 2 zset zset'],
    ZINCRBY: ['ZINCRBY zset 1 a', 'ZINCRBY zset 0 a', 'ZINCRBY none 1 a'],
    ZINTERSTORE: ['ZINTERSTORE none 2 zset lex', 'ZINTERSTORE str 2 zset none'],
    ZMPOP: [
      'ZMPOP 1 zset MIN',
      'ZMPOP 1 zset MAX COUNT 10',
      'ZMPOP 1 none MIN',
    ],
    ZPOPMAX: ['ZPOPMAX zset', 'ZPOPMAX zset 10', 'ZPOPMAX zset 0'],
    ZPOPMIN: ['ZPOPMIN zset', 'ZPOPMIN zset 10', 'ZPOPMIN none'],
    ZRANGESTORE: [
      'ZRANGESTORE none zset 0 1',
      'ZRANGESTORE str zset 9 10',
      'ZRANGESTORE str none2 0 1',
    ],
    ZREM: ['ZREM zset a', 'ZREM zset nope', 'ZREM zset a b c d'],
    ZREMRANGEBYLEX: [
      'ZREMRANGEBYLEX lex [a [b',
      'ZREMRANGEBYLEX lex - +',
      'ZREMRANGEBYLEX lex [x [y',
    ],
    ZREMRANGEBYRANK: [
      'ZREMRANGEBYRANK zset 0 1',
      'ZREMRANGEBYRANK zset 0 -1',
      'ZREMRANGEBYRANK zset 8 9',
    ],
    ZREMRANGEBYSCORE: [
      'ZREMRANGEBYSCORE zset 1 2',
      'ZREMRANGEBYSCORE zset -inf +inf',
      'ZREMRANGEBYSCORE zset 8 9',
    ],
    ZUNIONSTORE: ['ZUNIONSTORE none 2 zset lex', 'ZUNIONSTORE str 1 none2'],
    // Geo
    GEOADD: [
      'GEOADD geo 13 38 c',
      'GEOADD geo XX 13 38 d',
      'GEOADD none 1 2 a',
    ],
    GEORADIUS: [
      'GEORADIUS geo 15 37 200 km STORE none',
      'GEORADIUS geo 15 37 200 km STOREDIST str',
      'GEORADIUS geo 0 0 1 km STORE str',
    ],
    GEORADIUSBYMEMBER: [
      'GEORADIUSBYMEMBER geo a 200 km STORE none',
      'GEORADIUSBYMEMBER none2 a 200 km STORE str',
    ],
    GEOSEARCHSTORE: [
      'GEOSEARCHSTORE none geo FROMLONLAT 15 37 BYRADIUS 200 km',
      'GEOSEARCHSTORE str geo FROMLONLAT 0 0 BYRADIUS 1 km',
    ],
    // Hashes
    HDEL: ['HDEL hash a', 'HDEL hash nope', 'HDEL hash a b c'],
    HEXPIRE: [
      'HEXPIRE hash 100 FIELDS 1 a',
      'HEXPIRE hash 0 FIELDS 1 a',
      'HEXPIRE hash 0 FIELDS 3 a b c',
      'HEXPIRE hash 100 FIELDS 1 nope',
      'HEXPIRE none 100 FIELDS 1 a',
    ],
    HEXPIREAT: [
      'HEXPIREAT hash 4102444800 FIELDS 1 a',
      'HEXPIREAT hash 1 FIELDS 1 a',
    ],
    HGETDEL: [
      'HGETDEL hash FIELDS 1 a',
      'HGETDEL hash FIELDS 3 a b c',
      'HGETDEL hash FIELDS 1 nope',
    ],
    HGETEX: [
      'HGETEX hash EX 100 FIELDS 1 a',
      'HGETEX hash FIELDS 1 a',
      'HGETEX hash PERSIST FIELDS 1 a',
      'HGETEX hash EXAT 1 FIELDS 3 a b c',
    ],
    HINCRBY: ['HINCRBY hash a 1', 'HINCRBY none a 1', 'HINCRBY hash b 1'],
    HINCRBYFLOAT: ['HINCRBYFLOAT hash a 1.5'],
    HMSET: ['HMSET hash a 1 z 2'],
    HPERSIST: [
      'HPERSIST hash FIELDS 1 a',
      'HEXPIRE hash 100 FIELDS 1 a | HPERSIST hash FIELDS 1 a',
    ],
    HPEXPIRE: ['HPEXPIRE hash 100000 FIELDS 1 a', 'HPEXPIRE hash 0 FIELDS 1 a'],
    HPEXPIREAT: [
      'HPEXPIREAT hash 4102444800000 FIELDS 1 a',
      'HPEXPIREAT hash 1 FIELDS 1 a',
    ],
    HSET: ['HSET hash a 1', 'HSET hash z 1', 'HSET none a 1'],
    HSETEX: [
      'HSETEX hash EX 100 FIELDS 1 a 1',
      'HSETEX hash FIELDS 1 a 1',
      'HSETEX hash FXX FIELDS 1 nope 1',
      'HSETEX hash EXAT 1 FIELDS 1 a 1',
    ],
    HSETNX: ['HSETNX hash z 1', 'HSETNX hash a 1'],
    // Streams
    XACK: ['XACK stream g 1-1', 'XACK stream g 9-9'],
    XADD: [
      'XADD stream 6-0 a 1',
      'XADD none NOMKSTREAM 1-0 a 1',
      'XADD stream MAXLEN 1 6-0 a 1',
      'XADD stream 1-0 a 1',
    ],
    XAUTOCLAIM: ['XAUTOCLAIM stream g c2 0 0', 'XAUTOCLAIM stream g c1 0 0'],
    XCLAIM: [
      'XCLAIM stream g c2 0 1-1',
      'XCLAIM stream g c1 0 1-1',
      'XCLAIM stream g c2 0 9-9',
    ],
    XDEL: ['XDEL stream 1-1', 'XDEL stream 9-9'],
    'XGROUP CREATE': [
      'XGROUP CREATE stream g2 0',
      'XGROUP CREATE stream g 0',
      'XGROUP CREATE none g 0 MKSTREAM',
    ],
    'XGROUP CREATECONSUMER': [
      'XGROUP CREATECONSUMER stream g c3',
      'XGROUP CREATECONSUMER stream g c1',
    ],
    'XGROUP DELCONSUMER': [
      'XGROUP DELCONSUMER stream g c1',
      'XGROUP DELCONSUMER stream g nope',
    ],
    'XGROUP DESTROY': ['XGROUP DESTROY stream g', 'XGROUP DESTROY stream no'],
    'XGROUP SETID': ['XGROUP SETID stream g 0', 'XGROUP SETID stream no 0'],
    XREADGROUP: [
      'XREADGROUP GROUP g c1 STREAMS stream >',
      'XREADGROUP GROUP g c3 STREAMS stream >',
      'XREADGROUP GROUP g c3 STREAMS stream 0',
      'XREADGROUP GROUP g c1 NOACK STREAMS stream >',
    ],
    XSETID: ['XSETID stream 9-0', 'XSETID stream 1-0'],
    XTRIM: ['XTRIM stream MAXLEN 1', 'XTRIM stream MAXLEN 9'],
  }

/** Splits a row's command; `""` is an empty argument, `\xNN` a byte. */
export function parseRow(text: string): string[] {
  return text
    .split(' ')
    .map(word =>
      word === '""'
        ? ''
        : word.replaceAll(/\\x([0-9a-f]{2})/g, (_, hex) =>
            String.fromCharCode(parseInt(hex, 16)),
          ),
    )
}

/** One case per line of the table, for the commands the profile has. */
export function keyspaceEventCases(profile: CompatibilityProfile): Case[] {
  const known = new Set(templates(profile, true).map(({ name }) => name))
  return Object.entries(KEYSPACE_EVENT_TABLE).flatMap(([name, rows]) =>
    known.has(name)
      ? rows.map(row => ({
          name: `events: ${row}`,
          resp: 2 as const,
          events: true,
          steps: [
            ...SEED_COMMANDS.map(args => ({ args: [...args] })),
            ...row.split(' | ').map(text => ({ args: parseRow(text) })),
          ],
        }))
      : [],
  )
}
