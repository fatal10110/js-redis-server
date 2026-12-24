import { describe, test } from 'node:test'
import assert from 'node:assert'

import { debugHelpLines } from '../src/commands/debug-help'
import { resolveCompatibilityProfile } from '../src/internal'

/**
 * What releases other than the presets changed in DEBUG HELP (#908), next to
 * those of debug-help-patches.test.ts, from the `help[]` of debugCommand()
 * (debug.c) and of clusterDebugCommandExtendedHelp() (cluster_legacy.c) at both
 * tags. Each step turns the whole text of the last release without a change
 * into the text of the first one with it, so every line and its place is
 * pinned.
 */
type Edit = {
  /** The line right before the change. */
  after: string
  remove?: readonly string[]
  add?: readonly string[]
}

type Step = {
  flavor: 'redis' | 'valkey'
  before: string
  since: string
  /** Array length of the whole reply, with the first line and the HELP entry. */
  size: number
  edits: readonly Edit[]
}

const STEPS: readonly Step[] = [
  {
    flavor: 'redis',
    before: '6.2.1',
    since: '6.2.2',
    size: 81,
    edits: [
      {
        after: '    Examples:',
        remove: [
          '    * DEBUG RELOAD: verify that the server is able to persist, flsuh and reload',
        ],
        add: [
          '    * DEBUG RELOAD: verify that the server is able to persist, flush and reload',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.0.6',
    since: '8.2.0',
    size: 118,
    edits: [
      {
        after:
          "    Like HTSTATS but for the hash table stored at <key>'s value.",
        add: [
          'KEYSIZES-HIST-ASSERT <0|1>',
          '    Enable/disable keysizes histogram assertion after each command.',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.2.13',
    since: '8.4.0',
    size: 128,
    edits: [
      {
        after: '    to 1 reenables back the default.',
        add: [
          'SET-ALLOW-ACCESS-EXPIRED <0|1>',
          '    Setting it to 0 prevents access to expired keys (and hash-fields),',
          '    simulating the standard Redis behavior. Setting it to 1 allows',
          '    access to expired keys (and hash-fields) without triggering deletion.',
        ],
      },
      {
        after: '    Promote the current connection to an internal connection.',
        add: [
          'ASM-FAILPOINT <channel> <state>',
          '    Set a fail point for the specified channel and state for cluster atomic slot migration.',
          'ASM-TRIM-METHOD <default|none|active|bg> <active-trim-delay> ',
          '    Disable trimming or force active/background trimming for cluster atomic slot migration.',
          "    Active trim delay is used only when method is 'active'. If it is negative,",
          '    active trim is disabled.',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.4.10',
    since: '8.6.0',
    size: 130,
    edits: [
      {
        after: '    Enable or disable the reply buffer resize cron job',
        add: [
          'REPLY-COPY-AVOIDANCE <0|1>',
          '    Enable/disable reply copy avoidance optimization.',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.6.10',
    since: '8.8.0',
    size: 132,
    edits: [
      {
        after:
          '    Drop all packets that match the filtered type. Set to -1 allow all packets.',
        add: [
          'ENABLE-KEYMETA-RUNTIME-REGISTRATION <0|1>',
          '    Allow keymeta class registration outside server startup (for testing).',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.8.6',
    since: '8.10.0',
    size: 136,
    edits: [
      {
        after: '    Write <message> to the server log.',
        add: [
          'DEFRAG-FRAG-CACHE-STATS',
          '    Return hits counters for the defrag-side fragmentation cache.',
        ],
      },
      {
        after:
          '    Enable/disable keysizes histogram assertion after each command.',
        add: [
          'KEYMETA-AOF-DUMP <key>',
          '    Return a DUMP payload without KeyMeta for an AOF rewrite.',
        ],
      },
    ],
  },
  {
    flavor: 'redis',
    before: '8.10.5',
    since: '8.12.0',
    size: 149,
    edits: [
      {
        after:
          '    Server will sleep before flushing the AOF, this is used for testing.',
        add: [
          'AOF-FLUSH-FORCE <ERROR|STALL> <0|1>',
          '    ERROR: force the AOF flush to fail (set the AOF write error status).',
          '    STALL: skip the AOF flush so the durable offset stalls (no error).',
        ],
      },
      {
        after: '    Crash by assertion failed.',
        add: [
          'BITMAP-RAW <key>',
          '    Return the raw byte materialization of a Roaring bitmap key.',
        ],
      },
      {
        after:
          '    Enable/disable keysizes histogram assertion after each command.',
        add: [
          'STREAM-STATS-ASSERT <0|1>',
          '    Enable/disable INFO streams histogram assertion after each command.',
          '    Arm on an exact state: tracking enabled at startup, an empty keyspace,',
          '    or right after DEBUG RELOAD; a runtime enable fills in lazily.',
        ],
      },
      {
        after:
          '    access to expired keys (and hash-fields) without triggering deletion.',
        add: [
          'SET-CRASH-WATCHDOG-TIMEOUT <seconds>',
          '    Seconds a crash report may run before the process is aborted (default 30).',
        ],
      },
      {
        after: '    Enable or disable the main dict and expire dict resizing.',
        add: [
          'HOTKEYS-SHIFT-START <milliseconds>',
          '    Move the start of the current HOTKEYS tracking <milliseconds> into the past.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '7.2.14',
    since: '7.2.15',
    size: 117,
    edits: [
      {
        after:
          '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.',
        add: [
          'CLUSTER-PUBLISH-MESSAGE-LIMIT <size>',
          '    Sets a lower cluster publish payload limit for testing.',
          '    Setting to 0 restores the default.',
        ],
      },
      {
        after: "    and avoids using the client's static buffer.",
        add: [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '7.2.15',
    since: '7.2.16',
    size: 119,
    edits: [
      {
        after:
          '    Hard crash and restart after a <milliseconds> delay (default 0).',
        add: [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously reclaim tracking IDs of disconnected clients.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '7.2.16',
    since: '7.2.17',
    size: 121,
    edits: [
      {
        after: '    Enable or disable the reply buffer resize cron job',
        add: [
          'PAUSE-BEFORE-PSYNC <0|1>',
          "    Stop the server's main process before sending PSYNC.",
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.0.9',
    since: '8.0.10',
    size: 122,
    edits: [
      {
        after: "    and avoids using the client's static buffer.",
        add: [
          'PROTECT-CLIENT <id>',
          '    Protect a client from being freed, forcing deferred close.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.0.10',
    since: '8.0.11',
    size: 124,
    edits: [
      {
        after: '    Protect a client from being freed, forcing deferred close.',
        add: [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.0.11',
    since: '8.0.12',
    size: 127,
    edits: [
      {
        after:
          '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.',
        add: [
          'CLUSTER-PUBLISH-MESSAGE-LIMIT <size>',
          '    Sets a lower cluster publish payload limit for testing.',
          '    Setting to 0 restores the default.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.0.12',
    since: '8.0.13',
    size: 130,
    edits: [
      {
        after: '    default.',
        add: [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously sweep the whole tracking table until every ID left in it',
          '    references a connected client.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.0.13',
    since: '8.0.14',
    size: 134,
    edits: [
      {
        after: "    Stop the server's main process after fork.",
        add: [
          'PAUSE-BEFORE-PSYNC <0|1>',
          "    Stop the server's main process before sending PSYNC.",
        ],
      },
      {
        after: '    Force TLS write error for testing.',
        add: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.1.7',
    since: '8.1.8',
    size: 124,
    edits: [
      {
        after: "    and avoids using the client's static buffer.",
        add: [
          'PROTECT-CLIENT <id>',
          '    Protect a client from being freed, forcing deferred close.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.1.9',
    since: '8.1.10',
    size: 126,
    edits: [
      {
        after: '    Protect a client from being freed, forcing deferred close.',
        add: [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.1.10',
    since: '8.1.11',
    size: 129,
    edits: [
      {
        after:
          '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.',
        add: [
          'CLUSTER-PUBLISH-MESSAGE-LIMIT <size>',
          '    Sets a lower cluster publish payload limit for testing.',
          '    Setting to 0 restores the default.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.1.11',
    since: '8.1.12',
    size: 131,
    edits: [
      {
        after:
          '    Hard crash and restart after a <milliseconds> delay (default 0).',
        add: [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously reclaim tracking IDs of disconnected clients.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '8.1.12',
    since: '8.1.13',
    size: 135,
    edits: [
      {
        after: "    Stop the server's main process after fork.",
        add: [
          'PAUSE-BEFORE-PSYNC <0|1>',
          "    Stop the server's main process before sending PSYNC.",
        ],
      },
      {
        after: '    Force TLS write error for testing.',
        add: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.4',
    since: '9.0.5',
    size: 132,
    edits: [
      {
        after:
          '    When set to 1, slot migrations will be prevented from performing the slot-level failover on the target node.',
        add: [
          'FORCE-FREE-PRIMARY-ASYNC <0|1>',
          '    Force freeClient on primary to use async path.',
          'PROTECT-CLIENT <id>',
          '    Protect a client from being freed, forcing deferred close.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.5',
    since: '9.0.6',
    size: 134,
    edits: [
      {
        after: '    Protect a client from being freed, forcing deferred close.',
        add: [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.6',
    since: '9.0.7',
    size: 137,
    edits: [
      {
        after:
          '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.',
        add: [
          'CLUSTER-PUBLISH-MESSAGE-LIMIT <size>',
          '    Sets a lower cluster publish payload limit for testing.',
          '    Setting to 0 restores the default.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.7',
    since: '9.0.8',
    size: 140,
    edits: [
      {
        after: '    default.',
        add: [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously sweep the whole tracking table until every ID left in it',
          '    references a connected client.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.8',
    since: '9.0.9',
    size: 144,
    edits: [
      {
        after: "    Stop the server's main process after fork.",
        add: [
          'PAUSE-BEFORE-PSYNC <0|1>',
          "    Stop the server's main process before sending PSYNC.",
        ],
      },
      {
        after: '    Force TLS write error for testing.',
        add: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.0.4',
    since: '9.1.0',
    size: 130,
    edits: [
      {
        after: '    Enable or disable the main dict and expire dict resizing.',
        add: [
          'HASHTABLE-CAN-ABORT-SHRINK <0|1>',
          '    Enable or disable the hashtable shrink abort.',
        ],
      },
      {
        after: 'CLIENT-ENFORCE-REPLY-LIST <0|1>',
        remove: [
          'When set to 1, it enforces the use of the client reply list directly',
        ],
        add: [
          '    When set to 1, it enforces the use of the client reply list directly',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.1.0',
    since: '9.1.1',
    size: 134,
    edits: [
      {
        after:
          '    When set to 1, slot migrations will be prevented from performing the slot-level failover on the target node.',
        add: [
          'FORCE-FREE-PRIMARY-ASYNC <0|1>',
          '    Force freeClient on primary to use async path.',
          'PROTECT-CLIENT <id>',
          '    Protect a client from being freed, forcing deferred close.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.1.1',
    since: '9.1.2',
    size: 136,
    edits: [
      {
        after: '    Protect a client from being freed, forcing deferred close.',
        add: [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.1.3',
    since: '9.1.4',
    size: 139,
    edits: [
      {
        after: '    default.',
        add: [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously sweep the whole tracking table until every ID left in it',
          '    references a connected client.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.1.4',
    since: '9.1.5',
    size: 143,
    edits: [
      {
        after: "    Stop the server's main process after fork.",
        add: [
          'PAUSE-BEFORE-PSYNC <0|1>',
          "    Stop the server's main process before sending PSYNC.",
        ],
      },
      {
        after: '    Force TLS write error for testing.',
        add: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.1.5',
    since: '9.2.0',
    size: 157,
    edits: [
      {
        after: '    Disable cluster reconnection of cluster nodes.',
        add: [
          'CLUSTER-FAILOVER-DELAY <delay-ms>',
          "    Override the failover delay. -1 is the default value, meaning don't",
          '    override, values >= 0 will be used for the failover delay.',
          'CLUSTER-FAILOVER-EPOCH <epoch>',
          '    Force the next failover election started by this replica to run in',
          '    the given epoch instead of currentEpoch+1. -1 (default) disables the',
          '    override. It is consumed once: subsequent retries use currentEpoch+1',
          '    again. Useful to make several replicas contend in the same epoch.',
        ],
      },
      {
        after: '    references a connected client.',
        add: [
          'SET-DISABLE-DENY-SCRIPTS <0|1>',
          '    Setting it to 1 allows scripts to run commands marked with the NOSCRIPT',
          '    flag, which are normally not allowed from scripts. Setting it to 0',
          '    restores the default behavior.',
        ],
      },
      {
        after: "    Stop the server's main process before sending PSYNC.",
        remove: ['DELAY-RDB-CLIENT-FREE-SECOND <seconds>'],
        add: ['DELAY-RDB-CLIENT-FREE-SECONDS <seconds>'],
      },
      {
        after: '    Force TLS write error for testing.',
        remove: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
        add: [
          'BIO-DRAIN <type>',
          '    Wait for the specified bio job queue to become empty.',
        ],
      },
      {
        after:
          '    Kills the link based on the direction to/from (both) with the provided node.',
        add: [
          'CLUSTER-REPLICA-PRIORITY <node-id>',
          '    Return the replica priority this node knows about <node-id>.',
        ],
      },
    ],
  },
  {
    flavor: 'valkey',
    before: '9.2.0',
    since: '9.2.1',
    size: 159,
    edits: [
      {
        after: '    Wait for the specified bio job queue to become empty.',
        add: [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ],
      },
    ],
  },
]

function help(flavor: 'redis' | 'valkey', version: string): string[] {
  return debugHelpLines(resolveCompatibilityProfile({ flavor, version }))
}

function applyEdits(lines: string[], edits: readonly Edit[]): string[] {
  const result = [...lines]
  for (const { after, remove = [], add = [] } of edits) {
    const at = result.indexOf(after) + 1
    assert.notStrictEqual(at, 0, `missing: ${after}`)
    assert.deepStrictEqual(result.splice(at, remove.length, ...add), remove)
  }
  return result
}

describe('DEBUG HELP of later releases', () => {
  for (const { flavor, before, since, size, edits } of STEPS) {
    test(`${flavor} ${since} differs from ${before}`, () => {
      const lines = help(flavor, since)
      assert.deepStrictEqual(lines, applyEdits(help(flavor, before), edits))
      assert.strictEqual(lines.length + 2, size)
    })
  }

  // The newest releases when this was written.
  for (const [flavor, first, last] of [
    ['redis', '8.12.0', '8.12.2'],
    ['valkey', '9.2.1', '9.2.2'],
  ] as const) {
    test(`${flavor} ${last} has the text of ${first}`, () => {
      assert.deepStrictEqual(help(flavor, last), help(flavor, first))
    })
  }

  // 8.0.8 lists five more subcommands, which 8.0.9 dropped again: not modelled.
  test('valkey 8.0.8 answers the text of 8.0.7 and 8.0.9', () => {
    assert.deepStrictEqual(help('valkey', '8.0.8'), help('valkey', '8.0.7'))
    assert.deepStrictEqual(help('valkey', '8.0.8'), help('valkey', '8.0.9'))
  })
})
