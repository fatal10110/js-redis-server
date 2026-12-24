import type { CompatibilityProfile } from '../core/compatibility'

/**
 * DEBUG HELP without the `HELP` entry `helpReply` adds (#832). The text is the
 * real servers' even where it lists what this server answers as unknown.
 * Captured from redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0; pinned by
 * tests-integration/compatibility/debug-help.test.ts. The missing line breaks
 * of 6.2, its `flsuh` and the missing indent of Valkey 9.0 are theirs. What
 * the other releases changed follows debug.c and cluster_legacy.c at the tags,
 * up to redis 8.12.2 and valkey 9.2.2 (tests/debug-help-patches.test.ts,
 * tests/debug-help-releases.test.ts). The exception is valkey 8.0.8: that
 * release alone lists five subcommands of 8.1 to 9.1, which 8.0.9 dropped
 * again. It gets the text of 8.0.7 and 8.0.9 here (#908).
 */
export function debugHelpLines(profile: CompatibilityProfile): string[] {
  const redis7 = profile.has('help.debug-redis7-text')
  const htstatsFull = profile.has('help.debug-htstats-full')
  const dictResizing = profile.has('help.debug-dict-resizing')
  const redis74 = profile.has('help.debug-redis74-text')
  const redis8 = profile.has('help.debug-redis8-text')
  const valkey8 = profile.has('help.debug-valkey-text')
  const valkey81 = profile.has('help.debug-valkey81-text')
  const valkey9 = profile.has('help.debug-valkey9-text')
  const redis82 = profile.has('help.debug-redis82-text')
  const redis84 = profile.has('help.debug-redis84-text')
  const redis810 = profile.has('help.debug-redis810-text')
  const redis812 = profile.has('help.debug-redis812-text')
  const valkey91 = profile.has('help.debug-valkey91-text')
  const valkey92 = profile.has('help.debug-valkey92-text')
  const sweepTracking = profile.has('help.debug-sweep-tracking')
  const sweepTwoLines = profile.has('help.debug-sweep-tracking-two-lines')
  const clusterLink = profile.has('help.debug-clusterlink')
  const clusterLinkLines = clusterLink
    ? [
        'CLUSTERLINK KILL <to|from|all> <node-id>',
        '    Kills the link based on the direction to/from (both) with the provided node.',
      ]
    : []
  const pauseBeforePsyncLines = profile.has('help.debug-pause-before-psync')
    ? [
        'PAUSE-BEFORE-PSYNC <0|1>',
        "    Stop the server's main process before sending PSYNC.",
      ]
    : []

  return [
    'DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:',
    'AOF-FLUSH-SLEEP <microsec>',
    '    Server will sleep before flushing the AOF, this is used for testing.',
    ...(redis812
      ? [
          'AOF-FLUSH-FORCE <ERROR|STALL> <0|1>',
          '    ERROR: force the AOF flush to fail (set the AOF write error status).',
          '    STALL: skip the AOF flush so the durable offset stalls (no error).',
        ]
      : []),
    'ASSERT',
    '    Crash by assertion failed.',
    ...(redis812
      ? [
          'BITMAP-RAW <key>',
          '    Return the raw byte materialization of a Roaring bitmap key.',
        ]
      : []),
    ...(redis7
      ? ['CHANGE-REPL-ID', '    Change the replication IDs of the instance.']
      : ['CHANGE-REPL-ID    Change the replication IDs of the instance.']),
    '    Dangerous: should be used only for testing the replication subsystem.',
    'CONFIG-REWRITE-FORCE-ALL',
    '    Like CONFIG REWRITE but writes all configuration options, including',
    '    keywords not listed in original configuration file or default values.',
    ...(redis7
      ? [
          'CRASH-AND-RECOVER [<milliseconds>]',
          '    Hard crash and restart after a <milliseconds> delay (default 0).',
        ]
      : [
          'CRASH-AND-RECOVER <milliseconds>',
          '    Hard crash and restart after a <milliseconds> delay.',
        ]),
    // Valkey 8.0 and 9 have it after SET-ACTIVE-EXPIRE.
    ...(sweepTracking && !sweepTwoLines
      ? [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously reclaim tracking IDs of disconnected clients.',
        ]
      : []),
    'DIGEST',
    '    Output a hex signature representing the current DB content.',
    ...(redis8
      ? [
          'INTERNAL_SECRET',
          '    Return the cluster internal secret (hashed with crc16) or error if not in cluster mode.',
        ]
      : []),
    'DIGEST-VALUE <key> [<key> ...]',
    '    Output a hex signature of the values of all the specified keys.',
    'ERROR <string>',
    ...(valkey8
      ? [
          '    Return a RESP protocol error with <string> as message. Useful for clients',
          '    unit tests to simulate error replies.',
        ]
      : [
          '    Return a Redis protocol error with <string> as message. Useful for clients',
          '    unit tests to simulate Redis errors.',
        ]),
    ...(redis7
      ? ['LEAK <string>', '    Create a memory leak of the input string.']
      : []),
    'LOG <message>',
    '    Write <message> to the server log.',
    ...(redis810
      ? [
          'DEFRAG-FRAG-CACHE-STATS',
          '    Return hits counters for the defrag-side fragmentation cache.',
        ]
      : []),
    htstatsFull ? 'HTSTATS <dbid> [full]' : 'HTSTATS <dbid>',
    valkey8
      ? '    Return hash table statistics of the specified database.'
      : '    Return hash table statistics of the specified Redis database.',
    htstatsFull ? 'HTSTATS-KEY <key> [full]' : 'HTSTATS-KEY <key>',
    "    Like HTSTATS but for the hash table stored at <key>'s value.",
    ...(redis82
      ? [
          'KEYSIZES-HIST-ASSERT <0|1>',
          '    Enable/disable keysizes histogram assertion after each command.',
        ]
      : []),
    ...(redis812
      ? [
          'STREAM-STATS-ASSERT <0|1>',
          '    Enable/disable INFO streams histogram assertion after each command.',
          '    Arm on an exact state: tracking enabled at startup, an empty keyspace,',
          '    or right after DEBUG RELOAD; a runtime enable fills in lazily.',
        ]
      : []),
    ...(redis810
      ? [
          'KEYMETA-AOF-DUMP <key>',
          '    Return a DUMP payload without KeyMeta for an AOF rewrite.',
        ]
      : []),
    'LOADAOF',
    '    Flush the AOF buffers on disk and reload the AOF in memory.',
    ...(redis7
      ? [
          'REPLICATE <string>',
          '    Replicates the provided string to replicas, allowing data divergence.',
        ]
      : [
          'LUA-ALWAYS-REPLICATE-COMMANDS <0|1>',
          '    Setting it to 1 makes Lua replication defaulting to replicating single',
          '    commands, without the script having to enable effects replication.',
        ]),
    'MALLCTL <key> [<val>]',
    '    Get or set a malloc tuning integer.',
    'MALLCTL-STR <key> [<val>]',
    '    Get or set a malloc tuning string.',
    ...(valkey8
      ? [
          'OBJECT <key> [fast]',
          '    Show low level info about `key` and associated value.',
          '    Some fields of the default behavior may be time consuming to fetch,',
          '    and `fast` can be passed to avoid fetching them.',
        ]
      : [
          'OBJECT <key>',
          '    Show low level info about `key` and associated value.',
        ]),
    ...(redis7
      ? [
          'DROP-CLUSTER-PACKET-FILTER <packet-type>',
          profile.has('help.debug-drop-all-packets')
            ? '    Drop all packets that match the filtered type. Set to -1 allow all packets or -2 to drop all packets.'
            : '    Drop all packets that match the filtered type. Set to -1 allow all packets.',
        ]
      : []),
    ...(profile.has('help.debug-redis88-text')
      ? [
          'ENABLE-KEYMETA-RUNTIME-REGISTRATION <0|1>',
          '    Allow keymeta class registration outside server startup (for testing).',
        ]
      : []),
    ...(profile.has('help.debug-close-cluster-link')
      ? [
          'CLOSE-CLUSTER-LINK-ON-PACKET-DROP <0|1>',
          '    This is valid only when DROP-CLUSTER-PACKET-FILTER is set to a valid packet type.',
          '    When set to 1, the cluster link is closed after dropping a packet based on the filter.',
        ]
      : []),
    ...(valkey81
      ? [
          'DISABLE-CLUSTER-RANDOM-PING <0|1>',
          '    Disable sending cluster ping to a random node every second.',
        ]
      : []),
    ...(valkey9
      ? [
          'DISABLE-CLUSTER-RECONNECTION <0|1>',
          '    Disable cluster reconnection of cluster nodes.',
        ]
      : []),
    ...(valkey92
      ? [
          'CLUSTER-FAILOVER-DELAY <delay-ms>',
          "    Override the failover delay. -1 is the default value, meaning don't",
          '    override, values >= 0 will be used for the failover delay.',
          'CLUSTER-FAILOVER-EPOCH <epoch>',
          '    Force the next failover election started by this replica to run in',
          '    the given epoch instead of currentEpoch+1. -1 (default) disables the',
          '    override. It is consumed once: subsequent retries use currentEpoch+1',
          '    again. Useful to make several replicas contend in the same epoch.',
        ]
      : []),
    'OOM',
    '    Crash the server simulating an out-of-memory error.',
    'PANIC',
    '    Crash the server simulating a panic.',
    'POPULATE <count> [<prefix>] [<size>]',
    '    Create <count> string keys named key:<num>. If <prefix> is specified then',
    ...(redis7
      ? [
          "    it is used instead of the 'key' prefix. These are not propagated to",
          '    replicas. Cluster slots are not respected so keys not belonging to the',
          '    current node can be created in cluster mode.',
          'PROTOCOL <type>',
        ]
      : [
          "    it is used instead of the 'key' prefix.",
          'DEBUG PROTOCOL <type>',
        ]),
    '    Reply with a test value of the specified type. <type> can be: string,',
    '    integer, double, bignum, null, array, set, map, attrib, push, verbatim,',
    '    true, false.',
    'RELOAD [option ...]',
    '    Save the RDB on disk and reload it back to memory. Valid <option> values:',
    '    * MERGE: conflicting keys will be loaded from RDB.',
    '    * NOFLUSH: the existing database will not be removed before load, but',
    ...(redis7
      ? [
          '      conflicting keys will generate an exception and kill the server.',
          '    * NOSAVE: the database will be loaded from an existing RDB file.',
        ]
      : [
          '      conflicting keys will generate an exception and kill the server.    * NOSAVE: the database will be loaded from an existing RDB file.',
        ]),
    '    Examples:',
    profile.has('help.debug-reload-flush')
      ? '    * DEBUG RELOAD: verify that the server is able to persist, flush and reload'
      : '    * DEBUG RELOAD: verify that the server is able to persist, flsuh and reload',
    '      the database.',
    '    * DEBUG RELOAD NOSAVE: replace the current database with the contents of an',
    '      existing RDB file.',
    '    * DEBUG RELOAD NOSAVE NOFLUSH MERGE: add the contents of an existing RDB',
    '      file to the database.',
    ...(redis7
      ? [
          'RESTART [<milliseconds>]',
          '    Graceful restart: save config, db, restart after a <milliseconds> delay (default 0).',
        ]
      : ['RESTART', '    Graceful restart: save config, db, restart.']),
    'SDSLEN <key>',
    '    Show low level SDS string info representing `key` and value.',
    'SEGFAULT',
    '    Crash the server with sigsegv.',
    'SET-ACTIVE-EXPIRE <0|1>',
    ...(redis74
      ? [
          '    Setting it to 0 disables expiring keys (and hash-fields) in background ',
          '    when they are not accessed (otherwise the Redis behavior). Setting it',
          '    to 1 reenables back the default.',
        ]
      : [
          '    Setting it to 0 disables expiring keys in background when they are not',
          valkey8
            ? '    accessed (otherwise the behavior). Setting it to 1 reenables back the'
            : '    accessed (otherwise the Redis behavior). Setting it to 1 reenables back the',
          '    default.',
        ]),
    ...(redis84
      ? [
          'SET-ALLOW-ACCESS-EXPIRED <0|1>',
          '    Setting it to 0 prevents access to expired keys (and hash-fields),',
          '    simulating the standard Redis behavior. Setting it to 1 allows',
          '    access to expired keys (and hash-fields) without triggering deletion.',
        ]
      : []),
    ...(redis812
      ? [
          'SET-CRASH-WATCHDOG-TIMEOUT <seconds>',
          '    Seconds a crash report may run before the process is aborted (default 30).',
        ]
      : []),
    ...(sweepTracking && sweepTwoLines
      ? [
          'SWEEP-TRACKING-TABLE',
          '    Synchronously sweep the whole tracking table until every ID left in it',
          '    references a connected client.',
        ]
      : []),
    ...(valkey92
      ? [
          'SET-DISABLE-DENY-SCRIPTS <0|1>',
          '    Setting it to 1 allows scripts to run commands marked with the NOSCRIPT',
          '    flag, which are normally not allowed from scripts. Setting it to 0',
          '    restores the default behavior.',
        ]
      : []),
    ...(redis7
      ? [
          'QUICKLIST-PACKED-THRESHOLD <size>',
          '    Sets the threshold for elements to be inserted as plain vs packed nodes',
          profile.has('help.debug-quicklist-default')
            ? '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.'
            : '    Default value is 1GB, allows values up to 4GB',
        ]
      : []),
    // In the later patches of 7.2 to 9.0, in no 9.1 or 9.2 release.
    ...(profile.has('help.debug-cluster-publish-limit') && !valkey91
      ? [
          'CLUSTER-PUBLISH-MESSAGE-LIMIT <size>',
          '    Sets a lower cluster publish payload limit for testing.',
          '    Setting to 0 restores the default.',
        ]
      : []),
    'SET-SKIP-CHECKSUM-VALIDATION <0|1>',
    "    Enables or disables checksum checks for RDB files and RESTORE's payload.",
    'SLEEP <seconds>',
    '    Stop the server for <seconds>. Decimals allowed.',
    'STRINGMATCH-TEST',
    '    Run a fuzz tester against the stringmatchlen() function.',
    'STRUCTSIZE',
    valkey8
      ? '    Return the size of different core C structures.'
      : '    Return the size of different Redis core C structures.',
    ...(redis7
      ? [
          'LISTPACK <key>',
          '    Show low level info about the listpack encoding of <key>.',
          'QUICKLIST <key> [<0|1>]',
          '    Show low level info about the quicklist encoding of <key>.',
          '    The optional argument (0 by default) sets the level of detail',
          'CLIENT-EVICTION',
          '    Show low level client eviction pools info (maxmemory-clients).',
        ]
      : [
          'ZIPLIST <key>',
          '    Show low level info about the ziplist encoding of <key>.',
        ]),
    ...(profile.has('help.debug-pause-cron')
      ? ['PAUSE-CRON <0|1>', '    Stop periodic cron job processing.']
      : []),
    ...(redis7
      ? [
          'REPLYBUFFER PEAK-RESET-TIME <NEVER||RESET|time>',
          '    Sets the time (in milliseconds) to wait between client reply buffer peak resets.',
          '    In case NEVER is provided the last observed peak will never be reset',
          '    In case RESET is provided the peak reset time will be restored to the default value',
          'REPLYBUFFER RESIZING <0|1>',
          clusterLink
            ? '    Enable or disable the reply buffer resize cron job'
            : '    Enable or disable the replay buffer resize cron job',
        ]
      : []),
    // Valkey 7.2.17 has PAUSE-BEFORE-PSYNC here, 8.0 and later after
    // PAUSE-AFTER-FORK, which 7.2 lacks.
    ...(valkey8 ? [] : pauseBeforePsyncLines),
    ...(profile.has('help.debug-redis86-text')
      ? [
          'REPLY-COPY-AVOIDANCE <0|1>',
          '    Enable/disable reply copy avoidance optimization.',
        ]
      : []),
    ...(redis8
      ? [
          'REPL-PAUSE <clear|after-fork|before-rdb-channel|on-streaming-repl-buf>',
          "    Pause the server's main process during various replication steps.",
        ]
      : []),
    ...(valkey8
      ? [
          'PAUSE-AFTER-FORK <0|1>',
          "    Stop the server's main process after fork.",
          ...pauseBeforePsyncLines,
          valkey92
            ? 'DELAY-RDB-CLIENT-FREE-SECONDS <seconds>'
            : 'DELAY-RDB-CLIENT-FREE-SECOND <seconds>',
          '    Grace period in seconds for replica main channel to establish psync.',
        ]
      : []),
    ...(dictResizing
      ? [
          'DICT-RESIZING <0|1>',
          '    Enable or disable the main dict and expire dict resizing.',
        ]
      : []),
    ...(redis812
      ? [
          'HOTKEYS-SHIFT-START <milliseconds>',
          '    Move the start of the current HOTKEYS tracking <milliseconds> into the past.',
        ]
      : []),
    ...(valkey91
      ? [
          'HASHTABLE-CAN-ABORT-SHRINK <0|1>',
          '    Enable or disable the hashtable shrink abort.',
        ]
      : []),
    ...(redis74
      ? [
          'SCRIPT <LIST|<sha>>',
          '    Output SHA and content of all scripts or of a specific script with its SHA.',
        ]
      : []),
    ...(redis8
      ? [
          'MARK-INTERNAL-CLIENT [UNMARK]',
          '    Promote the current connection to an internal connection.',
        ]
      : []),
    ...(redis84
      ? [
          'ASM-FAILPOINT <channel> <state>',
          '    Set a fail point for the specified channel and state for cluster atomic slot migration.',
          'ASM-TRIM-METHOD <default|none|active|bg> <active-trim-delay> ',
          '    Disable trimming or force active/background trimming for cluster atomic slot migration.',
          "    Active trim delay is used only when method is 'active'. If it is negative,",
          '    active trim is disabled.',
        ]
      : []),
    // Valkey 7.2.9 has CLIENT-ENFORCE-REPLY-LIST after it, 8.0 and later before.
    ...(valkey8 ? [] : clusterLinkLines),
    ...(profile.has('help.debug-enforce-reply-list')
      ? [
          'CLIENT-ENFORCE-REPLY-LIST <0|1>',
          profile.has('help.debug-enforce-reply-list-unindented') && !valkey91
            ? 'When set to 1, it enforces the use of the client reply list directly'
            : '    When set to 1, it enforces the use of the client reply list directly',
          "    and avoids using the client's static buffer.",
        ]
      : []),
    ...(valkey9
      ? [
          'SLOTMIGRATION PREVENT-PAUSE <0|1>',
          '    When set to 1, slot migrations will be prevented from pausing on the source node.',
          'SLOTMIGRATION PREVENT-FAILOVER <0|1>',
          '    When set to 1, slot migrations will be prevented from performing the slot-level failover on the target node.',
        ]
      : []),
    ...(profile.has('help.debug-force-free-primary')
      ? [
          'FORCE-FREE-PRIMARY-ASYNC <0|1>',
          '    Force freeClient on primary to use async path.',
        ]
      : []),
    ...(profile.has('help.debug-protect-client')
      ? [
          'PROTECT-CLIENT <id>',
          '    Protect a client from being freed, forcing deferred close.',
        ]
      : []),
    ...(profile.has('help.debug-force-tls-write-error')
      ? [
          'FORCE-TLS-WRITE-ERROR <0|1>',
          '    Force TLS write error for testing.',
        ]
      : []),
    ...(valkey92
      ? [
          'BIO-DRAIN <type>',
          '    Wait for the specified bio job queue to become empty.',
        ]
      : []),
    ...(profile.has('help.debug-set-close-after-reply')
      ? [
          'SET-CLOSE-AFTER-REPLY <id>',
          '    Mark a client to be closed after its pending replies are written.',
        ]
      : []),
    ...(valkey8 ? clusterLinkLines : []),
    ...(valkey92
      ? [
          'CLUSTER-REPLICA-PRIORITY <node-id>',
          '    Return the replica priority this node knows about <node-id>.',
        ]
      : []),
  ]
}
