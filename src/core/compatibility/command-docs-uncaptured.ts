import type { CommandDocsDelta } from './command-docs'

// The documentation of the subcommands `commandSubcommandInfo` declares as
// `uncaptured`: those of versions no preset has, for which
// command-docs-data.ts has no table. Only these entries: every other command
// is documented as by the version the table is derived from. Copied by hand
// from src/commands/*.json of the version named, and compared with a live
// server of it; see THIRD_PARTY_NOTICES.md for the licenses.

const SLOT_RANGE = [
  { name: 'start-slot', type: 'integer' },
  { name: 'end-slot', type: 'integer' },
]

/** Redis 8.2.3. */
export const REDIS_82: CommandDocsDelta = {
  'cluster|slot-stats': {
    summary:
      'Return an array of slot usage statistics for slots assigned to the current node.',
    since: '8.2.0',
    group: 'cluster',
    complexity:
      'O(N) where N is the total number of slots based on arguments. O(N*log(N)) with ORDERBY subcommand.',
    arguments: [
      {
        name: 'filter',
        type: 'oneof',
        arguments: [
          {
            name: 'slotsrange',
            type: 'block',
            token: 'SLOTSRANGE',
            arguments: SLOT_RANGE,
          },
          {
            name: 'orderby',
            type: 'block',
            token: 'ORDERBY',
            arguments: [
              { name: 'metric', type: 'string' },
              {
                name: 'limit',
                type: 'integer',
                token: 'LIMIT',
                flags: ['optional'],
              },
              {
                name: 'order',
                type: 'oneof',
                flags: ['optional'],
                arguments: [
                  { name: 'asc', type: 'pure-token', token: 'ASC' },
                  { name: 'desc', type: 'pure-token', token: 'DESC' },
                ],
              },
            ],
          },
        ],
      },
    ],
  },
}

/** Redis 8.4.0. */
export const REDIS_84: CommandDocsDelta = {
  'cluster|migration': {
    summary: 'Start, monitor and cancel slot migration.',
    since: '8.4.0',
    group: 'cluster',
    complexity:
      'O(N) where N is the total number of the slots between the start slot and end slot arguments.',
    arguments: [
      {
        name: 'subcommand',
        type: 'oneof',
        arguments: [
          {
            name: 'import',
            type: 'block',
            token: 'IMPORT',
            flags: ['multiple'],
            arguments: SLOT_RANGE,
          },
          {
            name: 'cancel',
            type: 'oneof',
            token: 'CANCEL',
            arguments: [
              { name: 'task-id', type: 'string', token: 'ID' },
              { name: 'all', type: 'pure-token', token: 'ALL' },
            ],
          },
          {
            name: 'status',
            type: 'oneof',
            token: 'STATUS',
            arguments: [
              {
                name: 'task-id',
                type: 'string',
                token: 'ID',
                flags: ['optional'],
              },
              {
                name: 'all',
                type: 'pure-token',
                token: 'ALL',
                flags: ['optional'],
              },
            ],
          },
        ],
      },
    ],
  },
  'cluster|syncslots': {
    summary:
      'Internal command for atomic slot migration protocol between cluster nodes.',
    since: '8.4.0',
    group: 'cluster',
    complexity: 'O(1)',
    arguments: [
      {
        name: 'subcommand',
        type: 'oneof',
        arguments: [
          {
            name: 'sync',
            type: 'block',
            token: 'SYNC',
            arguments: [
              { name: 'task-id', type: 'string' },
              {
                name: 'slot-range',
                type: 'block',
                flags: ['multiple'],
                arguments: SLOT_RANGE,
              },
            ],
          },
          { name: 'task-id', type: 'string', token: 'RDBCHANNEL' },
          { name: 'snapshot-eof', type: 'pure-token', token: 'SNAPSHOT-EOF' },
          { name: 'stream-eof', type: 'pure-token', token: 'STREAM-EOF' },
          {
            name: 'ack',
            type: 'block',
            token: 'ACK',
            arguments: [
              { name: 'state', type: 'string' },
              { name: 'offset', type: 'integer' },
            ],
          },
          { name: 'error', type: 'string', token: 'FAIL' },
          {
            name: 'conf',
            type: 'block',
            token: 'CONF',
            arguments: [
              { name: 'option', type: 'string', flags: ['multiple'] },
              { name: 'value', type: 'string', flags: ['multiple'] },
            ],
          },
        ],
      },
    ],
  },
}

/** Valkey 8.1.0. */
export const VALKEY_81: CommandDocsDelta = {
  'client|import-source': {
    summary:
      'Mark this client as an import source when server is in import mode.',
    since: '8.1.0',
    group: 'connection',
    complexity: 'O(1)',
    arguments: [
      {
        name: 'enabled',
        type: 'oneof',
        arguments: [
          { name: 'on', type: 'pure-token', token: 'ON' },
          { name: 'off', type: 'pure-token', token: 'OFF' },
        ],
      },
    ],
  },
}
