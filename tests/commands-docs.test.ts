import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  defineCommand,
  encodeRedisValue,
  t,
  type CommandDefinition,
  createClusterCommands,
  type CompatibilitySpec,
} from '../src/internal'
import type { CommandIntrospection } from '../src/core/command-definition'
import { RedisResult } from '../src/core/redis-result'
import { createRedisSessionHarness } from './core-session-test-helpers'

function command(name: string, introspection?: CommandIntrospection) {
  return defineCommand({
    name,
    schema: t.object({}),
    flags: ['readonly'],
    introspection,
    keys: () => [],
    execute: () => RedisResult.ok(),
  }) as CommandDefinition
}

/** The RESP3 reply of COMMAND DOCS `name`, without the bulk lengths. */
async function docs(
  name: string,
  options: {
    extra?: CommandDefinition | readonly CommandDefinition[]
    compatibility?: CompatibilitySpec
  } = {},
): Promise<string> {
  const { session, server } = createRedisSessionHarness({
    extraCommands: options.extra ? [options.extra].flat() : undefined,
    compatibility: options.compatibility,
  })
  const result = await session.execute('command', [
    Buffer.from('docs'),
    Buffer.from(name),
  ])
  return encodeRedisValue(result.value, { version: 3, profile: server.profile })
    .toString()
    .replaceAll(/\$\d+\r\n/g, '')
    .replaceAll('\r\n', ' ')
    .trimEnd()
}

describe('COMMAND DOCS of a command added with extraCommands', () => {
  test('answers every declared field, in the order of a real server', async () => {
    const extra = command('mycmd', {
      docs: {
        arguments: [
          {
            name: 'mode',
            type: 'oneof',
            flags: ['optional'],
            arguments: [
              { name: 'fast', type: 'pure-token', token: 'FAST' },
              {
                name: 'n',
                type: 'integer',
                displayText: 'count',
                deprecatedSince: '3',
                since: '2',
                summary: 'S',
              },
            ],
          },
        ],
        history: [['2', 'Added n.']],
        replacedBy: '`X`',
        deprecatedSince: '4',
        docFlags: ['deprecated'],
        complexity: 'O(N)',
        group: 'generic',
        since: '1',
        summary: 'Mine',
      },
    })
    const head =
      '%1 mycmd %9 summary Mine since 1 group generic complexity O(N) ' +
      'doc_flags ~1 +deprecated deprecated_since 4 replaced_by `X` ' +
      'history ~1 *2 2 Added n. arguments *1 ' +
      '%4 name mode type oneof flags ~1 +optional arguments *2 '

    assert.strictEqual(
      await docs('mycmd', { extra }),
      head +
        '%4 name fast type pure-token display_text fast token FAST ' +
        '%6 name n type integer display_text count summary S since 2 deprecated_since 3',
    )
    // Redis 7.0 has no display_text.
    assert.strictEqual(
      await docs('mycmd', { extra, compatibility: 'redis-7.0' }),
      head +
        '%3 name fast type pure-token token FAST ' +
        '%5 name n type integer summary S since 2 deprecated_since 3',
    )
  })

  test('nests declared subcommands', async () => {
    const extra = command('mycmd', {
      docs: { summary: 'Mine', group: 'generic' },
      subcommands: [
        { name: 'mycmd|a', docs: { summary: 'A', group: 'generic' } },
      ],
    })
    assert.strictEqual(
      await docs('mycmd', { extra }),
      '%1 mycmd %3 summary Mine group generic ' +
        'subcommands %1 mycmd|a %2 summary A group generic',
    )
  })

  test('has a placeholder without declared docs, and no empty lists', async () => {
    assert.strictEqual(
      await docs('mycmd', { extra: command('mycmd') }),
      '%1 mycmd %4 summary MYCMD command since 1.0.0 group generic complexity O(1)',
    )
  })

  test('declared docs win over the real ones of the same name', async () => {
    // A command of the real servers that this one does not have.
    assert.match(
      await docs('module', { extra: command('module') }),
      /^%1 module %4 summary A container for module commands\. since 4\.0\.0 /,
    )
    const extra = command('module', {
      docs: { summary: 'Mine', group: 'generic', arguments: [] },
    })
    assert.strictEqual(
      await docs('module', { extra }),
      '%1 module %2 summary Mine group generic',
    )
  })
})

describe('COMMAND DOCS of the cluster commands', () => {
  test('CLUSTER and its subcommands have the real documentation', async () => {
    const extra = createClusterCommands('node-1')
    for (const compatibility of [
      'redis-7.0',
      'redis-8.0',
      'valkey-8.0',
      'valkey-9.0',
    ] as const) {
      const reply = await docs('cluster', { extra, compatibility })
      assert.match(reply, / group cluster /)
      assert.match(reply, / subcommands %\d+ cluster\|info %\d summary /)
      // The placeholder of an undocumented command.
      assert.doesNotMatch(reply, / group generic /)
    }
  })
})
