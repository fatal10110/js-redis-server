import { describe, test } from 'node:test'
import assert from 'node:assert'

import { debugHelpLines } from '../src/commands/debug-help'
import {
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from '../src/internal'

/**
 * DEBUG HELP lines that a patch release changed (#832), on custom
 * `{ flavor, version }` profiles: the presets are on one side of each change.
 * tests-integration/compatibility/debug-help.test.ts pins the presets' text.
 */
type Release = readonly ['redis' | 'valkey', string]

function help([flavor, version]: Release): string[] {
  const spec: CompatibilitySpec = { flavor, version }
  return debugHelpLines(resolveCompatibilityProfile(spec))
}

describe('DEBUG HELP per patch release', () => {
  // The array length of the real servers' reply, which the closing HELP entry
  // (two lines) is part of.
  for (const [release, size] of [
    [['redis', '6.2.10'], 81],
    [['redis', '6.2.11'], 83],
    [['redis', '7.0.4'], 104],
    [['redis', '7.0.5'], 104],
    [['redis', '7.0.8'], 104],
    [['redis', '7.0.9'], 106],
    [['valkey', '7.2.5'], 106],
    [['valkey', '7.2.6'], 109],
    [['valkey', '7.2.9'], 112],
    [['valkey', '8.0.2'], 117],
    [['valkey', '8.0.3'], 120],
    [['valkey', '8.0.5'], 120],
    [['valkey', '8.1.0'], 119],
    [['valkey', '8.1.1'], 122],
  ] as const) {
    test(`${release.join(' ')} answers ${size} lines`, () => {
      assert.strictEqual(help(release).length + 2, size)
    })
  }

  const enforce =
    'When set to 1, it enforces the use of the client reply list directly'
  const quicklist =
    '    Default value is 1GB, allows values up to 4GB. Setting to 0 restores to default.'
  const dropAll =
    '    Drop all packets that match the filtered type. Set to -1 allow all packets or -2 to drop all packets.'
  const closeLink = 'CLOSE-CLUSTER-LINK-ON-PACKET-DROP <0|1>'
  const replyBuffer = '    Enable or disable the reply buffer resize cron job'

  // The last release without the line, and the first one with it.
  for (const [line, before, since] of [
    ['PAUSE-CRON <0|1>', ['redis', '6.2.10'], ['redis', '6.2.11']],
    [quicklist, ['redis', '7.0.4'], ['redis', '7.0.5']],
    [replyBuffer, ['redis', '7.0.8'], ['redis', '7.0.9']],
    [closeLink, ['valkey', '7.2.5'], ['valkey', '7.2.6']],
    [dropAll, ['valkey', '8.0.4'], ['valkey', '8.0.5']],
    [`    ${enforce}`, ['valkey', '7.2.8'], ['valkey', '7.2.9']],
    [`    ${enforce}`, ['valkey', '8.0.2'], ['valkey', '8.0.3']],
    [enforce, ['valkey', '8.1.0'], ['valkey', '8.1.1']],
  ] as const) {
    test(`${since.join(' ')} is the first with: ${line.trim()}`, () => {
      assert.ok(!help(before).includes(line))
      assert.ok(help(since).includes(line))
    })
  }

  test('CLUSTERLINK comes before CLIENT-ENFORCE-REPLY-LIST in Valkey 7.2 only', () => {
    const order = (release: Release) =>
      help(release)
        .filter(line => /^(CLUSTERLINK|CLIENT-ENFORCE)/.test(line))
        .map(line => line.split(' ')[0])
    assert.deepStrictEqual(order(['valkey', '7.2.9']), [
      'CLUSTERLINK',
      'CLIENT-ENFORCE-REPLY-LIST',
    ])
    assert.deepStrictEqual(order(['valkey', '8.0.3']), [
      'CLIENT-ENFORCE-REPLY-LIST',
      'CLUSTERLINK',
    ])
  })
})
