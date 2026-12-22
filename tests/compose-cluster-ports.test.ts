import { describe, test } from 'node:test'
import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { parseClusterPortRange } from '../tests-integration/redis-endpoints'

// A cluster bus port the kernel also hands out as an ephemeral port can be
// taken before its node binds it, and the node then exits at startup (#756).
// docker-compose.test.yml therefore moves the container's ephemeral range.

const compose = readFileSync(
  path.join(__dirname, '..', 'docker-compose.test.yml'),
  'utf8',
)
const service = /^ {2}redis-cluster:\n(?:(?: {4}.*)?\n)+/m.exec(compose)?.[0]

function sysctl(name: string): string | undefined {
  const line = new RegExp(`^ {6}${name.replaceAll('.', '\\.')}: (.+)$`, 'm')
  return line.exec(service ?? '')?.[1]?.replace(/^'(.*)'$/, '$1')
}

describe('docker-compose.test.yml cluster ports', () => {
  test('keeps ephemeral ports below the bus port of any accepted range', () => {
    const range = sysctl('net.ipv4.ip_local_port_range')
    const match = /^(\d+) (\d+)$/.exec(range ?? '')
    assert.ok(match, `ip_local_port_range is ${range}`)

    // Client port 1 is the lowest the harness and the init script accept, and
    // the bus port is the client port + 10000.
    assert.strictEqual(parseClusterPortRange('1-6')[0], 1)
    const lowestBusPort = 1 + 10000
    assert.ok(Number(match[2]) < lowestBusPort, `range ends at ${match[2]}`)
  })

  test('reserves the client ports, wherever the range puts them', () => {
    // A range under 10000 lies inside the ephemeral range set above.
    assert.strictEqual(
      sysctl('net.ipv4.ip_local_reserved_ports'),
      '${REDIS_CLUSTER_PORT_RANGE:-30000-30005}',
    )
  })
})
