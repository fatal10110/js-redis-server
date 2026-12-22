/** Bound unless a host is configured: a test mock stays off the network. */
export const DEFAULT_HOST = '127.0.0.1'

/**
 * The address to hand to clients of a server bound to `host`. A wildcard names
 * every interface, not a destination, so it maps to its family's loopback.
 */
export function connectableHost(host: string): string {
  if (host === '0.0.0.0') {
    return '127.0.0.1'
  }
  if (host === '::') {
    return '::1'
  }
  return host
}

export function formatHostPort(host: string, port: number): string {
  return `${formatHost(host)}:${port}`
}

export function formatSocketAddressParts(
  address: string | undefined,
  port: number | undefined,
): string | undefined {
  const host = normalizeSocketAddress(address)
  if (!host || port === undefined) {
    return host
  }

  return formatHostPort(host, port)
}

function normalizeSocketAddress(
  address: string | undefined,
): string | undefined {
  if (address?.startsWith('::ffff:')) {
    return address.slice('::ffff:'.length)
  }

  return address
}

function formatHost(host: string): string {
  if (host.includes(':') && !host.startsWith('[')) {
    return `[${host}]`
  }

  return host
}
