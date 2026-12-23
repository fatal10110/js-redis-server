import { createRedisServer } from './mock'
import { formatHostPort } from './core/network-address'
import type { Logger } from './logger'
import type { CompatibilitySpec } from './core/compatibility'
import type { EnableDebugCommand } from './state'

type Mode = 'single' | 'cluster'

export type CliOptions = {
  mode: Mode
  port: number
  masters: number
  slaves: number
  basePort: number
  host?: string
  enableDebugCommand?: EnableDebugCommand
  compatibility?: CompatibilitySpec
  availabilityZone?: string
  requirepass?: string
  luaInstructionLimit?: number
  help: boolean
  debug: boolean
}

const defaultOptions: CliOptions = {
  mode: 'single',
  port: 6379,
  masters: 3,
  slaves: 0,
  basePort: 30000,
  help: false,
  debug: false,
}

export function parseArgs(args: string[]): CliOptions {
  const options: CliOptions = { ...defaultOptions }

  for (let i = 0; i < args.length; i++) {
    const arg = args[i]

    if (arg === '--help' || arg === '-h') {
      options.help = true
      continue
    }

    if (arg === '--debug' || arg === '-d') {
      options.debug = true
      continue
    }

    if (arg === '--cluster') {
      options.mode = 'cluster'
      continue
    }

    if (arg === '--single') {
      options.mode = 'single'
      continue
    }

    if (arg === '--mode') {
      const value = args[++i]
      if (!value) {
        throw new Error('Missing value for --mode')
      }
      if (value !== 'single' && value !== 'cluster') {
        throw new Error(`Invalid mode "${value}"`)
      }
      options.mode = value
      continue
    }

    if (arg === '--port') {
      options.port = parseInteger(args[++i], '--port')
      continue
    }

    if (arg === '--base-port') {
      options.basePort = parseInteger(args[++i], '--base-port')
      continue
    }

    if (arg === '--masters') {
      options.masters = parseInteger(args[++i], '--masters')
      continue
    }

    if (arg === '--slaves') {
      options.slaves = parseInteger(args[++i], '--slaves')
      continue
    }

    if (arg === '--host') {
      const value = args[++i]
      if (!value) {
        throw new Error('Missing value for --host')
      }
      options.host = value
      continue
    }

    if (arg === '--enable-debug-command') {
      const value = args[++i]
      if (!value) {
        throw new Error('Missing value for --enable-debug-command')
      }
      if (value !== 'no' && value !== 'local' && value !== 'yes') {
        throw new Error(`Invalid value for --enable-debug-command: ${value}`)
      }
      options.enableDebugCommand = value
      continue
    }

    if (arg === '--compat') {
      const value = args[++i]
      if (!value) {
        throw new Error('Missing value for --compat')
      }
      options.compatibility = value as CompatibilitySpec
      continue
    }

    if (arg === '--availability-zone') {
      const value = args[++i]
      if (value === undefined) {
        throw new Error('Missing value for --availability-zone')
      }
      options.availabilityZone = value
      continue
    }

    if (arg === '--requirepass') {
      const value = args[++i]
      if (value === undefined) {
        throw new Error('Missing value for --requirepass')
      }
      options.requirepass = value
      continue
    }

    if (arg === '--lua-instruction-limit') {
      options.luaInstructionLimit = parseInteger(
        args[++i],
        '--lua-instruction-limit',
      )
      continue
    }

    throw new Error(`Unknown argument "${arg}"`)
  }

  return options
}

function parseInteger(value: string | undefined, name: string): number {
  if (!value) {
    throw new Error(`Missing value for ${name}`)
  }
  // `Number()` alone also reads `1e3`, `0x1F90` and `' 7777 '`.
  if (!/^-?\d+$/.test(value)) {
    throw new Error(`Invalid value for ${name}: ${value}`)
  }
  return Number(value)
}

function validatePort(port: number, name: string): void {
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error(`Invalid ${name} ${port}`)
  }
}

function createLogger(debug = false): Logger {
  return {
    info: (msg, metadata) => {
      if (metadata) {
        console.log(msg, metadata)
      } else {
        console.log(msg)
      }
    },
    error: (msg, metadata) => {
      if (metadata) {
        console.error(msg, metadata)
      } else {
        console.error(msg)
      }
    },
    debug: (msg, metadata) => {
      if (debug) {
        if (metadata) {
          console.debug(msg, metadata)
        } else {
          console.debug(msg)
        }
      }
    },
  }
}

function printHelp() {
  console.log(`Usage: js-redis-server [options]
       js-valkey-server [options]

Modes:
  --single               Run a single Redis server (default)
  --cluster              Run a Redis cluster
  --mode <single|cluster>

Single server options:
  --port <number>        Port to listen on (default 6379)

Cluster options:
  --masters <number>     Number of masters (default 3)
  --slaves <number>      Number of replicas per master (default 0)
  --base-port <number>   Starting port for cluster nodes (default 30000)

General:
  --host <address>       Address to bind (default 127.0.0.1; 0.0.0.0 accepts
                         connections on every interface)
  --compat <preset>       Compatibility profile (or REDIS_COMPAT env)
  --enable-debug-command <no|local|yes>
                         Allow the DEBUG command (default no; always allowed
                         as Redis 6.2)
  --availability-zone <zone>
                         Zone CONFIG GET and HELLO report (Valkey 8.0+ profiles)
  --requirepass <password>
                         Password clients must AUTH with
  --lua-instruction-limit <number>
                         Lua instructions a script may run (default 50000000)
  -d, --debug            Enable debug logging and error stack traces
  -h, --help             Show help
`)
}

async function runSingle(options: CliOptions, logger: Logger) {
  validatePort(options.port, 'port')
  logger.debug('Starting single server mode', { port: options.port })

  const { server } = await createRedisServer({
    port: options.port,
    host: options.host,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: resolveCliCompatibility(options),
    availabilityZone: options.availabilityZone,
    requirepass: options.requirepass,
    luaInstructionLimit: options.luaInstructionLimit,
    logger,
  })
  logger.info(`Single Redis server listening at ${server.getAddress()}`)

  const shutdown = async () => {
    await server.close()
  }

  process.once('SIGINT', shutdown)
  process.once('SIGTERM', shutdown)
}

async function runCluster(options: CliOptions, logger: Logger) {
  validatePort(options.basePort, 'base-port')

  logger.debug('Starting cluster mode', {
    masters: options.masters,
    slaves: options.slaves,
    basePort: options.basePort,
  })

  const cluster = await createRedisServer({
    cluster: { masters: options.masters, replicas: options.slaves },
    basePort: options.basePort,
    host: options.host,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: resolveCliCompatibility(options),
    availabilityZone: options.availabilityZone,
    requirepass: options.requirepass,
    luaInstructionLimit: options.luaInstructionLimit,
    logger,
  })

  const nodes = cluster.nodes
    .map(n => `${n.id} ${formatHostPort(n.host, n.port)}`)
    .join(', ')
  logger.info(`Cluster nodes: ${nodes}`)

  const shutdown = async () => {
    await cluster.close()
  }

  process.once('SIGINT', shutdown)
  process.once('SIGTERM', shutdown)
}

function resolveCliCompatibility(
  options: CliOptions,
): CompatibilitySpec | undefined {
  return (
    options.compatibility ??
    (process.env.REDIS_COMPAT as CompatibilitySpec | undefined)
  )
}

export async function main(argv = process.argv.slice(2)) {
  const options = parseArgs(argv)
  if (options.help) {
    printHelp()
    return
  }

  const logger = createLogger(options.debug)

  if (options.mode === 'cluster') {
    await runCluster(options, logger)
  } else {
    await runSingle(options, logger)
  }
}

// Run when executed directly as CLI. Node resolves bin symlinks to realpath,
// so require.main === module works for `npm link` / global installs too.
if (require.main === module) {
  main().catch(err => {
    // A bad option or a taken port is the user's to fix: the message says it.
    const debug = process.argv.some(arg => arg === '--debug' || arg === '-d')
    console.error(err instanceof Error && !debug ? err.message : err)
    process.exitCode = 1
  })
}
