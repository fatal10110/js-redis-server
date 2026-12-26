# Integration tests

The integration tests run the same cases against several backends. A test that
passes on this server and on a real Redis proves that the two behave the same.

| Backend | What the tests talk to | Needs |
| --- | --- | --- |
| `mock` (default) | This server, started inside the test process | Nothing |
| `real` | Real Redis servers in Docker | Docker |
| `socketless` | The client mocks that open no TCP port | Nothing |

**Contents**

- [Quick start](#quick-start)
- [The npm scripts](#the-npm-scripts)
- [Environment variable control](#environment-variable-control)
- [The real servers](#the-real-servers): the stack,
  [private stacks](#running-a-private-stack), [the run lock](#the-run-lock)
- [Testing one compatibility profile](#testing-one-compatibility-profile)
- [The differential run](#the-differential-run)
- [Socketless backend](#socketless-backend)
- [Writing an integration test](#writing-an-integration-test)
- [CI](#ci)
- [Troubleshooting](#troubleshooting)
- [How the cluster container starts](#how-the-cluster-container-starts)

## Quick start

**Against this server.** No setup is needed:

```bash
npm run test:integration:mock
```

**Against real Redis.** Start the servers, tell the tests where the standalone
ones are, and run:

```bash
docker compose -f docker-compose.test.yml up -d --wait

export REDIS_STANDALONE_PORT=6399
export REDIS_STANDALONE_AUTH_PORT=6400
npm run test:integration:real

docker compose -f docker-compose.test.yml down
```

The two `export` lines matter. Without them the tests ignore the standalone
containers and try to start a `redis-server` from your `PATH`.

**One test file**, on the mock:

```bash
node --import tsx --test ./tests-integration/ioredis/multi.test.ts
```

Put `TEST_BACKEND=real` in front to run the file against the real servers. A
single file run this way does not flush the servers and does not take the
[run lock](#the-run-lock).

## The npm scripts

Every script of the `test:integration` family runs the TypeScript type check
first. The scripts marked "yes" under **Flushes** empty the real servers before
they start, and hold the [run lock](#the-run-lock) until they end.

| Script | What it runs | Backend | Flushes |
| --- | --- | --- | --- |
| `test:integration:mock` | All integration tests | mock | - |
| `test:integration:mock:ioredis` | The ioredis tests | mock | - |
| `test:integration:mock:node-redis` | The node-redis tests | mock | - |
| `test:integration:raw:mock` | The raw TCP tests | mock | - |
| `test:integration:compatibility:mock` | The compatibility tests, once per profile | mock | - |
| `test:integration:profiles:mock` | Script, `COMMAND`, `MONITOR` and geo tests, once per profile | mock | - |
| `test:integration:real` | All integration tests | real | yes |
| `test:integration:real:ioredis` | The ioredis tests | real | yes |
| `test:integration:real:node-redis` | The node-redis tests | real | yes |
| `test:integration:raw:real` | The raw TCP tests | real | yes |
| `test:integration:compatibility:real` | The compatibility and raw TCP tests, for [one profile](#testing-one-compatibility-profile) | real | no |
| `test:integration:socketless` | The ioredis and node-redis tests | socketless | - |
| `test:integration:socketless:ioredis` | The ioredis tests | socketless | - |
| `test:integration:socketless:node-redis` | The node-redis tests | socketless | - |

These scripts are related:

| Script | What it does |
| --- | --- |
| `test:all` | Unit, package, browser demo, mock and real tests, in this order |
| `test:differential` | Compares replies with a real server, see [below](#the-differential-run) |
| `clean:redis` | Empties the real servers and checks that they are empty |

`test:all` needs the real servers and the dependencies of the browser demo.
Install those once with `npm ci --prefix examples/browser-demo`.

## Environment variable control

**Which backend and which profile**

| Variable | Meaning | Default |
| --- | --- | --- |
| `TEST_BACKEND` | `mock`, `real` or `socketless` | `mock` |
| `REDIS_COMPAT` | The [compatibility profile](API.md#compatibility-profiles) to test, such as `redis-6.2` | `redis-8.0` |

The npm scripts set `TEST_BACKEND` themselves, so your own value has no effect on
them. Set it only when you start `node --test` yourself.

On the mock, `REDIS_COMPAT` selects the behavior of the server and the replies the
tests expect. On `real` it selects only the expected replies, so it must match the
version of the server. The `socketless` backend ignores it. The two scripts that
run once per profile set it themselves.

**Where the real servers are**

| Variable | Meaning | Default |
| --- | --- | --- |
| `REDIS_CLUSTER_PORT_RANGE` | Six consecutive cluster ports, written `first-last` | `30000-30005` |
| `REDIS_CLUSTER_PORTS` | Comma-separated ports of one or more cluster nodes | The range above |
| `REDIS_STANDALONE_PORT` | Port of the standalone server | Not set |
| `REDIS_STANDALONE_AUTH_PORT` | Port of the server with the password `testpass` | Not set |
| `REDIS_STANDALONE_ONLY` | `1` means there is no cluster | `0` |
| `MIGRATE_TARGET_ADDRESS` | Address of the password server as the standalone server sees it | `redis-standalone-auth:6379` |

- **Not set** means different things to the two readers. The tests start their own
  `redis-server`. `docker-compose.test.yml` uses ports 6399 and 6400.
- **`REDIS_CLUSTER_PORTS`** needs only one reachable node. The clients and
  `clean:redis` find the others from it. It does not accept a range such as
  `30000-30005`. When both cluster variables are set, every port must be inside
  the range.
- **`REDIS_STANDALONE_ONLY=1`** skips the tests marked `needsCluster`. Any other
  test that asks for the cluster fails at once.
- **`MIGRATE_TARGET_ADDRESS`** is used by `raw-tcp/migrate.test.ts`. The tests that
  need a target are skipped when the server cannot reach it. The target must run
  the same version as the source, or a newer one.

A malformed port or range is an error. It is never skipped or replaced by the
default.

To use a cluster you started some other way, point the variables at it. **The run
deletes all data on these servers:**

```bash
REDIS_CLUSTER_PORTS=31100 \
REDIS_STANDALONE_PORT=7811 \
REDIS_STANDALONE_AUTH_PORT=7812 \
  npm run test:integration:real
```

## The real servers

`docker-compose.test.yml` starts three services from the official `redis:8.0`
image:

| Service | What it is | Port |
| --- | --- | --- |
| `redis-cluster` | A cluster of 3 masters and 3 replicas in one container | 30000-30005 |
| `redis-standalone` | One server with 16 databases, for `SELECT` tests | 6399 |
| `redis-standalone-auth` | One server with the password `testpass`, for `AUTH` tests | 6400 |

The cluster nodes announce themselves as `127.0.0.1`, so `MOVED` and `ASK`
redirects work from the host, on macOS too.

The commands on this page need Docker Compose 2.17 or later. `docker compose` and
the standalone `docker-compose` v2 command both work.

The real servers are shared by everything on your machine that uses these ports.
Every flushing script starts with `clean:redis`, which deletes all their data. It
exits with an error unless it can prove that every server is empty and that the
cluster is healthy. The error text says what to do.

### Running a private stack

Two runs on the same servers would delete each other's keys. To run a second one at
the same time, from another worktree for example, give it its own servers on other
ports:

```bash
export COMPOSE_PROJECT_NAME=redis-test-2
export REDIS_CLUSTER_PORT_RANGE=31000-31005
export REDIS_STANDALONE_PORT=31006
export REDIS_STANDALONE_AUTH_PORT=31007

docker compose -f docker-compose.test.yml up -d --wait
npm run test:integration:real
docker compose -f docker-compose.test.yml down
```

Docker Compose, the tests and `clean:redis` read the same variables. Keep them
exported in the shell for all three commands.

- **`COMPOSE_PROJECT_NAME`** keeps the containers apart. Compose uses the directory
  name when it is not set. Two stacks started from one directory need different
  names, or the second replaces the first.
- **`REDIS_CLUSTER_PORT_RANGE`** must be exactly six consecutive ports, without
  spaces. The last one must be 55535 or lower, because each node also uses its port
  plus 10000 inside the container.

### The run lock

A run that flushes the servers takes a lock on them first. If another run holds
the lock, the new one deletes nothing, exits with an error, and names the holder:

```text
clean:redis refused to flush — another real-backend run holds this stack:
  cluster node 127.0.0.1:30000: held by js-redis-server-test-run:dev-box:22578:5afcee2d (from 172.17.0.1:51662, connected 41s ago)
  ...
What to do:
  - Another real-backend run holds this stack. Wait for it to finish, or start a private stack: see docs/TEST-INTEGRATION.md#running-a-private-stack
```

What you may need to know about it:

- The test scripts hold the lock until the tests end. A plain
  `npm run clean:redis` releases it as soon as the servers are empty.
- When two runs start at the same moment, both may refuse. Start one of them again.
- The lock is a named client connection on every server, not a key. `FLUSHALL` does
  not remove it, and it shows up in `CLIENT LIST`.
- A run that dies releases the lock at once, even after `kill -9`. There is no
  timeout to wait for.
- **One gap:** if you kill only the `flush-redis.ts` process, the tests it started
  can go on without the lock.

The code is in [scripts/flush-redis.ts](../scripts/flush-redis.ts) and
[scripts/flush-redis-lock.ts](../scripts/flush-redis-lock.ts).

## Testing one compatibility profile

`test:integration:compatibility:real` checks the expectations of one profile
against a real server of that version. It needs two standalone servers and no
cluster:

```bash
docker run -d --rm --name compat-6.2 -p 6501:6379 redis:6.2.14
docker run -d --rm --name compat-6.2-auth -p 6502:6379 redis:6.2.14 --requirepass testpass

REDIS_COMPAT=redis-6.2 REDIS_STANDALONE_PORT=6501 REDIS_STANDALONE_AUTH_PORT=6502 \
  npm run test:integration:compatibility:real

docker rm -f compat-6.2 compat-6.2-auth
```

This script does not flush. Give it fresh servers, not the shared stack. The
[compatibility matrix](COMPATIBILITY-MATRIX.md#profiles) lists the server version
of each profile.

To check all profiles on the mock instead, run
`npm run test:integration:compatibility:mock`.

## The differential run

`npm run test:differential` sends the same commands to a real server and to this
server, and prints only the replies that differ. It has no written expectations:
the real server is the expectation.

```bash
docker run -d --rm --name differential -p 6399:6379 redis:7.2.4
npm run test:differential -- --profile redis-7.2 --port 6399
docker rm -f differential
```

**Give it a server of its own.** Every case empties the server, and some change its
configuration. The server must have exactly the version of the profile, or the run
refuses to start.

| Option | Meaning |
| --- | --- |
| `--profile <preset>` | The compatibility profile to compare. Required |
| `--port <port>` | The port of the real server. Required |
| `--seed <n>` | Generate other cases. Default 726, which CI uses |
| `--cases <n>` | How many cases to generate. Default 1000 |
| `--only <text>` | Run only the cases whose name contains the text |
| `--image <preset>` | Print the Docker image for a profile and exit |

For a difference, the run prints the commands of the case up to the step that
differs, and both replies. It fails on any difference, and on a step that neither
server answers.

The code is in [scripts/differential/](../scripts/differential/):

- `generate.ts` builds random commands from the argument descriptions of
  `COMMAND DOCS`. They run in RESP2 or RESP3, plain, inside `MULTI` or from a
  script. Replies, keyspace events and the final data are compared. A seed always
  gives the same cases.
- `scenarios.ts` holds hand-written cases, such as several connections, blocked
  commands, pub/sub, scripts and functions.
- `keyspace-events.ts` lists inputs that show which events each write command
  publishes. **A new write command needs a row here**, or a unit test fails.
- `masks.ts` hides what differs between two equal servers, such as ids, addresses,
  times, random picks and the order of sets.
- `exclusions.ts` lists inputs that are never generated. Some of them hang or crash
  a real server, and the run refuses to send those at all.
- `known-differences.ts` lists accepted differences, each with its open issue. The
  list is empty today. A default run fails when a listed difference no longer
  shows, so remove the entry together with the fix.

## Socketless backend

`npm run test:integration:socketless` runs the ioredis and node-redis tests against
`createIoredisMock()` and `createNodeRedisMock()`. These clients open no TCP port.
[Socketless client mocks](SOCKETLESS-MOCKS.md) says how to use them.

- Two cluster setups of the same shape in one test file share their data, as on
  the other backends.
- The cluster ports are not real. Connect to a node only through the helpers of
  `test-config.ts` and `utils.ts`, or with `RawRedisConnection.connect()`.
- Setups that need a real port throw `SocketlessUnsupportedError`. These are the raw
  TCP setups and the ones with a password.
- A direct connection to a node needs exactly one open cluster. With none or with
  two, it throws.
- The node-redis mock runs at RESP3, the default of node-redis 6.

### Known gaps

[tests-integration/socketless/known-gaps.ts](../tests-integration/socketless/known-gaps.ts)
lists the tests that this backend cannot pass. Today it lists two files, both
skipped because they need a TCP port of their own.

The npm scripts apply the list by loading
[register.ts](../tests-integration/socketless/register.ts) with `--import`. Do the
same when you start `node --test` yourself.

An entry is either `skip`, for a setup the backend cannot provide, or `todo`, for a
test that runs and fails. The list is strict. A test file fails when:

- a listed test passes. Delete its entry;
- a listed test fails with an error the entry does not name;
- a listed test never ran, or never finished;
- a listed title matches no test, or tests in more than one suite. In the second
  case give the full `Suite > … > title` path.

A `todo` entry must name its tests and the expected error. Only a `skip` entry may
cover a whole file. An entry for a file that does not exist fails every test file.

A normal run does not check `skip` entries. To check them, set
`SOCKETLESS_AUDIT_SKIPS=1`. The run then fails for a skipped test that passes now.

### Comparing the mocks with real clients

The `tests-integration/node-redis/socketless-parity*.test.ts` files check the
socketless clients from the other side. They run on `mock` and `real`, and compare
what the socketless clients return with what the real node-redis client returns.
This covers RESP2 and RESP3, `multi()`, and clusters.

## Writing an integration test

Tests are grouped by how they talk to the server:

| Directory | What belongs there |
| --- | --- |
| `tests-integration/ioredis/` | Tests that use the ioredis client |
| `tests-integration/node-redis/` | Tests that use the node-redis client |
| `tests-integration/raw-tcp/` | Exact request and reply bytes, without a client |
| `tests-integration/compatibility/` | What differs between compatibility profiles |

A test asks a `TestRunner` for a connected client. The backend decides what is
behind it:

```typescript
import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Cluster } from 'ioredis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

const testRunner = new TestRunner()

describe(`INCR (${testRunner.getBackendName()})`, () => {
  let redis: Cluster

  before(async () => {
    redis = await testRunner.setupIoredisCluster()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('starts a missing key at 1', async () => {
    assert.strictEqual(await redis.incr(`counter:${randomKey()}`), 1)
  })
})
```

`TestRunner` in
[tests-integration/test-config.ts](../tests-integration/test-config.ts) has a setup
method for each client and kind of server:

| Kind of server | ioredis | node-redis | Raw TCP (returns ports) |
| --- | --- | --- | --- |
| Cluster | `setupIoredisCluster()` | `setupNodeRedisCluster()` | `setupRawCluster()` |
| Standalone, 16 databases | `setupIoredisStandalone()` | `setupNodeRedisStandalone()` | `setupRawStandalone()` |
| Standalone with a password | `setupIoredisStandaloneAuth()` | `setupNodeRedisStandaloneAuth()` | `setupRawStandaloneAuth()` |

- A mock cluster has 3 masters and no replicas unless you pass `masters` or
  `replicasPerMaster`. The real cluster always has 3 masters and 3 replicas.
- The password setups return a client that has not logged in. The test sends `AUTH`
  itself.
- Mark a suite that needs a cluster with `needsCluster` in `raw-tcp/` and
  `compatibility/`, because CI also runs those without one.

- When the expected text differs between versions, take it from
  [profile-wording.ts](../tests-integration/profile-wording.ts), which follows
  `REDIS_COMPAT`. Do not write one version's text into the test.

**The real servers keep their data between test files.** Follow these rules, so that
the tests pass twice in a row without a flush in between:

- Build every key from `randomKey()`. Do not use fixed key names.
- Do not assume that a key is missing at the start.
- Do not check the total `DBSIZE`. Count your own keys with `assertKeyCount()` or
  `assertNodeRedisKeyCount()`.
- When a test needs two keys in different slots, get the second one from
  `keyInAnotherSlot()`. Two random keys sometimes share a slot.

## CI

[.github/workflows/ci.yml](../.github/workflows/ci.yml) runs these jobs on every pull
request:

| Job | What it checks |
| --- | --- |
| `*-mock` and `socketless` | The ioredis, node-redis, raw TCP and socketless scripts |
| `compatibility-profiles-mock`, `profile-suites-mock` | The two scripts that run once per profile |
| `ioredis-real`, `node-redis-real`, `raw-real` | The same tests on the Docker Compose servers |
| `compatibility-real` | The compatibility and raw TCP tests on a real server of each profile |
| `differential` | The differential run, on a real server of each profile |

`compatibility-real` has no cluster. The cluster tests of the `raw-tcp/` directory
run on the Redis 8.0 cluster in `raw-real`.

## Troubleshooting

**A port is already in use.** Find the process, or move the servers with a
[private stack](#running-a-private-stack):

```bash
lsof -i :30000-30005 -i :6399 -i :6400
```

**`standalone redis-server on <port> did not become ready`, or
`spawn redis-server ENOENT`.** The tests tried to start their own `redis-server`.
Export `REDIS_STANDALONE_PORT` and `REDIS_STANDALONE_AUTH_PORT`, as in the
[quick start](#quick-start).

**`clean:redis refused to flush`.** Another run uses these servers. See
[the run lock](#the-run-lock).

**The cluster does not start.** Read its log, which says what went wrong on which
node. Then start it again from scratch:

```bash
docker compose -f docker-compose.test.yml logs redis-cluster
docker compose -f docker-compose.test.yml down -v
docker compose -f docker-compose.test.yml up -d --wait
```

**A test passes on the mock and fails on real Redis.** The real server is right by
definition. Check these in order:

1. The server has the version of the profile under test.
2. The test does not depend on fixed keys or on exact timing.
3. The command behaves the same in `src/`. If it does not, that is a bug to fix.

## How the cluster container starts

You need this section only when you change the Docker setup.

[docker/redis-cluster-init.sh](../docker/redis-cluster-init.sh) starts all six
`redis-server` processes in one container. They reach each other over `127.0.0.1`,
and each host port maps to the same port inside.

1. It empties the data directory of each node, `/data/<port>`. The cluster is
   therefore created again on every start.
2. It waits until all six nodes answer.
3. It runs `redis-cli --cluster create`, up to three times.
4. It waits until **every** node reports a healthy cluster: state `ok`, all 16384
   slots assigned, 6 known nodes, 3 masters and 3 replicas.

The health check of the container applies the same test as step 4. So
`docker compose up --wait` returns only when the cluster is ready, and a node that
dies later marks the container as unhealthy. When the start fails, the script prints
the state and the log of every node.

**Keep the timeouts in this order when you change one of them:**

| Timeout | Where | Value |
| --- | --- | --- |
| Longest possible run of the script | `docker/redis-cluster-init.sh` | 294 s |
| `start_period` of the health check | `docker-compose.test.yml` | 330 s |
| `--wait-timeout` | `.github/workflows/ci.yml` | 420 s |

The script must give up first, or its error report is lost. Its header explains how
the 294 seconds add up.

You can tune the script with environment variables on the `redis-cluster` service:
`NODE_READY_TIMEOUT`, `CLUSTER_READY_TIMEOUT`, `CREATE_TIMEOUT`, `CREATE_ATTEMPTS`,
`CLI_TIMEOUT`, `CLUSTER_NODE_TIMEOUT`,
`CLUSTER_PING_INTERVAL` and `DATA_DIR`. The compose file sets only
`CLUSTER_PORT_RANGE`, from `REDIS_CLUSTER_PORT_RANGE`.
