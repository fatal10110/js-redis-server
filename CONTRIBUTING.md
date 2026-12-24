# Contributing to js-redis-server

Thank you for your interest in contributing!

## Development Setup

Use Node.js 24, as CI does. The published package supports Node.js 22.6 and
later, but the build tools need a newer version.

1. Fork and clone the repository.
2. Install the dependencies:
   ```bash
   npm ci
   ```
3. Build the project:
   ```bash
   npm run build
   ```
4. Run the unit tests:
   ```bash
   npm test
   ```

## Making Changes

1. Create a branch for your feature or fix:
   ```bash
   git checkout -b feature/your-feature-name
   ```
2. Make your changes, with tests.
3. Check them:
   ```bash
   npm test          # type check and unit tests
   npm run lint      # ESLint
   npm run format    # Prettier, for .js, .ts and .json files
   ```
4. Commit with a clear message.
5. Push to your fork and open a pull request.

`npm test` also type-checks `scripts/` and `tests/`, and it checks some of the
docs: the tables of the compatibility matrix and the lists of supported presets.

Two Git hooks run on their own. The pre-commit hook formats staged `.ts` files.
The pre-push hook runs `npm test`.

## Testing

Tests use the Node.js test runner (`node:test`) and `node:assert`. Do not add
Jest, Mocha or Chai.

```typescript
import { test, describe } from 'node:test'
import assert from 'node:assert'

describe('MyFeature', () => {
  test('should do something', () => {
    assert.strictEqual(1 + 1, 2)
  })
})
```

Unit tests are in `tests/`. Integration tests are in `tests-integration/`. They
run the same cases against this server and against real Redis.

### Running Tests

```bash
# Unit tests
npm test

# One unit test file
node --import tsx --test ./tests/cli.test.ts

# Integration tests against this server, no setup needed
npm run test:integration:mock

# Integration tests against real Redis, needs Docker
npm run test:integration:real
```

Before you run or write tests for the real backend, read
[Integration tests](docs/TEST-INTEGRATION.md). It explains how to start the
servers, how to
[run a private stack](docs/TEST-INTEGRATION.md#running-a-private-stack) on other
ports, and what every script and environment variable does.

One rule matters for every integration test: the real servers are **not** emptied
between test files. Give each key a unique name with `randomKey()`. See
[Writing an integration test](docs/TEST-INTEGRATION.md#writing-an-integration-test).

## Adding New Redis Commands

Look at a small existing command first. This is `GETDEL`, from
`src/commands/strings.ts`:

```typescript
export const getdelCommand = defineCommand({
  name: 'getdel',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: t.object({ key: t.key() }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existing = ensureStringOrMissing(ctx.db, args.key)
    if (existing === null) {
      return bulk(null)
    }
    ctx.db.delete(args.key)
    return bulk(existing)
  },
})
```

1. **Define** the command with `defineCommand` in the matching file or folder
   under `src/commands/`. Use `t.key()` only for real keys.
2. **Register** it: add it to its group's list, such as `stringsCommands`, and to
   the exports of `src/commands/index.ts`.
3. **Gate** it by version when some profiles do not have it. See the table below.
4. **Refresh** the captured command table with
   `scripts/capture-command-table.ts`. The unit tests fail for a command that is
   not in it. The comment at the top of the script says how to run it.
5. **Test** it: unit tests in `tests/`, and integration tests in
   `tests-integration/` for what a client can see. A write command also needs a
   row in `scripts/differential/keyspace-events.ts`.
6. **Document** it in [docs/COMMANDS.md](docs/COMMANDS.md). A gated command also
   needs a row in the
   [compatibility matrix](docs/COMPATIBILITY-MATRIX.md), which says how to
   update itself.

| What depends on the version | Where the gate goes |
| --- | --- |
| A whole command | `since` and `until` on its definition |
| A subcommand | `src/core/compatibility/subcommand-gates.ts` |
| An option, a reply or an error text | `src/core/compatibility/feature-gates.ts` |

Check the behavior against a real server of each version, not only against the
Redis documentation. The [differential run](docs/TEST-INTEGRATION.md#the-differential-run)
helps with that.

For the details of each step, see
[Adding a command](docs/ARCHITECTURE.md#adding-a-command).

## Code Style

- Use TypeScript and follow the existing patterns.
- Use early returns instead of nested conditions.
- Prefer `for...of` with `Object.entries()` over `for...in`.
- Prefer correctness, Redis compatibility and clear code over speed. This is a
  library for tests, not a production datastore.

## Pull Request Guidelines

- Keep each pull request focused on one change.
- Include tests for new functionality.
- Update the documentation if behavior changes.
- Describe the changes users will notice in the pull request description. The
  changelog is written from it.
- Do not edit `CHANGELOG.md` (see [Changelog](#changelog)).
- Make sure CI passes before you ask for a review.

## Changing the published API surface

The package has two entry points, and both are public API:

- The root, `js-redis-server`, exported from `src/index.ts`.
- The `/core` subpath, for wiring a server by hand, exported from
  `src/internal.ts`.

Removing or renaming an export of either is a breaking change. Say so in the pull
request description, and say what to use instead. The release pull request copies
its changelog entry from there. Mark the change as:

- **BREAKING** when it affects the root.
- **BREAKING (`/core`)** when it affects only the subpath.

## Changelog

Only the release pull request edits [CHANGELOG.md](CHANGELOG.md). Every other pull
request leaves it alone and describes its user-visible changes in its own
description. This way pull requests do not conflict on one shared file.

To write the entries for a release:

1. List the pull requests merged since the last release. `main` is squash-merged,
   so each commit names its pull request:
   ```bash
   git fetch origin main --tags
   git log --first-parent --format='%s' v<last version>..origin/main
   ```
2. Go through every pull request in the list.
3. Skip the ones users cannot notice, such as tests, CI and tooling.
4. Skip the ones the `Unreleased` section already covers.
5. Add an entry for each of the others.

## Releasing both npm packages

`js-redis-server` and `js-valkey-server` are the same package under two names.
They share this repository, the version, the source and the API. Neither name
replaces the other.

Keep `js-redis-server` as the name in the checked-in `package.json`. The release
workflow sets the other name and its command-line name in a separate job.

The workflow publishes with the `NPM_TOKEN` secret. The token needs permission to
publish **both** names.

To release:

1. Create a branch for the release pull request.
2. Set the new version in `package.json` and `package-lock.json` together:
   ```bash
   npm version <version> --no-git-tag-version
   ```
3. Complete the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md), as described
   under [Changelog](#changelog).
4. Rename that section to the new version with its date. Update the version links
   at the end of the file.
5. Open the pull request, wait for CI to pass, and merge it.
6. Tag the merge commit on `main` and push the tag. The tag must be `v` followed
   by the version in `package.json`, or the workflow stops:
   ```bash
   git fetch origin main
   git tag v<version> origin/main
   git push origin v<version>
   ```
7. Watch the two jobs of the
   [release workflow](.github/workflows/release.yml), one per package name. Each
   job builds and tests its package, with CommonJS, ESM and `/core` imports, and
   then publishes it.

npm cannot publish two packages at once. If one job publishes and the other fails,
fix the cause and rerun only the failed job.

Do not deprecate either package, and do not change the GitHub repository or demo
URLs.

## Questions?

Open an issue for any question or discussion.
