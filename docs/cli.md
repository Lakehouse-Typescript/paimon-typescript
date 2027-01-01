# Paimon CLI and local verification

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](guide.md)

## Command line

Use `npx paimon` in a project with a local installation. The aliases `paimon-ts` and `paimon-typescript` run the same commands.

```sh
npx paimon inspect ./my-table
npx paimon read ./my-table --limit 10
```

From this checkout, run the compiled CLI against the sample table.

```sh
node dist/cli.js inspect test/fixtures/keyed
node dist/cli.js history test/fixtures/keyed
node dist/cli.js read test/fixtures/keyed --columns id,label --snapshot 1
node dist/cli.js changes test/fixtures/keyed --after 1
```

## Handle errors

Import `PaimonError` and `isPaimonError` from `paimon-typescript` or
`paimon-typescript/errors`. Use `isPaimonError(error, 'CONFLICT')` to narrow a
caught value and its `code` in TypeScript. The guard checks the error class
and the exact code.

## Development

```sh
npm ci
npm test
npm run lint
npm run test:java
```

The local suite includes reference fixtures, type inference, crash and conflict handling, snapshot replay, and S3 protocol tests. The Java suite runs separately with a JDK and caches its reference libraries locally.

### Check snapshot publication

Race two local writers against the same snapshot. The fixtures verify that
one complete snapshot becomes visible and that readers keep the previous
version if publication fails.

```sh
npm run build
node --test test/storage.test.mjs
```
