#!/usr/bin/env node
import { createRequire } from 'node:module';
import { once } from 'node:events';
import { parseArgs } from 'node:util';
import { check } from './errors.js';
import { openTable } from './table.js';

const invoked = process.argv[1]?.split(/[\\/]/).pop();
const cli = invoked === 'paimon-ts' || invoked === 'paimon-typescript' ? invoked : 'paimon';
const commands = new Map([
  ['inspect', 'Show schema, snapshot and file totals'],
  ['history', 'List committed snapshots'],
  ['files', 'List active data files'],
  ['tags', 'List named snapshots'],
  ['read', 'Print one JSON object per row'],
  ['changes', 'Print each logical change as JSON'],
]);

function help(command?: string) {
  const lines = [
    `Usage: ${cli} ${command ?? '<command>'} <table> [options]`,
    '',
    command ? commands.get(command) : 'Commands:',
  ];
  if (!command) for (const [name, description] of commands) lines.push(`  ${name.padEnd(11)}${description}`);
  lines.push('', 'Options:',
    '  --snapshot <id>    Read a historical snapshot',
    '  --tag <name>       Read a named snapshot',
    '  --as-of <date>     Read at an ISO timestamp');
  if (!command || command === 'read') lines.push(
    '  --columns <names>  Select comma-separated columns for read',
    '  --limit <n>        Limit rows from read');
  if (!command || command === 'changes') lines.push('  --after <id>       Start changes after a snapshot (default 0)');
  lines.push('  -h, --help         Show this help', '  --version          Print the installed version');
  if (!command) lines.push('', 'Example:', `  ${cli} read ./orders --columns id,total --limit 10`);
  console.log(lines.join('\n'));
}

function number(value: string) {
  check(/^\d+$/.test(value) && Number.isSafeInteger(Number(value)), 'Invalid integer ' + value);
  return Number(value);
}

async function print(value: unknown, pretty = false) {
  const line = JSON.stringify(value, (_, v) => {
    if (typeof v === 'bigint') return v.toString();
    if (v instanceof Map) return [...v];
    if (v instanceof Uint8Array) return Buffer.from(v).toString('base64');
    return v;
  }, pretty ? 2 : undefined);
  if (!process.stdout.write(line + '\n')) await once(process.stdout, 'drain');
}

async function main() {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      version: { type: 'boolean' },
      help: { type: 'boolean', short: 'h' }, snapshot: { type: 'string' }, tag: { type: 'string' },
      'as-of': { type: 'string' }, columns: { type: 'string' }, limit: { type: 'string' }, after: { type: 'string' },
    },
  });
  if (values.version) {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const [command, path] = positionals;
  const topic = command === 'help' ? path : command;
  check(topic === undefined || commands.has(topic), `Unknown command "${topic}". Run ${cli} --help for usage.`);
  if (values.help || command === 'help' || process.argv.length === 2) return help(topic);
  check(command, `Specify a command. Run ${cli} --help for usage.`);
  check(path && positionals.length === 2, `Expected one table path. Run ${cli} ${command} --help for usage.`);
  check(command === 'read' || (values.columns === undefined && values.limit === undefined), 'Use --columns and --limit with read');
  check(command === 'changes' || values.after === undefined, 'Use --after with changes');
  const table = await openTable(path, {
    ...(values.snapshot !== undefined && { snapshotId: number(values.snapshot) }),
    ...(values.tag !== undefined && { tag: values.tag }),
    ...(values['as-of'] !== undefined && { asOf: new Date(values['as-of']) }),
  });
  if (command === 'read') {
    for await (const row of table.scan({
      ...(values.columns !== undefined && { columns: values.columns.split(',').map(s => s.trim()) }),
      ...(values.limit !== undefined && { limit: number(values.limit) }),
    })) await print(row);
  } else if (command === 'changes') {
    for await (const change of table.changes(number(values.after ?? '0'))) await print(change);
  } else if (command === 'history') await print(await table.history(), true);
  else if (command === 'tags') await print(await table.tags(), true);
  else if (command === 'files') await print(await table.plan(), true);
  else {
    const files = await table.plan();
    await print({ schema: table.schema, snapshot: table.snapshot ?? null, files: files.length,
      bytes: files.reduce((sum, f) => sum + f.size, 0) }, true);
  }
}

process.stdout.on('error', error => {
  if ('code' in error && error.code === 'EPIPE') process.exit(0);
  throw error;
});
main().catch(e => {
  const message = e instanceof Error ? e.message : String(e);
  if (e instanceof Error && 'code' in e && String(e.code).startsWith('ERR_PARSE_ARGS_')) {
    console.error(`${cli}: ${message.split('. To specify a positional argument')[0]}\nRun ${cli} --help for usage.`);
  } else {
    console.error(`${cli}: ${message}`);
  }
  process.exitCode = 1;
});
