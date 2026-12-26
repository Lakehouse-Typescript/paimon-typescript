import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, mkdir, writeFile, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { createTable, FileSystemCatalog, LocalStorage, MemoryStorage, openTable, s } from 'paimon-typescript';

async function temp(t) {
  const dir = await mkdtemp(join(tmpdir(), 'paimon-test-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  return dir;
}

test('concurrent filesystem writers publish exactly one complete snapshot', async t => {
  const root = await temp(t);
  const first = await createTable(pathToFileURL(root), { id: s.int() });
  const other = await openTable(root);
  const results = await Promise.allSettled([first.append([{ id: 1 }]), other.append([{ id: 2 }])]);
  const winner = results.findIndex(x => x.status === 'fulfilled');
  assert.ok(winner >= 0);
  assert.equal(results[1 - winner].reason.code, 'CONFLICT');
  const refreshed = await other.refresh();
  assert.deepEqual(await refreshed.read(), [{ id: winner + 1 }]);
  await assert.rejects(other.append([{ id: 5 }]), { code: 'CONFLICT' });
  await refreshed.append([{ id: 3 }]);
  await writeFile(join(root, 'snapshot/LATEST'), '1');
  assert.equal(await (await openTable(root)).count(), 2);
  assert.equal((await readFile(join(root, 'snapshot/EARLIEST'), 'utf8')), '1');
  await assert.rejects(createTable(root, { id: s.int() }), { code: 'ALREADY_EXISTS' });
});

test('failures before publication leave previous state visible, hint failures keep the commit', async () => {
  for (const stage of ['.parquet', 'manifest/manifest-', 'manifest/manifest-list-', 'snapshot/snapshot-2']) {
    const io = new MemoryStorage();
    const first = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
    const create = io.create.bind(io);
    io.create = async (path, bytes) => {
      if (path.includes(stage)) throw new Error('simulated storage failure');
      return create(path, bytes);
    };
    await assert.rejects(first.overwrite([{ id: 2 }]), /simulated storage/);
    assert.deepEqual(await (await first.refresh()).read(), [{ id: 1 }]);
    io.create = create;
    io.replace = async () => { throw new Error('hints unavailable'); };
    const next = await first.append([{ id: 3 }]);
    assert.equal(next.snapshotId, 2);
    assert.deepEqual(await (await next.refresh()).read(), [{ id: 1 }, { id: 3 }]);
  }
});

test('corrupt metadata and unsafe references fail before data reads', async () => {
  const io = new MemoryStorage();
  const t = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const path = 'snapshot/snapshot-1';
  const raw = JSON.parse(Buffer.from(await io.read(path)).toString());
  for (const [key, value, code] of [
    ['baseManifestList', '../schema/schema-0', 'CORRUPT_DATA'],
    ['id', 12, 'CORRUPT_DATA'], ['version', 456, 'UNSUPPORTED'],
  ]) {
    await io.replace(path, Buffer.from(JSON.stringify({ ...raw, [key]: value })));
    await assert.rejects(t.refresh(), { code });
  }
  await io.replace(path, Buffer.from('{'));
  await assert.rejects(t.refresh(), { code: 'CORRUPT_DATA' });
  await assert.rejects(new LocalStorage('.').read('../package.json'), { code: 'CORRUPT_DATA' });
  await assert.rejects(openTable(new MemoryStorage()), { code: 'NOT_FOUND' });
});

test('catalog lists only database and table directories, accepts a file URL', async t => {
  const root = await temp(t);
  const catalog = new FileSystemCatalog(pathToFileURL(root));
  assert.deepEqual(await catalog.listDatabases(), []);
  await catalog.createDatabase('sales');
  await mkdir(join(root, 'sales.db/other'));
  await mkdir(join(root, 'extra'));
  await catalog.createTable('sales', 'items', { id: s.int() });
  assert.deepEqual(await catalog.listDatabases(), ['sales']);
  assert.deepEqual(await catalog.listTables('sales'), ['items']);
  assert.equal(await (await catalog.openTable('sales', 'items')).count(), 0);
  assert.throws(() => catalog.tablePath('sales', '../bad'), /identifier/);
});

test('CLI reads projected JSON lines and exact long values from a Java table', () => {
  const cli = (...args) => execFileSync(process.execPath, ['dist/cli.js', ...args], { encoding: 'utf8' });
  const summary = JSON.parse(cli('inspect', 'test/fixtures/keyed'));
  assert.equal(summary.snapshot.commitIdentifier, '9223372036854775807');
  assert.equal(summary.files, 5);
  const rows = cli('read', 'test/fixtures/keyed', '--columns', 'amount', '--snapshot', '1')
    .trim().split('\n').map(line => JSON.parse(line).amount);
  assert.deepEqual(rows.sort(), ['12', '20', '35']);
  assert.equal(cli('changes', 'test/fixtures/keyed', '--after', '1').trim().split('\n').length, 2);
});

test('an ambiguous publication response is resolved from the commit UUID', async () => {
  const io = new MemoryStorage();
  const table = await createTable(io, { id: s.int() });
  const create = io.create.bind(io);
  io.create = async (path, data) => {
    const ok = await create(path, data);
    if (path === 'snapshot/snapshot-1') throw new Error('lost response');
    return ok;
  };
  const result = await table.append([{ id: 1 }]);
  assert.equal(result.snapshotId, 1);
  assert.deepEqual(await (await result.refresh()).read(), [{ id: 1 }]);
  const raw = JSON.parse(Buffer.from(await io.read('snapshot/snapshot-1')).toString());
  await io.replace('snapshot/snapshot-1', Buffer.from(JSON.stringify({ ...raw, uuid: 'different' })));
  await assert.rejects(result.append([{ id: 2 }]), { code: 'CONFLICT' });
});

test('custom data path, prefix and partition names round-trip safely', async () => {
  const io = new MemoryStorage();
  const t = await createTable(io, { p: s.nullable(s.string()), n: s.int() }, {
    partitionBy: 'p', options: { 'data-file.path-directory': 'data/v1', 'data-file.prefix': 'part-', 'partition.default-name': 'empty' },
  });
  const first = await t.append([{ n: 1 }]);
  assert.match((await first.plan())[0].path, /^data\/v1\/p=empty\/bucket-0\/part-/);
  assert.deepEqual(await first.read(), [{ p: null, n: 1 }]);
  await assert.rejects(createTable(new MemoryStorage(), { x: s.int() }, {
    options: { 'data-file.path-directory': '../other' },
  }));
  await assert.rejects(openTable('s3://bucket/items'), /storage adapter/);
});

test('a transient manifest read failure leaves the handle reusable', async () => {
  const io = new MemoryStorage();
  const t = await (await createTable(io, { id: s.int() })).append([{ id: 1 }]);
  const read = io.read.bind(io);
  let failOnce = true;
  io.read = async path => {
    if (failOnce && path.startsWith('manifest/')) {
      failOnce = false;
      throw new Error('temporarily offline');
    }
    return read(path);
  };
  await assert.rejects(t.read(), /temporarily offline/);
  assert.deepEqual(await t.read(), [{ id: 1 }]);
});

test('CLI help, version, metadata commands and error reporting', () => {
  const run = (...args) => execFileSync(process.execPath, ['dist/cli.js', ...args], {
    encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
  });
  assert.match(run('help'), /Usage: paimon/);
  const readHelp = run('read', '--help');
  assert.match(readHelp, /Usage: paimon read <table>/);
  assert.match(readHelp, /--limit/);
  assert.doesNotMatch(readHelp, /--after/);
  assert.equal(readHelp, run('help', 'read'));
  assert.match(run('changes', '-h'), /--after/);
  assert.throws(() => run('read'), e => e.stderr.includes('paimon read --help'));
  assert.match(run('--version'), /^\d+\.\d+\.\d+/);
  const path = 'test/fixtures/append';
  assert.deepEqual(JSON.parse(run('tags', path)), []);
  assert.equal(JSON.parse(run('files', path)).length, 3);
  assert.equal(JSON.parse(run('history', path)).length, 2);
  assert.throws(() => run('--bad-option'), e => e.status === 1 && e.stderr.includes('--help'));
  assert.throws(() => run('read', path, '--limit', '-1'), e => e.status === 1 && e.stderr.includes('paimon:'));
  assert.throws(() => run('read', path, '--snapshot', '99'), e => e.stderr.includes('Unknown snapshot'));
});
