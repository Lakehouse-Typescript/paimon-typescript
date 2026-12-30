import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { createTable, openTable, s } from 'paimon-typescript';

const bundles = {
  '2.1.1': 'c9fdb3446c81398a358c91017ce57afdda792b622b2299c20525ba7582a2b82a',
  '1.4.2': '85a1587409e6c044b46eb20370a46ecd288576b8bc7aadf6b0432a4f2370f5d1',
};
const cache = join(homedir(), '.cache', 'paimon-typescript', 'parity');
mkdirSync(cache, { recursive: true });
async function jar(group, name, version, expected) {
  const file = name + '-' + version + '.jar';
  const path = [group, name, version, file].join('/');
  const local = join(homedir(), '.m2', 'repository', path);
  const dest = existsSync(local) ? local : join(cache, file);
  let bytes;
  if (existsSync(dest)) bytes = readFileSync(dest);
  else {
    const response = await fetch('https://repo.maven.apache.org/maven2/' + path);
    assert.ok(response.ok, 'Maven download failed for ' + file);
    bytes = Buffer.from(await response.arrayBuffer());
  }
  assert.equal(createHash('sha256').update(bytes).digest('hex'), expected, file);
  if (!existsSync(dest)) writeFileSync(dest, bytes);
  return dest;
}

const libs = await Promise.all([
  jar('org/apache/hadoop', 'hadoop-client-api', '3.4.1', 'a964d4daa054c9615bbafb4553efbb140fa7fb9ac6f358a24393f183a5703438'),
  jar('org/apache/hadoop', 'hadoop-client-runtime', '3.4.1', 'f6a800a159f918670db533606d33560d6c13b7e13f14eda493280ae33b9eeb2f'),
  jar('org/slf4j', 'slf4j-api', '1.7.36', 'd3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0'),
  jar('commons-logging', 'commons-logging', '1.2', 'daddea1ea0be0f56978ab3006b8ac92834afeefbd9b7e4e6316fca57df0fa636'),
]);
const bin = name => process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', name) : name;
const rows = [
  { id: 1, region: 'eu', label: 'first', amount: 12n },
  { id: 2, region: 'eu', label: 'other', amount: 20n },
  { id: 3, region: '東京/abc', label: null, amount: 35n },
];
const revised = { ...rows[0], label: 'revised', amount: 16n };
const javaRow = { ...rows[0], label: 'java', amount: 99n };
const more = { id: 4, region: null, label: 'more', amount: null };
function strings(records) {
  return records.map(r => [r.id, r.region, r.label, r.amount].map(String).join('|')).sort();
}
async function verify(version) {
  const root = mkdtempSync(join(tmpdir(), 'paimon-interop-'));
  try {
    const bundle = await jar('org/apache/paimon', 'paimon-bundle', version, bundles[version]);
    const cp = [root, bundle, ...libs].join(delimiter);
    execFileSync(bin('javac'), ['-cp', cp, '-d', root, 'parity/Interop.java']);
    const cases = [['parquet', false], ['parquet', true], ['avro', false], ['avro', true]];
    if (version === '2.1.1') cases.push(['parquet', true, true]);
    for (const [format, keyed, thin] of cases) {
      const kind = keyed ? 'keyed' : 'append';
      const label = [format, kind, ...(thin ? ['thin'] : [])].join('-');
      const java = (mode, path) => execFileSync(bin('java'), ['-Xmx512m', '-XX:ActiveProcessorCount=2',
        '-cp', cp, 'Interop', mode, path, kind, format, ...(thin ? ['thin'] : [])], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })
        .split('\n').filter(x => x.startsWith('ROW ')).map(x => x.slice(4)).sort();
      if (keyed && !thin) {
        const path = join(root, label + '-descending');
        const ordered = await createTable(path, {
          id: s.int(), region: s.string(), label: s.nullable(s.string()), amount: s.nullable(s.bigint()),
        }, { primaryKey: 'id', fileFormat: format, sequenceField: ['amount', 'label'],
          options: { 'sequence.field.sort-order': 'descending' } });
        const first = await ordered.upsert([rows[0], { ...rows[1], label: null }, { ...rows[2], amount: null }]);
        const latest = await first.upsert([{ ...revised, amount: null }, rows[1], rows[2]]);
        const expected = java('read', path);
        assert.deepEqual(expected, strings(rows));
        assert.deepEqual(strings(await latest.read()), expected);
        await latest.compact();
        assert.deepEqual(java('read', path), expected);
        console.log('Passed Java ' + version + ' ' + format + ' descending nullable sequences');
      }
      if (label === 'parquet-keyed' || label === 'avro-append') {
        const path = join(root, label + '-buckets');
        const composite = await createTable(path, {
          id: s.int(), region: s.string(), label: s.nullable(s.string()), amount: s.bigint(),
        }, { partitionBy: 'region', fileFormat: format, bucket: 17, bucketKey: ['amount', 'id'],
          ...(keyed && { primaryKey: ['region', 'id', 'amount'] }) });
        assert.deepEqual(java('append', path), strings([javaRow]));
        assert.deepEqual(await (await composite.refresh()).read({ where: { id: 1, amount: 99n } }), [javaRow]);
        console.log('Passed Java ' + version + ' ' + label + ' composite bucket lookup');
      }
      if (!keyed) {
        if (format === 'parquet') {
          const timesPath = join(root, 'precision');
          const initial = await createTable(timesPath, {
            id: s.int(), event: s.nullable(s.timestamp(6)),
            details: s.row({ original: s.nullable(s.timestamp(6)), label: s.string() }),
          });
          await initial.append([{ id: 1, event: 1234567n, details: { original: -1234567n, label: 'ts' } }]);
          const expected = ['1|1234567000|-1234567000', '2|2022123456|-2021012346'];
          assert.deepEqual(java('widen-time', timesPath), expected);
          const next = await initial.refresh();
          const rows = [
            { id: 1, event: 1234567000n, details: { renamed: -1234567000n, label: 'ts' } },
            { id: 2, event: 2022123456n, details: { renamed: -2021012346n, label: 'java' } },
          ];
          assert.deepEqual((await next.read()).sort((a, b) => a.id - b.id), rows);
          for (const { event, details } of rows) {
            assert.deepEqual(await next.read({ where: { event }, columns: ['details'] }), [{ details }]);
          }
          await next.compact();
          assert.deepEqual(java('read-time', timesPath), expected);
          const boundaries = join(root, 'boundaries');
          const range = await createTable(boundaries, {
            event: s.timestamp(7), instant: s.timestampLtz(8), fine: s.timestamp(9),
          });
          const cases = [-9223372036854775808n, -86400000000001n, -1n, 0n, 1n, 86400000000001n, 9223372036854775807n]
            .map(fine => ({ event: fine / 100n * 100n, instant: fine / 10n * 10n, fine }));
          const written = await range.append(cases);
          assert.deepEqual(await written.read(), cases);
          assert.deepEqual(java('read-boundaries', boundaries),
            cases.map(({ event, instant, fine }) => [event, instant, fine].join('|')).sort());
          console.log('Passed Java ' + version + ' nested timestamp widening and nanosecond compaction');
        }
        const defaultPath = join(root, format + '-defaults');
        const defaults = await createTable(defaultPath, {
          id: s.int(), region: s.string(), label: s.nullable(s.string()),
        }, { fileFormat: format, bucket: 11, bucketKey: ['label', 'id'] });
        await defaults.append([{ id: 1, region: 'eu', label: null }]);
        const expectedDefaults = ['1|eu|null|null', '2|eu|java|9007199254740993'];
        assert.deepEqual(java('defaults', defaultPath), expectedDefaults);
        const evolved = await defaults.refresh();
        const extra = await evolved.append([{ id: 3, region: 'eu' }, { id: 4, region: 'eu', label: null, amount: null }]);
        expectedDefaults.push('3|eu|java|9007199254740993', '4|eu|java|9007199254740993');
        assert.deepEqual(strings(await extra.read()), expectedDefaults);
        assert.deepEqual(java('read', defaultPath), expectedDefaults);
        for (const id of [2, 3, 4]) {
          assert.deepEqual(await extra.read({ where: { label: 'java', id }, columns: ['amount'] }), [{ amount: 9007199254740993n }]);
        }
        console.log('Passed Java ' + version + ' ' + format + ' schema defaults in both directions');

        const decimalPath = join(root, format + '-decimal-defaults');
        const decimal = s.nullable(s.decimal(5, 2));
        const decimals = await createTable(decimalPath, {
          id: s.int(), amount: decimal, rounded: decimal, boundary: decimal,
        }, { fileFormat: format });
        assert.deepEqual(java('decimal-defaults', decimalPath), ['1|null|null|999.99']);
        const updated = await (await decimals.refresh()).append([{ id: 2 }]);
        const expectedDecimals = [1, 2].map(id => ({ id, amount: null, rounded: null, boundary: '999.99' }));
        assert.deepEqual((await updated.read()).sort((a, b) => a.id - b.id), expectedDecimals);
        assert.deepEqual(java('read-decimals', decimalPath), ['1|null|null|999.99', '2|null|null|999.99']);
        console.log('Passed Java ' + version + ' ' + format + ' decimal default overflow in both directions');

        const floatsPath = join(root, format + '-floats');
        const floats = await createTable(floatsPath, {
          id: s.int(), code: s.nullable(s.string()), f: s.float(), d: s.double(),
        }, { fileFormat: format, bucket: 17, bucketKey: ['d', 'code', 'f'] });
        java('floats', floatsPath);
        const written = await floats.refresh();
        const ids = async where => (await written.read({ where, columns: ['id'] })).map(r => r.id).sort();
        // Partial keys scan across buckets. Complete keys also exercise the Java hash.
        assert.deepEqual(await ids({ f: 0 }), [0, 5, 6]);
        assert.deepEqual(await ids({ d: 0 }), [1, 4, 6]);
        assert.deepEqual(await ids({ code: 'a', f: 0, d: -0 }), [0]);
        assert.deepEqual(await ids({ code: 'a', f: -0, d: 0 }), [1]);
        assert.deepEqual(await ids({ code: '東京/abc', f: 123.456, d: 456.789 }), [2]);
        assert.deepEqual(await ids({ code: null, f: 23.56, d: 42.75 }), [3]);
        assert.deepEqual(await ids({ code: 'a', f: 0, d: 0 }), [6]);
        const sorted = async t => (await t.read()).sort((a, b) => a.id - b.id);
        const compacted = await written.compact();
        assert.deepEqual(await sorted(compacted), await sorted(written));
        const revised = await compacted.update({ id: 4 }, { code: 'updated' });
        assert.deepEqual((await sorted(revised))[4], { id: 4, code: 'updated', f: NaN, d: 0 });
        console.log('Passed Java ' + version + ' ' + format + ' floating-point bucket lookups');

        const path = join(root, format + '-types');
        const types = await createTable(path, {
          id: s.int(), amount: s.decimal(12, 2), balance: s.decimal(30, 2), event_time: s.timestamp(6),
          day: s.date(), bytes: s.bytes(), nested: s.row({ name: s.string() }), list: s.array(s.nullable(s.int())),
        }, { fileFormat: format });
        const original = { id: 1, amount: '-0.01', balance: '12345678901234567890.12', event_time: -1234567n,
          day: 2, bytes: Uint8Array.of(3, 4), nested: { name: 'ts' }, list: [5, null] };
        await types.append([original]);
        assert.deepEqual(java('types', path), [
          '1|-0.01|12345678901234567890.12|-1234567|2|[3, 4]|ts|5|true',
          '2|123.45|-12345678901234567890.12|1234567|-1|[1, 2]|java|7|true',
        ]);
        const results = await (await types.refresh()).read();
        assert.deepEqual(results.sort((a, b) => a.id - b.id), [original, {
          id: 2, amount: '123.45', balance: '-12345678901234567890.12', event_time: 1234567n,
          day: -1, bytes: Uint8Array.of(1, 2), nested: { name: 'java' }, list: [7, null],
        }]);
        console.log('Passed Java ' + version + ' ' + format + ' type conversions');
      }
      const fromJava = join(root, label + '-java');
      const expected = keyed ? [revised, rows[2]] : [...rows, more];
      assert.deepEqual(java('create', fromJava), strings(expected));
      let t = await openTable(fromJava);
      assert.deepEqual(strings(await t.read()), strings(expected));
      for (const region of ['eu', '東京/abc', null, 'absent']) {
        assert.equal(await t.count({ region }), expected.filter(row => row.region === region).length);
      }
      if (thin) {
        assert.deepEqual(await t.read({ columns: ['label'], where: { region: 'eu' } }), [{ label: 'revised' }]);
      }
      if (keyed) {
        assert.deepEqual(await t.get({ region: 'eu', id: 1 }), revised);
        assert.equal(await t.get({ region: 'eu', id: 2 }), undefined);
      }
      assert.deepEqual(strings(await (await t.at(1)).read()), strings(rows));
      t = await t.append([javaRow]);
      const extended = keyed ? [javaRow, rows[2]] : [...expected, javaRow];
      assert.deepEqual(java('read', fromJava), strings(extended));
      const path = join(root, label + '-ts');
      t = await createTable(path, {
        id: s.int(), region: s.nullable(s.string()), label: s.nullable(s.string()), amount: s.nullable(s.bigint()),
      }, { partitionBy: 'region', fileFormat: format, options: thin ? { 'data-file.thin-mode': 'true' } : {}, ...(keyed && { primaryKey: ['region', 'id'], bucket: 3 }) });
      t = await t.append(rows);
      if (keyed) {
        t = await t.upsert([revised]);
        t = await t.delete({ id: 2 });
      } else t = await t.append([more]);
      assert.deepEqual(java('tag', path), strings(expected));
      const tagged = await t.at('native');
      assert.deepEqual(await Array.fromAsync(tagged.changes()), await Array.fromAsync((await t.at(1)).changes()));
      t = await t.compact();
      t = await t.append([], { commitEmpty: true, properties: { 'source.offset': '9007199254740995' } });
      const checkpoint = t.snapshotId;
      assert.deepEqual(java('append', path), strings(extended));
      t = await t.refresh();
      assert.deepEqual(await t.latestProperty('source.offset'), { snapshotId: checkpoint, value: '9007199254740995' });
      assert.deepEqual(strings(await t.read()), strings(extended));
      console.log('Passed Java ' + version + ' ' + label + ' in both directions');
    }
  } finally { rmSync(root, { force: true, recursive: true }); }
}
for (const version of Object.keys(bundles)) await verify(version);
