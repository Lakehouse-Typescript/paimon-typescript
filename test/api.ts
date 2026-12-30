import { createTable, MemoryStorage, openTable, s, type Infer } from 'paimon-typescript';

const fields = {
  id: s.bigint(), label: s.nullable(s.string()), tags: s.array(s.int()), nested: s.row({ ok: s.boolean() }),
};
type RecordType = Infer<typeof fields>;
const t = await createTable(new MemoryStorage(), fields, { primaryKey: 'id' });
const first = await t.upsert([{ id: 1n, tags: [2], nested: { ok: false } }]);
const rows: RecordType[] = await first.read();
const checkpoint = await first.upsert([], { commitEmpty: true, properties: { cursor: '17' } });
const cursor: { snapshotId: number; value: string } | undefined = await checkpoint.latestProperty('cursor');
void cursor;
const projected = await first.read({ columns: ['id'], where: row => row.nested.ok });
const id: bigint = projected[0]!.id;
await (await openTable<RecordType>('warehouse')).get({ id });
await t.append(rows);
// @ts-expect-error projection omits tags
void projected[0]!.tags;
// @ts-expect-error key must be declared
await createTable(new MemoryStorage(), fields, { primaryKey: 'missing' });
// @ts-expect-error missing required nested column
await t.append([{ id: 2n, tags: [] }]);
// @ts-expect-error unknown projection
await t.read({ columns: ['unknown'] });
// @ts-expect-error wrong predicate type
await t.read({ where: { id: '2' } });

const labels: { label: string | null }[] = await first.getAll([{ id }], { columns: ['label'] });
void labels;
// @ts-expect-error wrong batch key type
await first.getAll([{ id: '2' }]);
// @ts-expect-error unknown batch projection
await first.getAll([{ id }], { columns: ['missing'] });
