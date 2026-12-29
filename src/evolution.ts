import { check } from './errors.js';
import { allFields, base, fieldsOf, optionFields, parameters, required, select, validateSchema,
  type Column, type TableSchema } from './schema.js';

export type SchemaChange =
  | { add: string; column: Column }
  | { rename: string; to: string }
  | { drop: string }
  | { widen: string; to: Column }
  | { move: string; after: string | null }
  | { comment: string };

function wider(from: string, to: string) {
  const ints = ['TINYINT', 'SMALLINT', 'INT', 'BIGINT'];
  return (ints.includes(from) && ints.indexOf(from) < ints.indexOf(to)) ||
    (from === 'FLOAT' && to === 'DOUBLE') ||
    (from.startsWith('TIMESTAMP(') && to.startsWith('TIMESTAMP(') &&
      from.endsWith('ZONE') === to.endsWith('ZONE') && parameters(from)[0]! < parameters(to)[0]!);
}

export function changeSchema(original: TableSchema, changes: SchemaChange[]): TableSchema {
  check(changes.length, 'Specify a schema change');
  const schema = structuredClone(original);
  schema.id++;
  schema.version = 3;
  schema.timeMillis = Date.now();
  const fixed = new Set([...schema.primaryKeys, ...schema.partitionKeys,
    ...['bucket-key', 'sequence.field'].flatMap(k => optionFields(schema, k).map(f => f.name))]);
  for (const change of changes) {
    if ('comment' in change) schema.comment = change.comment;
    else if ('add' in change) {
      check(!required(change.column.type), 'Add new columns with s.nullable()');
      const added = fieldsOf({ [change.add]: change.column }, schema.highestFieldId + 1);
      schema.highestFieldId += allFields(added).length;
      schema.fields.push(...added);
    } else {
      const name = 'move' in change ? change.move : 'rename' in change ? change.rename :
        'drop' in change ? change.drop : change.widen;
      const field = select(schema.fields, [name])[0]!;
      check(!fixed.has(name), 'Cannot change key column ' + name);
      if ('rename' in change) field.name = change.to;
      else if ('drop' in change) schema.fields.splice(schema.fields.indexOf(field), 1);
      else if ('move' in change) {
        schema.fields.splice(schema.fields.indexOf(field), 1);
        const index = change.after === null ? 0 :
          schema.fields.indexOf(select(schema.fields, [change.after])[0]!) + 1;
        schema.fields.splice(index, 0, field);
      } else {
        check(wider(base(field.type), base(change.to.type)), 'Invalid widening of ' + name);
        field.type = base(change.to.type) + (required(field.type) ? ' NOT NULL' : '');
      }
    }
    validateSchema(schema, true);
  }
  return schema;
}
