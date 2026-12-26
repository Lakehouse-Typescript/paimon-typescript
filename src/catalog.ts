import { mkdir, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { check } from './errors.js';
import type { OpenOptions } from './metadata.js';
import type { CreateOptions, Row, Shape } from './schema.js';
import { LocalStorage } from './storage.js';
import { createTable, openTable } from './table.js';

function identifier(name: string) {
  check(typeof name === 'string' && name.trim() && !/[/\\\0]/.test(name) && !name.startsWith('.'),
    'Invalid catalog identifier ' + name);
  return name;
}

async function directories(root: string) {
  try {
    const entries = await readdir(root, { withFileTypes: true });
    return entries.filter(e => e.isDirectory() && !e.name.startsWith('.')).map(e => e.name).sort();
  } catch (e) {
    if (e instanceof Error && 'code' in e && e.code === 'ENOENT') return [];
    throw e;
  }
}

/** A filesystem warehouse with Paimon's database.db/table layout. */
export class FileSystemCatalog {
  readonly warehouse: string;
  constructor(warehouse: string | URL) {
    this.warehouse = new LocalStorage(warehouse).root;
  }

  #database(name: string) { return join(this.warehouse, identifier(name) + '.db'); }

  tablePath(database: string, table: string) { return join(this.#database(database), identifier(table)); }

  async listDatabases() {
    return (await directories(this.warehouse)).filter(n => n.endsWith('.db')).map(n => n.slice(0, -3));
  }

  async createDatabase(name: string) {
    await mkdir(this.#database(name), { recursive: true });
  }

  async listTables(database: string) {
    const names = await directories(this.#database(database));
    const tables = [];
    for (const name of names) {
      const io = new LocalStorage(this.tablePath(database, name));
      if ((await io.list('schema')).some(file => /^schema-\d+$/.test(file))) tables.push(name);
    }
    return tables;
  }

  createTable<const S extends Shape>(
    database: string, table: string, shape: S, options: CreateOptions<NoInfer<keyof S & string>> = {},
  ) {
    return createTable(this.tablePath(database, table), shape, options);
  }

  openTable<R extends Row = Row>(database: string, table: string, options?: OpenOptions) {
    return openTable<R>(this.tablePath(database, table), options);
  }
}
