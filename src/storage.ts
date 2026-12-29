import { link, mkdir, open, readFile, readdir, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { check, PaimonError, valid } from './errors.js';

/** Paths are relative to one table. create must atomically succeed only for an absent object. */
export interface Storage {
  list(directory: string): Promise<string[]>;
  read(path: string): Promise<Uint8Array>;
  readRange?(path: string, offset: number, length: number): Promise<Uint8Array>;
  create(path: string, data: Uint8Array): Promise<boolean>;
  replace(path: string, data: Uint8Array): Promise<void>;
  remove(path: string): Promise<void>;
}
export type Location = string | URL | Storage;

export function component(name: string): string {
  valid(typeof name === 'string' && name.length && name !== '.' && name !== '..' &&
    !/[/\\\0]/.test(name), 'Invalid file name ' + name);
  return name;
}

function hasCode(e: unknown, code: string): boolean {
  return e instanceof Error && 'code' in e && e.code === code;
}

export class LocalStorage implements Storage {
  readonly root: string;
  constructor(root: string | URL) {
    check(root instanceof URL || root.length, 'Expected a table path');
    check(root instanceof URL ? root.protocol === 'file:' : !/^(?!file:)[a-z][a-z0-9+.-]*:\/\//i.test(root),
      'Use a storage adapter for remote tables');
    this.root = resolve(root instanceof URL || root.startsWith('file:') ? fileURLToPath(root) : root);
  }
  private path(name: string) {
    return resolve(this.root, ...name.split('/').map(component));
  }
  async list(dir: string) {
    try { return await readdir(this.path(dir)); }
    catch (e) { if (hasCode(e, 'ENOENT')) return []; throw e; }
  }
  async read(name: string) { return readFile(this.path(name)); }
  async readRange(name: string, offset: number, length: number) {
    const file = await open(this.path(name), 'r');
    try {
      const data = Buffer.alloc(length);
      let done = 0;
      while (done < length) {
        const { bytesRead } = await file.read(data, done, length - done, offset + done);
        valid(bytesRead, 'Short read in ' + name);
        done += bytesRead;
      }
      return data;
    } finally { await file.close(); }
  }
  private async publish(name: string, data: Uint8Array, overwrite: boolean) {
    const path = this.path(name);
    await mkdir(dirname(path), { recursive: true });
    const tmp = resolve(dirname(path), '.' + randomUUID() + '.tmp');
    try {
      await writeFile(tmp, data, { flag: 'wx', flush: true });
      if (overwrite) await rename(tmp, path);
      else {
        // Hard linking a fully written file is atomic and never replaces a racing commit.
        try { await link(tmp, path); }
        catch (e) { if (hasCode(e, 'EEXIST')) return false; throw e; }
      }
      return true;
    } finally { await unlink(tmp).catch(() => {}); }
  }
  create(name: string, data: Uint8Array) { return this.publish(name, data, false); }
  async replace(name: string, data: Uint8Array) { await this.publish(name, data, true); }
  async remove(name: string) { await unlink(this.path(name)); }
}

export class MemoryStorage implements Storage {
  private readonly data = new Map<string, Uint8Array>();
  async list(dir: string) {
    const prefix = dir + '/';
    return [...new Set([...this.data.keys()].filter(k => k.startsWith(prefix))
      .map(k => k.slice(prefix.length).split('/')[0]!))];
  }
  async read(name: string) {
    const data = this.data.get(name);
    if (!data) throw new PaimonError('NOT_FOUND', 'Missing file ' + name);
    return data.slice();
  }
  async create(name: string, data: Uint8Array) {
    if (this.data.has(name)) return false;
    this.data.set(name, Uint8Array.from(data));
    return true;
  }
  async replace(name: string, data: Uint8Array) { this.data.set(name, Uint8Array.from(data)); }
  async remove(name: string) { this.data.delete(name); }
}

export function storage(location: Location): Storage {
  return typeof location === 'string' || location instanceof URL ? new LocalStorage(location) : location;
}
// True means this attempt owns the new object. An exact read-back can resolve
// a lost response, but it cannot establish ownership for later cleanup.
export async function createFile(io: Storage, path: string, bytes: Uint8Array,
  mode: 'create' | 'alter' | 'stage' = 'create') {
  const matches = async () => {
    try { return Buffer.compare(bytes, await io.read(path)) === 0; }
    catch { return false; }
  };
  try {
    if (await io.create(path, bytes)) return true;
  } catch (error) {
    if (await matches()) return false;
    throw error;
  }
  // A retried conditional PUT to a generated UUID can report a collision.
  // Schema IDs and tag names are shared by competing callers.
  if (mode === 'stage' && await matches()) return false;
  throw new PaimonError(mode === 'alter' ? 'CONFLICT' : 'ALREADY_EXISTS', 'File already exists at ' + path);
}
