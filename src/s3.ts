import { DeleteObjectCommand, GetObjectCommand, ListObjectsV2Command,
  PutObjectCommand, type S3Client } from '@aws-sdk/client-s3';
import { check, valid } from './errors.js';
import { component, type Storage } from './storage.js';

export interface S3Options {
  client: S3Client;
  bucket: string;
  prefix?: string;
}

/** An S3 table rooted at a key prefix. Requires conditional PutObject support. */
export class S3Storage implements Storage {
  readonly #client: S3Client;
  readonly #bucket: string;
  readonly #prefix: string;

  constructor({ client, bucket, prefix = '' }: S3Options) {
    check(bucket && !bucket.includes('/'), 'Expected a bucket name');
    this.#client = client;
    this.#bucket = bucket;
    const root = prefix.replace(/^\/+|\/+$/g, '');
    this.#prefix = root ? root.split('/').map(component).join('/') + '/' : '';
  }
  #object(path: string) {
    return { Bucket: this.#bucket, Key: this.#prefix + path.split('/').map(component).join('/') };
  }

  async list(directory: string) {
    const prefix = this.#object(directory).Key + '/';
    const names: string[] = [];
    let token: string | undefined;
    do {
      const result = await this.#client.send(new ListObjectsV2Command({
        Bucket: this.#bucket, Prefix: prefix, Delimiter: '/', ContinuationToken: token,
      }));
      for (const { Key } of result.Contents ?? []) {
        if (Key?.startsWith(prefix) && Key !== prefix) names.push(component(Key.slice(prefix.length)));
      }
      if (!result.IsTruncated) break;
      valid(result.NextContinuationToken && result.NextContinuationToken !== token, 'Invalid S3 continuation token');
      token = result.NextContinuationToken;
    } while (token);
    return names;
  }

  async read(path: string) {
    const result = await this.#client.send(new GetObjectCommand(this.#object(path)));
    valid(result.Body, 'Missing S3 object body');
    return result.Body.transformToByteArray();
  }

  async readRange(path: string, offset: number, length: number) {
    check(Number.isSafeInteger(offset) && offset >= 0 && Number.isSafeInteger(length) && length >= 0,
      'Invalid S3 byte range');
    if (length === 0) return new Uint8Array();
    const interval = offset + '-' + (offset + length - 1);
    const result = await this.#client.send(new GetObjectCommand({ ...this.#object(path), Range: 'bytes=' + interval }));
    valid(result.Body, 'Missing S3 object body');
    const bytes = await result.Body.transformToByteArray();
    valid(result.ContentRange?.startsWith('bytes ' + interval + '/') && bytes.length === length,
      'S3 returned an unexpected byte range for ' + path);
    return bytes;
  }

  async create(path: string, data: Uint8Array) {
    try {
      await this.#client.send(new PutObjectCommand({ ...this.#object(path), Body: data, IfNoneMatch: '*' }));
      return true;
    } catch (e) {
      const error = e as { $metadata?: { httpStatusCode?: number }; name?: string };
      if (error.$metadata?.httpStatusCode === 412 || error.name === 'ConditionalRequestConflict') return false;
      throw e;
    }
  }
  async replace(path: string, data: Uint8Array) {
    await this.#client.send(new PutObjectCommand({ ...this.#object(path), Body: data }));
  }
  async remove(path: string) {
    await this.#client.send(new DeleteObjectCommand(this.#object(path)));
  }
}
