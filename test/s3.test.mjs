import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { S3Client } from '@aws-sdk/client-s3';
import { S3Storage } from 'paimon-typescript/s3';
import { createTable, openTable, s } from 'paimon-typescript';

test('AWS SDK sends conditional creates, paginated listings and exact byte ranges', async t => {
  const objects = new Map();
  let ranges = 0, pages = 0, conflicts = 0;
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    const key = decodeURIComponent(url.pathname.slice('/bucket/'.length));
    if (url.searchParams.has('list-type')) {
      const prefix = url.searchParams.get('prefix');
      const keys = [...objects.keys()].filter(k => k.startsWith(prefix)).sort();
      const start = Number(url.searchParams.get('continuation-token') ?? 0);
      const more = keys.length > start + 1;
      if (start) pages++;
      res.setHeader('Content-Type', 'application/xml');
      res.end('<ListBucketResult><IsTruncated>' + more + '</IsTruncated>' +
        (more ? '<NextContinuationToken>' + (start + 1) + '</NextContinuationToken>' : '') +
        keys.slice(start, start + 1).map(k => '<Contents><Key>' + k + '</Key></Contents>').join('') +
        '</ListBucketResult>');
    } else if (req.method === 'PUT') {
      const data = Buffer.concat(await Array.fromAsync(req));
      if (req.headers['if-none-match'] === '*' && objects.has(key)) {
        conflicts++;
        res.writeHead(412, { 'Content-Type': 'application/xml' });
        res.end('<Error><Code>PreconditionFailed</Code></Error>');
      } else {
        objects.set(key, data);
        res.end();
      }
    } else if (req.method === 'DELETE') {
      objects.delete(key);
      res.writeHead(204).end();
    } else if (objects.has(key)) {
      const bytes = objects.get(key);
      if (!req.headers.range) return res.end(bytes);
      ranges++;
      const [a, b] = req.headers.range.slice(6).split('-').map(Number);
      res.writeHead(206, { 'Content-Range': 'bytes ' + a + '-' + b + '/' + bytes.length });
      res.end(bytes.subarray(a, b + 1));
    } else res.writeHead(404).end();
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const client = new S3Client({ endpoint: 'http://127.0.0.1:' + server.address().port, region: 'us-east-1',
    credentials: { accessKeyId: 'local', secretAccessKey: 'local' }, forcePathStyle: true, maxAttempts: 1 });
  t.after(() => { client.destroy(); server.close(); });
  const io = new S3Storage({ client, bucket: 'bucket', prefix: '/warehouse/sales.db/items/' });
  const table = await createTable(io, { part: s.string(), id: s.int() }, { partitionBy: 'part' });
  const first = await table.append([{ part: 'a/b', id: 1 }]);
  const latest = await first.append([{ part: 'eu', id: 2 }]);
  await latest.createTag('release');
  await assert.rejects(first.createTag('release'), { code: 'ALREADY_EXISTS' });
  assert.equal((await latest.at('release')).snapshotId, 2);
  await latest.dropTag('release');
  assert.deepEqual(await latest.tags(), []);
  assert.deepEqual(await (await openTable(io)).read({ where: { part: 'a/b' } }), [{ part: 'a/b', id: 1 }]);
  assert.ok([...objects.keys()].some(k => k.includes('items/part=a%2Fb/bucket-0/')));
  assert.ok(pages > 0 && ranges > 0 && conflicts === 1);
});
