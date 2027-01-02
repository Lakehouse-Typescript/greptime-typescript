import { timingSafeEqual } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import { gunzipSync } from 'node:zlib';
import type { WriteOptions } from './ingest.js';
import { fail } from './sql.js';
import type { ServerOptions } from './server.js';

export function header(req: IncomingMessage, key: string) {
  const v = req.headers[key];
  return Array.isArray(v) ? v[0] : v;
}

export function authorized(req: IncomingMessage, url: URL, auth: ServerOptions['auth']) {
  if (!auth) return true;
  const value = header(req, 'authorization') ?? '';
  let plain = '';
  if (/^basic /i.test(value)) plain = Buffer.from(value.slice(6), 'base64').toString();
  else if (url.pathname.startsWith('/v1/influxdb/')) {
    if (/^token /i.test(value)) plain = value.slice(6);
    else if (url.searchParams.has('u'))
      plain = url.searchParams.get('u') + ':' + (url.searchParams.get('p') ?? '');
  }
  const expected = Buffer.from(auth.username + ':' + auth.password),
    got = Buffer.from(plain);
  return expected.length === got.length && timingSafeEqual(expected, got);
}

export async function read(req: IncomingMessage, max: number) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > max) fail('LIMIT', 'Request too large');
    chunks.push(chunk);
  }
  const bytes = Buffer.concat(chunks);
  const encoding = header(req, 'content-encoding')?.toLowerCase();
  if (!encoding || encoding === 'identity' || encoding === 'snappy') return bytes;
  if (encoding !== 'gzip') fail('UNSUPPORTED', 'Unknown Content-Encoding');
  try {
    return gunzipSync(bytes, { maxOutputLength: max });
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === 'ERR_BUFFER_TOO_LARGE') fail('LIMIT', 'Request too large');
    fail('INVALID', 'Malformed gzip data');
  }
}

export function hints(req: IncomingMessage, signal: AbortSignal): WriteOptions {
  const opts: WriteOptions = { signal };
  for (const hint of (header(req, 'x-greptime-hints') ?? '').split(/[;,]/)) {
    const [key, value] = hint.trim().split(/[:=]/);
    if (key === 'append_mode') opts.appendMode = value === 'true';
    if (key === 'merge_mode' && (value === 'last_non_null' || value === 'last_row')) opts.mergeMode = value;
    if (key === 'ttl') opts.ttl = value;
  }
  return opts;
}
