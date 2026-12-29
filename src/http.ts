import { timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { hostname } from 'node:os';
import { gunzipSync } from 'node:zlib';
import type { Greptime } from './database.js';
import type { Precision, WriteOptions } from './ingest.js';
import { parseStep } from './metrics.js';
import { json, type QueryResult } from './types.js';
import { fail, GreptimeError } from './sql.js';
import type { ServerOptions } from './server.js';
import { serializeResults } from './output.js';
import { prometheus, remoteRead, remoteWrite, required, requestedRange } from './prom-http.js';
import { ingestHttp } from './telemetry.js';

function header(req: IncomingMessage, key: string) {
  const v = req.headers[key];
  return Array.isArray(v) ? v[0] : v;
}
function authorized(req: IncomingMessage, url: URL, auth: ServerOptions['auth']) {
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
async function read(req: IncomingMessage, max: number) {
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
function hints(req: IncomingMessage, signal: AbortSignal): WriteOptions {
  const opts: WriteOptions = { signal };
  for (const hint of (header(req, 'x-greptime-hints') ?? '').split(/[;,]/)) {
    const [key, value] = hint.trim().split(/[:=]/);
    if (key === 'append_mode') opts.appendMode = value === 'true';
    if (key === 'merge_mode' && (value === 'last_non_null' || value === 'last_row')) opts.mergeMode = value;
    if (key === 'ttl') opts.ttl = value;
  }
  return opts;
}
const codes = {
  SYNTAX: 2000,
  INVALID: 1004,
  NOT_FOUND: 4001,
  CONFLICT: 4000,
  QUERY: 3000,
  UNSUPPORTED: 1000,
  CLOSED: 1003,
  LIMIT: 1004,
};
export function httpHandler(db: Greptime, opt: ServerOptions) {
  let requests = 0,
    errors = 0;
  return async (req: IncomingMessage, res: ServerResponse) => {
    const start = performance.now(),
      elapsed = () => Math.floor(performance.now() - start);
    const controller = new AbortController();
    res.on('close', () => {
      if (!res.writableEnded) controller.abort();
    });
    requests++;
    const send = (code: number, body: unknown = '', type = 'application/json') => {
      if (res.destroyed) return;
      res.statusCode = code;
      if (code !== 204) res.setHeader('Content-Type', type);
      res.end(typeof body === 'string' || Buffer.isBuffer(body) ? body : json(body));
    };
    let prom = false;
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const path = url.pathname,
        p = url.searchParams,
        post = req.method === 'POST';
      prom = path.startsWith('/v1/prometheus/api/v1/');
      if (!post && req.method !== 'GET') return send(405, { error: 'Expected GET or POST' });
      if (path === '/health') return send(200, {});
      if (!authorized(req, url, opt.auth)) {
        res.setHeader('WWW-Authenticate', 'Basic realm="greptime"');
        return send(401, { error: 'Authentication required' });
      }
      if (path === '/status')
        return send(200, { version: '1.3.3', hostname: hostname(), implementation: 'greptime-db' });
      if (path === '/metrics')
        return send(
          200,
          '# TYPE greptime_http_requests_total counter\ngreptime_http_requests_total ' +
            requests +
            '\n# TYPE greptime_http_errors_total counter\ngreptime_http_errors_total ' +
            errors +
            '\n',
          'text/plain; version=0.0.4',
        );
      if (path === '/v1/influxdb/ping') return send(204);
      if (path === '/v1/influxdb/health') return send(200);
      const timeout = header(req, 'x-greptime-timeout');
      const signal = timeout
        ? AbortSignal.any([controller.signal, AbortSignal.timeout(parseStep(timeout))])
        : controller.signal;
      const type = header(req, 'content-type')?.toLowerCase() ?? '';
      const max = opt.maxBodyBytes ?? 64 * 1024 * 1024;
      if (Number(header(req, 'content-length')) > max) {
        req.resume();
        return send(413, { error: 'Request too large' });
      }
      const body = post ? await read(req, max) : Buffer.alloc(0);
      if (post && (path === '/v1/sql' || path === '/v1/promql' || prom)) {
        if (body.length && !type.startsWith('application/x-www-form-urlencoded'))
          return send(415, { error: 'Expected form-encoded parameters' });
        for (const [key, value] of new URLSearchParams(body.toString())) p.append(key, value);
      }
      const database =
        (path === '/v1/influxdb/api/v2/write' && p.get('bucket')) ||
        p.get('db') ||
        header(req, 'x-greptime-db-name') ||
        'public';
      await using s = db.connect(database);
      function result(sets: QueryResult[]) {
        const ms = elapsed();
        const out = serializeResults(sets, p, ms);
        res.setHeader('X-Greptime-Format', out.format);
        res.setHeader('X-Greptime-Execution-Time', ms);
        send(200, out.body, out.contentType);
      }
      if (path === '/v1/sql') return result(await s.run(required(p, 'sql'), [], { signal }));
      if (path === '/v1/promql')
        return result([await s.promqlRecords(required(p, 'query'), requestedRange(p, signal))]);
      if (prom) return send(200, await prometheus(s, path.slice('/v1/prometheus/api/v1/'.length), p, signal));
      if (!post) return send(404, { error: 'Unknown endpoint' });
      if (path === '/v1/influxdb/write' || path === '/v1/influxdb/api/v2/write') {
        await s.writeLines(body.toString(), {
          ...hints(req, signal),
          precision: (p.get('precision') ?? 'ns') as Precision,
        });
        return send(204);
      }
      if (path === '/v1/prometheus/write') {
        const v2 = type.includes('io.prometheus.write.v2.request');
        const written = await remoteWrite(s, body, v2, signal);
        if (v2) {
          res.setHeader('X-Prometheus-Remote-Write-Samples-Written', written.samples);
          res.setHeader('X-Prometheus-Remote-Write-Histograms-Written', 0);
          res.setHeader('X-Prometheus-Remote-Write-Exemplars-Written', written.exemplars);
        }
        return send(204);
      }
      if (path === '/v1/prometheus/read') {
        const data = await remoteRead(s, body, signal);
        res.setHeader('Content-Encoding', 'snappy');
        return send(200, data, 'application/x-protobuf');
      }
      const telemetry = await ingestHttp(s, path, p, body, type, req.headers, signal);
      if (telemetry !== undefined) {
        if (typeof telemetry === 'number')
          return result([{ rows: [], columns: [], affectedRows: telemetry }]);
        return send(telemetry.status, telemetry.body, telemetry.type);
      }
      send(404, { error: 'Unknown endpoint' });
    } catch (e) {
      errors++;
      const error = e instanceof Error ? e.message : String(e);
      const code = e instanceof GreptimeError ? codes[e.code] : 1004;
      const status =
        e instanceof GreptimeError && e.code === 'LIMIT'
          ? 413
          : e instanceof Error && e.name === 'TimeoutError'
            ? 408
            : 400;
      res.setHeader('X-Greptime-Err-Code', code);
      send(
        status,
        prom
          ? { status: 'error', errorType: 'bad_data', error }
          : { error, code, execution_time_ms: elapsed() },
      );
    }
  };
}
