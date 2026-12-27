import type { IncomingHttpHeaders } from 'node:http';
import {
  decodeOtlpMetricsRequestJson,
  decodeOtlpMetricsRequestProtobuf,
  translateOtlpMetrics,
} from 'prometheus-ts/otlp';
import type { Session } from './database.js';
import type { Point } from './ingest.js';
import { fail } from './sql.js';
import { json, parseJson, type Value } from './types.js';
import { otlp } from './otlp.js';
import { required } from './prom-http.js';

function object(x: unknown): Record<string, unknown> {
  if (!x || typeof x !== 'object' || Array.isArray(x)) fail('INVALID', 'Expected a JSON object');
  return x as Record<string, unknown>;
}
function array(x: unknown): unknown[] {
  if (!Array.isArray(x)) fail('INVALID', 'Expected an array');
  return x;
}
function string(x: unknown) {
  if (typeof x !== 'string') fail('INVALID', 'Expected a string');
  return x;
}
function tags(x: unknown) {
  return Object.fromEntries(Object.entries(object(x)).map(([k, v]) => [k, string(v)]));
}
function flatten(o: Record<string, unknown>, out: Point['fields'], prefix = '', level = 0) {
  if (level > 32) fail('LIMIT', 'Maximum JSON nesting depth exceeded');
  for (const [name, value] of Object.entries(o).sort(([a], [b]) => a.localeCompare(b))) {
    if (value === null) continue;
    const key = prefix + name;
    if (typeof value === 'object' && !Array.isArray(value)) {
      flatten(object(value), out, key + '.', level + 1);
      continue;
    }
    if (Object.hasOwn(out, key)) fail('INVALID', 'Duplicate log field ' + key);
    const type =
      typeof value === 'string'
        ? 'String'
        : typeof value === 'boolean'
          ? 'Boolean'
          : typeof value === 'bigint'
            ? 'Int64'
            : typeof value === 'number'
              ? Number.isInteger(value)
                ? 'Int64'
                : 'Float64'
              : 'Json';
    out[key] = { type, value: value as Value };
  }
}
const time = { name: 'greptime_timestamp', type: 'TimestampNanosecond', first: true };
function parseLogs(body: string, type: string): unknown[] {
  if (type.startsWith('text/plain'))
    return body
      .trimEnd()
      .split(/\r?\n/)
      .map((message) => ({ message }));
  try {
    const value = parseJson(body);
    return Array.isArray(value) ? value : [value];
  } catch {
    return body
      .split(/\r?\n/)
      .filter((s) => s.trim())
      .map((line) => parseJson(line));
  }
}
export async function ingestHttp(
  s: Session,
  path: string,
  p: URLSearchParams,
  body: Buffer,
  type: string,
  headers: IncomingHttpHeaders,
  signal: AbortSignal,
) {
  if (path === '/v1/ingest') {
    const table = required(p, 'table'),
      pipeline = p.get('pipeline_name') ?? 'greptime_identity';
    if (pipeline !== 'greptime_identity') fail('UNSUPPORTED', 'Unknown pipeline ' + pipeline);
    const start = BigInt(Date.now()) * 1000000n;
    const points = parseLogs(body.toString(), type).map((entry, i) => {
      const fields: Point['fields'] = Object.create(null);
      flatten(object(entry), fields);
      return { table, ns: start + BigInt(i), time, tags: {}, fields };
    });
    return s.writePoints(points, { appendMode: true, signal });
  }
  if (path === '/v1/loki/api/v1/push') {
    const table = String(headers['x-greptime-log-table-name'] ?? 'loki_logs');
    const points: Point[] = [];
    for (const entry of array(object(JSON.parse(body.toString())).streams)) {
      const stream = object(entry);
      for (const value of array(stream.values)) {
        const [timestamp, line, meta] = array(value);
        points.push({
          table,
          ns: BigInt(string(timestamp)),
          time,
          tags: tags(stream.stream),
          fields: {
            line: { type: 'String', value: string(line) },
            structured_metadata: { type: 'Json', value: meta ? json(meta) : null },
          },
        });
      }
    }
    return s.writePoints(points, { appendMode: true, signal });
  }
  if (path === '/v1/opentsdb/api/put') {
    const data = JSON.parse(body.toString());
    const points: Point[] = (Array.isArray(data) ? data : [data]).map((item) => {
      const v = object(item),
        ts = BigInt(String(v.timestamp));
      return {
        table: string(v.metric),
        tags: tags(v.tags),
        time: { ...time, type: 'TimestampMillisecond', first: false },
        ns: ts * (ts < 10000000000n ? 1000000000n : 1000000n),
        fields: { greptime_value: { type: 'Float64', value: Number(v.value) } },
      };
    });
    const n = await s.writePoints(points, { signal });
    return p.has('summary') || p.has('details')
      ? { status: 200, body: { success: n, failed: 0 } }
      : { status: 204, body: '' };
  }
  if (path === '/v1/otlp/v1/logs' || path === '/v1/otlp/v1/traces') {
    if (!type.startsWith('application/x-protobuf')) fail('INVALID', 'Expected application/x-protobuf');
    const traces = path.endsWith('/traces');
    const table = String(
      traces
        ? (headers['x-greptime-trace-table-name'] ?? 'opentelemetry_traces')
        : (headers['x-greptime-log-table-name'] ?? 'opentelemetry_logs'),
    );
    const pipeline = headers['x-greptime-pipeline-name']?.toString();
    await s.writePoints(otlp(body, table, traces, pipeline), { appendMode: true, signal });
    return { status: 200, body: Buffer.alloc(0), type: 'application/x-protobuf' };
  }
  if (path === '/v1/otlp/v1/metrics') {
    const isJson = type.startsWith('application/json');
    const request = isJson ? decodeOtlpMetricsRequestJson(body) : decodeOtlpMetricsRequestProtobuf(body);
    const result = translateOtlpMetrics(request, {
      translationStrategy: 'UnderscoreEscapingWithoutSuffixes',
      promoteResourceAttributes: [],
      promoteAllResourceAttributes: true,
      ignoreResourceAttributes: [],
      keepIdentifyingResourceAttributes: true,
      convertHistogramsToNHCB: false,
      promoteScopeMetadata: false,
      labelNameUnderscoreSanitization: true,
      labelNamePreserveMultipleUnderscores: false,
    });
    if (result.rejectedDataPoints) fail('INVALID', result.warnings.join(', ') || 'Invalid metric points');
    await s.writeSamples(result.samples, signal);
    return isJson
      ? { status: 200, body: {} }
      : { status: 200, body: Buffer.alloc(0), type: 'application/x-protobuf' };
  }
}
