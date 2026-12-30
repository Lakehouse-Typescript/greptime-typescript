import { fail, GreptimeError } from './sql.js';
import { staleSample, type SampleMetadata } from './storage.js';
import { floorDiv, small, timeType, units, type Row, type Table, type Value } from './types.js';
import type { Scope } from './query.js';

export type Precision = 'ns' | 'n' | 'us' | 'u' | 'µ' | 'µs' | 'ms' | 's' | 'm' | 'h';
export interface WriteOptions {
  precision?: Precision;
  signal?: AbortSignal;
  mergeMode?: 'last_non_null' | 'last_row';
  appendMode?: boolean;
  ttl?: string;
}
// A previous flat OTLP schema stored large integer attributes as JSON scalars.
// Continue appending to those columns while choosing Int64 for new tables.
export const legacyJson = Symbol('legacyJson');
export interface Point {
  table: string;
  order?: string[];
  time?: { name: string; type: string; first?: boolean };
  tags: Record<string, string | null>;
  fields: Record<string, { type: string; value: Value }>;
  ns: bigint;
}
// A remote-write series may contain only exemplars. Give it a normal metric schema
// without inserting a synthetic sample into the SQL or PromQL timeline.
export const schemaOnly = Symbol('schemaOnly');
export type IngestPoint = Omit<Point, 'ns'> & SampleMetadata & { ns: bigint | typeof schemaOnly };
const scales: Record<Precision, bigint> = {
  ns: 1n,
  n: 1n,
  us: 1000n,
  u: 1000n,
  µ: 1000n,
  µs: 1000n,
  ms: 1000000n,
  s: 1000000000n,
  m: 60000000000n,
  h: 3600000000000n,
};
export function scale(precision: string) {
  if (!Object.hasOwn(scales, precision)) fail('INVALID', 'Unknown precision ' + precision);
  return scales[precision as Precision];
}
function field(raw: string) {
  if (/^"(?:[^"\\]|\\.)*"$/.test(raw))
    return { type: 'String', value: raw.slice(1, -1).replace(/\\(["\\])/g, '$1') };
  if (/^(?:t|true|f|false)$/i.test(raw)) return { type: 'Boolean', value: /^t/i.test(raw) };
  if (/^-?\d+i$/.test(raw) || /^\d+u$/.test(raw))
    return { type: raw.endsWith('u') ? 'UInt64' : 'Int64', value: small(BigInt(raw.slice(0, -1))) };
  if (/^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/.test(raw) && Number.isFinite(Number(raw)))
    return { type: 'Float64', value: Number(raw) };
  fail('INVALID', 'Invalid field value ' + raw);
}
function line(text: string, multiplier: bigint, now: number): Point {
  let i = 0;
  function read(stops: string, quoted = false) {
    const start = i;
    let inside = false;
    while (i < text.length) {
      const ch = text[i];
      if (ch === '\\') {
        i += 2;
        continue;
      }
      if (quoted && ch === '"') inside = !inside;
      if (!inside && stops.includes(ch)) break;
      i++;
    }
    if (inside || i > text.length || i === start) fail('INVALID', 'Malformed line at column ' + (start + 1));
    const raw = text.slice(start, i);
    return quoted ? raw : raw.replace(/\\([ ,=\\])/g, '$1');
  }
  function space() {
    if (text[i] !== ' ') fail('INVALID', 'Expected a space before fields or timestamp');
    while (text[i] === ' ') i++;
  }
  function key() {
    const name = read('=, ');
    if (text[i++] !== '=') fail('INVALID', 'Expected = after ' + name);
    if (Object.hasOwn(tags, name) || Object.hasOwn(fields, name)) fail('INVALID', 'Duplicate key ' + name);
    return name;
  }
  const table = read(', '),
    tags: Point['tags'] = Object.create(null),
    fields: Point['fields'] = Object.create(null);
  while (text[i] === ',') {
    i++;
    tags[key()] = read(', ');
  }
  space();
  while (true) {
    fields[key()] = field(read(', ', true));
    if (text[i] !== ',') break;
    i++;
  }
  let ns = BigInt(now) * 1000000n;
  if (i < text.length) {
    space();
    const raw = text.slice(i);
    if (!/^-?\d+$/.test(raw)) fail('INVALID', 'Invalid timestamp');
    ns = BigInt(raw) * multiplier;
  }
  return { table, tags, fields, ns };
}
export function* lines(body: string, precision: Precision, now: number): Generator<Point> {
  const multiplier = scale(precision);
  let n = 0;
  for (const raw of body.split(/\r?\n/)) {
    n++;
    const text = raw.trim();
    if (!text || text.startsWith('#')) continue;
    try {
      yield line(text, multiplier, now);
    } catch (e) {
      throw new GreptimeError('INVALID', 'Line ' + n + ': ' + (e instanceof Error ? e.message : String(e)), {
        cause: e,
      });
    }
  }
}
export function ingest(
  scope: Scope,
  points: Iterable<IngestPoint>,
  options: WriteOptions = {},
  timestampType = 'TimestampNanosecond',
  timestampName = 'greptime_timestamp',
) {
  const { database, store, now, signal } = scope;
  store.requireSchema(database, true);
  const batches = new Map<
    string,
    {
      t: Table;
      rows: Row[];
      changed: boolean;
      rekey: boolean;
      columns: Map<string, string>;
      tags: Set<string>;
      unit?: bigint;
    }
  >();
  for (const point of points) {
    signal?.throwIfAborted();
    if (!point.table) fail('INVALID', 'Expected a table name');
    let batch = batches.get(point.table);
    if (!batch) {
      const path = { database, name: point.table },
        existing = store.lookup(path);
      const opts: Record<string, string> = {
        merge_mode: options.mergeMode ?? (options.appendMode ? 'last_row' : 'last_non_null'),
      };
      if (options.appendMode) opts.append_mode = 'true';
      if (options.ttl) opts.ttl = options.ttl;
      const t: Table = existing ?? {
        ...path,
        id: 0,
        time: point.time?.name ?? timestampName,
        columns: [],
        keys: [],
        options: opts,
      };
      if (t.view) fail('INVALID', 'Cannot ingest into a view');
      batch = {
        t,
        rows: [],
        changed: !existing,
        rekey: false,
        columns: new Map(t.columns.map(({ name, type }) => [name, type])),
        tags: new Set(t.keys),
      };
      batches.set(point.table, batch);
    }
    const { t, rows, columns, tags } = batch;
    const row: Row & SampleMetadata = Object.create(null);
    if (point[staleSample]) row[staleSample] = true;
    function add(name: string, type: string, value: Value, tag: boolean, allowJson = false) {
      if (!name || name === t.time || Object.hasOwn(row, name))
        fail('INVALID', 'Invalid or duplicate column ' + name);
      const column = columns.get(name);
      if (column) {
        if (tags.has(name) !== tag) fail('INVALID', 'Tag and field conflict for ' + name);
        if (
          column !== type &&
          !(allowJson && t.id && column === 'Json') &&
          !(/^(?:U?Int|Float|Decimal)/.test(type) && /^(?:U?Int|Float|Decimal)/.test(column))
        )
          fail('INVALID', 'Field type conflict for ' + name);
      } else {
        t.columns.push({ name, type, nullable: true });
        columns.set(name, type);
        if (tag) {
          t.keys.push(name);
          tags.add(name);
          if (t.id) batch!.rekey = true;
        }
        batch!.changed = true;
      }
      row[name] = value;
    }
    for (const [name, value] of Object.entries(point.tags)) add(name, 'String', value, true);
    for (const [name, f] of Object.entries(point.fields)) add(name, f.type, f.value, false, legacyJson in f);
    if (point.time && point.time.name !== t.time) fail('INVALID', 'Conflicting time index');
    if (!t.id && !rows.length && !t.columns.some((column) => column.name === t.time)) {
      const time = { name: t.time, type: point.time?.type ?? timestampType, nullable: false };
      if (point.time?.first) t.columns.unshift(time);
      else t.columns.push(time);
      if (point.order) {
        const order = new Map(point.order.map((k, i) => [k, i]));
        t.columns.sort((a, b) => (order.get(a.name) ?? Infinity) - (order.get(b.name) ?? Infinity));
      }
    }
    if (point.ns === schemaOnly) continue;
    batch.unit ??= units[timeType(t)];
    row[t.time] = small(floorDiv(point.ns, batch.unit));
    rows.push(row);
  }
  let count = 0;
  for (const { t, rows, changed, rekey } of batches.values()) {
    if (changed) store.save(t);
    if (rekey) store.rewrite(t, (row) => row);
    count += store.insert(t, rows, now, signal);
  }
  return count;
}
