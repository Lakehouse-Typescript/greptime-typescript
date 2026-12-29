import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import { fail, GreptimeError, parse, type Token } from './sql.js';
import {
  coerce,
  duration,
  floorDiv,
  tupleKey,
  ticks,
  timeType,
  units,
  type Column,
  type InputRow,
  type Row,
  type Table,
  type TableName,
  type Value,
} from './types.js';

export function scalar(tokens: Token[], type: string, now: number): Value {
  let i = 0;
  if (tokens[0]?.key === 'TIMESTAMP' || tokens[0]?.key === 'DATE') i++;
  const sign = tokens[i]?.key;
  if (sign === '-' || sign === '+') i++;
  const t = tokens[i];
  if (!t) fail('SYNTAX', 'Expected a value');
  if (
    ['CURRENT_TIMESTAMP', 'NOW'].includes(t.key) &&
    (tokens.length === 1 || (tokens.length === 3 && tokens[1].key === '(' && tokens[2].key === ')'))
  ) {
    return units[type] ? ticks(now, type) : coerce(type, new Date(now).toISOString());
  }
  if (tokens.length !== i + 1) fail('UNSUPPORTED', 'Expected a literal or current_timestamp()');
  if (t.kind === 'number') return coerce(type, (sign === '-' ? '-' : '') + t.value);
  if (sign === '-' || sign === '+') fail('SYNTAX', 'Expected a number');
  if (t.key === 'NULL') return null;
  if (t.kind === 'binary') return coerce(type, Buffer.from(t.value, 'hex'));
  if (t.kind === 'string' || t.kind === 'id' || t.key === 'TRUE' || t.key === 'FALSE')
    return coerce(type, t.value);
  fail('SYNTAX', 'Invalid literal ' + t.value);
}
export function defaultValue(c: Column, now: number) {
  return c.default === undefined ? null : scalar(parse(c.default)[0], c.type, now);
}
export function checkTable(t: Table) {
  const names = new Set(t.columns.map((c) => c.name));
  if (names.size !== t.columns.length) fail('INVALID', 'Duplicate column');
  if (t.view) return;
  if (!t.time) fail('SYNTAX', 'Missing time index constraint');
  if (!names.has(t.time)) fail('INVALID', 'Unknown time index ' + t.time);
  if (!units[timeType(t)]) fail('INVALID', 'TIME INDEX requires a timestamp column');
  if (new Set(t.keys).size !== t.keys.length) fail('INVALID', 'Duplicate primary key');
  if (t.keys.includes(t.time)) fail('INVALID', 'TIME INDEX is already part of the storage key');
  for (const k of t.keys) if (!names.has(k)) fail('INVALID', 'Unknown primary key ' + k);
  for (const c of t.columns) {
    if (c.name === t.time) c.nullable = false;
    if (c.default !== undefined && defaultValue(c, 0) === null && !c.nullable)
      fail('INVALID', 'NULL default for ' + c.name);
  }
  const { merge_mode, append_mode, ttl } = t.options;
  if (merge_mode !== undefined && !['last_non_null', 'last_row'].includes(merge_mode))
    fail('INVALID', 'Invalid merge_mode');
  if (append_mode !== undefined && !['true', 'false'].includes(append_mode))
    fail('INVALID', 'Invalid append_mode');
  if (append_mode === 'true' && merge_mode === 'last_non_null')
    fail('INVALID', 'append_mode requires last_row');
  if (ttl !== undefined && !['forever', 'instant'].includes(ttl)) duration(ttl);
}
function key(t: Table, row: InputRow) {
  return tupleKey(t.keys.map((k) => row[k] ?? null));
}
export interface SchemaInfo {
  name: string;
  ttl: string | null;
}
// V8 canonicalizes NaN on disk. Keep Prometheus staleness separate from the float
// so SQL sees a NaN and remote reads can restore the original marker.
export const staleSample = Symbol('prometheus.stale');
export interface SampleMetadata {
  [staleSample]?: true;
}
function pack(row: Row, stale?: true) {
  return serialize(stale && Number.isNaN(row.greptime_value) ? [row, 'stale'] : row);
}
function unpack(bytes: Uint8Array): Row & SampleMetadata {
  const data: Row | [Row, 'stale'] = deserialize(bytes);
  if (!Array.isArray(data)) return data;
  return Object.assign(data[0], { [staleSample]: true as const });
}
export interface StoredRow {
  id: number;
  row: Row & SampleMetadata;
}
export class Storage {
  readonly db: DatabaseSync;
  private tail = Promise.resolve();
  private closing?: Promise<void>;
  constructor(
    path: string | undefined,
    readonly clock: () => number,
  ) {
    if (path && path !== ':memory:') mkdirSync(path, { recursive: true });
    this.db = new DatabaseSync(path && path !== ':memory:' ? join(path, 'greptime.sqlite') : ':memory:');
    try {
      this.db.exec('PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=2000;');
      const version = this.db.prepare('PRAGMA user_version').get()!.user_version;
      if (version !== 0 && version !== 1) fail('UNSUPPORTED', 'Unsupported storage version ' + version);
      this.db.exec(
        'BEGIN IMMEDIATE;' +
          'CREATE TABLE IF NOT EXISTS namespaces(name TEXT PRIMARY KEY, ttl TEXT);' +
          "INSERT OR IGNORE INTO namespaces(name) VALUES ('public'),('greptime_private'),('information_schema');" +
          'CREATE TABLE IF NOT EXISTS relations(id INTEGER PRIMARY KEY AUTOINCREMENT, namespace TEXT REFERENCES namespaces ON DELETE CASCADE, name TEXT, spec TEXT NOT NULL, UNIQUE(namespace,name));' +
          'CREATE TABLE IF NOT EXISTS points(id INTEGER PRIMARY KEY, rel INTEGER REFERENCES relations ON DELETE CASCADE, series TEXT, ts INTEGER NOT NULL, data BLOB NOT NULL, UNIQUE(rel,series,ts));' +
          'CREATE TABLE IF NOT EXISTS exemplars(rel INTEGER REFERENCES relations ON DELETE CASCADE, ts INTEGER, series TEXT, labels TEXT, value TEXT, PRIMARY KEY(rel,ts,series,labels,value)) WITHOUT ROWID;' +
          'CREATE INDEX IF NOT EXISTS timeline ON points(rel,ts); PRAGMA user_version=1;COMMIT;',
      );
    } catch (e) {
      this.db.close();
      throw e;
    }
  }
  // Keep an async plan and its scans on the same SQLite snapshot.
  run<T>(write: boolean, fn: (now: number) => Promise<T> | T, signal?: AbortSignal): Promise<T> {
    if (this.closing) return Promise.reject(new GreptimeError('CLOSED', 'Database is closed'));
    const result = this.tail.then(async () => {
      signal?.throwIfAborted();
      this.db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN');
      try {
        const value = await fn(this.clock());
        signal?.throwIfAborted();
        this.db.exec('COMMIT');
        return value;
      } catch (e) {
        this.db.exec('ROLLBACK');
        throw e;
      }
    });
    this.tail = result.then(
      () => {},
      () => {},
    );
    return result;
  }
  close() {
    return (this.closing ??= this.tail.then(() => this.db.close()));
  }
  schemas(): SchemaInfo[] {
    return this.db
      .prepare('SELECT * FROM namespaces ORDER BY name')
      .all()
      .map((x) => ({ name: String(x.name), ttl: x.ttl as string | null }));
  }
  requireSchema(name: string, mutable = false) {
    if (mutable && ['information_schema', 'greptime_private'].includes(name))
      fail('INVALID', 'Reserved schema ' + name);
    const schema = this.schemas().find((s) => s.name === name);
    if (!schema) fail('NOT_FOUND', 'Database not found: ' + name);
    return schema;
  }
  tables(): Table[] {
    return this.db
      .prepare('SELECT id,spec FROM relations ORDER BY name')
      .all()
      .map((r) => ({ ...JSON.parse(String(r.spec)), id: r.id }));
  }
  lookup({ database, name }: TableName): Table | undefined {
    const r = this.db
      .prepare('SELECT id,spec FROM relations WHERE namespace=? AND name=?')
      .get(database, name);
    return r ? { ...JSON.parse(String(r.spec)), id: r.id } : undefined;
  }
  table(path: TableName): Table {
    return this.lookup(path) ?? fail('NOT_FOUND', 'Table not found: ' + path.database + '.' + path.name);
  }
  save(t: Table) {
    this.requireSchema(t.database, true);
    checkTable(t);
    const spec = JSON.stringify(t);
    if (t.id) this.db.prepare('UPDATE relations SET name=?,spec=? WHERE id=?').run(t.name, spec, t.id);
    else
      t.id = Number(
        this.db
          .prepare('INSERT INTO relations(namespace,name,spec) VALUES(?,?,?)')
          .run(t.database, t.name, spec).lastInsertRowid,
      );
  }
  cutoff(t: Table, now: number, type?: string) {
    const ttl = t.options.ttl ?? this.requireSchema(t.database).ttl;
    if (!ttl || ttl === 'forever') return -(1n << 63n);
    const boundary = BigInt(now) * 1000000n - (ttl === 'instant' ? 0n : duration(ttl));
    // Round toward the first representable instant inside the retention window.
    const limit = -floorDiv(-boundary, units[type ?? timeType(t)]);
    return limit < -(1n << 63n) ? -(1n << 63n) : limit;
  }
  *scan(
    t: Table,
    now: number,
    bounds: { from?: bigint; to?: bigint; series?: string } = {},
  ): Generator<StoredRow> {
    const cutoff = this.cutoff(t, now);
    const from = bounds.from !== undefined && bounds.from > cutoff ? bounds.from : cutoff;
    const max = (1n << 63n) - 1n;
    const to = bounds.to !== undefined && bounds.to < max ? bounds.to : max;
    if (from > to) return;
    const sql =
      'SELECT id,data FROM points WHERE rel=? AND ts BETWEEN ? AND ?' +
      (bounds.series === undefined ? '' : ' AND series=?') +
      ' ORDER BY ts,id';
    const stmt = this.db.prepare(sql);
    for (const x of stmt.iterate(t.id, from, to, ...(bounds.series !== undefined ? [bounds.series] : []))) {
      yield { id: Number(x.id), row: unpack(x.data as Uint8Array) };
    }
  }
  compact(t: Table, now: number) {
    this.db
      .prepare('DELETE FROM exemplars WHERE rel=? AND ts<?')
      .run(t.id, this.cutoff(t, now, 'TimestampMillisecond'));
    return Number(
      this.db.prepare('DELETE FROM points WHERE rel=? AND ts<?').run(t.id, this.cutoff(t, now)).changes,
    );
  }
  insert(t: Table, rows: Iterable<InputRow & SampleMetadata>, now: number, signal?: AbortSignal) {
    if (t.view) fail('INVALID', 'Expected a base table');
    const names = new Set(t.columns.map((c) => c.name));
    const defaults = t.columns.map((c) => defaultValue(c, now));
    const replace = this.db.prepare(
      'INSERT INTO points(rel,series,ts,data) VALUES(?,?,?,?) ON CONFLICT(rel,series,ts) DO UPDATE SET data=excluded.data',
    );
    const read =
      t.options.merge_mode === 'last_non_null'
        ? this.db.prepare('SELECT data FROM points WHERE rel=? AND series=? AND ts=?')
        : null;
    let count = 0;
    for (const input of rows) {
      signal?.throwIfAborted();
      for (const k of Object.keys(input)) if (!names.has(k)) fail('INVALID', 'Unknown column ' + k);
      const row: Row = Object.create(null);
      for (const [i, c] of t.columns.entries()) {
        const v = Object.hasOwn(input, c.name) ? input[c.name] : undefined;
        const value = v === undefined ? defaults[i] : coerce(c.type, v);
        if (value === null && !c.nullable) fail('INVALID', 'Column ' + c.name + ' requires a value');
        row[c.name] = value;
      }
      const series = t.options.append_mode === 'true' ? null : key(t, row);
      const ts = row[t.time] as number | bigint;
      let stale = input[staleSample];
      const prior = read?.get(t.id, series, ts);
      if (prior) {
        const old = unpack(prior.data as Uint8Array);
        if (row.greptime_value === null) stale = old[staleSample];
        for (const c of t.columns) if (row[c.name] === null) row[c.name] = old[c.name] ?? null;
      }
      replace.run(t.id, series, ts, pack(row, stale));
      count++;
    }
    return count;
  }
  remove(t: Table, rows: Row[]) {
    if (t.options.append_mode === 'true') fail('INVALID', 'DELETE is unavailable for append tables');
    const stmt = this.db.prepare('DELETE FROM points WHERE rel=? AND series=? AND ts=?');
    let count = 0;
    for (const row of rows)
      count += Number(stmt.run(t.id, key(t, row), row[t.time] as number | bigint).changes);
    return count;
  }
  rewrite(t: Table, transform: (r: Row) => Row) {
    const update = this.db.prepare('UPDATE points SET data=?,series=? WHERE id=?');
    // Schema changes apply to retained and expired rows, including a newly added tag.
    for (const r of this.db.prepare('SELECT id,data FROM points WHERE rel=? ORDER BY id').iterate(t.id)) {
      const old = unpack(r.data as Uint8Array);
      const row = transform(old);
      update.run(pack(row, old[staleSample]), t.options.append_mode === 'true' ? null : key(t, row), r.id);
    }
  }
}
export function tableKey(t: Table, terms: Map<string, unknown>): string | undefined {
  if (!t.keys.length || t.options.append_mode === 'true' || !t.keys.every((k) => terms.has(k))) return;
  return tupleKey(t.keys.map((k) => terms.get(k)));
}
