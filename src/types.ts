import { DataType as D, type TimeUnit, Vector } from 'datafusion-typescript';
import { vectorOf, vectorValues } from 'datafusion-typescript/arrow';
import { fail, type Parameter } from './sql.js';

export type Value =
  null | string | number | boolean | bigint | Uint8Array | readonly Value[] | { [key: string]: Value };
export type Row = Record<string, Value>;
export type InputRow = Readonly<Record<string, Parameter | undefined | object>>;
export interface ResultColumn {
  name: string;
  type: string;
  nullable: boolean;
}
export interface QueryResult<T = Row> {
  columns: ResultColumn[];
  rows: T[];
  affectedRows: number;
}
export interface QueryOptions {
  signal?: AbortSignal;
  maxRows?: number;
}
export interface Column extends ResultColumn {
  default?: string;
  comment?: string;
}
export interface Table {
  id: number;
  database: string;
  name: string;
  columns: Column[];
  time: string;
  keys: string[];
  options: Record<string, string>;
  view?: string;
}
export type TableName = Pick<Table, 'database' | 'name'>;
export const affected = (affectedRows = 0): QueryResult => ({ columns: [], rows: [], affectedRows });
export function records(names: string[], rows: Value[][]): QueryResult {
  return {
    columns: names.map((name) => ({ name, type: 'String', nullable: true })),
    rows: rows.map((row) => Object.fromEntries(names.map((k, i) => [k, row[i]]))),
    affectedRows: 0,
  };
}
export const units: Record<string, bigint> = {
  TimestampSecond: 1_000_000_000n,
  TimestampMillisecond: 1_000_000n,
  TimestampMicrosecond: 1_000n,
  TimestampNanosecond: 1n,
};
export const precision = (type: string) => 9 - Math.log10(Number(units[type]));
export const timeType = (table: Table) => table.columns.find((c) => c.name === table.time)!.type;
export function semantic(t: Table, c: Column) {
  return t.time === c.name ? 'TIMESTAMP' : t.keys.includes(c.name) ? 'TAG' : 'FIELD';
}
export function small(n: bigint): number | bigint {
  return Number.isSafeInteger(Number(n)) ? Number(n) : n;
}
export function floorDiv(n: bigint, d: bigint) {
  return n / d - (n % d < 0n ? 1n : 0n);
}
export function ticks(ms: number, type: string) {
  return small(floorDiv(BigInt(ms) * 1_000_000n, units[type]));
}
export function millis(n: number | bigint, type: string) {
  return Number(floorDiv(BigInt(n) * units[type], 1_000_000n));
}
const durationUnits: Record<string, bigint> = {
  ns: 1n,
  us: 1000n,
  µs: 1000n,
  ms: 1000000n,
  s: 1000000000n,
  m: 60000000000n,
  h: 3600000000000n,
  d: 86400000000000n,
  w: 604800000000000n,
  y: 31536000000000000n,
};
export function duration(text: string): bigint {
  const input = text
    .toLowerCase()
    .replace(/\s+/g, '')
    .replace(/(nanosecond|microsecond|millisecond|second|minute|hour|day|week|year)s?/g, (_, unit: string) =>
      unit === 'microsecond' ? 'us' : unit.length > 6 && unit.endsWith('second') ? unit[0] + 's' : unit[0],
    );
  let n = 0n;
  const pattern = /(\d+)(?:\.(\d{1,9}))?(ns|us|µs|ms|[smhdwy])/y;
  while (pattern.lastIndex < input.length) {
    const m = pattern.exec(input);
    if (!m) fail('INVALID', 'Invalid duration ' + text);
    const scale = durationUnits[m[3]];
    n += BigInt(m[1]) * scale + (BigInt((m[2] ?? '').padEnd(9, '0')) * scale) / 1000000000n;
  }
  if (n <= 0n) fail('INVALID', 'Expected a positive duration');
  return n;
}
const aliases: Record<string, string> = {
  TEXT: 'String',
  VARCHAR: 'String',
  CHAR: 'String',
  STRING: 'String',
  TINYTEXT: 'String',
  MEDIUMTEXT: 'String',
  LONGTEXT: 'String',
  TINYINT: 'Int8',
  SMALLINT: 'Int16',
  INT2: 'Int16',
  INT: 'Int32',
  INTEGER: 'Int32',
  INT4: 'Int32',
  BIGINT: 'Int64',
  INT8: 'Int64',
  FLOAT: 'Float32',
  REAL: 'Float32',
  FLOAT4: 'Float32',
  DOUBLE: 'Float64',
  FLOAT8: 'Float64',
  BOOL: 'Boolean',
  BOOLEAN: 'Boolean',
  BYTEA: 'Binary',
  BINARY: 'Binary',
  VARBINARY: 'Binary',
  DATE: 'Date',
  DATETIME: 'TimestampMicrosecond',
  JSON: 'Json',
  JSONB: 'Json',
  TIMESTAMP: 'TimestampMillisecond',
  TIMESTAMP_SEC: 'TimestampSecond',
  TIMESTAMP_S: 'TimestampSecond',
  TIMESTAMP_MS: 'TimestampMillisecond',
  TIMESTAMP_US: 'TimestampMicrosecond',
  TIMESTAMP_NS: 'TimestampNanosecond',
};
for (const type of [
  ...Object.keys(units),
  'Int16',
  'Int32',
  'Int64',
  'UInt8',
  'UInt16',
  'UInt32',
  'UInt64',
  'Float32',
  'Float64',
])
  aliases[type.toUpperCase()] = type;
export function nativeType(name: string, args: number[], unsigned: boolean): string {
  if (name === 'TIMESTAMP' && args.length === 1) {
    const type = Object.keys(units).find((type) => precision(type) === args[0]);
    if (!type) fail('SYNTAX', 'Timestamp precision must be 0, 3, 6 or 9');
    return type;
  }
  if (name === 'DECIMAL' || name === 'NUMERIC') {
    const [p = 38, s = 10] = args;
    if (args.length > 2 || ![p, s].every(Number.isInteger) || p < 1 || p > 38 || s < 0 || s > p)
      fail('INVALID', 'Invalid decimal type');
    return 'Decimal(' + p + ', ' + s + ')';
  }
  const type = aliases[name];
  if (!type || (args.length && !['String', 'Binary'].includes(type)))
    fail('UNSUPPORTED', 'Unknown type ' + name);
  if (unsigned && !type.startsWith('Int')) fail('INVALID', 'UNSIGNED requires an integer type');
  return unsigned ? 'U' + type : type;
}
export function sqlType(type: string): string {
  if (units[type]) return 'TIMESTAMP(' + precision(type) + ')';
  const names: Record<string, string> = {
    Int8: 'TINYINT',
    Int16: 'SMALLINT',
    Int32: 'INT',
    Int64: 'BIGINT',
    Float32: 'FLOAT',
    Float64: 'DOUBLE',
  };
  if (type.startsWith('UInt')) return names[type.slice(1)] + ' UNSIGNED';
  return names[type] ?? type.toUpperCase();
}
export function arrow(type: string): D {
  if (units[type]) return D.Timestamp(type.slice(9) as TimeUnit);
  if (type === 'String' || type === 'Json') return D.Utf8;
  if (type === 'Date') return D.Date32;
  if (type.startsWith('Decimal')) {
    const [p, s] = type.match(/\d+/g)!.map(Number);
    return D.Decimal128(p, s);
  }
  if (/^(?:U?Int(?:8|16|32|64)|Float(?:32|64)|Boolean|Binary|Null)$/.test(type)) return D[type as 'Int64'];
  fail('UNSUPPORTED', 'Unsupported column type ' + type);
}
export function typeName(d: D): string {
  if (d.kind === 'Timestamp') return 'Timestamp' + d.unit;
  if ('precision' in d) return 'Decimal(' + d.precision + ', ' + d.scale + ')';
  if (d.kind === 'Date32' || d.kind === 'Date64') return 'Date';
  if (d.kind.includes('Utf8')) return 'String';
  if (d.kind.includes('Binary')) return 'Binary';
  return d.kind;
}
export function vector(type: D, values: Value[]) {
  return type.kind === 'Timestamp'
    ? Vector.from(type, values as (number | bigint | null)[])
    : vectorOf(type, values);
}
export function values(v: Vector): Value[] {
  if (v.type.kind === 'Timestamp')
    return Array.from({ length: v.length }, (_, i) => v.get(i) as number | bigint | null);
  return vectorValues(v, { integers: 'bigint', dates: 'string' }).map((x) =>
    typeof x === 'bigint' ? small(x) : (x as Value),
  );
}
export function timestampText(n: number | bigint, type: string): string {
  return String(vectorValues(Vector.from(arrow(type), [n]), { dates: 'string' })[0]).replace('T', ' ');
}
export function parseJson(text: string): unknown {
  return JSON.parse(text, (_k, value: unknown, ctx?: { source: string }) =>
    typeof value === 'number' && !Number.isSafeInteger(value) && ctx && /^-?\d+$/.test(ctx.source)
      ? BigInt(ctx.source)
      : value,
  );
}
export function json(value: unknown) {
  return JSON.stringify(value, (_, v: unknown) =>
    typeof v === 'bigint' ? JSON.rawJSON(String(v)) : v instanceof Uint8Array ? Array.from(v) : v,
  );
}
// JSON normally folds NaN and both infinities into the same key as NULL.
export function tupleKey(values: unknown[]) {
  return json(values.map((v) => (typeof v === 'number' && !Number.isFinite(v) ? String(v) : v)));
}
export function coerce(type: string, v: unknown): Value {
  if (v === null || v === undefined) return null;
  if (type === 'String') return String(v);
  if (type === 'Json') return typeof v === 'string' ? json(parseJson(v)) : json(v);
  if (type === 'Binary')
    return v instanceof Uint8Array ? Uint8Array.from(v) : new TextEncoder().encode(String(v));
  if (type === 'Boolean') {
    if ([true, 1, 1n, '1', 'true', 'TRUE', 't'].includes(v as string)) return true;
    if ([false, 0, 0n, '0', 'false', 'FALSE', 'f'].includes(v as string)) return false;
    fail('INVALID', 'Invalid boolean ' + v);
  }
  if (type.startsWith('Float')) {
    if (typeof v === 'number' && !Number.isFinite(v)) return v;
    const n = type === 'Float32' ? Math.fround(Number(v)) : Number(v);
    if (!Number.isFinite(n) || String(v).trim() === '') fail('INVALID', 'Invalid ' + type + ' value ' + v);
    return n;
  }
  // Native OTLP IDs and timestamp ticks already have exact integer representations.
  if (type === 'Int64' || units[type]) {
    if (typeof v === 'bigint') {
      if (BigInt.asIntN(64, v) !== v) fail('INVALID', 'Value outside ' + type + ' range');
      return small(v);
    }
    if (typeof v === 'number') {
      if (!Number.isSafeInteger(v)) fail('INVALID', 'Use bigint or a string for exact integers');
      return v === 0 ? 0 : v;
    }
  }
  if ((units[type] && /^[+-]?\d+$/.test(String(v))) || /^U?Int/.test(type)) {
    if (typeof v === 'number' && !Number.isSafeInteger(v))
      fail('INVALID', 'Use bigint or a string for exact integers');
    if (!/^[+-]?\d+$/.test(String(v))) fail('INVALID', 'Invalid integer ' + v);
    const n = BigInt(String(v)),
      bits = BigInt(type.match(/\d+/)?.[0] ?? 64),
      neg = type.startsWith('U') ? 0n : 1n << (bits - 1n);
    if (n < -neg || n >= (1n << bits) - neg) fail('INVALID', 'Value outside ' + type + ' range');
    return small(n);
  }
  try {
    return values(vectorOf(arrow(type), [v]))[0];
  } catch (cause) {
    fail('INVALID', 'Invalid ' + type + ' value ' + String(v) + ' (' + String(cause) + ')');
  }
}
