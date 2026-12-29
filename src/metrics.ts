import {
  compareLabelSets,
  getLabel,
  labelsFingerprint,
  labelsToObject,
  matchesLabels,
  matchesLabelValue,
  normalizeLabels,
  type Exemplar,
  type FloatSample,
  type LabelMatcher,
  type Sample,
  type TimeSeries,
} from 'prometheus-ts/model';
import { parsePromQL, PromQLQueryEngine, type PromQLValue } from 'prometheus-ts/promql';
import type { Queryable, TimeRange } from 'prometheus-ts/storage';
import { Cursor, fail, find, render, split, type Token } from './sql.js';
import { duration, millis, timeType, type QueryResult, type Row, type Table } from './types.js';
import type { Scope } from './query.js';
import { ingest, schemaOnly, type IngestPoint } from './ingest.js';
import { staleSample } from './storage.js';

export interface InstantQuery {
  time?: number;
  lookbackMs?: number;
  signal?: AbortSignal;
}
export interface RangeQuery {
  start: number;
  end: number;
  step: number;
  lookbackMs?: number;
  signal?: AbortSignal;
}
export type PromQuery = InstantQuery | RangeQuery;
export function parseTime(v: string) {
  const n = /^-?\d+(\.\d+)?$/.test(v) ? Math.round(Number(v) * 1000) : Date.parse(v);
  if (!Number.isSafeInteger(n)) fail('INVALID', 'Invalid evaluation time ' + v);
  return n;
}
export function parseStep(v: string) {
  const n = /^\d+(\.\d+)?$/.test(v) ? Number(v) * 1000 : Number(duration(v)) / 1000000;
  if (!Number.isSafeInteger(n) || n <= 0) fail('INVALID', 'Expected a positive step in whole milliseconds');
  return n;
}
export function writeSamples(scope: Scope, samples: readonly Sample[], exemplars: readonly Exemplar[] = []) {
  const points: IngestPoint[] = samples.map((s) => {
    if (!('value' in s)) fail('UNSUPPORTED', 'Expected float samples');
    const { __name__: table, ...tags } = labelsToObject(s.labels);
    if (!table) fail('INVALID', 'Missing metric name');
    return {
      table,
      tags,
      order: ['greptime_timestamp', 'greptime_value', ...Object.keys(tags).sort()],
      [staleSample]: s.stale,
      fields: { greptime_value: { type: 'Float64', value: s.stale ? NaN : s.value } },
      ns: BigInt(s.timestamp) * 1000000n,
    };
  });
  if (exemplars.length) {
    const series = new Map<string, Set<string>>();
    for (const { seriesLabels } of exemplars) {
      scope.signal?.throwIfAborted();
      const table = getLabel(seriesLabels, '__name__') || fail('INVALID', 'Missing exemplar metric name');
      const tags = series.get(table) ?? new Set<string>();
      for (const { name } of seriesLabels) if (name !== '__name__') tags.add(name);
      series.set(table, tags);
    }
    for (const [table, tags] of series) {
      points.push({
        table,
        tags: Object.fromEntries([...tags].map((name) => [name, null])),
        order: ['greptime_timestamp', 'greptime_value', ...[...tags].sort()],
        fields: { greptime_value: { type: 'Float64', value: null } },
        ns: schemaOnly,
      });
    }
  }
  return ingest(scope, points, {}, 'TimestampMillisecond');
}
function lowerBound(samples: readonly Sample[], timestamp: number) {
  let low = 0,
    high = samples.length;
  while (low < high) {
    const mid = low + Math.floor((high - low) / 2);
    if (samples[mid].timestamp < timestamp) low = mid + 1;
    else high = mid;
  }
  return low;
}
function fields(t: Table, matchers: readonly LabelMatcher[]) {
  return t.columns.filter(
    (c) =>
      !t.keys.includes(c.name) &&
      /^(U?Int|Float|Decimal)/.test(c.type) &&
      matchers.every((m) => m.name !== '__field__' || matchesLabelValue(c.name, m)),
  );
}
export function metrics(scope: Scope, preferred?: string): Queryable {
  const cache = new Map<string, TimeSeries[]>();
  const tables = scope.store.tables().filter((t) => !t.view);
  function matching(matchers: readonly LabelMatcher[]) {
    const db = matchers.find((m) => m.name === '__database__' || m.name === '__schema__');
    if (db && db.operator !== '=') fail('INVALID', 'Use an exact database matcher');
    const database = db?.value ?? scope.database;
    const labels = matchers.filter((m) => !['__field__', '__database__', '__schema__'].includes(m.name));
    const result: TimeSeries[] = [];
    for (const t of tables) {
      if (
        t.database !== database ||
        labels.some((m) => m.name === '__name__' && !matchesLabelValue(t.name, m))
      )
        continue;
      const available = fields(t, matchers);
      const col = available.find((c) => c.name === preferred) ?? available[0];
      if (!col) continue;
      const id = t.id + ':' + col.name;
      if (!cache.has(id)) {
        const groups = new Map<string, { labels: FloatSample['labels']; samples: FloatSample[] }>();
        for (const { row } of scope.store.scan(t, scope.now)) {
          scope.signal?.throwIfAborted();
          if (row[col.name] == null) continue;
          const tags = t.keys
            .filter((k) => row[k] != null && row[k] !== '')
            .map((name) => ({ name, value: String(row[name]) }));
          const series = normalizeLabels([{ name: '__name__', value: t.name }, ...tags]);
          const key = labelsFingerprint(series);
          const group = groups.get(key) ?? { labels: series, samples: [] };
          const timestamp = millis(row[t.time] as number | bigint, timeType(t));
          if (group.samples.at(-1)?.timestamp === timestamp) group.samples.pop();
          const stale = col.name === 'greptime_value' && row[staleSample];
          group.samples.push({
            labels: group.labels,
            timestamp,
            value: Number(row[col.name]),
            ...(stale ? { stale: true } : {}),
          });
          groups.set(key, group);
        }
        cache.set(id, [...groups.values()]);
      }
      for (const group of cache.get(id)!) if (matchesLabels(group.labels, labels)) result.push(group);
    }
    return result.sort((a, b) => compareLabelSets(a.labels, b.labels));
  }
  function selectSeries(matchers: readonly LabelMatcher[], range?: TimeRange) {
    const all = matching(matchers);
    if (!range) return all;
    return all.flatMap(({ labels, samples }) => {
      const values = samples.slice(lowerBound(samples, range.start), lowerBound(samples, range.end + 1));
      return values.length ? [{ labels, samples: values }] : [];
    });
  }
  return {
    selectSeries,
    selectRange: selectSeries,
    selectInstant(matchers, ts, lookback) {
      const samples: Sample[] = [];
      for (const group of matching(matchers)) {
        const sample = group.samples[lowerBound(group.samples, ts + 1) - 1];
        if (sample && !sample.stale && sample.timestamp > ts - lookback) samples.push(sample);
      }
      return samples;
    },
    labelNames(matchers = []) {
      return [...new Set(matching(matchers).flatMap((g) => g.labels.map((l) => l.name)))].sort();
    },
    labelValues(name, matchers = []) {
      return [...new Set(matching(matchers).flatMap((g) => getLabel(g.labels, name) ?? []))].sort();
    },
  };
}
export async function evaluate(
  scope: Scope,
  query: string,
  req: PromQuery,
  preferred?: string,
): Promise<PromQLValue> {
  const engine = new PromQLQueryEngine(metrics(scope, preferred), { maxSamplesPerQuery: 5_000_000 });
  const options = { signal: scope.signal, lookbackDeltaMs: req.lookbackMs };
  if ('start' in req) {
    if (![req.start, req.end, req.step].every(Number.isSafeInteger) || req.step <= 0 || req.start > req.end)
      fail('INVALID', 'Invalid evaluation range');
    if ((req.end - req.start) / req.step > 11000) fail('LIMIT', 'Maximum of 11001 evaluation points');
    const result = await engine.query({
      kind: 'range',
      query,
      startMs: req.start,
      endMs: req.end,
      stepMs: req.step,
      options,
    });
    return { kind: 'matrix', series: result.series };
  }
  return engine.query({ kind: 'instant', query, timestampMs: req.time ?? scope.now, options });
}
// Greptime renders float values as strings in the Prometheus JSON API.
function promFloat(n: number) {
  if (Number.isNaN(n)) return 'NaN';
  if (!Number.isFinite(n)) return n > 0 ? 'inf' : '-inf';
  if (Object.is(n, -0)) return '-0.0';
  const magnitude = Math.abs(n);
  if (magnitude >= 1e16 || (magnitude > 0 && magnitude < 1e-5)) return n.toExponential().replace('e+', 'e');
  return Number.isInteger(n) ? n.toFixed(1) : String(n);
}
export function promJson(value: PromQLValue, time: number) {
  const pair = (s: Sample, stamp = s.timestamp) => [stamp / 1000, promFloat('value' in s ? s.value : NaN)];
  const result =
    value.kind === 'vector'
      ? value.samples.map((s) => ({ metric: labelsToObject(s.labels), value: pair(s, time) }))
      : value.kind === 'matrix'
        ? value.series.map((g) => ({
            metric: labelsToObject(g.labels),
            values: g.samples.map((s) => pair(s)),
          }))
        : [time / 1000, typeof value.value === 'string' ? value.value : promFloat(value.value)];
  return { status: 'success', data: { resultType: value.kind, result } };
}
export function selector(query: string) {
  const expr = parsePromQL(query);
  if (expr.kind !== 'selector') fail('INVALID', 'Expected a metric selector');
  return expr.matchers;
}
export async function promRecords(
  scope: Scope,
  query: string,
  req: RangeQuery,
  alias?: string,
): Promise<QueryResult> {
  const expr = parsePromQL(query);
  const table =
    expr.kind === 'selector'
      ? scope.store.lookup({
          name: expr.name ?? '',
          database: expr.matchers.find((m) => m.name === '__database__')?.value ?? scope.database,
        })
      : undefined;
  const selected = table && expr.kind === 'selector' ? fields(table, expr.matchers) : [];
  if (alias && selected.length > 1) fail('INVALID', 'An alias needs a single field');
  const time = table?.time ?? 'greptime_timestamp';
  const tags = new Set(table?.keys ?? []);
  const columns = selected.length
    ? selected.map((c) => ({ name: alias ?? c.name, type: c.type, nullable: true }))
    : [{ name: alias ?? 'greptime_value', type: 'Float64', nullable: true }];
  const rows = new Map<string, Row>();
  for (const col of columns) {
    const result = await evaluate(scope, query, req, col.name);
    if (result.kind !== 'matrix') fail('QUERY', 'Expected a range result');
    for (const group of result.series) {
      const { __name__, ...labels } = labelsToObject(group.labels);
      for (const tag of Object.keys(labels)) tags.add(tag);
      for (const s of group.samples) {
        const k = labelsFingerprint(group.labels) + ':' + s.timestamp;
        const row = rows.get(k) ?? { ...labels, [time]: s.timestamp };
        row[col.name] = 'value' in s ? s.value : null;
        rows.set(k, row);
      }
    }
  }
  const fieldsOut = [
    { name: time, type: 'TimestampMillisecond', nullable: false },
    ...[...tags].map((name) => ({ name, type: 'String', nullable: true })),
    ...columns,
  ];
  const ordered = table
    ? table.columns
        .map((c) =>
          fieldsOut.find((x) => x.name === (alias && selected[0]?.name === c.name ? alias : c.name)),
        )
        .filter((x) => x !== undefined)
    : fieldsOut;
  return {
    columns: ordered,
    rows: [...rows.values()].map((row) =>
      Object.fromEntries(ordered.map((c) => [c.name, row[c.name] ?? null])),
    ),
    affectedRows: 0,
  };
}
export async function tql(scope: Scope, tokens: Token[]) {
  const c = new Cursor(tokens);
  c.expect('TQL');
  if (!c.eat('EVALUATE')) c.expect('EVAL');
  const args = split(c.group()).map((part) =>
    part.length === 1 ? part[0].value : render(part).replaceAll(' ', ''),
  );
  if (args.length < 3 || args.length > 4) fail('SYNTAX', 'TQL EVAL needs start, end and step');
  const expr = c.rest(),
    end = find(expr, ['AS']);
  const alias = new Cursor(expr.slice(end));
  const name = alias.eat('AS') ? alias.name() : undefined;
  alias.finish();
  const query = expr
    .slice(0, end)
    .map((t, i) =>
      t.kind === 'id' || t.kind === 'string'
        ? JSON.stringify(t.value)
        : (t.kind === 'word' && expr[i - 1]?.kind === 'word' ? ' ' : '') + t.value,
    )
    .join('');
  return promRecords(
    scope,
    query,
    {
      start: parseTime(args[0]),
      end: parseTime(args[1]),
      step: parseStep(args[2]),
      lookbackMs: args[3] ? parseStep(args[3]) : undefined,
    },
    name,
  );
}
