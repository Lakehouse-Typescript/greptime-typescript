import {
  compareLabelSets,
  createExemplar,
  getLabel,
  matchesLabels,
  matchesLabelValue,
  normalizeLabels,
  type Exemplar,
  type Label,
  type LabelMatcher,
  type Sample,
} from 'prometheus-ts/model';
import { parsePromQL, validatePromQLExpression, type Expression } from 'prometheus-ts/promql';
import { setImmediate as yieldToLoop } from 'node:timers/promises';
import type { Scope } from './query.js';
import type { Table } from './types.js';
import { writeSamples } from './metrics.js';
import { fail } from './sql.js';

export interface MetricBatch {
  samples: readonly Sample[];
  exemplars?: readonly Exemplar[];
}
export interface ExemplarQuery {
  /** Inclusive Unix milliseconds. */
  start?: number;
  /** Inclusive Unix milliseconds. Defaults to the database clock. */
  end?: number;
  signal?: AbortSignal;
}

// Keep samples and their exemplars in a single SQLite transaction. An exemplar's
// own timestamp can precede the sample, and several traces can share a millisecond.
export function writeMetrics(scope: Scope, batch: MetricBatch) {
  const exemplars = batch.exemplars?.map(createExemplar) ?? [];
  const samples = writeSamples(scope, batch.samples, exemplars);
  if (!exemplars.length) return { samples, exemplars: 0 };
  const ids = new Map<string, number>();
  const insert = scope.store.db.prepare(
    'INSERT INTO exemplars(rel,ts,series,labels,value) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING',
  );
  for (const { seriesLabels, labels, value, timestamp } of exemplars) {
    scope.signal?.throwIfAborted();
    const name = getLabel(seriesLabels, '__name__')!;
    let id = ids.get(name);
    if (id === undefined) {
      id = scope.store.table({ database: scope.database, name }).id;
      ids.set(name, id);
    }
    // The relation owns the metric name, including across ALTER TABLE RENAME.
    const tags = seriesLabels.filter((l) => l.name !== '__name__' && l.value !== '');
    insert.run(
      id,
      timestamp,
      JSON.stringify(tags),
      JSON.stringify(labels),
      Object.is(value, -0) ? '-0' : String(value),
    );
  }
  // A replay acknowledges all valid inputs, even when the primary key already exists.
  return { samples, exemplars: exemplars.length };
}

type Matchers = readonly LabelMatcher[];

// Prometheus queries the union of the selectors in the expression. A rate or
// aggregation shapes the dashboard's line, not the values of its trace markers.
function selectors(query: string) {
  const root = parsePromQL(query);
  validatePromQLExpression(root);
  const result: Matchers[] = [];
  const pending: Expression[] = [root];
  while (pending.length) {
    const expr = pending.pop()!;
    switch (expr.kind) {
      case 'selector':
        result.push(expr.matchers);
        break;
      case 'binary':
        pending.push(expr.left, expr.right);
        break;
      case 'aggregate':
        if (expr.parameter) pending.push(expr.parameter);
        pending.push(expr.expression);
        break;
      case 'subquery':
      case 'unary':
        pending.push(expr.expression);
        break;
      case 'call':
        pending.push(...expr.arguments);
        break;
    }
  }
  return result;
}

function plan(scope: Scope, filters: Matchers[]) {
  const selected = new Map<number, { table: Table; alternatives: Matchers[] }>();
  let tables: Table[] | undefined;
  for (const matchers of filters) {
    const namespaces = matchers.filter((m) => m.name === '__database__' || m.name === '__schema__');
    if (namespaces.some((m) => m.operator !== '=')) fail('INVALID', 'Use an exact database matcher');
    const database = namespaces[0]?.value ?? scope.database;
    if (namespaces.some((m) => m.value !== database)) continue;
    const names = matchers.filter((m) => m.name === '__name__');
    const exact = names.find((m) => m.operator === '=');
    const candidates = exact
      ? [scope.store.lookup({ database, name: exact.value })]
      : (tables ??= scope.store.tables());
    const tags = matchers.filter(
      (m) => !['__database__', '__schema__', '__field__', '__name__'].includes(m.name),
    );
    if (matchers.some((m) => m.name === '__field__' && !matchesLabelValue('greptime_value', m))) continue;
    for (const table of candidates) {
      if (
        !table ||
        table.view ||
        table.database !== database ||
        !names.every((m) => matchesLabelValue(table.name, m))
      )
        continue;
      const item = selected.get(table.id) ?? { table, alternatives: [] };
      item.alternatives.push(tags);
      selected.set(table.id, item);
    }
  }
  return selected.values();
}

export async function selectExemplars(
  scope: Scope,
  query: string | Matchers,
  { start = Number.MIN_SAFE_INTEGER, end = scope.now }: ExemplarQuery,
) {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start > end)
    fail('INVALID', 'Invalid exemplar time range');
  const selected = plan(scope, typeof query === 'string' ? selectors(query) : [query]);
  const read = scope.store.db.prepare(
    'SELECT ts,series,labels,value FROM exemplars WHERE rel=? AND ts BETWEEN ? AND ? ORDER BY ts',
  );
  const groups: Exemplar[][] = [];
  let examined = 0,
    returned = 0;
  for (const { table, alternatives } of selected) {
    const from = scope.store.cutoff(table, scope.now, 'TimestampMillisecond');
    if (from > end) continue;
    const bySeries = new Map<string, { seriesLabels: readonly Label[]; points: Exemplar[] }>();
    for (const row of read.iterate(table.id, from > start ? from : start, end)) {
      if (++examined % 4096 === 0) {
        await yieldToLoop();
        scope.signal?.throwIfAborted();
      }
      if (examined > 1_000_000) fail('LIMIT', 'Select a narrower range of exemplar timestamps');
      const series = String(row.series);
      let group = bySeries.get(series);
      if (!group) {
        const tags: Label[] = JSON.parse(series);
        if (!alternatives.some((matchers) => matchesLabels(tags, matchers))) continue;
        group = {
          seriesLabels: normalizeLabels([{ name: '__name__', value: table.name }, ...tags]),
          points: [],
        };
        bySeries.set(series, group);
        groups.push(group.points);
      }
      if (++returned > 100_000) fail('LIMIT', 'Maximum of 100000 matching exemplars');
      group.points.push({
        seriesLabels: group.seriesLabels,
        labels: JSON.parse(String(row.labels)),
        value: Number(row.value),
        timestamp: Number(row.ts),
      });
    }
  }
  return groups.sort((a, b) => compareLabelSets(a[0].seriesLabels, b[0].seriesLabels)).flat();
}
