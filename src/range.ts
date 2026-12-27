import { Cursor, fail, find, identifier, parse, render, split, type Token } from './sql.js';
import {
  coerce,
  duration,
  floorDiv,
  tupleKey,
  small,
  ticks,
  timeType,
  units,
  type QueryOptions,
  type ResultColumn,
  type Row,
  type Value,
} from './types.js';
import { select, type Scope } from './query.js';

interface Measure {
  expr: string;
  name: string;
  width: bigint;
  fill?: string;
  count: boolean;
}
function interval(c: Cursor, unit: bigint) {
  let text: string;
  if (c.key === '(') {
    const exp = new Cursor(c.group());
    exp.eat('INTERVAL');
    text = exp.next().value;
    if (exp.eat('::')) exp.expect('INTERVAL');
    exp.finish();
  } else {
    c.eat('INTERVAL');
    text = c.next().value;
  }
  const ns = duration(text);
  if (ns % unit) fail('INVALID', 'Interval is finer than the time index');
  return { text, size: ns / unit };
}
function fillOption(c: Cursor) {
  if (!c.eat('FILL')) return;
  const sign = c.eat('-') ? '-' : '';
  const v = c.next();
  if (!['NULL', 'PREV', 'LINEAR'].includes(v.key) && v.kind !== 'number')
    fail('INVALID', 'Unknown FILL option ' + v.value);
  return sign + v.value.toUpperCase();
}
function fill(rows: Row[], m: Measure, type: string) {
  let last = -1;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    if (row[m.name] === undefined) row[m.name] = m.count ? 0 : null;
    if (row[m.name] !== null) {
      if (m.fill === 'LINEAR' && last >= 0 && i > last + 1) {
        const a = Number(rows[last][m.name]),
          b = Number(row[m.name]);
        // Opposite finite endpoints can have a difference outside the Float64 range.
        const delta = b - a;
        for (let j = last + 1; j < i; j++) {
          const fraction = (j - last) / (i - last);
          rows[j][m.name] = Number.isFinite(delta) ? a + delta * fraction : a * (1 - fraction) + b * fraction;
        }
      }
      last = i;
    } else if (m.fill === 'PREV' && last >= 0) row[m.name] = rows[last][m.name];
    else if (m.fill && !['NULL', 'PREV', 'LINEAR'].includes(m.fill)) row[m.name] = coerce(type, m.fill);
  }
}
function rangeProjection(
  item: Token[],
  table: string,
  unit: bigint,
  measures: Measure[],
  defaultFill?: string,
) {
  const parts: string[] = [];
  for (let i = 0; i < item.length;) {
    if (item[i + 1]?.key === '(') {
      const inner = new Cursor(item);
      inner.pos = i + 1;
      const args = inner.group();
      if (inner.eat('RANGE')) {
        const { size, text } = interval(inner, unit);
        const fill = fillOption(inner) ?? defaultFill;
        const name = '__gt_measure_' + measures.length,
          fn = item[i].value.toLowerCase();
        measures.push({
          expr: fn + '(' + render(args) + ')',
          name,
          width: size,
          fill,
          count: fn === 'count',
        });
        parts.push(identifier(name));
        if (i === 0 && inner.done) {
          const arg =
            args.length === 1 && args[0].kind === 'word' ? table + '.' + args[0].value : render(args);
          parts.push('AS ' + identifier(fn + '(' + arg + ') RANGE ' + text + (fill ? ' FILL ' + fill : '')));
        }
        i = inner.pos;
        continue;
      }
    }
    parts.push(render([item[i++]]));
  }
  return parts.join(' ');
}
// Each sample belongs to all aligned, half-open intervals containing its timestamp.
// DataFusion evaluates the aggregates over expanded batches, then evaluates the projection after filling.
export async function range(scope: Scope, tokens: Token[], opts: QueryOptions) {
  const from = find(tokens, ['FROM']),
    align = find(tokens, ['ALIGN']);
  if (from >= align) fail('SYNTAX', 'RANGE requires a source table and ALIGN');
  const source = new Cursor(tokens.slice(from + 1, align));
  const t = scope.store.table(source.path(scope.database));
  if (t.view) fail('INVALID', 'RANGE requires a time-indexed table');
  if (!source.done && source.key !== 'WHERE') fail('UNSUPPORTED', 'RANGE accepts a single source table');
  const type = timeType(t),
    unit = units[type];
  const tail = new Cursor(tokens.slice(align + 1));
  const step = interval(tail, unit).size;
  let origin = 0n;
  if (tail.eat('TO')) {
    const v = tail.next();
    if (v.value.toUpperCase() === 'NOW') {
      if (tail.eat('(')) tail.expect(')');
      origin = BigInt(ticks(scope.now, type));
    } else if (v.value.toUpperCase() !== 'CALENDAR')
      origin = BigInt(coerce(type, v.value) as number | bigint);
  }
  const keys = tail.eat('BY') ? tail.names() : t.keys;
  if (new Set(keys).size !== keys.length || keys.includes(t.time)) fail('INVALID', 'Invalid grouping keys');
  const keyColumns = keys.map(
    (k) => t.columns.find((c) => c.name === k) ?? fail('NOT_FOUND', 'Unknown column ' + k),
  );
  const defaultFill = fillOption(tail);
  if (!tail.done && !['ORDER', 'LIMIT', 'OFFSET'].includes(tail.key))
    fail('SYNTAX', 'Unexpected ALIGN clause');
  const measures: Measure[] = [];
  const projection = split(tokens.slice(1, from)).map((item) =>
    rangeProjection(item, t.name, unit, measures, defaultFill),
  );
  if (!measures.length) fail('SYNTAX', 'ALIGN needs a RANGE expression');
  const input = await select(scope, parse('SELECT * ' + render(tokens.slice(from, align)))[0], {
    jsonAsText: true,
  });
  const slot = '__gt_window';
  if (t.columns.some((c) => c.name === slot || c.name.startsWith('__gt_measure_')))
    fail('INVALID', 'Reserved window column');
  const groups = new Map<string, Map<bigint, Row>>();
  const columns: ResultColumn[] = [{ name: t.time, type, nullable: false }, ...keyColumns];
  const widths = new Set(measures.map((m) => m.width));
  let expanded = 0;
  for (const width of widths) {
    const current = measures.filter((m) => m.width === width);
    function* expand() {
      for (const row of input.rows) {
        const ts = BigInt(row[t.time] as number | bigint);
        const start = floorDiv(ts - origin, step) * step + origin;
        for (let w = start; w > ts - width; w -= step) {
          if (++expanded > 2_000_000) fail('LIMIT', 'Too many sample-window pairs');
          yield { ...row, [slot]: small(w) };
        }
      }
    }
    const by = [slot, ...keys].map(identifier).join(',');
    const aggregations = current.map((m) => m.expr + ' AS ' + identifier(m.name)).join(',');
    const sql =
      'SELECT ' + by + ',' + aggregations + ' FROM __gt_input AS ' + identifier(t.name) + ' GROUP BY ' + by;
    const result = await select(
      scope,
      parse(sql)[0],
      { jsonAsText: true },
      {
        name: '__gt_input',
        columns: [...input.columns, { name: slot, type, nullable: false }],
        rows: expand(),
      },
    );
    for (const m of current) {
      const field = result.columns.find((c) => c.name === m.name)!;
      if (m.fill === 'LINEAR' && !/^(U?Int|Float|Decimal)/.test(field.type))
        fail('INVALID', 'LINEAR needs a numeric measure');
      columns.push({ ...field, type: m.fill === 'LINEAR' ? 'Float64' : field.type, nullable: true });
    }
    for (const row of result.rows) {
      const groupKey = tupleKey(keys.map((k) => row[k]));
      let group = groups.get(groupKey);
      if (!group) {
        group = new Map();
        groups.set(groupKey, group);
      }
      const w = BigInt(row[slot] as number | bigint);
      delete row[slot];
      group.set(w, { ...group.get(w), ...row, [t.time]: small(w) });
    }
  }
  const rows: Row[] = [];
  for (const group of groups.values()) {
    const times = Array.from(group.keys()).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    const list: Row[] = [];
    if (measures.some((m) => m.fill)) {
      const first = group.get(times[0])!;
      const tags = Object.fromEntries(keys.map((k) => [k, first[k]])) as Record<string, Value>;
      for (let w = times[0]; w <= times.at(-1)!; w += step) {
        if (list.length + rows.length >= 1_000_000) fail('LIMIT', 'Too many filled time windows');
        list.push(group.get(w) ?? { ...tags, [t.time]: small(w) });
      }
    } else for (const w of times) list.push(group.get(w)!);
    for (const m of measures) fill(list, m, columns.find((c) => c.name === m.name)!.type);
    for (const row of list) rows.push(row);
  }
  const sql =
    'SELECT ' +
    projection.join(',') +
    ' FROM __gt_result AS ' +
    identifier(t.name) +
    ' ' +
    render(tail.rest());
  return select(scope, parse(sql)[0], opts, { name: '__gt_result', columns, rows });
}
