import {
  DataFrame,
  DataType as D,
  defineTable,
  Field,
  RecordBatch,
  Schema,
  SessionContext,
  udf,
  type Condition,
  type TableProvider,
} from 'datafusion-typescript';
import { Engine, MemorySchema, ViewTable } from 'datafusion-typescript/engine';
import { information } from './catalog.js';
import { Cursor, fail, find, GreptimeError, parse, render, type Token } from './sql.js';
import { tableKey, type Storage } from './storage.js';
import {
  arrow,
  floorDiv,
  json,
  parseJson,
  timeType,
  typeName,
  units,
  values,
  vector,
  type QueryOptions,
  type QueryResult,
  type ResultColumn,
  type Row,
  type Table,
} from './types.js';

export interface Scope {
  store: Storage;
  database: string;
  now: number;
  signal?: AbortSignal;
}
export interface Extra {
  name: string;
  columns: ResultColumn[];
  rows: Iterable<Row>;
}
export function batch(columns: ResultColumn[], rows: Row[], jsonAsText = false): RecordBatch {
  const schema = new Schema(
    columns.map(
      (c) => new Field(c.name, arrow(c.type), c.nullable, c.type === 'Json' ? { greptime: 'Json' } : {}),
    ),
  );
  return new RecordBatch(
    schema,
    schema.fields.map((f) =>
      vector(
        f.type,
        rows.map((row) =>
          Object.hasOwn(row, f.name)
            ? f.metadata.greptime === 'Json' && row[f.name] != null && !jsonAsText
              ? json(row[f.name])
              : row[f.name]
            : null,
        ),
      ),
    ),
    rows.length,
  );
}
function provider(columns: ResultColumn[], scan: (where: readonly Condition[]) => Iterable<Row>) {
  const schema = new Schema(
    columns.map(
      (c) => new Field(c.name, arrow(c.type), c.nullable, c.type === 'Json' ? { greptime: 'Json' } : {}),
    ),
  );
  return defineTable({
    schema,
    *scan({ columns: projection, where, limit, signal }) {
      const fields = projection.map((name) => columns.find((c) => c.name === name)!);
      let buffer: Row[] = [],
        n = 0;
      if (limit === 0) return;
      for (const row of scan(where)) {
        buffer.push(row);
        n++;
        if (buffer.length >= 2048) {
          signal.throwIfAborted();
          yield batch(fields, buffer, true);
          buffer = [];
        }
        if (n === limit) break;
      }
      if (buffer.length) yield batch(fields, buffer, true);
    },
  });
}
function persistent(scope: Scope, t: Table) {
  return provider(t.columns, function* (where) {
    let from: bigint | undefined, to: bigint | undefined;
    const terms = new Map<string, unknown>();
    for (const filter of where) {
      if (!('value' in filter)) continue;
      if (
        filter.op === '=' &&
        typeof filter.value === 'string' &&
        t.columns.find((c) => c.name === filter.column)?.type === 'String'
      )
        terms.set(filter.column, filter.value);
      if (filter.column !== t.time || !(filter.value instanceof Date)) continue;
      // The planner reports JS Dates. Widen both edges by a millisecond for sub-ms values.
      const ns = BigInt(filter.value.getTime()) * 1000000n,
        unit = units[timeType(t)];
      if (['=', '>', '>='].includes(filter.op)) from = floorDiv(ns - 1000000n, unit);
      if (['=', '<', '<='].includes(filter.op)) to = floorDiv(ns + 1000000n, unit);
    }
    for (const { row } of scope.store.scan(t, scope.now, { from, to, series: tableKey(t, terms) })) yield row;
  });
}
function catalog(store: Storage, tables: Table[]) {
  const info = information(store, tables);
  const schema = new MemorySchema();
  const cols = {
    schemata: 'catalog_name schema_name options',
    tables: 'table_catalog table_schema table_name table_type table_id engine table_comment',
    columns:
      'table_catalog table_schema table_name column_name ordinal_position column_key data_type greptime_data_type semantic_type is_nullable column_default column_type column_comment datetime_precision',
    views: 'table_catalog table_schema table_name view_definition',
  };
  for (const [name, fields] of Object.entries(cols)) {
    const columns = fields.split(' ').map((k) => ({
      name: k,
      type:
        k === 'table_id'
          ? 'UInt32'
          : ['ordinal_position', 'datetime_precision'].includes(k)
            ? 'Int64'
            : 'String',
      nullable: true,
    }));
    schema.register(
      name,
      provider(columns, () => info[name as keyof typeof info]),
    );
  }
  return schema;
}
function dialect(tokens: Token[], tables: Table[], database: string): string {
  const sources: Table[] = [];
  for (let i = 0; i < tokens.length; i++) {
    if (!['FROM', 'JOIN'].includes(tokens[i].key) || tokens[i + 1]?.key === '(') continue;
    if (!['word', 'id'].includes(tokens[i + 1]?.kind)) continue;
    const path = new Cursor(tokens);
    path.pos = i + 1;
    const source = path.path(database);
    const t = tables.find((t) => t.database === source.database && t.name === source.name);
    if (t) sources.push(t);
  }
  const parts = tokens.map((t) => render([t]));
  const comparison = ['=', '!=', '<>', '>=', '<=', '>', '<'];
  function cast(index: number, type: string) {
    if (tokens[index]?.key === '-') index++;
    if (tokens[index]?.kind !== 'number') return;
    const negative = tokens[index - 1]?.key === '-';
    if (negative) parts[index - 1] = '';
    parts[index] =
      'arrow_cast(' +
      (negative ? '-' : '') +
      tokens[index].value +
      ", 'Timestamp(" +
      type.slice(9) +
      ", None)')";
  }
  for (const [i, t] of tokens.entries()) {
    if ((t.key === 'DATE_ADD' || t.key === 'DATE_SUB') && tokens[i + 1]?.key === '(') {
      const c = new Cursor(tokens);
      c.pos = i + 1;
      const args = c.group(),
        comma = find(args, [',']);
      if (comma === args.length) fail('SYNTAX', 'Expected a date and an interval');
      parts[i] = '';
      parts[i + 2 + comma] = t.key === 'DATE_ADD' ? '+' : '-';
    }
    if (t.key === 'TIMESTAMP' && ['AS', '::'].includes(tokens[i - 1]?.key) && tokens[i + 1]?.key !== '(')
      parts[i] = 'TIMESTAMP(3)';
    if (
      t.key === 'TIMESTAMP' &&
      tokens[i + 1]?.key === '(' &&
      tokens[i + 2]?.value === '9' &&
      tokens[i + 3]?.key === ')'
    ) {
      if (
        tokens[i - 1]?.key === 'AS' &&
        tokens[i - 2]?.kind === 'number' &&
        tokens[i - 3]?.key === '(' &&
        tokens[i - 4]?.key === 'CAST'
      ) {
        parts[i - 4] = 'arrow_cast';
        parts[i - 1] = ',';
        parts[i] = "'Timestamp(Nanosecond, None)'";
        parts.fill('', i + 1, i + 4);
      }
      if (tokens[i - 1]?.key === '::' && tokens[i - 2]?.kind === 'number') {
        parts[i - 2] = 'arrow_cast(' + parts[i - 2] + ", 'Timestamp(Nanosecond, None)')";
        parts.fill('', i - 1, i + 4);
      }
    }
    if (t.key === 'DATE_FORMAT' && tokens[i + 1]?.key === '(') parts[i] = 'to_char';
    if (t.kind !== 'word' && t.kind !== 'id') continue;
    const name = t.kind === 'id' ? t.value : t.value.toLowerCase();
    const fields = sources.flatMap((s) => s.columns.filter((c) => c.name === name));
    const type = fields[0]?.type;
    if (!units[type] || !fields.every((c) => c.type === type)) continue;
    if (comparison.includes(tokens[i + 1]?.key)) cast(i + 2, type);
    if (comparison.includes(tokens[i - 1]?.key)) cast(i - 2, type);
    const op = i + (tokens[i + 1]?.key === 'NOT' ? 2 : 1);
    if (tokens[op]?.key === 'IN' && tokens[op + 1]?.key === '(') {
      const end = find(tokens, [')'], op + 2);
      for (let at = op + 2; at < end;) {
        const next = find(tokens, [',', ')'], at);
        if (next === at + 1 || (next === at + 2 && tokens[at]?.key === '-')) cast(at, type);
        at = next + 1;
      }
    }
    if (tokens[op]?.key === 'BETWEEN') {
      cast(op + 1, type);
      const and = op + (tokens[op + 1]?.key === '-' ? 3 : 2);
      if (tokens[and]?.key === 'AND') cast(and + 1, type);
    }
  }
  return parts.join(' ');
}
export async function select(
  scope: Scope,
  tokens: Token[],
  options: QueryOptions & { jsonAsText?: boolean } = {},
  extra?: Extra,
): Promise<QueryResult> {
  const { store, database, signal } = scope;
  const tables = store.tables();
  await using ctx = new SessionContext({
    settings: {
      'catalog.default_catalog': 'greptime',
      'catalog.default_schema': database,
      'catalog.information_schema': false,
      'execution.time_zone': '+00:00',
    },
  });
  const engine = new Engine(ctx.state);
  const root = ctx.state.catalog('greptime');
  root.registerSchema!('information_schema', catalog(store, tables));
  for (const [name, result] of [
    ['database', database],
    ['version', '1.3.3'],
    ['current_database', database],
    ['current_schema', database],
  ]) {
    ctx.register(udf({ name, args: [], returns: D.Utf8, run: () => result }));
  }
  ctx.register(
    udf({
      name: 'matches',
      args: [D.Utf8, D.Utf8],
      returns: D.Boolean,
      run: (s, term) => s.toLowerCase().includes(term.toLowerCase()),
    }),
  );
  function read(sql: string, viewDatabase?: string) {
    const stmt = engine.parseOne(sql);
    if (stmt.k !== 'query' && !(stmt.k === 'explain' && stmt.statement.k === 'query'))
      fail('UNSUPPORTED', 'Expected a read query');
    if (viewDatabase && viewDatabase !== database) qualifyView(stmt, viewDatabase);
    return ctx.state.plan(stmt);
  }
  const resolving = new Set<number>();
  for (const schema of store.schemas()) {
    if (schema.name === 'information_schema') continue;
    const members = tables.filter((t) => t.database === schema.name);
    const cache = new Map<string, TableProvider>();
    if (extra && schema.name === database)
      cache.set(
        extra.name,
        provider(extra.columns, () => extra.rows),
      );
    root.registerSchema!(schema.name, {
      tableNames: () => members.map((t) => t.name),
      async table(name) {
        if (cache.has(name)) return cache.get(name);
        const t = members.find((t) => t.name === name);
        if (!t) return;
        if (resolving.has(t.id)) fail('INVALID', 'Recursive view ' + name);
        resolving.add(t.id);
        try {
          const p = t.view
            ? new ViewTable(await read(dialect(parse(t.view)[0], tables, t.database), t.database), t.view)
            : persistent(scope, t);
          cache.set(name, p);
          return p;
        } finally {
          resolving.delete(t.id);
        }
      },
    });
  }
  try {
    signal?.throwIfAborted();
    const plan = await read(dialect(tokens, tables, database));
    if (['ddl', 'dml', 'copy', 'statement'].includes(plan.kind)) fail('UNSUPPORTED', 'Expected a read query');
    const frame = new DataFrame({ engine, signal: signal ?? new AbortController().signal }, plan);
    const columns = frame.schema.fields.map((f) => ({
      name: f.name,
      type: f.metadata.greptime ?? typeName(f.type),
      nullable: f.nullable,
    }));
    const rows: Row[] = [];
    const limited = options.maxRows === undefined ? frame : frame.limit(options.maxRows);
    if (options.maxRows !== 0)
      for await (const b of limited.batches({ signal })) {
        const vectors = b.columns.map((v, i) =>
          columns[i].type === 'Json' && !options.jsonAsText
            ? values(v).map((x) => (typeof x === 'string' ? (parseJson(x) as Row[string]) : x))
            : values(v),
        );
        for (let i = 0; i < b.numRows; i++)
          rows.push(Object.fromEntries(columns.map((c, j) => [c.name, vectors[j][i]])));
      }
    return { columns, rows, affectedRows: 0 };
  } catch (e) {
    if (e instanceof GreptimeError || signal?.aborted) throw e;
    const message = e instanceof Error ? e.message : String(e);
    throw new GreptimeError(
      /table .*not found|table not found/i.test(message) ? 'NOT_FOUND' : 'QUERY',
      message,
      { cause: e },
    );
  }
}

function qualifyView(node: unknown, db: string, locals = new Set<string>()) {
  if (!node || typeof node !== 'object') return;
  const obj = node as Record<string, unknown>;
  if (obj.k === 'fullQuery' && Array.isArray(obj.ctes)) {
    locals = new Set(locals);
    for (const cte of obj.ctes) locals.add(cte.alias.name.value.toLowerCase());
  }
  if (
    obj.k === 'table' &&
    obj.args === null &&
    Array.isArray(obj.name) &&
    obj.name.length === 1 &&
    !locals.has(obj.name[0].value.toLowerCase())
  ) {
    obj.name.unshift({ value: db, quote: '"' });
  }
  for (const child of Object.values(obj)) qualifyView(child, db, locals);
}
