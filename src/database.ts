import { ddl, metadata } from './catalog.js';
import { selectExemplars, writeMetrics, type ExemplarQuery, type MetricBatch } from './exemplars.js';
import { ingest, lines, type Point, type WriteOptions } from './ingest.js';
import {
  evaluate,
  metrics,
  promRecords,
  tql,
  writeSamples,
  type PromQuery,
  type RangeQuery,
} from './metrics.js';
import { select, type Scope } from './query.js';
import { range } from './range.js';
import { Cursor, fail, find, identifier, parse, render, split, type Parameter, type Token } from './sql.js';
import { scalar, Storage } from './storage.js';
import {
  affected,
  small,
  units,
  type InputRow,
  type QueryOptions,
  type QueryResult,
  type Row,
  type Table,
  type TableName,
} from './types.js';
import type { LabelMatcher, Sample } from 'prometheus-ts/model';
import type { TimeRange } from 'prometheus-ts/storage';

export interface PreparedStatement<T extends object = Row> {
  query: (params?: readonly Parameter[], options?: QueryOptions) => Promise<QueryResult<T>>;
}

export interface OpenOptions {
  path?: string;
  database?: string;
  clock?: () => number;
}
function pathOf(input: string | TableName, database: string): TableName {
  if (typeof input !== 'string') return input;
  const parts = input.split('.');
  return parts.length === 2 ? { database: parts[0], name: parts[1] } : { database, name: input };
}
function converted(row: Row, source: { name: string; type: string }, target: string) {
  const v = row[source.name];
  if (v === null || source.type === target || !units[source.type] || !units[target]) return v;
  return small((BigInt(v as number | bigint) * units[source.type]) / units[target]);
}
async function insert(scope: Scope, c: Cursor) {
  c.expect('INTO');
  const t = scope.store.table(c.path(scope.database));
  const names = c.key === '(' ? c.names() : t.columns.map((x) => x.name);
  if (!names.length || new Set(names).size !== names.length) fail('INVALID', 'Invalid insert column list');
  const fields = names.map(
    (n) => t.columns.find((x) => x.name === n) ?? fail('INVALID', 'Unknown column ' + n),
  );
  const rows: InputRow[] = [];
  if (c.eat('VALUES')) {
    do {
      const tuple = split(c.group());
      if (tuple.length !== names.length) fail('INVALID', 'Column count does not match value count');
      const row: Row = Object.create(null);
      const expressions: number[] = [];
      for (const [i, tokens] of tuple.entries()) {
        if (tokens.length === 1 && tokens[0].key === 'DEFAULT') continue;
        const literal =
          tokens.length === 1 ||
          (tokens.length === 2 && ['TIMESTAMP', 'DATE', '+', '-'].includes(tokens[0].key)) ||
          (tokens.length === 3 &&
            ['CURRENT_TIMESTAMP', 'NOW'].includes(tokens[0].key) &&
            tokens[1].key === '(');
        if (literal) row[names[i]] = scalar(tokens, fields[i].type, scope.now);
        else expressions.push(i);
      }
      if (expressions.length) {
        const sql = 'SELECT ' + expressions.map((i) => '(' + render(tuple[i]) + ') AS expr_' + i).join(',');
        const r = await select(scope, parse(sql)[0], { jsonAsText: true });
        if (r.rows.length !== 1) fail('INVALID', 'Expected scalar expressions');
        expressions.forEach(
          (idx, j) => (row[names[idx]] = converted(r.rows[0], r.columns[j], fields[idx].type)),
        );
      }
      rows.push(row);
    } while (c.eat(','));
    c.finish();
  } else {
    // Keep JSON strings quoted and JSON null distinct from SQL NULL during copies.
    const result = await select(scope, c.rest(), { jsonAsText: true });
    if (result.columns.length !== names.length) fail('INVALID', 'Column count does not match query');
    for (const row of result.rows)
      rows.push(
        Object.fromEntries(
          result.columns.map((field, i) => [names[i], converted(row, field, fields[i].type)]),
        ),
      );
  }
  return affected(scope.store.insert(t, rows, scope.now, scope.signal));
}
async function remove(scope: Scope, c: Cursor) {
  c.expect('FROM');
  const t = scope.store.table(c.path(scope.database));
  if (t.view) fail('INVALID', 'Expected a base table');
  if (!c.done && c.key !== 'WHERE') fail('SYNTAX', 'Expected a WHERE clause');
  const sql =
    'SELECT ' +
    [...t.keys, t.time].map(identifier).join(',') +
    ' FROM ' +
    identifier(t.database) +
    '.' +
    identifier(t.name) +
    ' ' +
    render(c.rest());
  const result = await select(scope, parse(sql)[0], { jsonAsText: true });
  return affected(scope.store.remove(t, result.rows));
}
async function createView(scope: Scope, c: Cursor, replace: boolean) {
  const optional = c.eat('IF', 'NOT', 'EXISTS');
  const path = c.path(scope.database);
  const old = scope.store.lookup(path);
  if (old && optional) return affected();
  if (old && (!replace || !old.view)) fail('CONFLICT', 'Relation already exists');
  c.expect('AS');
  const view = render(c.rest());
  const t: Table = { ...path, id: old?.id ?? 0, columns: [], time: '', keys: [], options: {}, view };
  scope.store.save(t);
  t.columns = (await select({ ...scope, database: path.database }, c.rest(), { maxRows: 0 })).columns;
  scope.store.save(t);
  return affected();
}
async function statement(scope: Scope, tokens: Token[], options: QueryOptions): Promise<QueryResult> {
  const c = new Cursor(tokens);
  if (c.eat('INSERT')) return insert(scope, c);
  if (c.eat('DELETE')) return remove(scope, c);
  if (c.eat('CREATE', 'VIEW')) return createView(scope, c, false);
  if (c.eat('CREATE', 'OR', 'REPLACE', 'VIEW')) return createView(scope, c, true);
  if (['CREATE', 'ALTER', 'DROP', 'TRUNCATE'].includes(c.key))
    return ddl(scope.store, scope.database, c, scope.now);
  if (['DESC', 'DESCRIBE', 'SHOW'].includes(c.key)) return metadata(scope.store, scope.database, c);
  if (c.key === 'TQL') return tql(scope, tokens);
  if (['SELECT', 'WITH', 'EXPLAIN', 'VALUES'].includes(c.key)) {
    if (c.key === 'SELECT' && find(tokens, ['ALIGN']) < tokens.length) return range(scope, tokens, options);
    return select(scope, tokens, options);
  }
  fail('UNSUPPORTED', 'Unsupported SQL statement ' + c.current?.value);
}
export class Session implements AsyncDisposable {
  private closed = false;
  private current: string;
  constructor(
    protected readonly store: Storage,
    database: string,
  ) {
    this.current = database;
  }
  get database() {
    return this.current;
  }
  protected open() {
    if (this.closed) fail('CLOSED', 'Session is closed');
  }
  private access<T>(write: boolean, fn: (scope: Scope) => Promise<T> | T, signal?: AbortSignal) {
    this.open();
    return this.store.run(
      write,
      (now) => {
        const database = this.current;
        this.store.requireSchema(database);
        return fn({ store: this.store, database, now, signal });
      },
      signal,
    );
  }
  private async execute(tokens: Token[], opts: QueryOptions) {
    this.open();
    if (opts.maxRows !== undefined && (!Number.isSafeInteger(opts.maxRows) || opts.maxRows < 0))
      fail('INVALID', 'Invalid maxRows');
    if (tokens[0].key === 'USE') {
      const c = new Cursor(tokens.slice(1));
      const target = c.name();
      c.finish();
      return this.store.run(
        false,
        () => {
          this.store.requireSchema(target);
          this.current = target;
          return affected();
        },
        opts.signal,
      );
    }
    const write = ['INSERT', 'DELETE', 'CREATE', 'ALTER', 'DROP', 'TRUNCATE'].includes(tokens[0].key);
    return this.access(
      write,
      async (scope) => {
        const result = await statement(scope, tokens, opts);
        if (opts.maxRows !== undefined && result.rows.length > opts.maxRows)
          result.rows.length = opts.maxRows;
        return result;
      },
      opts.signal,
    );
  }
  async query<T extends object = Row>(
    sql: string,
    params: readonly Parameter[] = [],
    options: QueryOptions = {},
  ): Promise<QueryResult<T>> {
    const parts = parse(sql, params);
    if (parts.length !== 1) fail('SYNTAX', 'query() expects one statement');
    return this.execute(parts[0], options) as Promise<QueryResult<T>>;
  }
  async run(sql: string, params: readonly Parameter[] = [], options: QueryOptions = {}) {
    const results: QueryResult[] = [];
    for (const tokens of parse(sql, params)) results.push(await this.execute(tokens, options));
    return results;
  }
  async exec(sql: string, params: readonly Parameter[] = [], options: QueryOptions = {}) {
    return (await this.run(sql, params, options)).at(-1) ?? affected();
  }
  prepare<T extends object = Row>(sql: string): PreparedStatement<T> {
    this.open();
    return {
      query: (params: readonly Parameter[] = [], options?: QueryOptions) =>
        this.query<T>(sql, params, options),
    };
  }
  async insert(
    table: string | TableName,
    rows: readonly InputRow[],
    options: Pick<QueryOptions, 'signal'> = {},
  ) {
    return this.access(
      true,
      (s) => s.store.insert(s.store.table(pathOf(table, s.database)), rows, s.now, s.signal),
      options.signal,
    );
  }
  async writeLines(text: string, options: WriteOptions = {}) {
    return this.access(
      true,
      (s) => ingest(s, lines(text, options.precision ?? 'ns', s.now), options),
      options.signal,
    );
  }
  async writePoints(points: Iterable<Point>, options: WriteOptions = {}) {
    return this.access(true, (s) => ingest(s, points, options), options.signal);
  }
  async writeSamples(samples: readonly Sample[], signal?: AbortSignal) {
    return this.access(true, (s) => writeSamples(s, samples), signal);
  }
  async writeMetrics(batch: MetricBatch, signal?: AbortSignal) {
    return this.access(true, (s) => writeMetrics(s, batch), signal);
  }
  async queryExemplars(query: string, options: ExemplarQuery = {}) {
    return this.access(false, (s) => selectExemplars(s, query, options), options.signal);
  }
  /** Read samples and exemplars from one snapshot for a Prometheus remote-read selector. */
  async readMetrics(matchers: readonly LabelMatcher[], range: TimeRange, signal?: AbortSignal) {
    return this.access(
      false,
      async (s) => ({
        series: metrics(s).selectSeries(matchers, range),
        exemplars: await selectExemplars(s, matchers, range),
      }),
      signal,
    );
  }
  async promql(query: string, options: PromQuery = {}) {
    return this.access(false, (s) => evaluate(s, query, options), options.signal);
  }
  async promqlRecords(query: string, options: RangeQuery) {
    return this.access(false, (s) => promRecords(s, query, options), options.signal);
  }
  async series(matchers: readonly LabelMatcher[] = [], range?: TimeRange, signal?: AbortSignal) {
    return this.access(false, (s) => metrics(s).selectSeries(matchers, range), signal);
  }
  async compact(table?: string | TableName) {
    return this.access(true, ({ store, database, now }) => {
      const tables = table
        ? [store.table(pathOf(table, database))]
        : store.tables().filter((t) => !t.view && t.database === database);
      return tables.reduce((n, t) => n + store.compact(t, now), 0);
    });
  }
  async close() {
    this.closed = true;
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
export class Greptime extends Session {
  private constructor(store: Storage, database: string) {
    super(store, database);
  }
  static async open(options: OpenOptions | string = {}) {
    const {
      path,
      database = 'public',
      clock = Date.now,
    } = typeof options === 'string' ? { path: options } : options;
    const store = new Storage(path, clock);
    try {
      store.requireSchema(database);
      return new Greptime(store, database);
    } catch (e) {
      await store.close();
      throw e;
    }
  }
  connect(database = this.database) {
    this.open();
    return new Session(this.store, database);
  }
  override async close() {
    await super.close();
    await this.store.close();
  }
}
