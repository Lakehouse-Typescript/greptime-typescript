import { Cursor, fail, identifier, literal, render, split, sqlLike, type Token } from './sql.js';
import { defaultValue, type Storage } from './storage.js';
import {
  affected,
  coerce,
  duration,
  nativeType,
  precision,
  records,
  semantic,
  sqlType,
  units,
  type Column,
  type QueryResult,
  type Table,
  type TableName,
  type Value,
} from './types.js';

export function options(tokens: Token[]): Record<string, string> {
  const opts: Record<string, string> = Object.create(null);
  for (const pair of split(tokens)) {
    const c = new Cursor(pair);
    const key = c.next().value.toLowerCase();
    c.expect('=');
    const value = c.next().value;
    if (Object.hasOwn(opts, key)) fail('INVALID', 'Duplicate option ' + key);
    if (!['ttl', 'merge_mode', 'append_mode', 'comment'].includes(key))
      fail('UNSUPPORTED', 'Unknown table option ' + key);
    opts[key] = key === 'comment' ? value : value.toLowerCase();
    c.finish();
  }
  return opts;
}
function readType(c: Cursor) {
  const type = c.next().key;
  if (type === 'DOUBLE') c.eat('PRECISION');
  const args = c.key === '(' ? split(c.group()).map((tokens) => Number(render(tokens))) : [];
  return nativeType(type, args, c.eat('UNSIGNED'));
}
function column(c: Cursor) {
  const name = c.name(),
    type = readType(c);
  let time = false,
    tag = false,
    nullable: boolean | undefined,
    def: string | undefined,
    comment: string | undefined;
  while (!c.done) {
    if (c.eat('TIME', 'INDEX')) time = true;
    else if (c.eat('PRIMARY', 'KEY')) tag = true;
    else if (c.eat('NOT', 'NULL')) nullable = false;
    else if (c.eat('NULL')) nullable = true;
    else if (c.eat('COMMENT')) comment = c.next().value;
    else if (c.eat('DEFAULT')) {
      if (c.eat('CURRENT_TIMESTAMP') || c.eat('NOW')) {
        if (c.eat('(')) c.expect(')');
        def = 'current_timestamp()';
      } else {
        const sign = c.eat('-') ? '-' : '';
        def = sign + render([c.next()]);
      }
    } else break;
  }
  const field: Column = { name, type, nullable: nullable ?? true, default: def, comment };
  return { field, time, tag, explicitNull: nullable === true };
}
export function definition(path: TableName, c: Cursor): Table {
  const table: Table = { ...path, id: 0, columns: [], time: '', keys: [], options: {} };
  const explicitNull = new Set<string>();
  let declaredKey = false;
  for (const item of split(c.group())) {
    const itemCursor = new Cursor(item);
    if (itemCursor.eat('CONSTRAINT')) itemCursor.name();
    if (itemCursor.eat('TIME', 'INDEX')) {
      const names = itemCursor.names();
      if (names.length !== 1 || table.time) fail('INVALID', 'Expected one TIME INDEX');
      table.time = names[0];
    } else if (itemCursor.eat('PRIMARY', 'KEY')) {
      if (declaredKey) fail('INVALID', 'Duplicate PRIMARY KEY constraint');
      table.keys = itemCursor.names();
      declaredKey = true;
    } else {
      const { field, time, tag, explicitNull: isNull } = column(itemCursor);
      if (isNull) explicitNull.add(field.name);
      if (time) {
        if (table.time) fail('INVALID', 'Multiple time indices');
        table.time = field.name;
      }
      if (tag) {
        if (declaredKey) fail('INVALID', 'Use a single PRIMARY KEY constraint');
        table.keys.push(field.name);
        declaredKey = true;
      }
      table.columns.push(field);
    }
    itemCursor.finish();
  }
  if (explicitNull.has(table.time)) fail('INVALID', 'TIME INDEX requires non-null values');
  if (c.eat('ENGINE')) {
    c.eat('=');
    if (!c.eat('MITO')) fail('UNSUPPORTED', 'Expected the mito engine');
  }
  if (c.eat('WITH')) table.options = options(c.group());
  c.finish();
  return table;
}
export function createSql(t: Table) {
  if (t.view) return 'CREATE VIEW ' + identifier(t.name) + ' AS ' + t.view;
  const fields = t.columns.map(
    (c) =>
      identifier(c.name) +
      ' ' +
      sqlType(c.type) +
      (c.nullable ? ' NULL' : ' NOT NULL') +
      (c.default !== undefined ? ' DEFAULT ' + c.default : '') +
      (c.comment ? ' COMMENT ' + literal(c.comment) : ''),
  );
  fields.push('TIME INDEX (' + identifier(t.time) + ')');
  if (t.keys.length) fields.push('PRIMARY KEY (' + t.keys.map(identifier).join(', ') + ')');
  const opts = Object.entries(t.options).map(([k, v]) => k + ' = ' + literal(v));
  return (
    'CREATE TABLE IF NOT EXISTS ' +
    identifier(t.name) +
    ' (\n  ' +
    fields.join(',\n  ') +
    '\n)\n\nENGINE=mito\n' +
    (opts.length ? 'WITH(\n  ' + opts.join(',\n  ') + '\n)' : '')
  );
}
function alter(store: Storage, t: Table, c: Cursor, now: number) {
  if (c.eat('RENAME', 'TO')) {
    t.name = c.name();
    if (store.lookup(t)) fail('CONFLICT', 'Table already exists');
  } else if (c.eat('ADD')) {
    c.eat('COLUMN');
    const optional = c.eat('IF', 'NOT', 'EXISTS');
    const { field, tag, time } = column(c);
    if (time) fail('INVALID', 'Table already has a TIME INDEX');
    let index = t.columns.length;
    if (c.eat('FIRST')) index = 0;
    else if (c.eat('AFTER')) {
      const name = c.name();
      index = t.columns.findIndex((col) => col.name === name) + 1;
      if (!index) fail('NOT_FOUND', 'Unknown column ' + name);
    }
    c.finish();
    if (t.columns.some((x) => x.name === field.name)) {
      if (optional) return;
      fail('CONFLICT', 'Column already exists');
    }
    const v = defaultValue(field, now);
    if (!field.nullable && v === null) fail('INVALID', 'Adding a required field needs a default');
    t.columns.splice(index, 0, field);
    if (tag) t.keys.push(field.name);
    if (v !== null || tag) store.rewrite(t, (row) => ({ ...row, [field.name]: v }));
  } else if (c.eat('DROP') || c.eat('MODIFY')) {
    const drop = c.tokens[c.pos - 1].key === 'DROP';
    c.eat('COLUMN');
    const optional = drop && c.eat('IF', 'EXISTS');
    const name = c.name(),
      field = t.columns.find((x) => x.name === name);
    if (!field) {
      if (optional) {
        c.finish();
        return;
      }
      fail('NOT_FOUND', 'Unknown column ' + name);
    }
    if (t.keys.includes(name) || name === t.time) fail('INVALID', 'Index columns are fixed');
    if (drop) {
      t.columns = t.columns.filter((x) => x !== field);
      store.rewrite(t, (row) => {
        delete row[name];
        return row;
      });
    } else {
      field.type = readType(c);
      store.rewrite(t, (row) => ({ ...row, [name]: coerce(field.type, row[name]) }));
    }
  } else if (c.eat('SET')) {
    const opts = options(c.key === '(' ? c.group() : c.tokens.splice(c.pos));
    for (const [key, value] of Object.entries(opts)) {
      if (!['ttl', 'comment'].includes(key)) fail('UNSUPPORTED', 'Immutable option ' + key);
      t.options[key] = value;
    }
  } else if (c.eat('UNSET')) {
    const name = c.next().value.toLowerCase();
    if (!['ttl', 'comment'].includes(name)) fail('UNSUPPORTED', 'Immutable option ' + name);
    delete t.options[name];
  } else fail('UNSUPPORTED', 'Unsupported ALTER TABLE action');
  c.finish();
  store.save(t);
}
export function ddl(store: Storage, database: string, c: Cursor, now: number): QueryResult {
  const action = c.next().key;
  const schema = c.eat('DATABASE') || c.eat('SCHEMA');
  const view = !schema && c.eat('VIEW');
  if (!schema && !view && !c.eat('TABLE') && action !== 'TRUNCATE')
    fail('UNSUPPORTED', 'Expected TABLE or DATABASE');
  const optional =
    action === 'CREATE' ? c.eat('IF', 'NOT', 'EXISTS') : action === 'DROP' && c.eat('IF', 'EXISTS');
  if (schema) {
    const name = c.name(),
      exists = store.schemas().some((s) => s.name === name);
    if (action === 'CREATE') {
      const opts = c.eat('WITH') ? options(c.group()) : {};
      c.finish();
      if (exists && optional) return affected();
      if (exists) fail('CONFLICT', 'Database already exists: ' + name);
      if (Object.keys(opts).some((key) => key !== 'ttl')) fail('INVALID', 'Expected database TTL');
      if (opts.ttl && opts.ttl !== 'forever') duration(opts.ttl);
      store.db.prepare('INSERT INTO namespaces VALUES (?,?)').run(name, opts.ttl ?? null);
    } else if (action === 'DROP') {
      c.finish();
      if (!exists && optional) return affected();
      store.requireSchema(name, true);
      if (name === 'public') fail('INVALID', 'public is the default database');
      store.db.prepare('DELETE FROM namespaces WHERE name=?').run(name);
    } else if (action === 'ALTER') {
      store.requireSchema(name, true);
      let ttl: string | null = null;
      if (c.eat('SET')) {
        const opts = options(c.rest());
        ttl = opts.ttl;
        if (!ttl || Object.keys(opts).length !== 1) fail('INVALID', 'Expected database TTL');
        if (ttl !== 'forever') duration(ttl);
      } else {
        c.expect('UNSET');
        if (c.next().value.toLowerCase() !== 'ttl') fail('INVALID', 'Expected ttl');
        c.finish();
      }
      store.db.prepare('UPDATE namespaces SET ttl=? WHERE name=?').run(ttl, name);
    } else fail('UNSUPPORTED', 'Unknown database action');
    return affected();
  }
  const path = c.path(database);
  store.requireSchema(path.database, true);
  const old = store.lookup(path);
  if (action === 'CREATE') {
    const t = definition(path, c);
    if (old && optional) return affected();
    if (old) fail('CONFLICT', 'Table already exists: ' + path.name);
    store.save(t);
  } else if (action === 'DROP') {
    c.finish();
    if (!old && optional) return affected();
    if (!old || Boolean(old.view) !== view) fail('NOT_FOUND', 'Unknown relation ' + path.name);
    store.db.prepare('DELETE FROM relations WHERE id=?').run(old.id);
  } else {
    if (!old || old.view) fail('NOT_FOUND', 'Unknown table ' + path.name);
    if (action === 'TRUNCATE') {
      c.finish();
      store.db.prepare('DELETE FROM points WHERE rel=?').run(old.id);
      store.db.prepare('DELETE FROM exemplars WHERE rel=?').run(old.id);
    } else if (action === 'ALTER') alter(store, old, c, now);
    else fail('UNSUPPORTED', 'Unknown action ' + action);
  }
  return affected();
}
function describeDefault(c: Column) {
  const v = c.default;
  return v?.startsWith("'") ? v.slice(1, -1).replaceAll("''", "'") : v;
}
function info(t: Table, c: Column) {
  const type = sqlType(c.type).toLowerCase();
  return {
    column_name: c.name,
    column_key: c.name === t.time ? 'TIME INDEX' : t.keys.includes(c.name) ? 'PRI' : '',
    data_type: type,
    greptime_data_type: c.type,
    semantic_type: semantic(t, c),
    is_nullable: c.nullable ? 'YES' : 'NO',
    column_default: describeDefault(c) ?? null,
    column_type: type,
    column_comment: c.comment ?? null,
    datetime_precision: units[c.type] ? precision(c.type) : null,
  };
}
export function metadata(store: Storage, database: string, c: Cursor): QueryResult {
  if (c.eat('DESC') || c.eat('DESCRIBE')) {
    c.eat('TABLE');
    const t = store.table(c.path(database));
    c.finish();
    return records(
      ['Column', 'Type', 'Key', 'Null', 'Default', 'Semantic Type'],
      t.columns.map((x) => [
        x.name,
        x.type,
        semantic(t, x) === 'FIELD' ? '' : 'PRI',
        x.nullable ? 'YES' : 'NO',
        describeDefault(x) ?? '',
        semantic(t, x),
      ]),
    );
  }
  c.expect('SHOW');
  if (c.eat('CREATE')) {
    const view = c.eat('VIEW');
    if (!view) c.expect('TABLE');
    const t = store.table(c.path(database));
    c.finish();
    return records(view ? ['View', 'Create View'] : ['Table', 'Create Table'], [[t.name, createSql(t)]]);
  }
  const full = c.eat('FULL');
  function filter(names: string[], rows: Value[][]) {
    const pattern = c.eat('LIKE') ? c.next().value : null;
    c.finish();
    return records(names, pattern === null ? rows : rows.filter((r) => sqlLike(String(r[0]), pattern)));
  }
  if (c.eat('DATABASES') || c.eat('SCHEMAS'))
    return filter(
      ['Database'],
      store.schemas().map((x) => [x.name]),
    );
  if (c.eat('COLUMNS') || c.eat('FIELDS')) {
    if (!c.eat('IN')) c.expect('FROM');
    const t = store.table(c.path(database));
    return filter(
      ['Field', 'Type', 'Null', 'Key', 'Default', 'Extra', 'Greptime_type'],
      t.columns
        .map((col) => info(t, col))
        .sort((a, b) => a.column_name.localeCompare(b.column_name))
        .map((i) => [
          i.column_name,
          i.data_type,
          i.is_nullable,
          i.column_key,
          i.column_default,
          '',
          i.greptime_data_type,
        ]),
    );
  }
  const views = c.eat('VIEWS');
  if (!views) c.expect('TABLES');
  if (c.eat('FROM') || c.eat('IN')) database = c.name();
  store.requireSchema(database);
  const tables = store.tables().filter((t) => t.database === database && (!views || t.view));
  return filter(
    [views ? 'Views' : 'Tables_in_' + database, ...(full ? ['Table_type'] : [])],
    tables.map((t) => [t.name, ...(full ? [t.view ? 'VIEW' : 'BASE TABLE'] : [])]),
  );
}
export function information(store: Storage, tables: Table[]) {
  const base = (t: Table) => ({ table_catalog: 'greptime', table_schema: t.database, table_name: t.name });
  return {
    schemata: store
      .schemas()
      .map((s) => ({ catalog_name: 'greptime', schema_name: s.name, options: s.ttl ? 'ttl=' + s.ttl : '' })),
    tables: tables.map((t) => ({
      ...base(t),
      table_type: t.view ? 'VIEW' : 'BASE TABLE',
      table_id: t.id + 1023,
      engine: t.view ? 'view' : 'mito',
      table_comment: t.options.comment ?? null,
    })),
    columns: tables.flatMap((t) =>
      t.columns.map((c, i) => ({ ...base(t), ordinal_position: i + 1, ...info(t, c) })),
    ),
    views: tables.filter((t) => t.view).map((t) => ({ ...base(t), view_definition: t.view! })),
  };
}
