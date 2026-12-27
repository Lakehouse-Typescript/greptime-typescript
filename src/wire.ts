import { createMySqlProtocolServer, MySqlColumnType as M, type MySqlQueryResultSet } from 'mysql-protocol';
import {
  createPostgresProtocolServer,
  createScramVerifier,
  type BoundParameter,
  type QueryResult as PgResult,
} from 'postgres-protocol';
import type { Greptime, Session } from './database.js';
import { fail, identifier, type Parameter } from './sql.js';
import { json, timestampText, units, type QueryResult, type Value } from './types.js';
import type { ServerOptions } from './server.js';

function display(type: string, v: Value) {
  if (v === null) return null;
  if (units[type]) return timestampText(v as number | bigint, type);
  if (v instanceof Uint8Array) return Buffer.from(v);
  return typeof v === 'object' ? json(v) : v;
}
const mysqlTypes: Record<string, M> = {
  Int8: M.Tiny,
  Boolean: M.Tiny,
  Int16: M.Short,
  Int32: M.Long,
  Int64: M.LongLong,
  Float32: M.Float,
  Float64: M.Double,
  Date: M.Date,
  Binary: M.Blob,
};
function mysqlResult(r: QueryResult): MySqlQueryResultSet {
  if (!r.columns.length) return { affectedRows: r.affectedRows };
  const columns = r.columns.map((c) => {
    const type = units[c.type]
      ? M.Timestamp
      : c.type.startsWith('Decimal')
        ? M.NewDecimal
        : (mysqlTypes[c.type.replace(/^U/, '')] ?? M.VarString);
    return {
      name: c.name,
      type,
      characterSet: type === M.VarString ? 45 : 63,
      flags: (c.nullable ? 0 : 1) | (c.type.startsWith('UInt') ? 32 : 0),
      decimals: type === M.Timestamp ? 6 : 0,
    };
  });
  return {
    columns,
    rows: r.rows.map((row) =>
      r.columns.map((c) => {
        const v = display(c.type, row[c.name]);
        return typeof v === 'boolean' ? Number(v) : v;
      }),
    ),
  };
}
export function mysql(db: Greptime, opt: ServerOptions, port: number) {
  const sessions = new Map<number, Session>();
  const close = ({ connectionId: id }: { connectionId: number }) => {
    const s = sessions.get(id);
    sessions.delete(id);
    return s?.close();
  };
  const auth = opt.auth;
  return createMySqlProtocolServer({
    host: opt.host ?? '127.0.0.1',
    port,
    serverVersion: '8.0.33-GreptimeDB-1.3.3',
    authPluginName: 'mysql_native_password',
    authentication: auth
      ? { mode: 'password', getPassword: (req) => (req.user === auth.username ? auth.password : null) }
      : { mode: 'trust' },
    onClose: close,
    onResetConnection: close,
    async execute({ input, context, signal, multiStatementsEnabled }) {
      const id = context.connectionId;
      const s = sessions.get(id) ?? db.connect(context.database || 'public');
      sessions.set(id, s);
      try {
        if (context.database && context.database !== s.database)
          await s.query('USE ' + identifier(context.database));
        const results =
          input.mode === 'query' && multiStatementsEnabled
            ? await s.run(input.sql, [], { signal })
            : [await s.query(input.sql, input.parameters, { signal })];
        return results.length > 1 ? results.map(mysqlResult) : results.length ? mysqlResult(results[0]) : {};
      } finally {
        context.database = s.database;
      }
    },
  });
}
const pgTypes: Record<string, number> = {
  Boolean: 16,
  Binary: 17,
  Int8: 21,
  Int16: 21,
  UInt8: 21,
  UInt16: 23,
  Int32: 23,
  UInt32: 20,
  Int64: 20,
  UInt64: 1700,
  Float32: 700,
  Float64: 701,
  Date: 1082,
};
function pgResult(r: QueryResult, verb: string): PgResult {
  if (!r.columns.length) {
    const commandTag =
      verb === 'INSERT'
        ? 'INSERT 0 ' + r.affectedRows
        : verb === 'DELETE'
          ? 'DELETE ' + r.affectedRows
          : verb;
    return { commandTag };
  }
  return {
    columns: r.columns.map((c) => ({
      name: c.name,
      typeOid: units[c.type] ? 1114 : c.type.startsWith('Decimal') ? 1700 : (pgTypes[c.type] ?? 25),
    })),
    rows: r.rows.map((row) =>
      r.columns.map((c) => {
        const v = display(c.type, row[c.name]);
        if (v === null) return null;
        if (v instanceof Buffer) return '\\x' + v.toString('hex');
        return typeof v === 'boolean' ? (v ? 't' : 'f') : String(v);
      }),
    ),
    commandTag: 'SELECT ' + r.rows.length,
  };
}
function parameter(p: BoundParameter): Parameter {
  const b = p.value;
  if (!b) return null;
  if (!p.format) return b.toString();
  switch (p.typeOid) {
    case 16:
      return b[0] !== 0;
    case 20:
      return b.readBigInt64BE();
    case 21:
      return b.readInt16BE();
    case 23:
      return b.readInt32BE();
    case 700:
      return b.readFloatBE();
    case 701:
      return b.readDoubleBE();
    case 0:
    case 17:
      return b;
    case 25:
    case 1043:
      return b.toString();
    default:
      fail('UNSUPPORTED', 'Unknown PostgreSQL binary parameter type ' + p.typeOid);
  }
}
export function postgres(db: Greptime, opt: ServerOptions, port: number) {
  const sessions = new Map<number, Session>();
  const auth = opt.auth,
    verifier = auth ? createScramVerifier(auth.password) : null;
  return createPostgresProtocolServer({
    host: opt.host ?? '127.0.0.1',
    port,
    serverVersion: '16.0',
    authentication: auth
      ? { mode: 'scram-sha-256', getVerifier: (r) => (r.user === auth.username ? verifier : null) }
      : { mode: 'trust' },
    onConnect(context) {
      sessions.set(context.processId, db.connect(context.database || 'public'));
    },
    async onClose(context) {
      await sessions.get(context.processId)?.close();
      sessions.delete(context.processId);
    },
    async execute({ input, context, signal }) {
      const s = sessions.get(context.processId)!;
      const verb = input.query.trim().split(/\s+/)[0].toUpperCase();
      const results =
        input.mode === 'simple'
          ? await s.run(input.query, [], { signal })
          : [await s.query(input.query, input.parameters.map(parameter), { signal })];
      return results.map((r) => pgResult(r, verb));
    },
  });
}
