import {
  Server,
  ServerCredentials,
  status,
  type ServerUnaryCall,
  type ServerReadableStream,
  type sendUnaryData,
} from '@grpc/grpc-js';
import protobuf from 'protobufjs';
import type { Greptime } from './database.js';
import type { Point } from './ingest.js';
import { fail } from './sql.js';
import { small, units, type Value } from './types.js';
import type { ServerOptions } from './server.js';

const types = [
  'Boolean',
  'Int8',
  'Int16',
  'Int32',
  'Int64',
  'UInt8',
  'UInt16',
  'UInt32',
  'UInt64',
  'Float32',
  'Float64',
  'Binary',
  'String',
  'Date',
  'TimestampMillisecond',
  'TimestampSecond',
  'TimestampMillisecond',
  'TimestampMicrosecond',
  'TimestampNanosecond',
];
const wire = [
  'bool',
  'int32',
  'int32',
  'int32',
  'int64',
  'uint32',
  'uint32',
  'uint32',
  'uint64',
  'float',
  'double',
  'bytes',
  'string',
  'int32',
  'int64',
  'int64',
  'int64',
  'int64',
  'int64',
];
// Value fields 1..10 precede bool on the wire. ColumnDataType numbers start at bool.
function fields(repeated: boolean) {
  return wire
    .map(
      (type, i) =>
        (repeated ? 'repeated ' : '') + type + ' v' + i + ' = ' + (i === 0 ? 11 : i <= 10 ? i : i + 1) + ';',
    )
    .join('\n');
}
const schema = protobuf.parse(
  [
    'syntax="proto3";',
    'message Basic {string username=1; string password=2;} message Auth {Basic basic=1;}',
    'message Header {string catalog=1; string schema=2; Auth authorization=3; string dbname=4;}',
    'message Field {string name=1; uint32 type=2; uint32 semantic=3;}',
    'message Value {oneof kind {',
    fields(false),
    '}} message Row {repeated Value values=1;}',
    'message Rows {repeated Field schema=1; repeated Row rows=2;}',
    'message RowInsert {string table=1; Rows data=2;} message RowInserts {repeated RowInsert inserts=1;}',
    'message Values {',
    fields(true),
    '}',
    'message Column {string name=1;uint32 semantic=2;Values values=3;bytes mask=4;uint32 type=5;}',
    'message Insert {string table=1; repeated Column columns=3; uint32 count=4;} message Inserts { repeated Insert inserts=1;}',
    'message Request { Header header=1; Inserts inserts=2; RowInserts rowInserts=6;}',
    'message Status {uint32 code=1;string message=2;} message Result {Status status=1;}',
    'message Affected {uint32 value=1;} message Response {Result header=1;Affected affectedRows=2;}',
  ].join('\n'),
).root;
interface Field {
  name: string;
  type: number;
  semantic: number;
}
type Cell = Record<string, Value>;
interface RowInsert {
  table: string;
  data: { schema: Field[]; rows: { values: Cell[] }[] };
}
interface Insert {
  table: string;
  count: number;
  columns: (Field & { values?: Record<string, Value[]>; mask: Uint8Array })[];
}
interface Request {
  header?: {
    dbname: string;
    schema: string;
    catalog: string;
    authorization?: { basic?: { username: string; password: string } };
  };
  rowInserts?: { inserts: RowInsert[] };
  inserts?: { inserts: Insert[] };
}
interface Response {
  header: { status: { code: number } };
  affectedRows: { value: number };
}
const request = schema.lookupType('Request'),
  response = schema.lookupType('Response');
function method(stream: boolean) {
  return {
    path: '/greptime.v1.GreptimeDatabase/' + (stream ? 'HandleRequests' : 'Handle'),
    requestStream: stream,
    responseStream: false,
    requestSerialize: (r: Request) => Buffer.from(request.encode(r).finish()),
    requestDeserialize: (b: Buffer) =>
      request.toObject(request.decode(b), { longs: String, defaults: true }) as Request,
    responseSerialize: (r: Response) => Buffer.from(response.encode(r).finish()),
    responseDeserialize: (b: Buffer) => response.toObject(response.decode(b)) as Response,
  };
}
function* columns(i: Insert): Generator<RowInsert> {
  if (i.count > 1000000 || i.count * i.columns.length > 5000000) fail('LIMIT', 'Too many column values');
  const offsets = i.columns.map(() => 0);
  const rows = Array.from({ length: i.count }, (_, index) => ({
    values: i.columns.map((c, j) => {
      if ((c.mask[index >> 3] ?? 0) & (1 << (index % 8))) return {};
      const name = 'v' + c.type;
      const v = c.values?.[name]?.[offsets[j]++];
      if (v === undefined) fail('INVALID', 'Column length mismatch');
      return { [name]: v };
    }),
  }));
  yield { table: i.table, data: { schema: i.columns, rows } };
}
function* points(r: Request): Generator<Point> {
  if (!r.inserts && !r.rowInserts) fail('UNSUPPORTED', 'Expected a row or column insert');
  function* batches() {
    yield* r.rowInserts?.inserts ?? [];
    for (const i of r.inserts?.inserts ?? []) yield* columns(i);
  }
  for (const { table, data } of batches()) {
    if (!data || !data.schema.length || new Set(data.schema.map((c) => c.name)).size !== data.schema.length)
      fail('INVALID', 'Expected distinct columns');
    for (const row of data.rows) {
      if (row.values.length !== data.schema.length) fail('INVALID', 'Row width mismatch');
      const tags: Point['tags'] = Object.create(null),
        fields: Point['fields'] = Object.create(null);
      let ns: bigint | undefined, time: Point['time'];
      for (const [j, c] of data.schema.entries()) {
        const type = types[c.type];
        if (!type) fail('UNSUPPORTED', 'Unsupported gRPC column type ' + c.type);
        const cell = row.values[j];
        let v = cell['v' + c.type] ?? null;
        if (v === null && Object.keys(cell).length) fail('INVALID', 'Column type mismatch');
        if (v !== null && wire[c.type].endsWith('64')) v = small(BigInt(String(v)));
        if (c.semantic === 2) {
          if (time || !units[type] || v === null) fail('INVALID', 'Expected one non-null timestamp');
          time = { name: c.name, type, first: j === 0 };
          ns = BigInt(v as number | bigint) * units[type];
        } else if (c.semantic === 0) {
          if (type !== 'String') fail('UNSUPPORTED', 'Expected a string tag');
          tags[c.name] = v === null ? null : String(v);
        } else if (c.semantic === 1) {
          if (type === 'Date' && v !== null) v = new Date(Number(v) * 86400000).toISOString().slice(0, 10);
          fields[c.name] = { type, value: v };
        } else fail('INVALID', 'Unknown semantic type');
      }
      if (ns === undefined) fail('INVALID', 'Missing time index');
      yield { table, tags, fields, ns, time, order: data.schema.map((c) => c.name) };
    }
  }
}
export async function startGrpc(db: Greptime, options: ServerOptions, port: number) {
  const server = new Server({ 'grpc.max_receive_message_length': options.maxBodyBytes ?? 64 * 1024 * 1024 });
  async function write(r: Request) {
    const header = r.header,
      auth = header?.authorization?.basic;
    if (options.auth && (auth?.username !== options.auth.username || auth.password !== options.auth.password))
      throw Object.assign(new Error('Authentication required'), { code: status.UNAUTHENTICATED });
    if (header?.catalog && header.catalog !== 'greptime') fail('INVALID', 'Invalid catalog');
    await using session = db.connect(header?.dbname || header?.schema || 'public');
    return session.writePoints(points(r), { mergeMode: 'last_row' });
  }
  function respond(p: Promise<number>, done: sendUnaryData<Response>) {
    p.then(
      (value) => done(null, { header: { status: { code: 0 } }, affectedRows: { value } }),
      (e) =>
        done({ code: typeof e.code === 'number' ? e.code : status.INVALID_ARGUMENT, message: e.message }),
    );
  }
  server.addService(
    { handle: method(false), handleRequests: method(true) },
    {
      handle(call: ServerUnaryCall<Request, Response>, done: sendUnaryData<Response>) {
        respond(write(call.request), done);
      },
      handleRequests(call: ServerReadableStream<Request, Response>, done: sendUnaryData<Response>) {
        respond(
          (async () => {
            let n = 0;
            for await (const req of call) n += await write(req);
            return n;
          })(),
          done,
        );
      },
    },
  );
  const host = options.host ?? '127.0.0.1';
  const address = host.includes(':') ? '[' + host + ']' : host;
  const bound = await new Promise<number>((resolve, reject) =>
    server.bindAsync(address + ':' + port, ServerCredentials.createInsecure(), (err, n) =>
      err ? reject(err) : resolve(n),
    ),
  );
  return { port: bound, close: () => server.forceShutdown() };
}
