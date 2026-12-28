import test from 'node:test';
import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import { Client, DataType, Precision, Table } from '@greptime/ingester';
import pg from 'pg';
import mysql from 'mysql2/promise';
import { IpcStreamReader } from 'datafusion-typescript/arrow';
import {
  encodeRemoteWriteRequests,
  encodeRemoteReadRequest,
  decodeRemoteReadResponse,
} from 'prometheus-ts/remote';
import { Greptime } from 'greptime-db';
import { startServer } from 'greptime-db/server';

async function setup(t, options = {}) {
  const db = await Greptime.open();
  const server = await startServer(db, { httpPort: 0, ...options });
  t.after(async () => {
    await server.close();
    await db.close();
  });
  const url = 'http://127.0.0.1:' + server.http.port;
  const get = (path, init) => fetch(url + path, init);
  const post = (path, body, headers = {}) => get(path, { method: 'POST', body, headers });
  return { db, server, get, post };
}
test('HTTP SQL, CSV, JSON, Arrow and exact integer output share one catalog', async (t) => {
  const { post, get } = await setup(t);
  assert.equal((await (await get('/status')).json()).implementation, 'greptime-db');
  const write = await post(
    '/v1/sql',
    new URLSearchParams({
      sql: "create table m (ts timestamp(9) time index, host string primary key, value double);insert into m values (1700000000123456789,'east,1',3)",
    }),
  );
  assert.deepEqual((await write.json()).output, [{ affectedrows: 0 }, { affectedrows: 1 }]);
  const q = '/v1/sql?sql=select+*+from+m';
  assert.match(await (await get(q)).text(), /1700000000123456789/);
  assert.equal(
    await (await get(q + '&format=csvWithNames')).text(),
    'ts,host,value\n1700000000123456789,"east,1",3.0\n',
  );
  assert.deepEqual(
    (await (await get(q + '&format=influxdb_v1&epoch=ms')).json()).results[0].series[0].values,
    [[1700000000123, 'east,1', 3]],
  );
  assert.equal((await (await get(q + '&format=json')).json()).data[0].value, 3);
  for (const compression of ['lz4', 'zstd', 'uncompressed']) {
    const raw = await get(q + '&format=arrow&compression=' + compression);
    assert.equal(raw.status, 200);
    const reader = await IpcStreamReader.open([new Uint8Array(await raw.arrayBuffer())]);
    const batches = await Array.fromAsync(reader.batches());
    assert.equal(batches[0].column('ts').get(0), 1700000000123456789n);
  }
  const missing = await get('/v1/sql?sql=select+*+from+unknown');
  assert.equal(missing.status, 400);
  assert.equal(missing.headers.get('x-greptime-err-code'), '4001');
  assert.equal((await missing.json()).code, 4001);
  assert.equal((await post('/v1/sql', 'select 1')).status, 415);
});
test('HTTP auth, compressed Influx writes, per-request databases and limits', async (t) => {
  const { post, get, db } = await setup(t, {
    auth: { username: 'demo', password: 'secret' },
    maxBodyBytes: 256,
  });
  assert.equal((await get('/health')).status, 200);
  assert.equal((await get('/v1/sql?sql=select+1')).status, 401);
  await db.exec('create database other');
  const headers = { authorization: 'Basic ' + Buffer.from('demo:secret').toString('base64') };
  const url = '/v1/influxdb/api/v2/write?bucket=other&precision=s';
  const write = await post(url, gzipSync('cpu,host=a v=2 123'), {
    'content-encoding': 'gzip',
    authorization: 'Token demo:secret',
  });
  assert.equal(write.status, 204);
  assert.equal((await post(url, 'x'.repeat(257), headers)).status, 413);
  assert.equal(
    (await post(url, gzipSync('x'.repeat(257)), { ...headers, 'content-encoding': 'gzip' })).status,
    413,
  );
  assert.equal((await get('/v1/sql?sql=select+*+from+cpu', { headers })).status, 400);
  const read = await get('/v1/sql?sql=select+*+from+cpu', {
    headers: { ...headers, 'x-greptime-db-name': 'other' },
  });
  assert.deepEqual((await read.json()).output[0].records.rows, [['a', 2, 123000000000]]);
});
test('official unary and streaming gRPC client writes are visible to pg and mysql2', async (t) => {
  const { server, db } = await setup(t, {
    grpcPort: 0,
    mysqlPort: 0,
    postgresPort: 0,
    auth: { username: 'tester', password: 'secret' },
  });
  const client = new Client(
    Client.create('127.0.0.1:' + server.grpc.port)
      .withDatabase('public')
      .withBasicAuth('tester', 'secret')
      .withTimeout(4000)
      .build(),
  );
  function row(ts, v) {
    return Table.new('sensor')
      .addTagColumn('host', DataType.String)
      .addFieldColumn('value', DataType.Float64)
      .addTimestampColumn('ts', Precision.Millisecond)
      .addRow(['api', v, ts]);
  }
  try {
    assert.equal((await client.write(row(1000, 7.5))).value, 1);
    const stream = client.createStreamWriter();
    await stream.write(row(2000, 8));
    await stream.write(row(3000, 9));
    assert.equal((await stream.finish()).value, 2);
  } finally {
    await client.close();
  }
  const params = { host: '127.0.0.1', user: 'tester', database: 'public', password: 'secret' };
  const postgres = new pg.Client({ ...params, port: server.postgres.port });
  try {
    await postgres.connect();
    const got = await postgres.query('select value,ts from sensor where host=$1 order by ts', ['api']);
    assert.deepEqual(
      got.rows.map((r) => r.value),
      [7.5, 8, 9],
    );
    assert.equal(got.rows[0].ts.getSeconds(), 1);
    await postgres.query('insert into sensor (host,ts,value) values ($1,$2,$3)', ['west', 4000, 10.25]);
  } finally {
    await postgres.end();
  }
  const my = await mysql.createConnection({ ...params, port: server.mysql.port, timezone: 'Z' });
  try {
    const [rows] = await my.execute('select * from sensor where host=?', ['west']);
    assert.deepEqual(rows, [{ host: 'west', value: 10.25, ts: new Date(4000) }]);
    await my.execute('insert into sensor (host,ts,value) values (?,?,?)', ['north', 5000, 11]);
  } finally {
    await my.end();
  }
  assert.equal((await db.query('select count(*) as n from sensor')).rows[0].n, 5);
});
test('Prometheus remote write, query, range, series, labels and remote read', async (t) => {
  const { get, post } = await setup(t);
  const samples = [
    {
      labels: [
        { name: '__name__', value: 'jobs' },
        { name: 'host', value: 'x' },
      ],
      value: 7,
      timestamp: 1000,
    },
  ];
  const [req] = encodeRemoteWriteRequests(
    { samples, metadata: [], exemplars: [] },
    {
      url: 'http://localhost',
      sendMetadata: false,
      protobufMessage: 'prometheus.WriteRequest',
      mode: 'none',
      writeRelabelConfigs: [],
      queueConfig: { maxSamplesPerSend: 100, maxShards: 1 },
    },
    {},
  );
  const headers = { 'content-encoding': 'snappy', 'content-type': 'application/x-protobuf' };
  assert.equal((await post('/v1/prometheus/write', req.body, headers)).status, 204);
  const base = '/v1/prometheus/api/v1/';
  const query = async (path) => (await (await get(base + path)).json()).data;
  assert.deepEqual(await query('query?query=jobs&time=2'), {
    resultType: 'vector',
    result: [{ metric: { __name__: 'jobs', host: 'x' }, value: [2, '7.0'] }],
  });
  assert.deepEqual((await query('query_range?query=jobs&start=1&end=3&step=1s')).result[0].values, [
    [1, '7.0'],
    [2, '7.0'],
    [3, '7.0'],
  ]);
  assert.deepEqual(await query('label/host/values'), ['x']);
  assert.deepEqual(await query('series?match[]=jobs'), [{ __name__: 'jobs', host: 'x' }]);
  const wire = encodeRemoteReadRequest(
    [{ start: 0, end: 2000, matchers: [{ name: '__name__', operator: '=', value: 'jobs' }] }],
    [0],
  );
  const res = await post('/v1/prometheus/read', wire, headers);
  assert.equal(res.status, 200);
  const answer = decodeRemoteReadResponse(
    Buffer.from(await res.arrayBuffer()),
    res.headers.get('content-type'),
    1,
  );
  assert.deepEqual(answer[0][0].samples, samples);
});
test('log ingestion, Loki and OpenTSDB write SQL tables', async (t) => {
  const { db, post } = await setup(t);
  const send = (path, body) => post(path, JSON.stringify(body), { 'content-type': 'application/json' });
  const events = await send('/v1/ingest?table=events&pipeline_name=greptime_identity', [
    { ctx: { id: 1 }, message: 'ok' },
    { ctx: { id: 2 }, message: 'slow' },
  ]);
  assert.equal((await events.json()).output[0].affectedrows, 2);
  assert.deepEqual((await db.query('select "ctx.id" as id from events where message=?', ['slow'])).rows, [
    { id: 2 },
  ]);
  assert.equal(
    (await send('/v1/loki/api/v1/push', { streams: [{ stream: { app: 'api' }, values: [['123', 'ok']] }] }))
      .status,
    200,
  );
  assert.deepEqual((await db.query('select line from loki_logs where app=?', ['api'])).rows, [
    { line: 'ok' },
  ]);
  assert.equal(
    (
      await send('/v1/opentsdb/api/put', {
        metric: 'sys.load',
        timestamp: 1700000000,
        value: 5,
        tags: { host: 'api' },
      })
    ).status,
    204,
  );
  assert.equal(
    (await db.query('select greptime_timestamp from "sys.load"')).rows[0].greptime_timestamp,
    1700000000000,
  );
});

test('OTLP binary gauge, log and span records retain resource labels, IDs and nanoseconds', async (t) => {
  const { db, post } = await setup(t);
  const fixtures = {
    logs: 'ClcKGQoXCgxzZXJ2aWNlLm5hbWUSBwoFbXlhcHASOhI4CRXNhT3+nJcXEAkaBElORk8qCQoHd29ya2luZ0oQFxcXFxcXFxcXFxcXFxcXF1IIHx8fHx8fHx8=',
    metrics: 'Cj8KGQoXCgxzZXJ2aWNlLm5hbWUSBwoFbXlhcHASIhIgCghhLm1ldHJpYyoUChIZFc2FPf6clxchzczMzMzMFEA=',
    traces:
      'ClQKGQoXCgxzZXJ2aWNlLm5hbWUSBwoFbXlhcHASNxI1ChAXFxcXFxcXFxcXFxcXFxcXEggfHx8fHx8fHyoDZ2V0MAI5Fc2FPf6clxdBVQ+VPf6clxc=',
  };
  for (const [path, data] of Object.entries(fixtures)) {
    const res = await post('/v1/otlp/v1/' + path, Buffer.from(data, 'base64'), {
      'content-type': 'application/x-protobuf',
      ...(path === 'traces' ? { 'x-greptime-pipeline-name': 'greptime_trace_v2' } : {}),
    });
    assert.equal(res.status, 200, await res.text());
  }
  const [log] = (await db.query('select * from opentelemetry_logs')).rows;
  assert.equal(log.timestamp, 1700000000123456789n);
  assert.equal(log.body, 'working');
  assert.equal(log.trace_id, '17'.repeat(16));
  assert.equal(log.service_name, 'myapp');
  assert.deepEqual(log.resource_attributes, { 'service.name': 'myapp' });
  const [span] = (await db.query('select * from opentelemetry_traces')).rows;
  assert.equal(span.timestamp_end, 1700000000124456789n);
  assert.equal(span.duration_nano, 1000000);
  assert.equal(span.trace_id, log.trace_id);
  assert.equal(span.span_kind, 'SPAN_KIND_SERVER');
  assert.equal(span.span_name, 'get');
  const [metric] = (await db.query('select * from a_metric')).rows;
  assert.equal(metric.greptime_timestamp, 1700000000123);
  assert.equal(metric.greptime_value, 5.2);
  assert.equal(metric.service_name, 'myapp');
});
