import { strict as assert } from 'node:assert';
import { randomUUID } from 'node:crypto';
import { Greptime } from 'greptime-typescript';
import { startServer } from 'greptime-typescript/server';
import {
  encodeRemoteWriteRequests,
  encodeRemoteReadRequest,
  decodeRemoteReadResponse,
} from 'prometheus-ts/remote';

// Compare public HTTP responses so the checks cover planning, storage and the wire encoder together.
const url = process.env.GREPTIME_REFERENCE_URL;
if (!url) throw new Error('Set GREPTIME_REFERENCE_URL to an isolated GreptimeDB HTTP endpoint');
const database = 'gt_test_' + randomUUID().replaceAll('-', '');
const db = await Greptime.open();
const server = await startServer(db, { httpPort: 0 });
const local = 'http://127.0.0.1:' + server.http.port;
let created = false,
  checks = 0;
async function sql(base, statement, schema = database) {
  const res = await fetch(new URL('/v1/sql?db=' + schema, base), {
    method: 'POST',
    body: new URLSearchParams({ sql: statement }),
  });
  const json = JSON.parse(await res.text(), (_, value, context) =>
    typeof value === 'number' &&
    Number.isInteger(value) &&
    !Number.isSafeInteger(value) &&
    /^-?\d+$/.test(context.source)
      ? BigInt(context.source)
      : value,
  );
  if (!res.ok) throw new Error(base + ' failed on ' + statement + ' — ' + json.error);
  return json.output;
}
async function compare(statement) {
  const expected = await sql(url, statement),
    got = await sql(local, statement);
  assert.deepEqual(got, expected, statement);
  checks++;
}
try {
  const create = 'CREATE DATABASE ' + database;
  await sql(url, create, 'public');
  created = true;
  await sql(local, create, 'public');
  for (const statement of [
    'CREATE TABLE m (ts TIMESTAMP TIME INDEX, host STRING, x DOUBLE, y INT, PRIMARY KEY(host))',
    'DESC m',
    'SHOW TABLES',
    'SHOW FULL TABLES',
    'SHOW CREATE TABLE m',
    "INSERT INTO m VALUES (0,'a',1,2),(15000,'a',4,8),(2000,'b',3,1)",
    'SELECT * FROM m ORDER BY ts',
    'SELECT ts FROM m WHERE ts IN (0,15000) ORDER BY ts',
    "SELECT date_add(ts,'1m'::interval) AS later,date_sub(ts, interval '1 second') AS earlier FROM m ORDER BY ts",
    "SELECT cast('2020-01-01' AS TIMESTAMP) AS t, cast(123 AS TIMESTAMP(9)) AS ns, cast('2020-01-01' AS DATE) AS d",
    "SELECT date_bin('10s'::interval, ts) AS t, avg(x) AS v FROM m GROUP BY t ORDER BY t",
    'SELECT host, count(*), avg(x), min(ts) FROM m WHERE ts >= 0 GROUP BY host ORDER BY host',
    'SELECT ts,host FROM m WHERE ts BETWEEN 1000 AND 15000 ORDER BY ts',
    "SELECT ts, host, min(x) RANGE '10s' AS v FROM m ALIGN '5s' ORDER BY host,ts",
    ...['NULL', 'PREV', 'LINEAR', '0'].map(
      (fill) =>
        "SELECT ts,host,avg(x) RANGE '5s' FILL " +
        fill +
        " AS v FROM m ALIGN '5s' BY (host) ORDER BY host,ts",
    ),
    "SELECT ts,avg(x) RANGE '5s' AS v FROM m ALIGN '5s' TO '1970-01-01 00:00:01' BY () ORDER BY ts",
    "INSERT INTO m (ts,host,y) VALUES (0,'a',4)",
    'SELECT * FROM m ORDER BY host,ts',
    'ALTER TABLE m ADD COLUMN load DOUBLE',
    'SELECT column_name, semantic_type, is_nullable, greptime_data_type FROM information_schema.columns WHERE table_schema = ' +
      "'" +
      database +
      "' AND table_name = 'm' ORDER BY ordinal_position",
    "CREATE TABLE partial (ts TIMESTAMP TIME INDEX, a INT, b STRING) WITH (merge_mode='last_non_null')",
    "INSERT INTO partial VALUES (1000,1,'first'),(1000,2,NULL)",
    'SELECT * FROM partial',
    "CREATE TABLE events (ts TIMESTAMP TIME INDEX, v INT) WITH (append_mode='true')",
    'INSERT INTO events VALUES(0,2),(0,1)',
    'SELECT * FROM events ORDER BY v',
    'CREATE TABLE exact (ts TIMESTAMP(9) TIME INDEX, n BIGINT, d DECIMAL(10,2), s STRING DEFAULT ' + "'ok')",
    'INSERT INTO exact (ts,n,d) VALUES(1700000000123456789,9223372036854775807,12.34)',
    'DESC exact',
    'SELECT * FROM exact',
    'CREATE TABLE coarse (ts TIMESTAMP TIME INDEX, n BIGINT)',
    'INSERT INTO coarse SELECT ts,n FROM exact',
    'INSERT INTO coarse VALUES (to_timestamp(123), 1 + 2)',
    'SELECT * FROM coarse ORDER BY ts',
    'SELECT ts FROM exact WHERE ts=1700000000123456789',
    'CREATE TABLE src_json(ts TIMESTAMP TIME INDEX, j JSON)',
    'CREATE TABLE dest_json(ts TIMESTAMP TIME INDEX, j JSON)',
    "INSERT INTO src_json VALUES (1,'\"abc\"'),(2,'null'),(3,'[1,2,3]'),(4,'{\"x\":23}'),(5,NULL)",
    'INSERT INTO dest_json SELECT * FROM src_json',
    'SELECT * FROM dest_json ORDER BY ts',
    'SELECT count(j) AS n FROM dest_json',
    'TRUNCATE TABLE m',
    'SELECT count(*) AS n FROM m',
  ])
    await compare(statement);
  for (const endpoint of [url, local]) {
    const write = await fetch(new URL('/v1/influxdb/write?db=' + database + '&precision=ms', endpoint), {
      method: 'POST',
      body: 'cpu,host=a value=1.5,ok=true 1000\ncpu,host=b value=2.5 2000\ncpu,host=a value=3.5 1000',
    });
    assert.equal(write.status, 204, await write.text());
  }
  await compare('DESC cpu');
  await compare('SELECT * FROM cpu ORDER BY host');
  const prom = async (base) => {
    const res = await fetch(
      new URL('/v1/prometheus/api/v1/query?db=' + database + '&query=cpu&time=2', base),
    );
    const body = await res.json();
    return body.data.result.map((x) => [x.metric.host, x.value[1]]).sort();
  };
  assert.deepEqual(await prom(local), await prom(url));
  checks++;
  const metric = 'worker_load';
  const labels = [{ name: '__name__', value: metric }];
  const samples = [
    { value: 7 },
    { value: NaN, stale: true },
    { value: 8 },
    { value: NaN },
    { value: Infinity },
    { value: -Infinity },
  ].map((s, i) => ({ ...s, labels, timestamp: (i + 1) * 1000 }));
  const [request] = encodeRemoteWriteRequests(
    { samples, metadata: [], exemplars: [] },
    {
      url: local,
      sendMetadata: false,
      protobufMessage: 'prometheus.WriteRequest',
      mode: 'none',
      writeRelabelConfigs: [],
      queueConfig: { maxSamplesPerSend: 100, maxShards: 1 },
    },
    {},
  );
  const read = encodeRemoteReadRequest(
    [{ start: 0, end: 6000, matchers: [{ name: '__name__', operator: '=', value: metric }] }],
    [0],
  );
  const remote = async (base, op, body) => {
    const res = await fetch(new URL('/v1/prometheus/' + op + '?db=' + database, base), {
      method: 'POST',
      body,
      headers: { 'content-type': 'application/x-protobuf', 'content-encoding': 'snappy' },
    });
    if (!res.ok) throw new Error(await res.text());
    const bytes = Buffer.from(await res.arrayBuffer());
    return op === 'read' ? decodeRemoteReadResponse(bytes, res.headers.get('content-type'), 1) : res.status;
  };
  assert.equal(await remote(local, 'write', request.body), await remote(url, 'write', request.body));
  checks++;
  await compare('SELECT * FROM worker_load ORDER BY greptime_timestamp');
  await compare('SELECT count(greptime_value) AS n FROM worker_load');
  const range = async (base) => {
    const res = await fetch(
      new URL(
        '/v1/prometheus/api/v1/query_range?db=' + database + '&query=' + metric + '&start=1&end=6&step=1s',
        base,
      ),
    );
    assert.equal(res.status, 200);
    return (await res.json()).data;
  };
  assert.deepEqual(await range(local), await range(url));
  checks++;
  assert.deepEqual(await remote(local, 'read', read), await remote(url, 'read', read));
  checks++;
  console.log(checks + ' comparisons passed against ' + url);
} finally {
  try {
    if (created) await sql(url, 'DROP DATABASE ' + database, 'public');
  } finally {
    await server.close();
    await db.close();
  }
}
