import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import protobuf from 'protobufjs';
import { createExemplar, normalizeLabels } from 'prometheus-ts/model';
import {
  encodeRemoteReadRequest,
  encodeRemoteReadSamplesBody,
  encodeRemoteWriteRequests,
} from 'prometheus-ts/remote';
import { Greptime } from 'greptime-db';
import { startServer } from 'greptime-db/server';

const trace = '000102030405060708090a0b0c0d0e0f';
const span = '0011223344556677';
const queryPath = '/v1/prometheus/api/v1/query_exemplars';
const metricPath = '/v1/otlp/v1/metrics';
const json = { 'content-type': 'application/json' };
const binary = { 'content-type': 'application/x-protobuf' };
const snappy = { ...binary, 'content-encoding': 'snappy' };
const requestTime = '1700000000123456789';
const timestamp = 1700000000123;

async function fixture(t, options = {}) {
  const db = await Greptime.open(options);
  const server = await startServer(db, { httpPort: 0 });
  const close = async () => {
    await server.close();
    await db.close();
  };
  t.after(close);
  const url = 'http://127.0.0.1:' + server.http.port;
  const get = (path) => fetch(url + path);
  const post = (path, body, headers) => fetch(url + path, { method: 'POST', body, headers });
  async function query(query, options = {}, form = false) {
    const params = new URLSearchParams({ query, ...options });
    const result = form ? await post(queryPath, params) : await get(queryPath + '?' + params);
    const body = await result.json();
    assert.equal(result.status, 200, JSON.stringify(body));
    assert.equal(body.status, 'success');
    return body.data;
  }
  return { db, get, post, query, close };
}

function series(name, tags = {}) {
  return normalizeLabels(
    Object.entries({ __name__: name, ...tags }).map(([name, value]) => ({ name, value })),
  );
}
function mark(seriesLabels, timestamp, value = 2, id = trace) {
  return createExemplar({ seriesLabels, labels: [{ name: 'trace_id', value: id }], value, timestamp });
}
function remote(batch, v2) {
  const protobufMessage = v2 ? 'io.prometheus.write.v2.Request' : 'prometheus.WriteRequest';
  const [request] = encodeRemoteWriteRequests(
    { ...batch, metadata: [] },
    {
      url: 'http://localhost',
      sendExemplars: true,
      sendMetadata: false,
      protobufMessage,
      mode: 'none',
      writeRelabelConfigs: [],
      queueConfig: { maxSamplesPerSend: 100, maxShards: 1 },
    },
    {},
  );
  return [request.body, { ...snappy, 'content-type': 'application/x-protobuf;proto=' + protobufMessage }];
}

const observed = {
  timeUnixNano: requestTime,
  asDouble: 0.42,
  traceId: trace,
  spanId: span,
  filteredAttributes: [{ key: 'order', value: { stringValue: 'A17' } }],
};
function otlp(metric) {
  return JSON.stringify({
    resourceMetrics: [
      {
        resource: { attributes: [{ key: 'service.name', value: { stringValue: 'checkout' } }] },
        scopeMetrics: [{ metrics: [metric] }],
      },
    ],
  });
}

// Generate OTLP protobuf envelopes with the public metric and trace field numbers.
const wire = protobuf.parse(`syntax="proto3";
  message Export { repeated Resource resources = 1; }
  message Resource { repeated Scope scopes = 2; }
  message Scope { repeated bytes records = 2; }
  message Span { bytes trace=1; bytes span=2; string name=5; fixed64 start=7; fixed64 end=8; }
  message Metric { string name=1; Gauge gauge=5; }
  message Gauge { repeated Point points=1; }
  message Point { fixed64 time=3; double value=4; repeated Exemplar exemplars=5; }
  message Exemplar { fixed64 time=2; double value=3; bytes span=4; bytes trace=5; }
`).root;
function message(type, data) {
  const encode = (type, value) => {
    const codec = wire.lookupType(type);
    return codec.encode(codec.fromObject(value)).finish();
  };
  return encode('Export', { resources: [{ scopes: [{ records: [encode(type, data)] }] }] });
}

test('OTLP metrics correlate to a span after reopening, using the exemplar timestamp and exact IDs', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'greptime-exemplars-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const first = await fixture(t, { path });
  const data = otlp({
    name: 'checkout.latency.seconds',
    gauge: {
      dataPoints: [{ timeUnixNano: '1700000001000000000', asDouble: 1.5, exemplars: [observed] }],
    },
  });
  for (let i = 0; i < 2; i++) {
    const response = await first.post(metricPath, gzipSync(data), { ...json, 'content-encoding': 'gzip' });
    assert.equal(response.status, 200, await response.text());
  }
  const ids = { trace: Buffer.from(trace, 'hex'), span: Buffer.from(span, 'hex') };
  const spanBody = message('Span', {
    ...ids,
    start: requestTime,
    end: '1700000000124456789',
    name: 'checkout',
  });
  const sent = await first.post('/v1/otlp/v1/traces', spanBody, {
    ...binary,
    'x-greptime-pipeline-name': 'greptime_trace_v2',
  });
  assert.equal(sent.status, 200, await sent.text());
  const gauge = message('Metric', {
    name: 'worker.lag',
    gauge: {
      points: [
        { time: '1700000001000000000', value: 8, exemplars: [{ ...ids, time: requestTime, value: 7 }] },
      ],
    },
  });
  const proto = await first.post(metricPath, gauge, binary);
  assert.equal(proto.status, 200, await proto.text());
  await first.close();
  const { db, query } = await fixture(t, { path });
  const metric = 'checkout_latency_seconds';
  const hit = await query(
    `sum(rate(${metric}{job=~"check.*"}[5m])) or ${metric}`,
    {
      start: '2023-11-14T22:13:20.123Z',
      end: '1700000000.123',
    },
    true,
  );
  assert.deepEqual(hit, [
    {
      seriesLabels: { __name__: metric, service_name: 'checkout', job: 'checkout' },
      exemplars: [
        {
          labels: { order: 'A17', trace_id: trace, span_id: span },
          value: '0.42',
          timestamp: 1700000000.123,
        },
      ],
    },
  ]);
  const { trace_id, span_id } = hit[0].exemplars[0].labels;
  const result = await db.query(
    'SELECT span_name, duration_nano FROM opentelemetry_traces WHERE trace_id=? AND span_id=?',
    [trace_id, span_id],
  );
  assert.deepEqual(result.rows, [{ span_name: 'checkout', duration_nano: 1000000 }]);
  assert.deepEqual(await query(metric, { start: '1700000000.124' }), []);
  assert.deepEqual(await query(metric, { end: '1700000000.122' }), []);
  assert.deepEqual((await query('worker_lag'))[0].exemplars, [
    {
      labels: { trace_id: trace, span_id: span },
      value: '7',
      timestamp: 1700000000.123,
    },
  ]);
  assert.equal((await db.query('SELECT * FROM checkout_latency_seconds')).rows.length, 1);
});

test('OTLP classic histogram exemplars follow their matching bucket through a Grafana-style query', async (t) => {
  const { post, query } = await fixture(t);
  const body = otlp({
    name: 'request.duration',
    histogram: {
      aggregationTemporality: 2,
      dataPoints: [
        {
          timeUnixNano: '1700000001000000000',
          count: '2',
          sum: 2.42,
          explicitBounds: [0.5, 1],
          bucketCounts: ['1', '0', '1'],
          exemplars: [observed, { ...observed, asDouble: 2, spanId: '0011223344556688' }],
        },
      ],
    },
  });
  const result = await post(metricPath, body, json);
  assert.equal(result.status, 200, await result.text());
  const buckets = await query(
    'histogram_quantile(0.95, sum by (le) (rate(request_duration_bucket{service_name="checkout"}[1m])))',
  );
  assert.deepEqual(
    buckets.map(({ seriesLabels, exemplars }) => [seriesLabels.le, exemplars[0].value]).sort(),
    [
      ['+Inf', '2'],
      ['0.5', '0.42'],
    ],
  );
  assert.deepEqual(await query('request_duration_bucket{le="1"}'), []);
});

for (const v2 of [false, true]) {
  test(
    'remote write v' +
      (v2 ? 2 : 1) +
      ' accepts exemplar-only series, retries and distinct traces at one time',
    async (t) => {
      const { post, query, db } = await fixture(t);
      const labels = series('jobs', { host: 'west' });
      const samples = [{ labels, timestamp: 2000, value: 17 }];
      const exemplars = [mark(labels, 1500, 3), mark(labels, 1500, 4, 'other'), mark(labels, 1600, 5)];
      for (const batch of [
        { samples: [], exemplars: [mark(labels, 1000)] },
        { samples, exemplars },
        { samples, exemplars },
      ]) {
        const response = await post('/v1/prometheus/write', ...remote(batch, v2));
        assert.equal(response.status, 204, await response.text());
        if (v2) {
          assert.equal(
            response.headers.get('x-prometheus-remote-write-samples-written'),
            String(batch.samples.length),
          );
          assert.equal(
            response.headers.get('x-prometheus-remote-write-exemplars-written'),
            String(batch.exemplars.length),
          );
        }
        assert.equal((await db.query('SELECT * FROM jobs')).rows.length, batch.samples.length);
      }
      const result = await query('jobs{host!="east",missing=""} or {__name__=~"jo.*",host=~"we.+"}', {
        start: 1,
        end: 1.6,
      });
      assert.equal(result.length, 1);
      assert.deepEqual(result[0].seriesLabels, { __name__: 'jobs', host: 'west' });
      assert.deepEqual(
        result[0].exemplars.map((x) => x.timestamp),
        [1, 1.5, 1.5, 1.6],
      );
      assert.deepEqual(result[0].exemplars.map((x) => x.value).sort(), ['2', '3', '4', '5']);
      assert.deepEqual(await query('jobs{host!~"west|east"}'), []);
      const queries = [
        { start: 1500, end: 2500, matchers: [{ name: '__name__', operator: '=', value: 'jobs' }] },
      ];
      const response = await post('/v1/prometheus/read', encodeRemoteReadRequest(queries, [0]), snappy);
      const expected = encodeRemoteReadSamplesBody(
        {
          selectRawRange: () => [{ labels, samples }],
          selectExemplars: () => exemplars,
        },
        queries,
        {},
      );
      assert.equal(response.status, 200);
      assert.deepEqual(Buffer.from(await response.arrayBuffer()), expected);
    },
  );
}

test('selectors, grouped series, form bounds, tenant routing and bad input use Prometheus semantics', async (t) => {
  const { get, query, db } = await fixture(t);
  await db.exec('create database analytics');
  const other = db.connect('analytics');
  t.after(() => other.close());
  const east = series('jobs', { host: 'east' }),
    west = series('jobs', { host: 'west' });
  await other.writeMetrics({
    samples: [],
    exemplars: [
      mark(west, 900, -0),
      mark(east, 1100, Infinity),
      mark(west, 700, NaN),
      mark(west, 800, -Infinity),
    ],
  });
  assert.deepEqual(await query('jobs'), []);
  const hits = await query('jobs{__database__="analytics",__field__="greptime_value"}');
  assert.deepEqual(
    hits.map((x) => x.seriesLabels.host),
    ['east', 'west'],
  );
  assert.deepEqual(
    hits.flatMap((x) => x.exemplars.map((e) => e.value)),
    ['+Inf', 'NaN', '-Inf', '-0'],
  );
  assert.deepEqual(await query('jobs', { db: 'analytics' }), hits);
  assert.deepEqual(await query('jobs{__database__="analytics",__field__="other"}'), []);
  assert.deepEqual(await query('1+2', { db: 'analytics' }), []);
  for (const params of [
    {},
    { query: 'jobs{bad=~"["}' },
    { query: 'jobs', start: 'too soon' },
    { query: 'jobs', start: 2, end: 1 },
    { query: 'jobs{__database__=~".+"}' },
  ]) {
    const response = await get(queryPath + '?' + new URLSearchParams(params));
    assert.equal(response.status, 400, JSON.stringify(params));
    const body = await response.json();
    assert.equal(body.status, 'error');
    assert.equal(body.errorType, 'bad_data');
  }
});

test('table and schema retention, compaction, rename, truncate and drop apply to exemplar history', async (t) => {
  let now = 2000;
  const { db } = await fixture(t, { clock: () => now });
  const labels = series('jobs', { host: 'west' });
  const write = () =>
    db.writeMetrics({ samples: [], exemplars: [mark(labels, 999), mark(labels, 1000), mark(labels, 1001)] });
  await write();
  await db.exec("ALTER TABLE jobs SET 'ttl'='1s'");
  assert.deepEqual(
    (await db.queryExemplars('jobs')).map((x) => x.timestamp),
    [1000, 1001],
  );
  await db.compact('jobs');
  await db.exec("ALTER TABLE jobs SET 'ttl'='forever'");
  assert.equal((await db.queryExemplars('jobs')).length, 2);
  await db.exec('ALTER TABLE jobs RENAME TO renamed');
  assert.deepEqual(await db.queryExemplars('jobs'), []);
  assert.equal((await db.queryExemplars('renamed')).length, 2);
  await db.exec('truncate renamed');
  assert.deepEqual(await db.queryExemplars('renamed'), []);
  await write();
  await db.exec('drop table jobs');
  await write();
  assert.equal((await db.queryExemplars('jobs')).length, 3);
  await db.exec("ALTER TABLE jobs UNSET 'ttl'");
  await db.exec("ALTER DATABASE public SET 'ttl'='1s'");
  now = 2002;
  assert.deepEqual(await db.queryExemplars('jobs'), []);
});

test('sample and exemplar commits roll back together on a late storage error', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'greptime-rollback-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const { db, post } = await fixture(t, { path });
  const labels = series('trips');
  const faults = new DatabaseSync(join(path, 'greptime.sqlite'));
  try {
    faults.exec(
      "CREATE TRIGGER interrupted BEFORE INSERT ON exemplars WHEN NEW.ts=2000 BEGIN SELECT RAISE(ABORT,'second marker failed'); END",
    );
    const request = remote(
      {
        samples: [{ labels, timestamp: 3000, value: 3 }],
        exemplars: [mark(labels, 1000), mark(labels, 2000)],
      },
      false,
    );
    const failed = await post('/v1/prometheus/write', ...request);
    assert.equal(failed.status, 400);
    assert.match(await failed.text(), /second marker failed/);
    assert.deepEqual(await db.queryExemplars('trips'), []);
    assert.deepEqual(await db.series(), []);
    assert.equal(faults.prepare('SELECT count(*) AS n FROM exemplars').get().n, 0);
    faults.exec('DROP TRIGGER interrupted');
    assert.equal((await post('/v1/prometheus/write', ...request)).status, 204);
    assert.equal((await db.queryExemplars('trips')).length, 2);
  } finally {
    faults.close();
  }
});

test('bounded scans honor cancellation and leave the next query usable', async (t) => {
  const { db } = await fixture(t);
  const labels = series('queue_depth', { host: 'east' });
  const exemplars = Array.from({ length: 5000 }, (_, i) => mark(labels, i));
  await db.writeMetrics({ samples: [], exemplars });
  const controller = new AbortController();
  const reason = new Error('dashboard closed');
  const pending = db.queryExemplars('queue_depth', { signal: controller.signal });
  setImmediate(() => controller.abort(reason));
  await assert.rejects(pending, (error) => error === reason);
  const remaining = await db.queryExemplars('queue_depth', { start: 4998, end: 4999 });
  assert.deepEqual(
    remaining.map((x) => x.timestamp),
    [4998, 4999],
  );
});
