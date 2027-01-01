# Greptime SQL and server workflows

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Query in process](#query-in-process) · [Follow a metric to a trace](#follow-a-metric-to-a-trace) · [Run a server](#run-a-server) · [Development](#development)

This independent implementation targets [GreptimeDB 1.3.3](https://github.com/GreptimeTeam/greptimedb/releases/tag/v1.3.3) for local analytics, development, and integration tests. It uses TypeScript DataFusion for analytical SQL, Prometheus TypeScript for PromQL, and Node's built-in SQLite engine for local storage.

To install the package in another project, run `npm pack` in this checkout and `npm install /path/to/greptime-db-0.1.0.tgz` in the consuming project.

## Query in process

```js
import { Greptime } from 'greptime-db';

const db = await Greptime.open();
try {
  await db.query(`
    CREATE TABLE cpu (
      ts TIMESTAMP TIME INDEX,
      host STRING PRIMARY KEY,
      usage DOUBLE
    )
  `);
  await db.insert('cpu', [
    { ts: 0, host: 'api', usage: 20 },
    { ts: 10000, host: 'api', usage: 50 },
  ]);
  const { rows } = await db.query(`
    SELECT ts, host, avg(usage) RANGE '5s' FILL LINEAR AS usage
    FROM cpu WHERE host = ? ALIGN '5s' ORDER BY ts
  `, ['api']);
  console.log(rows);
} finally {
  await db.close();
}
```

| ts | host | usage |
| ---: | --- | ---: |
| 0 | api | 20 |
| 5000 | api | 35 |
| 10000 | api | 50 |

`ALIGN '5s'` sets the grid spacing. Try `FILL PREV` to carry the last reading forward and get 20 in the middle row. Use `FILL NULL` to keep that row visibly empty.

`Greptime.open('./data')` stores the catalog and rows in a directory. Reopen the same directory to resume. The default database is `public`. Use `db.connect('public')` to get an independent session with its own `USE` setting. Close the server before closing its database. Node.js 22 may print a warning for the built-in SQLite module.

### API

| Operation | Result |
| --- | --- |
| `db.query<T>(sql, params?, options?)` | One statement with typed `rows`, `columns`, and `affectedRows` |
| `db.prepare<T>(sql).query(params?, options?)` | Reusable parameterized SQL |
| `db.run(sql, params?, options?)` | One result per statement, in order |
| `db.exec(sql, params?, options?)` | The last result of a script |
| `db.insert(table, rows)` | Number of input rows committed together |
| `db.writeLines(text, { precision: 'ms' })` | Number of InfluxDB line protocol points written |
| `db.writePoints(points)` and `db.writeSamples(samples)` | Typed points and Prometheus float samples |
| `db.promql(query, { time })` | Instant value, vector, or matrix |
| `db.promql(query, { start, end, step })` | Range result with one series per label set |
| `db.promqlRecords(query, options)` | Range result as SQL records |
| `db.series(matchers?, range?)` | Series with matching labels and samples |
| `db.compact(table?)` | Number of expired records removed |

Pass values through `?` or numbered `$1` placeholders. Use `{ signal, maxRows }` for query cancellation and result limits. Embedded PromQL times and durations use milliseconds. Influx writes default to nanoseconds. SQL timestamps use the unit declared by each column. The API returns safe integers as numbers and larger integers as `bigint`. Bind SQL integers outside the JavaScript safe range as `bigint` or decimal strings. Use `db.insert` for large floating-point measurements.

## Follow a metric to a trace

Send OTLP metrics to `/v1/otlp/v1/metrics` as JSON or protobuf, or send
Prometheus remote write v1 or v2 to `/v1/prometheus/write`. A sample and its
exemplars commit together. The exemplar keeps its own timestamp and value,
plus labels such as `trace_id` and `span_id`. An exact retry creates one
marker. Separate traces at the same millisecond each keep their own marker.

Point a Grafana Prometheus data source at `http://127.0.0.1:4000/v1/prometheus`.
The [Prometheus exemplar API](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-exemplars)
accepts GET and form-encoded POST. It matches the series selectors inside the
panel's PromQL expression, including selectors inside `rate` and aggregations.
For example, after exporting an OTLP metric named `checkout.latency.seconds`, run

```sh
curl -fsSG http://127.0.0.1:4000/v1/prometheus/api/v1/query_exemplars \
  --data-urlencode 'query=checkout_latency_seconds{service_name="checkout"}' \
  --data-urlencode 'start=1700000000' --data-urlencode 'end=1700000060'
```

Each result groups `exemplars` by `seriesLabels`. HTTP timestamps use Unix
seconds and both bounds are inclusive. RFC 3339 bounds work too. Send OTLP
protobuf traces to `/v1/otlp/v1/traces` with
`X-Greptime-Pipeline-Name: greptime_trace_v2` in the same database. In an
embedded session, use Unix milliseconds and bind the returned IDs directly.

```js
const markers = await db.queryExemplars('checkout_latency_seconds', {
  start: 1700000000000, end: 1700000060000,
});
for (const marker of markers) {
  const labels = Object.fromEntries(marker.labels.map(({ name, value }) => [name, value]));
  if (labels.trace_id && labels.span_id) {
    const result = await db.query(
      'SELECT span_name, duration_nano FROM opentelemetry_traces WHERE trace_id = ? AND span_id = ?',
      [labels.trace_id, labels.span_id],
    );
    console.log(marker.value, result.rows);
  }
}
```

`db.writeMetrics({ samples, exemplars })` accepts `prometheus-ts/model` values.
`db.readMetrics(matchers, { start, end })` reads both from one snapshot.
Remote write v2 acknowledges accepted counts, including replayed inputs.
Exemplars follow their metric table's retention, compaction, renames, truncation
and removal. A query examines up to one million indexed entries and returns
up to 100,000 markers. Use a narrower time range for larger histories.

### Query individual trace attributes

Send protobuf spans with `X-Greptime-Pipeline-Name: greptime_trace_v1` and a dedicated table header such as `X-Greptime-Trace-Table-Name: fare_spans`. This layout gives each attribute its own SQL column. Use `greptime_trace_v2` for grouped JSON attributes.

```js
const result = await db.query(
  'SELECT trace_id, timestamp, "span_attributes.request_id" FROM fare_spans WHERE "span_attributes.request_id" = ?',
  [9007199254740993n],
);
```

The flat layout uses the OTLP field type across span, scope and resource attributes. Integer attributes create `Int64` columns across the full signed range. Double attributes create `Float64` columns even when the first value is a whole number. Existing JSON columns for wide integers continue to accept integer attributes.

## Run a server

```sh
npm start -- --data-home ./data
```

The command listens on loopback. In a second terminal, send a measurement and query it.

```sh
curl -fsS --data-binary 'room,site=east temperature=21.5 1000' \
  'http://127.0.0.1:4000/v1/influxdb/write?precision=ms'
curl -fsS --data-urlencode 'sql=SELECT * FROM room' \
  'http://127.0.0.1:4000/v1/sql'
curl -fsS 'http://127.0.0.1:4000/v1/prometheus/api/v1/query?query=room&time=1'
```

| Listener | CLI port | Flag |
| --- | ---: | --- |
| HTTP | 4000 | `--http-port` |
| gRPC inserts | 4001 | `--grpc-port` |
| MySQL | 4002 | `--mysql-port` |
| PostgreSQL | 4003 | `--postgres-port` |

Set a port to `off` to disable a listener or `0` to select an available port. Configure `GREPTIME_USER` and `GREPTIME_PASSWORD` together for authentication. Keep listeners on a trusted local network. Use a TLS proxy and access controls for remote connections.

The programmatic server starts HTTP by default. Add a port for each additional protocol.

```js
import { Greptime } from 'greptime-db';
import { startServer } from 'greptime-db/server';

const db = await Greptime.open();
const server = await startServer(db, { httpPort: 0, grpcPort: 0 });
try {
  console.log(server.http.port, server.grpc.port);
} finally {
  await server.close();
  await db.close();
}
```

For a single query, run `node dist/cli.js query --data-home ./data -e 'SHOW TABLES'`. After installation, use `greptime-db` in place of `node dist/cli.js`. The CLI also accepts SQL scripts on standard input.

## Development

`npm test` builds the code and runs the local integration suite. `npm run check` also checks source formatting, TypeScript types, and an installed tarball. `npm run format` formats source, tests, scripts, and examples.

For optional differential checks, point `GREPTIME_REFERENCE_URL` at a disposable GreptimeDB 1.3.3 instance and run `npm run test:reference`. The script creates a database with a random name, compares HTTP results, and drops that database on exit. The reference server stays separate from the package and regular tests.

See [Features and scope](FEATURES.md) for SQL syntax, endpoint coverage, and operational details.
