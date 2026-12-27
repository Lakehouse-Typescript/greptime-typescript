# Greptime TypeScript — Embedded time-series SQL

Write metrics, logs, and traces to a local database and query them with SQL or PromQL. Use the TypeScript API inside a Node.js process, or start listeners for HTTP, gRPC, MySQL, and PostgreSQL clients.

Node.js 22.19+ · [Embedded SQL](#query-in-process) · [Server](#run-a-server) · [Features and scope](FEATURES.md) · [Development](#development) · [Apache 2.0](LICENSE)

This independent implementation targets [GreptimeDB 1.3.3](https://github.com/GreptimeTeam/greptimedb/releases/tag/v1.3.3) for local analytics, development, and integration tests. It uses TypeScript DataFusion for analytical SQL, Prometheus TypeScript for PromQL, and Node's built-in SQLite engine for local storage.

## Quick start

In a checkout, build the package and run both examples.

```sh
npm ci
npm run build
node examples/embedded.mjs
node examples/server.mjs
```

The [embedded example](examples/embedded.mjs) reads CPU usage of 20 at zero seconds and 50 at ten seconds. Linear interpolation puts the midpoint halfway between those values. Look for **35 at five seconds** in the output. The [server example](examples/server.mjs) writes a measurement over HTTP and reads it back with PromQL.

To install the package in another project, run `npm pack` in this checkout and `npm install /path/to/greptime-typescript-0.1.0.tgz` in the consuming project.

## Query in process

```js
import { Greptime } from 'greptime-typescript';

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
import { Greptime } from 'greptime-typescript';
import { startServer } from 'greptime-typescript/server';

const db = await Greptime.open();
const server = await startServer(db, { httpPort: 0, grpcPort: 0 });
try {
  console.log(server.http.port, server.grpc.port);
} finally {
  await server.close();
  await db.close();
}
```

For a single query, run `node dist/cli.js query --data-home ./data -e 'SHOW TABLES'`. The CLI also accepts SQL scripts on standard input.

## Development

`npm test` builds the code and runs the local integration suite. `npm run check` also checks source formatting, TypeScript types, and an installed tarball. `npm run format` formats source, tests, scripts, and examples.

For optional differential checks, point `GREPTIME_REFERENCE_URL` at a disposable GreptimeDB 1.3.3 instance and run `npm run test:reference`. The script creates a database with a random name, compares HTTP results, and drops that database on exit. The reference server stays separate from the package and regular tests.

See [Features and scope](FEATURES.md) for SQL syntax, endpoint coverage, and operational details.
