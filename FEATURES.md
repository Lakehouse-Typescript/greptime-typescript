# Features and scope

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Storage and row identity](#storage-and-row-identity) · [SQL](#sql) · [Network interfaces](#network-interfaces) · [Compatibility boundary](#compatibility-boundary)

[GreptimeDB SQL](https://docs.greptime.com/reference/sql/) · [HTTP protocol](https://docs.greptime.com/user-guide/protocols/http/) · [Range queries](https://docs.greptime.com/reference/sql/range/)

## Storage and row identity

Each table has one non-null timestamp column declared with `TIME INDEX`. Optional primary-key columns identify the series. Two writes with the same series and timestamp follow the table's merge policy.

| Table option | Behavior |
| --- | --- |
| `merge_mode='last_row'` | A new row replaces the previous row. SQL tables use this default. |
| `merge_mode='last_non_null'` | Each field keeps its latest populated value. Influx-created tables use this default. |
| `append_mode='true'` | All rows remain visible, including duplicate keys. Log and trace ingestion uses this mode. |
| `ttl='7d'` | Queries hide expired rows and `compact()` reclaims them. A table setting overrides its database TTL. |

Use `WITH (merge_mode='last_non_null', ttl='7d')` after the table definition. Embedded tests can supply `Greptime.open({ clock: () => nowMs })` for deterministic retention and write defaults.

A directory contains an SQLite database with a transactional catalog, serialized row values, series keys, and a timestamp index. Disk databases use write-ahead logging. Each SQL statement and each ingestion batch commits independently. A rollback restores both the previous schema and the previous rows. Sessions on one handle serialize work to keep a stable read snapshot. For concurrent clients, share the database through one server.

## SQL

- Create, select, alter, and drop databases. Create, alter, describe, rename, truncate, and drop tables. Define and query views.
- Insert values, bind parameters, insert from a query, and delete matching rows from deduplicating tables.
- Inspect tables through `SHOW TABLES`, `SHOW CREATE TABLE`, `DESC`, `SHOW COLUMNS`, and the `tables`, `columns`, `views`, and `schemata` relations in `information_schema`.
- Query with projections, joins, CTEs, grouping, window functions, ordering, limits, and DataFusion scalar and aggregate functions.
- Use `RANGE` and `ALIGN` on a base table with optional `WHERE`, alignment origin, grouping columns, ordering, and limits. The default grouping uses the primary key. `BY ()` combines all series. A window includes its start and excludes its end. `FILL` accepts `NULL`, `PREV`, `LINEAR`, and numeric constants. Each group fills from its first to its last occupied slot.
- Run PromQL with `TQL EVAL (0, 60, '5s') cpu{host="api"} AS usage`. Numeric start and end values here use Unix seconds.

The column types include signed and unsigned integers, floating point, decimal, boolean, strings, binary, JSON, dates, and timestamps at second, millisecond, microsecond, and nanosecond precision. The embedded API uses decimal text for decimals, ISO calendar text for dates, and integer ticks for timestamps. HTTP SQL emits calendar dates as days since the Unix epoch. HTTP JSON keeps full integer digits on the wire. Choose Arrow for precision-sensitive JavaScript consumers.

## Network interfaces

| Path or protocol | Supported operations |
| --- | --- |
| `/v1/sql` | GET or form-encoded POST. The `sql` field accepts scripts. Select a database with `db` or `X-Greptime-DB-Name`. |
| `/v1/influxdb/write`, `/v1/influxdb/api/v2/write` | POST line protocol. Supports tag and field escaping, quoted strings, booleans, signed and unsigned integers, floats, database selection, precision, automatic tables and column evolution. |
| `/v1/prometheus/write`, `/v1/prometheus/read` | Snappy protobuf float samples and exemplars, v1 and v2 writes, sample-based reads, stale markers, NaN and infinities |
| `/v1/prometheus/api/v1/` | `query`, `query_range`, [`query_exemplars`](GUIDE.md#follow-a-metric-to-a-trace), `series`, `labels`, and `label/{name}/values` |
| `/v1/promql` | PromQL range queries returned in SQL result formats |
| `/v1/opentsdb/api/put` | JSON points or arrays |
| `/v1/ingest` | `table` and `pipeline_name=greptime_identity` for JSON objects, arrays, JSON lines, and text |
| `/v1/loki/api/v1/push` | JSON streams with optional structured metadata |
| `/v1/otlp/v1/metrics` | Protobuf and JSON metrics translated to Prometheus float series with durable trace and span exemplars |
| `/v1/otlp/v1/logs` | Protobuf logs with service, scope, IDs, timestamps, severity, body, and attributes |
| `/v1/otlp/v1/traces` | Protobuf spans. Set `X-Greptime-Pipeline-Name` to `greptime_trace_v2` for grouped attributes or `greptime_trace_v1` for flattened attributes. |
| `/health`, `/status`, `/metrics` | Health, implementation information, and HTTP counters |
| gRPC | GreptimeDatabase Handle and HandleRequests for scalar row and column inserts with string tags |
| MySQL and PostgreSQL | SQL statements, per-connection database selection, typed result columns, and bound queries |

HTTP SQL formats include `greptimedb_v1`, `json`, `influxdb_v1`, `csv`, `csvWithNames`, `csvWithNamesAndTypes`, `table`, `null`, and `arrow`. Arrow streams support `compression=lz4` and `compression=zstd`. Gzip request bodies use the same decoded size limit as plain requests, 64 MiB by default. The server supports Basic credentials for HTTP and the Greptime gRPC header, Influx tokens, MySQL password authentication, and PostgreSQL SCRAM.

## Compatibility boundary

This package targets a single machine and trusted local clients. It uses its own storage format. The upstream server provides distributed regions, native Mito files, object storage, replication, Arrow Flight bulk operations, custom pipeline execution, and cluster administration.

Queries return materialized results. Choose bounded time filters and projections for large tables. Range queries allow up to two million sample-window pairs and one million filled windows. PromQL range requests allow up to 11,001 evaluation points. Use `__field__` to select a numeric field, and `__database__` to choose a database. Prometheus results use the first matching numeric field, while a direct TQL selector can return several fields. PromQL samples use millisecond time and floating-point values.

The [reference suite](scripts/reference.mjs) compares a focused set of statements and protocol responses with a live server. The [local tests](test) cover the embedded API, persistence, query behavior, error handling, binary formats, and client interoperability.
