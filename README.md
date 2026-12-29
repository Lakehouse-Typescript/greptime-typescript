# greptime-db

Query time-series data with SQL or PromQL in Node.js. Keep metrics, logs and traces in an embedded database or serve them over HTTP, gRPC, MySQL or PostgreSQL.

`greptime-db` is an independent TypeScript implementation of selected GreptimeDB interfaces.

Node.js 22.19+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Two CPU readings are ten seconds apart. To estimate usage halfway between them, run the [embedded SQL example](examples/embedded.mjs) from the repository root.

```sh
npm ci
npm run build
node examples/embedded.mjs
```

The `usage` column reads `20`, `35`, `50`. The query uses `FILL LINEAR` to interpolate the middle value. Try `FILL PREV` to carry the first reading of `20` forward into the middle row.

## Guides

[Query in process](GUIDE.md#query-in-process) · [Run a server](GUIDE.md#run-a-server) · [HTTP and PromQL example](examples/server.mjs) · [Development](GUIDE.md#development)
