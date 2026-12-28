# greptime-db — Embedded time-series SQL and PromQL

Store metrics, logs and traces in a local Node.js database. Query them in process with SQL or PromQL, or connect clients over HTTP, gRPC, MySQL or PostgreSQL.

`greptime-db` is an independent TypeScript implementation of selected GreptimeDB interfaces.

Node.js 22.19+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Run the [embedded SQL example](examples/embedded.mjs) from the repository root.

```sh
npm ci
npm run build
node examples/embedded.mjs
```

The example writes CPU readings of 20 and 50 ten seconds apart. The query uses `FILL LINEAR` to estimate the value at five seconds. Look for `35` in the middle row.

## Guides

[Query in process](GUIDE.md#query-in-process) · [Run a server](GUIDE.md#run-a-server) · [HTTP and PromQL example](examples/server.mjs) · [Development](GUIDE.md#development)
