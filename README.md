# greptime-db

Query time-series data with SQL or PromQL in Node.js. Keep metrics, logs and traces in an embedded database or serve them over HTTP, gRPC, MySQL or PostgreSQL.

`greptime-db` is an independent TypeScript implementation of selected GreptimeDB interfaces.

Node.js 22.19+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/greptime-db/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Two CPU readings are ten seconds apart. To estimate usage halfway between them, run the [embedded SQL example](examples/embedded.mjs) from the repository root.

```sh
npm ci
npm run build
node examples/embedded.mjs
```

The `usage` column reads `20`, `35`, `50`. The query uses `FILL LINEAR` to interpolate the middle value. Try `FILL PREV` to carry the first reading of `20` forward into the middle row.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `greptime-db`.

Try `node dist/cli.js query --sql "SELECT 35 AS midpoint" --format json` to check the JSON result shape. The [traced search example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/traced-search.md) uses Greptime to inspect timing data.

## Install from source

From the repository root, install this checkout in a temporary project. The last command prints the version of the installed `greptime-db` CLI.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/greptime-db" --version
```

## Guides

[Query in process](GUIDE.md#query-in-process) · [Run a server](GUIDE.md#run-a-server) · [HTTP and PromQL example](examples/server.mjs) · [Development](GUIDE.md#development)
