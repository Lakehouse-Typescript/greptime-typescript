#!/usr/bin/env node
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import { stdin, stdout } from 'node:process';
import { Greptime } from './database.js';
import { serializeResults } from './output.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === 'greptime-ts' || invokedName === 'greptime-typescript'
    ? invokedName
    : 'greptime-db';

const help = [
  'Usage:',
  `  ${cliName} query [--sql SQL] [--data-home DIR] [--db public] [--format table]`,
  `  ${cliName} standalone start [--data-home DIR] [--host 127.0.0.1]`,
  '',
  'Listener ports:',
  '  --http-port 4000   --grpc-port 4001   --mysql-port 4002   --postgres-port 4003',
  'Use off to disable a protocol or 0 to ask the OS for a free port.',
  'Set GREPTIME_USER and GREPTIME_PASSWORD together to require authentication.',
  'The query command also reads a SQL script from standard input.',
  '',
  '  -h, --help     Show this help',
  '  -V, --version  Print the installed version',
  '',
  'Example:',
  `  ${cliName} query --sql "SELECT 1" --format json`,
].join('\n');
function port(v: string) {
  if (v === 'off') return false;
  if (!/^\d+$/.test(v) || Number(v) > 65535) throw new Error('Expected a port between 0 and 65535 or off');
  return Number(v);
}
async function main() {
  const { values: v, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'V' },
      'data-home': { type: 'string' },
      db: { type: 'string', default: 'public' },
      format: { type: 'string', default: 'table' },
      sql: { type: 'string', short: 'e' },
      host: { type: 'string', default: '127.0.0.1' },
      'http-port': { type: 'string', default: '4000' },
      'grpc-port': { type: 'string', default: '4001' },
      'mysql-port': { type: 'string', default: '4002' },
      'postgres-port': { type: 'string', default: '4003' },
    },
  });
  const command = positionals.join(' ');
  if (v.version) {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(`greptime-db ${version}`);
    return;
  }
  if (v.help || (!command && !v.sql && stdin.isTTY)) {
    console.log(help);
    return;
  }
  if (command === 'standalone start' || command === 'serve') {
    const username = process.env.GREPTIME_USER,
      password = process.env.GREPTIME_PASSWORD;
    if ((username !== undefined || password !== undefined) && (!username || !password))
      throw new Error('Set both GREPTIME_USER and GREPTIME_PASSWORD');
    const { startServer } = await import('./server.js');
    await using db = await Greptime.open(v['data-home'] ?? './data');
    await using server = await startServer(db, {
      host: v.host,
      httpPort: port(v['http-port']),
      grpcPort: port(v['grpc-port']),
      mysqlPort: port(v['mysql-port']),
      postgresPort: port(v['postgres-port']),
      auth: username && password ? { username, password } : undefined,
    });
    for (const name of ['http', 'grpc', 'mysql', 'postgres'] as const) {
      const info = server[name];
      if (info) console.log(name + ' listening on ' + v.host + ':' + info.port);
    }
    await new Promise<void>((resolve) => {
      const stop = () => {
        process.off('SIGINT', stop);
        process.off('SIGTERM', stop);
        resolve();
      };
      process.on('SIGINT', stop);
      process.on('SIGTERM', stop);
    });
    return;
  }
  if (command !== 'query' && command !== '') throw new Error(help);
  let sql = v.sql;
  if (sql === undefined) {
    if (stdin.isTTY) throw new Error(help);
    sql = '';
    stdin.setEncoding('utf8');
    for await (const chunk of stdin) sql += chunk;
  }
  await using db = await Greptime.open({ path: v['data-home'], database: v.db });
  const params = new URLSearchParams({ format: v.format });
  for (const result of await db.run(sql)) {
    const { body, contentType } = serializeResults([result], params, 0);
    stdout.write(body);
    if (contentType === 'application/json') stdout.write('\n');
  }
}
main().catch((e) => {
  if (e instanceof Error && 'code' in e && e.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    e.message = e.message.split('. To specify a positional argument')[0] + `\nRun ${cliName} --help for usage.`;
  }
  console.error(e instanceof Error ? e.message : String(e));
  process.exitCode = 1;
});
