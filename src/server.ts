import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { createServer } from 'node:http';
import type { Greptime } from './database.js';
import { mysql, postgres } from './wire.js';
import { startGrpc } from './grpc.js';
import { httpHandler } from './http.js';

export interface ServerOptions {
  host?: string;
  httpPort?: number | false;
  grpcPort?: number | false;
  mysqlPort?: number | false;
  postgresPort?: number | false;
  maxBodyBytes?: number;
  auth?: { username: string; password: string };
}
export interface GreptimeServer extends AsyncDisposable {
  http: AddressInfo | null;
  mysql: AddressInfo | null;
  postgres: AddressInfo | null;
  grpc: { port: number } | null;
  close(): Promise<void>;
}
export async function startServer(db: Greptime, options: ServerOptions = {}): Promise<GreptimeServer> {
  const cleanup: Array<() => void | Promise<void>> = [];
  let closed: Promise<void> | undefined;
  const close = () =>
    (closed ??= Promise.allSettled(cleanup.map((fn) => Promise.resolve().then(fn))).then((results) => {
      const failed = results.find((r) => r.status === 'rejected');
      if (failed) throw failed.reason;
    }));
  const result: GreptimeServer = {
    http: null,
    mysql: null,
    postgres: null,
    grpc: null,
    close,
    [Symbol.asyncDispose]: close,
  };
  const {
    host = '127.0.0.1',
    httpPort = 4000,
    grpcPort = false,
    mysqlPort = false,
    postgresPort = false,
  } = options;
  try {
    if (httpPort !== false) {
      const server = createServer(httpHandler(db, options));
      server.listen(httpPort, host);
      await once(server, 'listening');
      cleanup.push(
        () =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
            server.closeAllConnections();
          }),
      );
      result.http = server.address() as AddressInfo;
    }
    if (mysqlPort !== false) {
      const server = mysql(db, options, mysqlPort);
      result.mysql = (await server.listen()) as AddressInfo;
      cleanup.push(() => server.close());
    }
    if (postgresPort !== false) {
      const server = postgres(db, options, postgresPort);
      result.postgres = (await server.listen()) as AddressInfo;
      cleanup.push(() => server.close());
    }
    if (grpcPort !== false) {
      const server = await startGrpc(db, options, grpcPort);
      result.grpc = { port: server.port };
      cleanup.push(() => server.close());
    }
    if (!cleanup.length) throw new Error('Enable at least one listener');
    return result;
  } catch (e) {
    await close();
    throw e;
  }
}
