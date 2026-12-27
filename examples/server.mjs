import { Greptime } from 'greptime-typescript';
import { startServer } from 'greptime-typescript/server';

const db = await Greptime.open();
try {
  const server = await startServer(db, { httpPort: 0 });
  try {
    const base = 'http://127.0.0.1:' + server.http.port;
    const response = await fetch(base + '/v1/influxdb/write?precision=s', {
      method: 'POST',
      body: 'cpu,host=api usage=20 1',
    });
    if (!response.ok) throw new Error(await response.text());
    const query = await fetch(base + '/v1/prometheus/api/v1/query?query=cpu&time=1');
    if (!query.ok) throw new Error(await query.text());
    console.log((await query.json()).data.result);
  } finally {
    await server.close();
  }
} finally {
  await db.close();
}
