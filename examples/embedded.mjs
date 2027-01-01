// Run `npm run demo` from the repository root.

import { Greptime } from 'greptime-db';

const db = await Greptime.open();
try {
  await db.writeLines('cpu,host=api usage=20 0\ncpu,host=api usage=50 10', { precision: 's' });
  const { rows } = await db.query(
    "SELECT greptime_timestamp AS ts, host, avg(usage) RANGE '5s' FILL LINEAR AS usage FROM cpu ALIGN '5s' ORDER BY ts",
  );
  console.table(rows);
} finally {
  await db.close();
}
