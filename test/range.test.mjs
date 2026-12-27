import assert from 'node:assert/strict';
import test from 'node:test';
import { Greptime } from 'greptime-typescript';

test('linear fill stays finite between opposite Float64 extremes', async (t) => {
  const db = await Greptime.open();
  t.after(() => db.close());
  await db.writeLines('sensor value=-1e308 0\nsensor value=1e308 20', { precision: 's' });
  const { rows } = await db.query(
    "SELECT max(value) RANGE '5s' FILL LINEAR AS reading FROM sensor ALIGN '5s' ORDER BY greptime_timestamp",
  );
  assert.deepEqual(
    rows.map((row) => row.reading),
    [-1e308, -5e307, 0, 5e307, 1e308],
  );
});
