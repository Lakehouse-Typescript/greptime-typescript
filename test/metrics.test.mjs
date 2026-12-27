import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Greptime } from 'greptime-typescript';

async function open(t) {
  const db = await Greptime.open({ clock: () => 1700000000123 });
  t.after(() => db.close());
  return db;
}
test('Influx escapes, exact nanoseconds, mixed field types and duplicate merging', async (t) => {
  const db = await open(t);
  const data =
    '# office\nroom\\ temp,loc=San\\ Jose status="a,b \\"quoted\\"",active=t,n=18446744073709551615u,v=8.5 1700000000123456789';
  assert.equal(await db.writeLines(data), 1);
  await db.writeLines('room\\ temp,loc=San\\ Jose v=9 1700000000123456789');
  const row = (await db.query('select * from "room temp"')).rows[0];
  assert.deepEqual(row, {
    loc: 'San Jose',
    status: 'a,b "quoted"',
    active: true,
    n: 18446744073709551615n,
    v: 9,
    greptime_timestamp: 1700000000123456789n,
  });
});
test('mixed measurement errors roll back rows and schema changes', async (t) => {
  const db = await open(t);
  await db.writeLines('cpu,x=A v=3i 1');
  await assert.rejects(db.writeLines('newtable v=1 1\ncpu,x=A,z=B v="bad" 2'), /conflict/);
  await assert.rejects(db.writeLines('cpu v=3i 1\ncpu invalid'), /Line 2/);
  assert.deepEqual((await db.query('show tables')).rows, [{ Tables_in_public: 'cpu' }]);
  await db.writeLines('cpu,x=A,zone=Z v=4i 1\ncpu,x=A v=10i 1');
  assert.deepEqual((await db.query('select zone,v from cpu order by v')).rows, [
    { zone: 'Z', v: 4 },
    { zone: null, v: 10 },
  ]);
});
test('Influx writes into SQL tables use the declared units and respect negative epochs', async (t) => {
  const db = await open(t);
  await db.exec('create table stats (ts timestamp(3) time index,host string primary key, load double)');
  await db.writeLines('stats,host=a load=2 -1\nstats,host=a load=3 1555555');
  assert.deepEqual((await db.query('select ts from stats order by ts')).rows, [{ ts: -1 }, { ts: 1 }]);
  await db.writeLines('stats,host=a load=4 15', { precision: 's' });
  assert.equal((await db.query('select ts from stats where load=4')).rows[0].ts, 15000);
});
test('sliding windows start before the first sample and fill gaps independently per key', async (t) => {
  const db = await open(t);
  await db.exec(
    "create table m (ts timestamp time index,host string primary key,x double);insert into m values(0,'a',1),(15000,'a',4),(2000,'b',3)",
  );
  const { rows } = await db.query(
    "select ts,host,min(x) range '10s' fill linear as v from m align '5s' order by host,ts",
  );
  assert.deepEqual(rows.map(Object.values), [
    [-5000, 'a', 1],
    [0, 'a', 1],
    [5000, 'a', 2.5],
    [10000, 'a', 4],
    [15000, 'a', 4],
    [-5000, 'b', 3],
    [0, 'b', 3],
  ]);
  assert.deepEqual(
    (
      await db.query(
        "select ts,max(x) range '5s' as v,count(*) range '5s' as n from m align '5s' by () fill prev order by ts",
      )
    ).rows.map(Object.values),
    [
      [0, 3, 2],
      [5000, 3, 0],
      [10000, 3, 0],
      [15000, 4, 1],
    ],
  );
  assert.deepEqual(
    (
      await db.query(
        "select ts,avg(x) range '5s' * 2 as v from m where host='a' align '5s' to '1970-01-01 00:00:01' by() fill 0 order by ts limit 2",
      )
    ).rows,
    [
      { ts: -4000, v: 2 },
      { ts: 1000, v: 0 },
    ],
  );
  await assert.rejects(db.query("select min(x) range '1s' from m align '0s'"), /positive/);
});
test('PromQL field selection, grouping, rate, lookback, discovery and TQL aliases', async (t) => {
  const db = await open(t);
  await db.writeLines(
    'requests,host=a v=1,total=2i 0\nrequests,host=a v=3,total=10i 5\nrequests,host=b v=5,total=20i 5',
    { precision: 's' },
  );
  const value = await db.promql('sum(requests{__field__="total"})', { time: 5000 });
  assert.equal(value.samples[0].value, 30);
  const rate = await db.promql('rate(requests{host="a"}[10s])', { time: 5000 });
  assert.equal(rate.samples[0].value, 0.3);
  assert.equal((await db.promql('requests', { time: 305000 })).samples.length, 0);
  const range = await db.promql('sum(requests)', { start: 0, end: 5000, step: 5000 });
  assert.deepEqual(
    range.series[0].samples.map((s) => s.value),
    [1, 8],
  );
  assert.equal((await db.series()).length, 2);
  const tql = await db.query('TQL EVAL (0, 5, \'5s\') requests{host="a",__field__="total"} AS bytes');
  assert.deepEqual(tql.rows, [
    { host: 'a', bytes: 2, greptime_timestamp: 0 },
    { host: 'a', bytes: 10, greptime_timestamp: 5000 },
  ]);
});
test('stale markers end lookback and survive restart, partial writes and schema changes', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'greptime-prom-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const labels = [{ name: '__name__', value: 'requests' }];
  const samples = [
    { value: 7 },
    { value: NaN, stale: true },
    { value: 8 },
    { value: NaN },
    { value: Infinity },
    { value: -Infinity },
  ].map((s, i) => ({ ...s, labels, timestamp: 1000 * (i + 1) }));
  const writer = await Greptime.open(path);
  try {
    assert.equal(await writer.writeSamples(samples), samples.length);
    await writer.exec(
      'alter table requests add column extra int default 1; insert into requests (greptime_timestamp,extra) values (2000,2)',
    );
  } finally {
    await writer.close();
  }
  const db = await Greptime.open(path);
  t.after(() => db.close());
  assert.deepEqual((await db.series())[0].samples, samples);
  assert.equal((await db.promql('requests', { time: 2500 })).samples.length, 0);
  assert.deepEqual(
    (await db.promql('requests', { start: 1000, end: 6000, step: 1000 })).series[0].samples.map(
      (s) => s.value,
    ),
    [7, 8, NaN, Infinity, -Infinity],
  );
  assert.deepEqual((await db.query('select count(greptime_value) as n from requests')).rows, [{ n: 6 }]);
  await db.writeSamples([{ labels, timestamp: 2000, value: NaN }]);
  assert.equal((await db.series())[0].samples[1].stale, undefined);
  assert.ok(Number.isNaN((await db.promql('requests', { time: 2500 })).samples[0].value));
});
