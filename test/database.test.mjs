import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Greptime, GreptimeError } from 'greptime-typescript';

const schema = '(host STRING, ts TIMESTAMP TIME INDEX, cpu DOUBLE, temp INT, PRIMARY KEY(host))';
async function open(t, opts) {
  const db = await Greptime.open(opts);
  t.after(() => db.close());
  return db;
}
test('requires a single non-null time index separate from the primary key', async (t) => {
  const db = await open(t);
  for (const sql of [
    '(host string)',
    '(t bigint time index)',
    '(t timestamp null time index)',
    '(t timestamp time index, primary key (t))',
    '(ts timestamp time index,t timestamp time index)',
    '(ts timestamp time index,primary key(bad))',
    schema + " with (merge_mode='last_non_null',append_mode='true')",
  ]) {
    await assert.rejects(db.query('create table bad ' + sql), GreptimeError);
  }
  assert.deepEqual((await db.query('show tables')).rows, []);
});
test('row replacement, field merge and append with repeated and null keys', async (t) => {
  const db = await open(t);
  for (const [name, attrs, want] of [
    ['a', '', [[null, 6]]],
    ['b', "with(merge_mode='last_non_null')", [[1, 6]]],
    [
      'c',
      "with(append_mode='true')",
      [
        [1, 5],
        [null, 6],
      ],
    ],
  ]) {
    await db.exec('create table ' + name + schema + attrs);
    assert.equal(
      await db.insert(name, [
        { ts: 100, cpu: 1, temp: 5 },
        { ts: 100, temp: 6 },
        { ts: 100, host: '', cpu: 2 },
      ]),
      3,
    );
    const { rows } = await db.query('select cpu,temp from ' + name + ' where host is null order by temp');
    assert.deepEqual(rows.map(Object.values), want);
  }
  await assert.rejects(db.query('delete from c where ts=100'), /append/);
  assert.equal((await db.query('delete from a where ts=? and host is null', [100])).affectedRows, 1);
  assert.deepEqual((await db.query('select host from a')).rows, [{ host: '' }]);
});
test('atomic batches and bound values preserve comments, quotes and separators', async (t) => {
  const db = await open(t);
  await db.exec('CREATE TABLE a ' + schema);
  await assert.rejects(db.insert('a', [{ ts: 1 }, { ts: 2, temp: 1e20 }]), /integer/i);
  await assert.rejects(db.query("insert into a values ('x',0,1,1),('y',null,2,3)"));
  assert.deepEqual((await db.query('select count(*) as n from a')).rows, [{ n: 0 }]);
  const host = "a'b; -- ? $2";
  await db.query('insert into a (ts,host) values (?,?) /* ? */', [1, host]);
  assert.deepEqual((await db.prepare('select host from a where host=$1 or host=$1').query([host])).rows, [
    { host },
  ]);
  await assert.rejects(db.query('select 1;select 2'));
  await assert.rejects(db.query('select ?'));
  await assert.rejects(db.query('select 1', [42]));
  await assert.rejects(db.query("select 'unclosed"));
});
test('typed boundaries and exact timestamps survive restart', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'greptime-types-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const db = await Greptime.open(path);
  await db.exec(
    "create table a (ts timestamp(9) time index,x bigint,y bigint unsigned,d decimal(18,4),v boolean,b binary,s string default 'ok')",
  );
  const ts = 1700000000123456789n;
  await db.query('insert into a(ts,x,y,d,v,b) values(?,?,?,?,?,?)', [
    ts,
    -9223372036854775808n,
    18446744073709551615n,
    '123.4500',
    true,
    new Uint8Array([0, 255]),
  ]);
  await db.query("insert into a (ts) values ('1969-12-31T23:59:59.999999999Z')");
  await assert.rejects(db.insert('a', [{ ts: Number(ts) }]), /bigint/);
  await assert.rejects(db.query('insert into a(ts) values(?)', [Number(ts)]), /bigint/);
  await assert.rejects(db.query('delete from a where ts=$1', [Number(ts)]), /bigint/);
  await assert.rejects(db.insert('a', [{ ts: 0, y: -1 }]), /range/);
  await db.close();
  const reopened = await open(t, path);
  const rows = (await reopened.query('select * from a order by ts')).rows;
  assert.equal(rows[0].ts, -1);
  assert.deepEqual(rows[1], {
    ts,
    x: -9223372036854775808n,
    y: 18446744073709551615n,
    d: '123.4500',
    v: true,
    b: new Uint8Array([0, 255]),
    s: 'ok',
  });
  assert.equal((await reopened.query('select ts from a where ts=?', [ts])).rows[0].ts, ts);
});
test('schema evolution, TTL, sessions, views, catalog and compaction', async (t) => {
  let now = 10000;
  const db = await open(t, { clock: () => now });
  const s = db.connect();
  await s.exec(
    "create database demo with (ttl='5s');use demo;create table a " +
      schema +
      ";insert into a values ('x',6000,1,2),('x',8000,3,4)",
  );
  await s.exec(
    "alter table a add column zone string default 'eu' after host;alter table a drop column temp;alter table a rename to readings;create view v as select host,zone,avg(cpu) as mean from readings group by host,zone",
  );
  assert.equal(db.database, 'public');
  assert.deepEqual((await s.query('select * from v')).rows, [{ host: 'x', zone: 'eu', mean: 2 }]);
  assert.deepEqual(
    (
      await db.query(
        "select column_name,semantic_type from information_schema.columns where table_name='readings' order by ordinal_position",
      )
    ).rows.map(Object.values),
    [
      ['host', 'TAG'],
      ['zone', 'FIELD'],
      ['ts', 'TIMESTAMP'],
      ['cpu', 'FIELD'],
    ],
  );
  now += 2000;
  assert.deepEqual((await s.query('select ts from readings')).rows, [{ ts: 8000 }]);
  assert.equal(await s.compact(), 1);
  assert.equal(await s.compact(), 0);
  await s.exec("alter table readings set 'ttl'='forever'");
  now += 100000;
  assert.equal((await s.query('select ts from readings')).rows.length, 1);
  await s.close();
  await assert.rejects(s.query('select 1'), /closed/);
});
test('INSERT SELECT keeps encoded JSON scalars distinct from SQL NULL', async (t) => {
  const db = await open(t);
  await db.exec(
    'create table src (ts timestamp time index,j json); create table dest(ts timestamp time index,j json)',
  );
  await db.insert('src', [
    { ts: 0, j: '"abc"' },
    { ts: 1, j: 'null' },
    { ts: 2, j: null },
    { ts: 3, j: [1, 2] },
    { ts: 4, j: { x: 9007199254740993n } },
  ]);
  await db.query('insert into dest select * from src');
  assert.deepEqual(
    (await db.query('select j from dest order by ts')).rows.map((r) => r.j),
    ['abc', null, null, [1, 2], { x: 9007199254740993n }],
  );
  assert.deepEqual((await db.query('select ts from dest where j is null')).rows, [{ ts: 2 }]);
  assert.deepEqual((await db.query('select count(j) as n from dest')).rows, [{ n: 4 }]);
});
test('scheduled writes, insert-select, analytic SQL, cancellation and lifecycle', async (t) => {
  const db = await open(t);
  await db.exec('create table a ' + schema + ';create table b ' + schema);
  await Promise.all(
    Array.from({ length: 20 }, (_, i) => db.insert('a', [{ ts: i, cpu: i, host: String(i % 2) }])),
  );
  await db.query('insert into b select * from a where ts>=10');
  const { rows } = await db.query(
    'with x as (select host,sum(cpu) as total from b group by host) select host,total,rank() over(order by total desc) as r from x order by r',
  );
  assert.deepEqual(rows, [
    { host: '1', total: 75, r: 1 },
    { host: '0', total: 70, r: 2 },
  ]);
  await assert.rejects(db.query('truncate table a', [], { signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  assert.equal((await db.query('select * from a', [], { maxRows: 3 })).rows.length, 3);
  const active = db.query('select count(*) as n from a');
  const done = db.close();
  assert.equal((await active).rows[0].n, 20);
  await done;
  await assert.rejects(db.query('select 1'), /closed/);
});

test('SQL expressions and copying between timestamp units preserve the represented instant', async (t) => {
  const db = await open(t);
  await db.exec(`
    create table "Nano" (ts timestamp(9) time index,x int);
    create table milli(ts timestamp time index,x int);
    insert into "Nano" values (1700000000123456789,1),(-1,2);
    insert into milli select * from "Nano";
    insert into milli values (to_timestamp(123),1+2)
  `);
  assert.deepEqual((await db.query('select * from milli order by ts')).rows, [
    { ts: 0, x: 2 },
    { ts: 123000, x: 3 },
    { ts: 1700000000123, x: 1 },
  ]);
  const q = await db.query('select ts from greptime.public."Nano" where ts in (?,?) order by ts', [
    -1,
    1700000000123456789n,
  ]);
  assert.deepEqual(q.rows, [{ ts: -1 }, { ts: 1700000000123456789n }]);
  await assert.rejects(db.query('insert into milli values(1,4),(2,missing + 1)'));
  assert.equal((await db.query('select count(*) as n from milli')).rows[0].n, 3);
});
test('view resolution uses the owning database and retains its definition after rollback', async (t) => {
  const db = await open(t);
  await db.exec(
    'create database plant;use plant;create table power(ts timestamp time index, watts double);insert into power values (1,7);create view hourly as select ts, watts from power;use public;create table power(ts timestamp time index, watts double);insert into power values(1,200)',
  );
  assert.deepEqual((await db.query('select * from plant.hourly')).rows, [{ ts: 1, watts: 7 }]);
  await assert.rejects(
    db.query('create or replace view plant.hourly as select * from plant.hourly'),
    /recursive/i,
  );
  assert.equal((await db.query('select watts from plant.hourly')).rows[0].watts, 7);
});
test('retention respects partial seconds and microsecond intervals', async (t) => {
  const db = await open(t, { clock: () => 2050 });
  await db.exec(
    "create table secs(ts timestamp(0) time index,v int) with (ttl='1s'); insert into secs values(1,1),(2,2);create table micro(ts timestamp(6) time index,v int);insert into micro values(5,10),(15,20)",
  );
  assert.deepEqual((await db.query('select * from secs')).rows, [{ ts: 2, v: 2 }]);
  assert.equal(await db.compact('secs'), 1);
  const result = await db.query(
    "select ts,avg(v) range '10 microseconds' as x from micro align '10us' order by ts",
  );
  assert.deepEqual(result.rows, [
    { ts: 0, x: 10 },
    { ts: 10, x: 20 },
  ]);
});
