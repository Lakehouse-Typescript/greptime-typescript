import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import protobuf from 'protobufjs';
import { Greptime } from 'greptime-db';
import { startServer } from 'greptime-db/server';

const wire = protobuf
  .parse(
    `syntax="proto3";
  message Export { repeated Group groups = 1; }
  message Group { Resource resource = 1; repeated ScopeGroup scopes = 2; }
  message Resource { repeated Attribute attributes = 1; }
  message ScopeGroup { Scope scope = 1; repeated Span spans = 2; }
  message Scope { string name = 1; repeated Attribute attributes = 3; }
  message Span { bytes trace = 1; bytes span = 2; string name = 5; fixed64 start = 7;
                 fixed64 end = 8; repeated Attribute attributes = 9; }
  message Attribute { string key = 1; Any value = 2; }
  message Any { oneof value {string text = 1; bool flag = 2; int64 integer = 3; double number = 4; bytes binary = 7;} }
`,
  )
  .root.lookupType('Export');
const epoch = 1798550000000000000n;
const minimum = -(1n << 63n);
const maximum = (1n << 63n) - 1n;
function batch(ids, offset = 0) {
  const spans = ids.map((id, i) => {
    const n = offset + i;
    return {
      trace: Buffer.alloc(16, 1),
      span: Buffer.alloc(8, n + 1),
      name: 'quote',
      start: String(epoch + BigInt(n)),
      end: String(epoch + BigInt(n + 1)),
      attributes: [
        { key: 'id', value: { integer: String(id) } },
        { key: 'fare', value: { number: n === 0 ? 1 : 1.25 } },
        { key: 'discount', value: { flag: false } },
        { key: 'a.b', value: { text: '東京' } },
        { key: 'zone', value: { binary: Buffer.from([0, 255]) } },
      ],
    };
  });
  const resource = {
    attributes: [
      { key: 'service.name', value: { text: 'trains' } },
      { key: 'source', value: { integer: String(ids[0]) } },
    ],
  };
  const scope = { name: 'pricing', attributes: [{ key: 'version', value: { number: offset ? 1.5 : 1 } }] };
  return wire.encode(wire.fromObject({ groups: [{ resource, scopes: [{ scope, spans }] }] })).finish();
}
async function write(server, table, ids, offset, pipeline = 'greptime_trace_v1') {
  const response = await fetch('http://127.0.0.1:' + server.http.port + '/v1/otlp/v1/traces', {
    method: 'POST',
    body: batch(ids, offset),
    headers: {
      'content-type': 'application/x-protobuf',
      'x-greptime-trace-table-name': table,
      'x-greptime-pipeline-name': pipeline,
    },
  });
  assert.equal(response.status, 200, await response.text());
}
test('flat OTLP attributes keep wire types across magnitudes, batches and restarts', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'greptime-attributes-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  const ids = [0, minimum, maximum, 9007199254740992n, 9007199254740993n, 42];
  for (const offset of [0, 3]) {
    const db = await Greptime.open({ path });
    const server = await startServer(db, { httpPort: 0 });
    try {
      const chunk = ids.slice(offset, offset + 3);
      await write(server, 'flat', chunk, offset);
      await write(server, 'grouped', chunk, offset, 'greptime_trace_v2');
    } finally {
      await server.close();
      await db.close();
    }
  }
  const db = await Greptime.open({ path });
  try {
    const { rows, columns } = await db.query('SELECT * FROM flat ORDER BY timestamp');
    const types = Object.fromEntries(columns.map((c) => [c.name, c.type]));
    assert.equal(types['span_attributes.id'], 'Int64');
    assert.equal(types['span_attributes.fare'], 'Float64');
    assert.equal(types['scope_attributes.version'], 'Float64');
    assert.equal(types['resource_attributes.source'], 'Int64');
    assert.equal(types['resource_attributes.service.name'], undefined);
    assert.deepEqual(
      rows.map((r) => r['span_attributes.id']),
      ids,
    );
    const grouped = (await db.query('SELECT * FROM grouped ORDER BY timestamp')).rows;
    for (const [i, r] of rows.entries()) {
      assert.equal(r.timestamp, epoch + BigInt(i));
      assert.equal(r.timestamp_end, epoch + BigInt(i + 1));
      assert.equal(r.service_name, 'trains');
      assert.equal(r['resource_attributes.source'], ids[i < 3 ? 0 : 3]);
      assert.equal(r['scope_attributes.version'], i < 3 ? 1 : 1.5);
      assert.equal(r['span_attributes.fare'], i ? 1.25 : 1);
      assert.equal(r['span_attributes.discount'], false);
      assert.equal(r['span_attributes.a.b'], '東京');
      assert.equal(r['span_attributes.zone'], 'AP8=');
      for (const [key, value] of Object.entries(grouped[i].span_attributes))
        assert.deepEqual(r['span_attributes.' + key], value);
    }
  } finally {
    await db.close();
  }
});
test('flat OTLP appends integer attributes to a prior JSON column while keeping other conflicts strict', async () => {
  const db = await Greptime.open();
  const server = await startServer(db, { httpPort: 0 });
  const input = {
    table: 'previous',
    ns: epoch - 1n,
    time: { name: 'timestamp', type: 'TimestampNanosecond' },
    tags: { service_name: 'trains' },
    fields: { 'span_attributes.id': { type: 'Json', value: minimum } },
  };
  try {
    await db.writePoints([input], { appendMode: true });
    await write(server, 'previous', [maximum, 42], 0);
    const { rows, columns } = await db.query('SELECT * FROM previous ORDER BY timestamp');
    assert.equal(columns.find((c) => c.name === 'span_attributes.id').type, 'Json');
    assert.deepEqual(
      rows.map((r) => r['span_attributes.id']),
      [minimum, maximum, 42],
    );
    await assert.rejects(
      db.writePoints([{ ...input, fields: { 'span_attributes.id': { type: 'Int64', value: 2 } } }]),
      /type conflict/,
    );
  } finally {
    await server.close();
    await db.close();
  }
});
test('signed native integers and timestamp ticks keep their bounds on the direct write path', async () => {
  const db = await Greptime.open();
  try {
    await db.exec('CREATE TABLE ticks (ts TIMESTAMP(9) TIME INDEX, request_id BIGINT)');
    await db.insert('ticks', [
      { ts: minimum, request_id: maximum },
      { ts: maximum, request_id: minimum },
      { ts: 0n, request_id: -0 },
    ]);
    for (const x of [minimum - 1n, maximum + 1n, 2 ** 53, 2.5]) {
      await assert.rejects(db.insert('ticks', [{ ts: x, request_id: 0 }]), /outside|exact integers/);
      await assert.rejects(db.insert('ticks', [{ ts: 1n, request_id: x }]), /outside|exact integers/);
    }
    assert.deepEqual((await db.query('SELECT * FROM ticks ORDER BY ts')).rows, [
      { ts: minimum, request_id: maximum },
      { ts: 0, request_id: 0 },
      { ts: maximum, request_id: minimum },
    ]);
  } finally {
    await db.close();
  }
});
