import protobuf from 'protobufjs';
import { fail } from './sql.js';
import { json, small, type Value } from './types.js';
import { legacyJson, type Point } from './ingest.js';

// OTLP wraps both signals in the same resource and instrumentation-scope envelopes.
const schema = protobuf.parse(
  'syntax="proto3";' +
    [
      'message Export { repeated ResourceGroup resources=1; }',
      'message ResourceGroup { Resource resource=1; repeated ScopeGroup scopes=2; string schemaUrl=3; }',
      'message Resource { repeated Attribute attributes=1; }',
      'message ScopeGroup { Scope scope=1; repeated bytes records=2; string schemaUrl=3; }',
      'message Scope { string name=1; string version=2; repeated Attribute attributes=3; }',
      'message Attribute { string key=1; Any value=2; }',
      'message Array { repeated Any values=1; } message List { repeated Attribute values=1; }',
      'message Any { oneof value {string text=1; bool flag=2; int64 integer=3; double number=4; Array array=5; List list=6; bytes binary=7;} }',
      'message Log { fixed64 time=1; uint32 severity=2; string severityText=3; Any body=5; repeated Attribute attributes=6; fixed32 flags=8; bytes trace=9; bytes span=10; fixed64 observed=11; string event=12; }',
      'message Status { string message=2; uint32 code=3; }',
      'message Event { fixed64 time=1; string name=2; repeated Attribute attributes=3; uint32 dropped=4; }',
      'message Link { bytes trace=1; bytes span=2; string state=3; repeated Attribute attributes=4; uint32 dropped=5; fixed32 flags=6; }',
      'message Span { bytes trace=1; bytes span=2; string state=3; bytes parent=4; string name=5; uint32 kind=6; fixed64 start=7; fixed64 end=8; repeated Attribute attributes=9; repeated Event events=11; repeated Link links=13; Status status=15; }',
    ].join('\n'),
).root;
interface AnyValue {
  text?: string;
  flag?: boolean;
  integer?: string;
  number?: number;
  array?: { values: AnyValue[] };
  list?: { values: Attribute[] };
  binary?: Uint8Array;
}
interface Attribute {
  key: string;
  value: AnyValue;
}
interface Scope {
  name: string;
  version: string;
  attributes: Attribute[];
}
interface Export {
  resources: {
    resource?: { attributes: Attribute[] };
    schemaUrl: string;
    scopes: { scope?: Scope; schemaUrl: string; records: Uint8Array[] }[];
  }[];
}
interface RecordIds {
  trace: Uint8Array;
  span: Uint8Array;
  attributes: Attribute[];
}
interface Log extends RecordIds {
  time: string;
  observed: string;
  severity: number;
  severityText: string;
  body?: AnyValue;
  flags: number;
  event: string;
}
interface Span extends RecordIds {
  state: string;
  parent: Uint8Array;
  name: string;
  kind: number;
  start: string;
  end: string;
  status?: { code: number; message: string };
  events: { time: string; name: string; attributes: Attribute[]; dropped: number }[];
  links: (RecordIds & { state: string; dropped: number; flags: number })[];
}
function decode<T>(name: string, bytes: Uint8Array): T {
  const message = schema.lookupType(name);
  return message.toObject(message.decode(bytes), { longs: String, defaults: true }) as T;
}
function attributes(attrs: Attribute[] = []): Record<string, Value> {
  return Object.fromEntries(attrs.map((a) => [a.key, unpack(a.value)]));
}
function unpack(v?: AnyValue): Value {
  if (!v) return null;
  if (v.array) return v.array.values.map(unpack);
  if (v.list) return attributes(v.list.values);
  if (v.binary) return Buffer.from(v.binary).toString('base64');
  if (v.integer !== undefined) return small(BigInt(v.integer));
  return v.text ?? v.flag ?? v.number ?? null;
}
const str = (value: string | null) => ({ type: 'String', value });
const doc = (value: Value) => ({ type: 'Json', value });
function integerField(value: string) {
  return { type: 'Int64', value: small(BigInt(value)), [legacyJson]: true };
}
// The wire member determines the SQL type, including integral doubles and wide int64s.
function flattened(prefix: string, attrs: Attribute[] = []): Point['fields'] {
  const fields: Point['fields'] = {};
  for (const { key, value } of attrs) {
    if (prefix === 'resource_attributes' && key === 'service.name') continue;
    const name = prefix + '.' + key;
    if (value?.integer !== undefined) fields[name] = integerField(value.integer);
    else if (value?.number !== undefined) fields[name] = { type: 'Float64', value: value.number };
    else if (value?.flag !== undefined) fields[name] = { type: 'Boolean', value: value.flag };
    else if (value?.text !== undefined) fields[name] = str(value.text);
    else if (value?.binary !== undefined) fields[name] = str(Buffer.from(value.binary).toString('base64'));
    else fields[name] = doc(unpack(value));
  }
  return fields;
}
const timestamp = (value: string | null) => ({ type: 'TimestampNanosecond', value });
const id = (b: Uint8Array) => (b.length ? Buffer.from(b).toString('hex') : null);
const time = { name: 'timestamp', type: 'TimestampNanosecond', first: true };
const kinds = ['UNSPECIFIED', 'INTERNAL', 'SERVER', 'CLIENT', 'PRODUCER', 'CONSUMER'];
export function* otlp(body: Buffer, table: string, traces: boolean, pipeline?: string): Generator<Point> {
  if (traces && pipeline !== 'greptime_trace_v2' && pipeline !== 'greptime_trace_v1')
    fail('INVALID', 'Set X-Greptime-Pipeline-Name to greptime_trace_v2 or greptime_trace_v1');
  const flat = traces && pipeline === 'greptime_trace_v1';
  for (const resource of decode<Export>('Export', body).resources) {
    const attrs = attributes(resource.resource?.attributes);
    const service = attrs['service.name'] == null ? null : String(attrs['service.name']);
    const resourceFields = flat ? flattened('resource_attributes', resource.resource?.attributes) : undefined;
    for (const group of resource.scopes) {
      const scope = group.scope,
        scopeAttrs = attributes(scope?.attributes);
      const scopeFields = flat ? flattened('scope_attributes', scope?.attributes) : undefined;
      for (const bytes of group.records) {
        if (!traces) {
          const log = decode<Log>('Log', bytes),
            body = unpack(log.body);
          const ns = BigInt(log.time) || BigInt(log.observed) || BigInt(Date.now()) * 1000000n;
          const fields = {
            trace_id: str(id(log.trace)),
            span_id: str(id(log.span)),
            severity_text: str(log.severityText || null),
            severity_number: { type: 'Int32', value: log.severity },
            body: str(typeof body === 'string' || body === null ? body : json(body)),
            log_attributes: doc(attributes(log.attributes)),
            trace_flags: { type: 'Int32', value: log.flags },
            scope_version: str(scope?.version ?? null),
            scope_attributes: doc(scope ? scopeAttrs : null),
            scope_schema_url: str(group.schemaUrl),
            resource_attributes: doc(attrs),
            resource_schema_url: str(resource.schemaUrl),
            event_name: str(log.event || null),
            observed_timestamp: timestamp(BigInt(log.observed) ? log.observed : null),
          };
          const order = ['timestamp', ...Object.keys(fields)];
          order.splice(8, 0, 'service_name', 'scope_name');
          yield {
            table,
            ns,
            time,
            tags: { service_name: service, scope_name: scope?.name ?? null },
            fields,
            order,
          };
          continue;
        }
        const span = decode<Span>('Span', bytes);
        const ns = BigInt(span.start),
          duration = BigInt(span.end) - ns;
        if (duration < 0n || span.trace.length !== 16 || span.span.length !== 8)
          fail('INVALID', 'Invalid span duration or ID');
        const fields: Point['fields'] = {
          timestamp_end: timestamp(span.end),
          duration_nano: { type: 'Int64', value: small(duration) },
          parent_span_id: str(id(span.parent)),
          trace_id: str(id(span.trace)),
          span_id: str(id(span.span)),
          span_kind: str('SPAN_KIND_' + (kinds[span.kind] ?? kinds[0])),
          span_name: str(span.name),
          span_status_code: str(
            ['STATUS_CODE_UNSET', 'STATUS_CODE_OK', 'STATUS_CODE_ERROR'][span.status?.code ?? -1] ?? '',
          ),
          span_status_message: str(span.status?.message ?? ''),
          trace_state: str(span.state),
          scope_name: str(scope?.name ?? ''),
          scope_version: str(scope?.version ?? ''),
        };
        if (flat) {
          Object.assign(fields, flattened('span_attributes', span.attributes), scopeFields, resourceFields);
        } else {
          fields.span_attributes = doc(attributes(span.attributes));
          fields.scope_attributes = doc(scopeAttrs);
          fields.resource_attributes = doc(attrs);
        }
        fields.span_events = doc(
          span.events.map((e) => ({
            time_unix_nano: e.time,
            name: e.name,
            attributes: attributes(e.attributes),
            dropped_attributes_count: e.dropped,
          })),
        );
        fields.span_links = doc(
          span.links.map((l) => ({
            trace_id: id(l.trace),
            span_id: id(l.span),
            trace_state: l.state,
            attributes: attributes(l.attributes),
            flags: l.flags,
            dropped_attributes_count: l.dropped,
          })),
        );
        const order = ['timestamp', ...Object.keys(fields)];
        order.splice(13, 0, 'service_name');
        yield { table, time, ns, tags: { service_name: service }, fields, order };
      }
    }
  }
}
