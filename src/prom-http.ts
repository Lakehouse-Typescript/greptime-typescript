import { labelsFingerprint, labelsToObject, type TimeSeries } from 'prometheus-ts/model';
import {
  decodeRemoteReadRequest,
  decodeRemoteWriteV1Request,
  decodeRemoteWriteV2,
  encodeRemoteReadSamplesBody,
  selectRemoteReadResponseType,
} from 'prometheus-ts/remote';
import type { Session } from './database.js';
import { parseStep, parseTime, promJson, selector } from './metrics.js';
import { fail } from './sql.js';

export function required(params: URLSearchParams, name: string) {
  return params.get(name) || fail('INVALID', 'Missing ' + name);
}
export function requestedRange(params: URLSearchParams, signal: AbortSignal) {
  return {
    start: parseTime(required(params, 'start')),
    end: parseTime(required(params, 'end')),
    step: parseStep(required(params, 'step')),
    signal,
  };
}
export async function prometheus(s: Session, route: string, params: URLSearchParams, signal: AbortSignal) {
  const time = params.has('time') ? parseTime(required(params, 'time')) : Date.now();
  if (route === 'query' || route === 'query_range') {
    const opts = route === 'query' ? { time, signal } : requestedRange(params, signal);
    return promJson(await s.promql(required(params, 'query'), opts), time);
  }
  const filters = params.getAll('match[]');
  if (!filters.length && route === 'series') fail('INVALID', 'Expected match[]');
  const range = {
    start: params.has('start') ? parseTime(required(params, 'start')) : Number.MIN_SAFE_INTEGER,
    end: params.has('end') ? parseTime(required(params, 'end')) : Number.MAX_SAFE_INTEGER,
  };
  const series = new Map<string, TimeSeries>();
  for (const q of filters.length ? filters : ['']) {
    for (const g of await s.series(q ? selector(q) : [], range, signal))
      series.set(labelsFingerprint(g.labels), g);
  }
  const labels = [...series.values()].map((g) => labelsToObject(g.labels));
  const label = /^label\/([^/]+)\/values$/.exec(route);
  let data: unknown[];
  if (route === 'series') data = labels;
  else if (route === 'labels') data = [...new Set(labels.flatMap(Object.keys))].sort();
  else if (label) {
    const key = decodeURIComponent(label[1]);
    data = [...new Set(labels.flatMap((l) => (Object.hasOwn(l, key) ? [l[key]] : [])))].sort();
  } else fail('NOT_FOUND', 'Unknown Prometheus operation');
  return { status: 'success', data };
}
export async function remoteWrite(s: Session, body: Buffer, v2: boolean, signal: AbortSignal) {
  const decoded = v2 ? decodeRemoteWriteV2(body, 'stateless') : decodeRemoteWriteV1Request(body);
  if ('histograms' in decoded && decoded.histograms.length) fail('UNSUPPORTED', 'Expected float samples');
  if (decoded.exemplars.length) fail('UNSUPPORTED', 'Exemplars require a dedicated store');
  return s.writeSamples(decoded.samples, signal);
}
export async function remoteRead(s: Session, body: Buffer, signal: AbortSignal) {
  const request = decodeRemoteReadRequest(body);
  if (selectRemoteReadResponseType(request) !== 'samples')
    fail('UNSUPPORTED', 'Expected the samples response type');
  const results: TimeSeries[][] = [];
  for (const q of request.queries) results.push([...(await s.series(q.matchers, q, signal))]);
  // The synchronous samples encoder only consumes these two TSDB operations, in query order.
  const adapter = { selectRawRange: () => results.shift()!, selectExemplars: () => [] };
  return encodeRemoteReadSamplesBody(
    adapter as unknown as Parameters<typeof encodeRemoteReadSamplesBody>[0],
    request.queries,
    {},
  );
}
