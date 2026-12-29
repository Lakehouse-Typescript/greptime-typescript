import {
  formatPrometheusFloat,
  labelsFingerprint,
  labelsToObject,
  type TimeSeries,
} from 'prometheus-ts/model';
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
  if (route === 'query_exemplars') {
    const entries = await s.queryExemplars(required(params, 'query'), {
      start: params.has('start') ? parseTime(required(params, 'start')) : undefined,
      end: params.has('end') ? parseTime(required(params, 'end')) : undefined,
      signal,
    });
    type Marker = { labels: Record<string, string>; value: string; timestamp: number };
    const groups = new Map<string, { seriesLabels: Record<string, string>; exemplars: Marker[] }>();
    for (const entry of entries) {
      const key = labelsFingerprint(entry.seriesLabels);
      const group = groups.get(key) ?? { seriesLabels: labelsToObject(entry.seriesLabels), exemplars: [] };
      group.exemplars.push({
        labels: labelsToObject(entry.labels),
        value: formatPrometheusFloat(entry.value),
        timestamp: entry.timestamp / 1000,
      });
      groups.set(key, group);
    }
    return { status: 'success', data: [...groups.values()] };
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
  // Base v2 permits exemplar-only series and optional metric metadata.
  const decoded = v2 ? decodeRemoteWriteV2(body, 'none') : decodeRemoteWriteV1Request(body);
  if ('histograms' in decoded && decoded.histograms.length) fail('UNSUPPORTED', 'Expected float samples');
  return s.writeMetrics(decoded, signal);
}
export async function remoteRead(s: Session, body: Buffer, signal: AbortSignal) {
  const request = decodeRemoteReadRequest(body);
  if (selectRemoteReadResponseType(request) !== 'samples')
    fail('UNSUPPORTED', 'Expected the samples response type');
  const results: Awaited<ReturnType<Session['readMetrics']>>[] = [];
  for (const q of request.queries) results.push(await s.readMetrics(q.matchers, q, signal));
  // The synchronous samples encoder only consumes these two TSDB operations, in query order.
  let index = 0;
  const adapter = {
    selectRawRange: () => results[index].series,
    selectExemplars: () => results[index++].exemplars,
  };
  return encodeRemoteReadSamplesBody(
    adapter as unknown as Parameters<typeof encodeRemoteReadSamplesBody>[0],
    request.queries,
    {},
  );
}
