import { IpcWriter, formatBatches } from 'datafusion-typescript/arrow';
import { batch } from './query.js';
import { scale } from './ingest.js';
import { fail } from './sql.js';
import { floorDiv, json, small, units, type QueryResult, type Value } from './types.js';

export function output(results: QueryResult[], execution_time_ms: number) {
  return {
    output: results.map((r) =>
      r.columns.length
        ? {
            records: {
              schema: { column_schemas: r.columns.map((c) => ({ name: c.name, data_type: c.type })) },
              rows: r.rows.map((row) =>
                r.columns.map((c) =>
                  c.type === 'Date' && typeof row[c.name] === 'string'
                    ? Date.parse(String(row[c.name])) / 86400000
                    : row[c.name],
                ),
              ),
              total_rows: r.rows.length,
            },
          }
        : { affectedrows: r.affectedRows },
    ),
    execution_time_ms,
  };
}
function csv(v: Value, type?: string) {
  if (v === null) return '';
  const text =
    typeof v === 'object'
      ? json(v)
      : type?.startsWith('Float') && typeof v === 'number' && Number.isInteger(v)
        ? v.toFixed(1)
        : String(v);
  return /[,"\r\n]/.test(text) ? '"' + text.replaceAll('"', '""') + '"' : text;
}
export function serializeResults(results: QueryResult[], params: URLSearchParams, ms: number) {
  const format = params.get('format')?.toLowerCase() ?? 'greptimedb_v1';
  const contentType = 'application/json';
  if (format === 'influxdb_v1') {
    const epoch = params.get('epoch');
    const data = results.map((r, statement_id) => ({
      statement_id,
      series: r.columns.length
        ? [
            {
              name: '',
              columns: r.columns.map((c) => c.name),
              values: r.rows.map((row) =>
                r.columns.map((c) => {
                  const v = row[c.name];
                  return epoch && units[c.type] && v !== null
                    ? small(floorDiv(BigInt(v as number | bigint) * units[c.type], scale(epoch)))
                    : v;
                }),
              ),
            },
          ]
        : [],
    }));
    return { format, contentType, body: json({ results: data, execution_time_ms: ms }) };
  }
  if (['csv', 'csvwithnames', 'csvwithnamesandtypes', 'arrow', 'table', 'null', 'json'].includes(format)) {
    if (results.length !== 1) fail('INVALID', 'This output format expects one statement');
    const r = results[0];
    if (format === 'json')
      return { format, contentType, body: json({ data: r.rows, execution_time_ms: ms }) };
    if (format.startsWith('csv')) {
      const lines: string[] = [];
      if (format !== 'csv') lines.push(r.columns.map((c) => csv(c.name)).join(','));
      if (format.endsWith('types')) lines.push(r.columns.map((c) => csv(c.type)).join(','));
      for (const row of r.rows) lines.push(r.columns.map((c) => csv(row[c.name], c.type)).join(','));
      return {
        format: 'csv',
        contentType: 'text/csv; charset=utf-8',
        body: lines.length ? lines.join('\n') + '\n' : '',
      };
    }
    if (format === 'arrow') {
      const compression = params.get('compression') ?? 'uncompressed';
      if (!['uncompressed', 'lz4', 'zstd'].includes(compression))
        fail('INVALID', 'Unknown Arrow compression');
      const b = batch(r.columns, r.rows);
      const writer = new IpcWriter(b.schema, {
        format: 'stream',
        compression: compression === 'lz4' ? 'lz4_frame' : compression === 'zstd' ? 'zstd' : 'uncompressed',
      });
      return {
        format,
        contentType: 'application/vnd.apache.arrow.stream',
        body: Buffer.concat([writer.encode(b), writer.finish()]),
      };
    }
    const body = format === 'null' ? r.rows.length + ' rows in set.\n' : table(r);
    return { format, contentType: 'text/plain; charset=utf-8', body };
  }
  return { format: 'greptimedb_v1', contentType, body: json(output(results, ms)) };
}
export function table(result: QueryResult) {
  if (!result.columns.length) return result.affectedRows + ' rows affected\n';
  const b = batch(result.columns, result.rows);
  return formatBatches([b], b.schema) + '\n';
}
