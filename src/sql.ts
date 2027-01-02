export type ErrorCode =
  'SYNTAX' | 'UNSUPPORTED' | 'NOT_FOUND' | 'CONFLICT' | 'INVALID' | 'CLOSED' | 'QUERY' | 'LIMIT';
export class GreptimeError extends Error {
  override name = 'GreptimeError';
  constructor(
    readonly code: ErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}
export function fail(code: ErrorCode, message: string): never {
  throw new GreptimeError(code, message);
}
export type Parameter = null | string | number | boolean | bigint | Date | Uint8Array;
export const identifier = (name: string) => '"' + name.replaceAll('"', '""') + '"';
export const literal = (value: string) => "'" + value.replaceAll("'", "''") + "'";

export interface Token {
  kind: 'word' | 'id' | 'string' | 'number' | 'symbol' | 'binary';
  value: string;
  key: string;
}
function token(kind: Token['kind'], value: string): Token {
  return { kind, value, key: kind === 'word' || kind === 'symbol' ? value.toUpperCase() : '' };
}
function bound(value: Parameter): Token {
  if (value === null) return token('word', 'NULL');
  if (value instanceof Date) return token('string', value.toISOString());
  if (value instanceof Uint8Array) return token('binary', Buffer.from(value).toString('hex'));
  if (typeof value === 'string') return token('string', value);
  if (typeof value === 'boolean') return token('word', value ? 'TRUE' : 'FALSE');
  if (typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value))
    fail('INVALID', 'Use bigint or a decimal string for SQL integers outside the safe JavaScript range');
  if (typeof value === 'bigint' || (typeof value === 'number' && Number.isFinite(value)))
    return token('number', String(value));
  fail('INVALID', 'Expected a finite SQL parameter');
}
const part =
  /\s+|--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|\x60(?:\x60\x60|[^\x60])*\x60|\$\d+|[\p{L}_@][\p{L}\p{M}\p{N}_$@]*|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|::|<=|>=|<>|!=|\|\||->>|->|=>|=~|!~|./guy;
export function parse(sql: string, params: readonly Parameter[] = []): Token[][] {
  const statements: Token[][] = [];
  let active: Token[] = [],
    count = 0,
    style = '',
    depth = 0;
  part.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = part.exec(sql))) {
    const value = match[0],
      start = value[0];
    if (/^\s|^--|^\/\*/.test(value)) continue;
    if (value === '/' && sql[part.lastIndex] === '*') fail('SYNTAX', 'Unclosed comment');
    if (value === ';') {
      if (depth) fail('SYNTAX', 'Unexpected semicolon');
      if (active.length) statements.push(active);
      active = [];
      continue;
    }
    if (value === '(') depth++;
    if (value === ')' && --depth < 0) fail('SYNTAX', 'Unexpected closing parenthesis');
    if (value === '?' || /^\$\d+$/.test(value)) {
      if (style && style !== start) fail('SYNTAX', 'Use either ? or numbered parameters');
      style = start;
      const index = start === '?' ? count + 1 : Number(value.slice(1));
      if (index < 1 || index > params.length) fail('SYNTAX', 'Missing parameter ' + index);
      count = Math.max(count, index);
      active.push(bound(params[index - 1]));
    } else if (["'", '"', String.fromCharCode(96)].includes(start)) {
      if (value.length === 1) fail('SYNTAX', 'Unclosed quote');
      active.push(
        token(start === "'" ? 'string' : 'id', value.slice(1, -1).replaceAll(start + start, start)),
      );
    } else if (/^[\p{L}_@]/u.test(start)) active.push(token('word', value));
    else if (/^\d|^\.\d/.test(value)) active.push(token('number', value));
    else active.push(token('symbol', value));
  }
  if (depth) fail('SYNTAX', 'Unclosed parenthesis');
  if (count !== params.length) fail('SYNTAX', 'Too many parameters');
  if (active.length) statements.push(active);
  return statements;
}
export function render(tokens: Token[]): string {
  return tokens
    .map((t) =>
      t.kind === 'string'
        ? literal(t.value)
        : t.kind === 'id'
          ? identifier(t.value)
          : t.kind === 'binary'
            ? "X'" + t.value + "'"
            : t.value,
    )
    .join(' ');
}
export function find(tokens: Token[], keys: string[], start = 0): number {
  let depth = 0;
  for (let i = start; i < tokens.length; i++) {
    const k = tokens[i].key;
    if (!depth && keys.includes(k)) return i;
    if (k === '(' || k === '[') depth++;
    if (k === ')' || k === ']') depth--;
  }
  return tokens.length;
}
export function split(tokens: Token[]): Token[][] {
  const result: Token[][] = [];
  for (let i = 0; i < tokens.length;) {
    const end = find(tokens, [','], i);
    if (i === end || end === tokens.length - 1) fail('SYNTAX', 'Expected an expression');
    result.push(tokens.slice(i, end));
    i = end + 1;
  }
  return result;
}
export function nameOf(t: Token | undefined): string {
  if (t?.kind === 'word') return t.value.toLowerCase();
  if (t?.kind === 'id' && t.value) return t.value;
  fail('SYNTAX', 'Expected an identifier, got ' + (t?.value ?? 'end of statement'));
}
export class Cursor {
  pos = 0;
  constructor(readonly tokens: Token[]) {}
  get current(): Token | undefined {
    return this.tokens[this.pos];
  }
  get key(): string {
    return this.current?.key ?? '';
  }
  get done() {
    return this.pos === this.tokens.length;
  }
  rest() {
    return this.tokens.slice(this.pos);
  }
  next(): Token {
    if (this.done) fail('SYNTAX', 'Unexpected end of statement');
    return this.tokens[this.pos++];
  }
  eat(...keys: string[]) {
    if (!keys.every((k, i) => this.tokens[this.pos + i]?.key === k)) return false;
    this.pos += keys.length;
    return true;
  }
  expect(...keys: string[]) {
    if (!this.eat(...keys))
      fail('SYNTAX', 'Expected ' + keys.join(' ') + ' near ' + (this.current?.value ?? 'end of statement'));
  }
  finish() {
    if (!this.done) fail('SYNTAX', 'Unexpected ' + this.current?.value);
  }
  name() {
    return nameOf(this.next());
  }
  path(database: string) {
    const first = this.name();
    if (!this.eat('.')) return { database, name: first };
    const second = this.name();
    if (!this.eat('.')) return { database: first, name: second };
    if (first !== 'greptime') fail('NOT_FOUND', 'Unknown catalog ' + first);
    return { database: second, name: this.name() };
  }
  group(): Token[] {
    this.expect('(');
    const end = find(this.tokens, [')'], this.pos);
    const tokens = this.tokens.slice(this.pos, end);
    this.pos = end;
    this.expect(')');
    return tokens;
  }
  names() {
    return split(this.group()).map((part) => {
      const c = new Cursor(part);
      const n = c.name();
      c.finish();
      return n;
    });
  }
}
export function sqlLike(s: string, pattern: string): boolean {
  const regex = pattern
    .replace(/[.*+?^$()|[\]{}\\]/g, '\\$&')
    .replaceAll('%', '.*')
    .replaceAll('_', '.');
  return new RegExp('^' + regex + '$', 'su').test(s);
}

export function isGreptimeError<Value extends GreptimeError['code']>(
  error: unknown, code: Value, ...others: Value[]
): error is GreptimeError & { readonly code: Value };
export function isGreptimeError(error: unknown, ...codes: GreptimeError['code'][]): error is GreptimeError;
export function isGreptimeError(error: unknown, ...codes: GreptimeError['code'][]): error is GreptimeError {
  return error instanceof GreptimeError &&
    (codes.length === 0 || codes.includes(error.code));
}
