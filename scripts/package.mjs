import { strict as assert } from 'node:assert';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';

const cwd = mkdtempSync(join(tmpdir(), 'greptime-package-'));
function run(cmd, args, input) {
  return execFileSync(cmd, args, { cwd, input, encoding: 'utf8', stdio: ['pipe', 'pipe', 'inherit'] }).trim();
}
try {
  const [pack] = JSON.parse(
    execFileSync('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', cwd], {
      encoding: 'utf8',
    }),
  );
  assert.ok(pack.files.every((f) => !f.path.startsWith('test/') && !f.path.endsWith('.sqlite')));
  writeFileSync(join(cwd, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  run('npm', ['install', '--prefer-offline', '--omit=dev', '--no-audit', '--no-fund', './' + pack.filename]);
  const root = join(cwd, 'node_modules', 'greptime-typescript');
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  for (const file of [
    'README.md',
    'LICENSE',
    'NOTICE',
    'FEATURES.md',
    'dist/index.js',
    'dist/index.d.ts',
    'dist/server.d.ts',
    'dist/cli.js',
  ]) {
    assert.ok(existsSync(join(root, file)), file);
  }
  writeFileSync(
    join(cwd, 'app.ts'),
    [
      "import {Greptime, type Row} from 'greptime-typescript';",
      "import {startServer} from 'greptime-typescript/server';",
      'const db=await Greptime.open();',
      'const server=await startServer(db,{httpPort:0});',
      "const row: Row = (await db.query('select 1')).rows[0];",
      "const usage:number=(await db.query<{usage:number}>('SELECT 1 AS usage')).rows[0].usage;",
      'console.log(row,usage,server.http?.port);',
      'await server.close();await db.close();',
    ].join('\n'),
  );
  writeFileSync(
    join(cwd, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2023',
        lib: ['ESNext'],
        module: 'NodeNext',
        types: ['node'],
        typeRoots: [resolve('node_modules/@types')],
        noEmit: true,
        strict: true,
      },
      files: ['app.ts'],
    }),
  );
  run(resolve('node_modules/.bin/tsc'), ['-p', 'tsconfig.json']);
  assert.match(run(process.execPath, [join(root, 'examples', 'embedded.mjs')]), /35/);
  assert.match(run(process.execPath, [join(root, 'examples', 'server.mjs')]), /api/);
  const cli = join(cwd, 'node_modules', '.bin', 'greptime-ts');
  for (const bin of Object.keys(pkg.bin))
    assert.equal(run(join(cwd, 'node_modules', '.bin', bin), ['--version']), pkg.name + ' ' + pkg.version);
  run(
    cli,
    ['query', '--data-home', 'demo'],
    'create table p(ts timestamp time index,v int);insert into p values(1,42)',
  );
  assert.equal(
    run(cli, ['query', '--data-home', 'demo', '--sql', 'select v from p', '--format', 'csv']),
    '42',
  );
  const env = { ...process.env };
  delete env.GREPTIME_USER;
  delete env.GREPTIME_PASSWORD;
  const child = spawn(
    cli,
    [
      'standalone',
      'start',
      '--data-home',
      'demo',
      '--http-port',
      '0',
      '--grpc-port',
      'off',
      '--mysql-port',
      'off',
      '--postgres-port',
      'off',
    ],
    { cwd, stdio: ['ignore', 'pipe', 'inherit'], env },
  );
  const exit = once(child, 'exit');
  const timer = setTimeout(() => child.kill('SIGKILL'), 90000);
  try {
    const lines = createInterface({ input: child.stdout });
    const line = await Promise.race([
      once(lines, 'line').then(([s]) => s),
      exit.then(() => {
        throw new Error('Server exited before startup');
      }),
    ]);
    const port = Number(line.split(':').at(-1));
    assert.ok(port > 0);
    const response = await fetch('http://127.0.0.1:' + port + '/v1/sql?sql=select+v+from+p');
    assert.deepEqual((await response.json()).output[0].records.rows, [[42]]);
    child.kill('SIGTERM');
    assert.equal((await exit)[0], 0);
  } finally {
    clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await exit;
    }
  }
  console.log(
    pack.filename + ' passed installation, TypeScript, examples, command aliases and restart checks',
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
