// Builds the browser example, serves it and runs it in headless Chromium.
//
//   node examples/browser/run.mjs [--no-build]
//
// Needs: the wasm32-unknown-unknown target, `wasm-bindgen` (the CLI) at the version that
// Cargo.toml pins, and Playwright with its Chromium, as installed in tests/browser. It
// prints what the example says and exits non-zero when the run does not end as expected.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { dirname, extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const here = dirname(fileURLToPath(import.meta.url));
const web = join(here, 'web');
// Playwright is installed once, for the browser tests of the crate.
const require = createRequire(join(here, '../../tests/browser/package.json'));
const { chromium } = require('playwright');

if (!process.argv.includes('--no-build')) {
  const run = (cmd, args) => execFileSync(cmd, args, { cwd: here, stdio: 'inherit' });
  run('cargo', ['build', '--release', '--target', 'wasm32-unknown-unknown']);
  run('wasm-bindgen', [
    '--target', 'web', '--no-typescript', '--out-dir', join(web, 'pkg'),
    join(process.env.CARGO_TARGET_DIR ?? join(here, 'target'), 'wasm32-unknown-unknown/release/rig_durable_browser_example.wasm'),
  ]);
}

// OPFS needs a secure context: http://localhost is one.
const types = { '.html': 'text/html', '.js': 'text/javascript', '.wasm': 'application/wasm' };
const server = createServer((req, res) => {
  const path = normalize(new URL(req.url, 'http://x').pathname).replace(/^[/\\]+/, '') || 'index.html';
  try {
    if (path.split(/[/\\]/).includes('..')) throw new Error('outside');
    const body = readFileSync(join(web, path));
    res.writeHead(200, { 'content-type': types[extname(path)] ?? 'application/octet-stream', 'cache-control': 'no-store' });
    res.end(body);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
const url = `http://localhost:${server.address().port}/`;

const browser = await chromium.launch({ headless: true });
let failed = false;
try {
  const page = await browser.newPage();
  page.on('pageerror', (error) => console.log('[pageerror]', error.message));
  await page.goto(url);
  await page.waitForFunction(() => window.result, null, { timeout: 60_000 });
  const result = await page.evaluate(() => window.result);
  assert.equal(result.ok, true, `the example failed: ${result.error}`);
  console.log(result.value);
  assert.match(result.value, /interrupted: /);
  assert.match(result.value, /answer: I added a link to your two Lisbon notes in Trip plan\./);
  assert.match(result.value, /append_to_note ran 1 time\(s\)/);
  console.log('ok   browser example');
} catch (error) {
  failed = true;
  console.error(error);
} finally {
  await browser.close();
  server.close();
}
process.exit(failed ? 1 : 0);
