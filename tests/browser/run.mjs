// Runs the OPFS backend's tests in headless Chromium (design note, section 23).
//
//   node tests/browser/run.mjs [--no-build]
//
// Needs: the wasm32-unknown-unknown target, `wasm-bindgen` (the CLI) at the version
// that tests/browser/Cargo.toml pins, and Playwright with its Chromium. It builds the
// harness, serves tests/browser/web on http://localhost (a secure context, which OPFS
// needs) and checks, in a persistent browser profile:
//
//   1. the conformance suite, with faults, passes inside a dedicated worker, on databases
//      from `open`, from `open_in` and from `from_connection` on the host's own pool,
//      and `open_in` refuses a directory the host's pool holds;
//   2. a log and its lease rows survive a reload of the page and a restart of the browser;
//   3. while one worker holds the database, a second worker cannot open it;
//   4. the browser killed with SIGKILL while appending loses no append that returned Ok;
//   5. two tabs each run an agent on a log in their own directory at the same time, the
//      browser is killed with both runs inside a tool, and both runs resume, with the
//      tool run once each.
//
// It exits non-zero on the first failed check.
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const here = dirname(fileURLToPath(import.meta.url));
const web = join(here, 'web');
const require = createRequire(import.meta.url);
const { chromium } = require('playwright');

// ---- build -------------------------------------------------------------------------
if (!process.argv.includes('--no-build')) {
  const run = (cmd, args) => execFileSync(cmd, args, { cwd: here, stdio: 'inherit' });
  run('cargo', ['build', '--release', '--target', 'wasm32-unknown-unknown']);
  run('wasm-bindgen', [
    '--target', 'web', '--no-typescript', '--out-dir', join(web, 'pkg'),
    join(process.env.CARGO_TARGET_DIR ?? join(here, 'target'), 'wasm32-unknown-unknown/release/rig_durable_browser_tests.wasm'),
  ]);
}

// ---- serve -------------------------------------------------------------------------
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

// ---- browser -----------------------------------------------------------------------
const profile = mkdtempSync(join(tmpdir(), 'rig-durable-browser-'));
let lastAcked = 0;
let context;

async function launch() {
  context = await chromium.launchPersistentContext(profile, { headless: true });
  await context.exposeFunction('acked', (seq) => { lastAcked = Math.max(lastAcked, seq); });
  return context;
}

async function open(page) {
  page ??= await context.newPage();
  page.on('pageerror', (error) => console.log('[pageerror]', error.message));
  page.on('console', (message) => process.env.DEBUG && console.log('[console]', message.text()));
  await page.goto(url);
  await page.evaluate(() => window.ready);
  return page;
}

const call = (page, method, ...args) =>
  page.evaluate(([m, a]) => window.call(m, ...a), [method, args]);

// After a reload or a restart, the old worker's sync access handles may outlive it for a
// moment, so an open is retried for up to 5 s. Returns the value and the attempts.
async function callRetry(page, method, ...args) {
  for (let attempt = 1; ; attempt++) {
    try {
      return { value: await call(page, method, ...args), attempt };
    } catch (error) {
      if (attempt >= 100) throw error;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
}

function killBrowser() {
  // SIGKILL the browser started on this profile and every process under it (renderers,
  // the GPU and utility processes): no unload, no flush, no clean shutdown.
  const pgrep = (...args) => spawnSync('pgrep', args, { encoding: 'utf8' }).stdout.split(/\s+/).filter(Boolean);
  const pids = new Set(pgrep('-f', profile));
  for (const pid of pids) for (const child of pgrep('-P', pid)) pids.add(child);
  for (const pid of pids) {
    try { process.kill(Number(pid), 'SIGKILL'); } catch {}
  }
  return pids.size;
}

const results = {};
const ok = (name, detail) => {
  results[name] = detail ?? 'ok';
  console.log(`ok   ${name}${detail ? ` ${JSON.stringify(detail)}` : ''}`);
};

try {
  await launch();
  let page = await open();

  // 1. The conformance suite, in the worker, on each way to open a database.
  for (const how of ['open', 'open_in', 'host']) {
    const report = JSON.parse(await call(page, 'conformance', how, `conformance-${how}-${Date.now()}`));
    if (report.failed.length) {
      for (const f of report.failed) console.log(`FAIL ${how} ${f.case}: ${f.message}`);
    }
    assert.deepEqual(report.failed, [], `conformance failures (${how})`);
    assert.equal(report.passed.length, report.expected, `every case ran (${how})`);
    ok(`conformance suite with faults (${how})`, { passed: report.passed.length });
  }
  const held = await call(page, 'open_in_host_directory');
  assert.match(held, /another pool in this worker holds the directory "host-app\/data".*from_connection/);
  ok('open_in refuses a directory the host\'s pool holds', { error: held });

  // 2. A log and its leases survive a reload and a restart.
  const db = 'reload.db';
  const written = JSON.parse(await call(page, 'write', db));
  assert.equal(written.log.length, 5);
  assert.deepEqual(written.log.map((e) => e[0]), [1, 2, 3, 4, 5]);
  assert.deepEqual(written.held, { owner: 'tab-b', expires_at_ms: 160000 });
  assert.deepEqual(written.renewed, { epoch: 2, expires_at_ms: 160000 });
  assert.equal(written.stale_fence, 'fenced');
  assert.deepEqual(written.open_runs, ['survivor']);

  await page.reload();
  await page.evaluate(() => window.ready);
  const reloaded = await callRetry(page, 'read', db);
  assert.deepEqual(JSON.parse(reloaded.value), written, 'state after reload');
  ok('reload keeps the log and the lease epoch', { attempts: reloaded.attempt });

  // 3. A second worker of the origin cannot open the database while the first holds it.
  const second = await open();
  let refused;
  try {
    await call(second, 'read', db);
  } catch (error) {
    refused = error.message;
  }
  assert.ok(refused, 'a second worker opened the database');
  await page.close();
  const handedOver = await callRetry(second, 'read', db);
  assert.deepEqual(JSON.parse(handedOver.value), written, 'state in the second worker');
  ok('a second worker is refused until the first is gone', { refused, attempts: handedOver.attempt });
  page = second;

  await context.close();
  await launch();
  page = await open();
  const restarted = await callRetry(page, 'read', db);
  assert.deepEqual(JSON.parse(restarted.value), written, 'state after restart');
  assert.equal(await call(page, 'take_over', db), 3, 'the next take is epoch 3');
  ok('browser restart keeps the log and the lease epoch', { attempts: restarted.attempt });

  // 4. Kill the browser while it appends, then check that every acknowledged append is
  //    in the log and the log is whole.
  const crash = { rounds: [] };
  for (const after of [50, 200, 400]) {
    lastAcked = 0;
    const start = await call(page, 'crashLoop', 'crash.db', Date.now());
    const deadline = Date.now() + 30_000;
    while (lastAcked < start + after && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.ok(lastAcked >= start + after, `the crash loop appended (acked ${lastAcked})`);
    const acked = lastAcked;
    const killed = killBrowser();
    try { await context.close(); } catch {}
    await launch();
    page = await open();
    const { value: last, attempt } = await callRetry(page, 'crash_check', 'crash.db', Date.now());
    assert.ok(last >= acked, `the log ends at ${last}, before the acknowledged ${acked}`);
    crash.rounds.push({ acked, inLog: last, killed, attempts: attempt });
  }
  ok('SIGKILL while appending loses no acknowledged append', crash);

  // 5. Two tabs of the origin, each with its own worker, run an agent at the same time,
  //    each on the log `agent.sqlite3` in its own directory. Each run stops inside its
  //    `append_to_note` call once the tool has done its work, and the browser is killed
  //    with both runs there. After a restart both tabs resume their run at the same time:
  //    each finds only its own run open, gets the answer, and does not run the tool again.
  const tabs = [
    { directory: 'app/vault-a', run: 'chat-a' },
    { directory: 'app/vault-b', run: 'chat-b' },
  ];
  // The first tab's worker also holds the `rig-durable` pool of check 4.
  let pages = [page, await open()];
  const started = await Promise.all(tabs.map((tab, i) => call(pages[i], 'agent_start', tab.directory, tab.run)));
  assert.deepEqual(started, [1, 1], 'append_to_note ran once in each tab before the kill');
  const killed = killBrowser();
  try { await context.close(); } catch {}
  await launch();
  pages = [await open(), await open()];
  const resumed = await Promise.all(tabs.map((tab, i) => callRetry(pages[i], 'agent_resume', tab.directory, tab.run)));
  const two = { killed, tabs: [] };
  tabs.forEach((tab, i) => {
    const result = JSON.parse(resumed[i].value);
    assert.deepEqual(result.open_runs, [tab.run], `the open runs of ${tab.directory}`);
    assert.equal(result.answered, true, `the answer in ${tab.directory}: ${result.answer}`);
    assert.equal(result.appended, 0, `append_to_note ran again in ${tab.directory}`);
    assert.equal(result.open_after, 0, `${tab.directory} has a run still open`);
    two.tabs.push({ directory: tab.directory, toolRuns: started[i] + result.appended, attempts: resumed[i].attempt });
  });
  ok('two tabs run agents on their own directories at once and both resume after a kill', two);
} finally {
  try { await context?.close(); } catch {}
  server.close();
  rmSync(profile, { recursive: true, force: true });
}
console.log('all browser checks passed');
