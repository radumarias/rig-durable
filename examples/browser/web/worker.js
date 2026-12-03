// The dedicated worker: OPFS sync access handles exist only in one. A new run id for each
// page load, so that the page can be loaded again.
import init, { run_example } from './pkg/rig_durable_browser_example.js';

try {
  await init();
  const value = await run_example('example.db', `chat-${Date.now()}`);
  self.postMessage({ ok: true, value });
} catch (error) {
  self.postMessage({ ok: false, error: String(error?.message ?? error) });
}
