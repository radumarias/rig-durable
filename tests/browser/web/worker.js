// The dedicated worker: it loads the harness wasm and runs the calls the page forwards.
// OPFS sync access handles, which the OPFS backend needs, exist only in such a worker.
import init, * as harness from './pkg/rig_durable_browser_tests.js';

await init();

const post = (message) => self.postMessage(message);

async function run(method, args) {
  if (method === 'crashLoop') {
    // Appends one event at a time until the browser is killed, and reports each append
    // that returned Ok. Not awaited: the reply is the run's last seq before the loop.
    const [name, now] = args;
    const start = await harness.crash_start(name, now);
    (async () => {
      for (;;) {
        const seq = await harness.crash_append();
        post({ type: 'acked', seq });
        await new Promise((resolve) => setTimeout(resolve, 0));
      }
    })().catch((error) => post({ type: 'acked', seq: -1, error: String(error) }));
    return start;
  }
  return harness[method](...args);
}

self.onmessage = ({ data: { id, method, args } }) => {
  Promise.resolve()
    .then(() => run(method, args))
    .then((value) => post({ type: 'reply', id, ok: true, value }))
    .catch((error) => post({ type: 'reply', id, ok: false, error: String(error?.message ?? error) }));
};

post({ type: 'ready' });
