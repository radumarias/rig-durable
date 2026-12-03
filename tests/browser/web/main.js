// Page side. Everything runs in one dedicated worker, as the design note says (section
// 14); the page only forwards calls to it. `run.mjs` calls `window.call(method, ...args)`.
const worker = new Worker('./worker.js', { type: 'module' });
const calls = new Map();
let next = 1;
let ready;
window.ready = new Promise((resolve) => (ready = resolve));

worker.addEventListener('message', ({ data }) => {
  if (data.type === 'ready') {
    ready();
  } else if (data.type === 'acked') {
    // An append of the crash loop returned Ok. `run.mjs` exposes `acked`.
    window.acked?.(data.seq);
  } else if (data.type === 'reply') {
    const call = calls.get(data.id);
    calls.delete(data.id);
    data.ok ? call.resolve(data.value) : call.reject(new Error(data.error));
  }
});

// A panic in the wasm, or any uncaught error in the worker, fails every pending call
// instead of leaving it waiting.
worker.addEventListener('error', (event) => {
  for (const call of calls.values()) call.reject(new Error(`worker error: ${event.message}`));
  calls.clear();
});

window.call = (method, ...args) =>
  new Promise((resolve, reject) => {
    const id = next++;
    calls.set(id, { resolve, reject });
    worker.postMessage({ id, method, args });
  });
