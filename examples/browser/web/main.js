// The page: it starts the worker and shows what the example says.
const out = document.getElementById('out');
const worker = new Worker('./worker.js', { type: 'module' });

worker.addEventListener('message', ({ data }) => {
  out.textContent = data.ok ? data.value : `failed: ${data.error}`;
  window.result = data;
});
worker.addEventListener('error', (event) => {
  out.textContent = `worker error: ${event.message}`;
  window.result = { ok: false, error: event.message };
});
