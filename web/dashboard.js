// Stratum live dashboard. No deps, no build step.
// Subscribes to /stream (SSE, delta-encoded) and renders the Top-K.
//
// Bandwidth: ~30 bytes/tick steady-state once the Top-K stabilizes — the
// stream sends only items that *entered* or *exited* since the previous merge.

(function() {
  const $ = (id) => document.getElementById(id);
  const topkEl = $('topk');
  const tickerEl = $('ticker');
  const statusDot = $('status');
  const genEl = $('gen');
  const rateEl = $('rate');
  const sizeEl = $('size');
  const sentEl = $('totalsent');

  // Local mirror of the Top-K (descending by value). We apply deltas in place.
  let topk = [];
  let lastGen = -1;
  let lastTickAt = performance.now();
  let totalSent = 0;
  let autoTimer = null;

  function appendTicker(html) {
    const d = document.createElement('div');
    d.innerHTML = html;
    tickerEl.appendChild(d);
    while (tickerEl.childElementCount > 50) tickerEl.removeChild(tickerEl.firstChild);
  }

  function renderTopK(fresh) {
    const max = topk.length ? topk[0] : 1;
    topkEl.innerHTML = '';
    for (const v of topk) {
      const li = document.createElement('li');
      const bar = document.createElement('span');
      bar.className = 'bar';
      bar.style.width = (Math.max(1, 280 * Number(v) / Number(max))) + 'px';
      const val = document.createElement('span');
      val.className = 'val';
      val.textContent = v;
      li.appendChild(bar);
      li.appendChild(val);
      if (fresh && fresh.has(v)) li.classList.add('fresh');
      topkEl.appendChild(li);
    }
  }

  function applyDelta(entered, exited) {
    // Remove exited
    if (exited.length) {
      const ex = new Set(exited);
      topk = topk.filter(v => !ex.has(v));
    }
    // Insert entered preserving sorted-desc by BigInt comparison
    for (const v of entered) {
      const bv = BigInt(v);
      let i = 0;
      while (i < topk.length && BigInt(topk[i]) > bv) i++;
      topk.splice(i, 0, v);
    }
  }

  function connect() {
    const es = new EventSource('/stream');
    es.onopen = () => { statusDot.className = 'dot online'; };
    es.onerror = () => {
      statusDot.className = 'dot offline';
      es.close();
      setTimeout(connect, 1000);
    };
    es.onmessage = (ev) => {
      const m = JSON.parse(ev.data);
      const now = performance.now();
      if (lastGen >= 0) {
        const dt = (now - lastTickAt) / 1000;
        rateEl.textContent = (1 / Math.max(dt, 0.001)).toFixed(1) + ' gen/s';
      }
      lastGen = m.generation; lastTickAt = now;
      genEl.textContent = 'gen ' + m.generation;
      sizeEl.textContent = m.size + ' items';

      // Track which we just inserted for the highlight pulse
      const freshSet = new Set(m.entered);
      applyDelta(m.entered, m.exited);
      renderTopK(freshSet);

      appendTicker(
        `<span class="t-gen">[gen ${m.generation}]</span> ` +
        (m.entered.length ? `<span class="t-enter">+${m.entered.length}</span> ` : '') +
        (m.exited.length  ? `<span class="t-exit">-${m.exited.length}</span> ` : '') +
        (m.entered.length === 0 && m.exited.length === 0 ? '<span class="t-gen">(no change)</span>' : '')
      );
    };
  }
  connect();

  // Ingest controls. POSTs to /ingest?random=N — the server generates the
  // random uint64s, avoiding a megabyte HTTP body.
  async function ingest(n) {
    const r = await fetch('/ingest?random=' + n, { method: 'POST' });
    const j = await r.json();
    totalSent += Number(j.accepted);
    sentEl.textContent = 'sent: ' + totalSent.toLocaleString();
  }

  $('b1k').onclick   = () => ingest(1000);
  $('b100k').onclick = () => ingest(100000);
  $('b1m').onclick   = () => ingest(1000000);
  $('bauto').onclick = (ev) => {
    if (autoTimer) {
      clearInterval(autoTimer); autoTimer = null;
      ev.target.classList.remove('on');
      ev.target.textContent = 'auto ingest';
    } else {
      ev.target.classList.add('on');
      ev.target.textContent = 'auto ingest (on)';
      autoTimer = setInterval(() => ingest(50000), 100);
    }
  };
})();
