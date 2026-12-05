(() => {
  if (window.__lcsq) return;
  window.__lcsq = true;

  const SUBMIT_RE = /^\/(?:contest\/api\/[^/]+\/)?problems\/([^/]+)\/submit\/?$/;
  const THROTTLE_RE = /too (soon|fast|frequent|often|many)|rate limit/i;
  // LC allows 1 submit per clock-aligned 10s window; throttled tries don't count
  const WINDOW = 10000;
  const POLL = 1000; // retry gap while the boundary is unknown
  const LEAD = 50; // ms past bracket end for the sure try
  const MIN_W = 150; // keep bracket at least this wide for latency jitter
  const KEY = "lcsq.window";
  const MAX_AGE = 3 * 60 * 1000;
  const MAX_ATTEMPTS = 15; // ~1 learning cycle; more means it's not LC's 10s window
  const TIMEOUT = 60000;
  const LANGS = {
    cpp: "C++", java: "Java", python: "Python", python3: "Python3", c: "C",
    csharp: "C#", javascript: "JavaScript", typescript: "TypeScript", php: "PHP",
    swift: "Swift", kotlin: "Kotlin", dart: "Dart", golang: "Go", ruby: "Ruby",
    scala: "Scala", rust: "Rust", racket: "Racket", erlang: "Erlang", elixir: "Elixir",
    mysql: "MySQL", mssql: "MS SQL", oraclesql: "Oracle", postgresql: "PostgreSQL", pythondata: "Pandas",
  };

  const nativeFetch = window.fetch;
  const queue = [];
  const active = (q) => q.state === "queued" || q.state === "sending";
  let seq = 0;
  let timer = null;
  let inflight = 0; // first attempts not yet classified
  const mod = (x) => ((x % WINDOW) + WINDOW) % WINDOW;
  // boundary, as a local send time, lies in (lo, lo + w] mod WINDOW
  let win = null;
  try {
    const v = JSON.parse(localStorage.getItem(KEY));
    if (Number.isFinite(v?.lo) && Number.isFinite(v?.hi)) win = { lo: mod(v.lo), w: Math.max(mod(v.hi - v.lo), MIN_W) };
  } catch {}
  let lastFail = 0, lastOk = 0;
  let rtt = 400; // running avg of submit round trip
  const timed = (t) => (rtt = 0.7 * rtt + 0.3 * (Date.now() - t));

  function save() {
    try {
      if (win) localStorage.setItem(KEY, JSON.stringify({ lo: Math.round(win.lo), hi: Math.round(mod(win.lo + win.w)) }));
      else localStorage.removeItem(KEY);
    } catch {}
  }

  // t = send time. 429 at f, then 200 at s: boundary in (f, s].
  // 200 at o, then 429 at f: same window, boundary not in (o, f].
  function learn(t, ok) {
    if (ok) {
      if (lastFail && t - lastFail < WINDOW) clip(lastFail, t - lastFail, true);
      lastFail = 0;
      lastOk = t;
    } else {
      if (lastOk && t - lastOk < WINDOW) clip(lastOk, t - lastOk, false);
      lastFail = t;
    }
  }

  // keep the part of the bracket inside (or outside) arc (lo, lo + w]
  function clip(lo, w, inside) {
    if (!win && !inside) return;
    if (!win) win = { lo: mod(lo), w };
    const d = mod(lo - win.lo);
    let a = 0, b = win.w, hit = false;
    for (const s of [d, d - WINDOW]) {
      const e = s + w;
      if (inside && Math.min(b, e) > Math.max(a, s)) { [a, b, hit] = [Math.max(a, s), Math.min(b, e), true]; break; }
      if (!inside && s <= a && e > a && e < b) a = e;
      else if (!inside && s > a && s < b && e >= b) b = s;
    }
    if (inside && !hit) [win, a, b] = [{ lo: mod(lo), w }, 0, w]; // disjoint: stale, take new
    let next = { lo: mod(win.lo + a), w: b - a };
    if (next.w < MIN_W) next = { lo: mod(next.lo - (MIN_W - next.w) / 2), w: MIN_W };
    win = next;
    save();
  }

  const cycle = (t) => t - mod(t - win.lo); // latest bracket start <= t

  // probe inside the bracket (narrows it), early enough that its 429
  // returns before the sure try just past the bracket end
  const probeAt = () => Math.min(win.w / 2, win.w - rtt - LEAD);

  function nextTry(t) {
    if (!win) return { at: t + POLL };
    let c = cycle(t);
    if (lastOk >= c) c += WINDOW; // this window already used
    for (let i = 0; i < 3; i++, c += WINDOW) {
      const probe = probeAt();
      if (probe > LEAD && c + probe > t) return { at: c + probe };
      const end = c + win.w + LEAD;
      if (end > t - 1500) return { at: Math.max(end, t), last: true }; // just missed: already open
    }
    return { at: t + POLL };
  }

  // first try in the window after the one containing t
  function nextSlot(t) {
    if (!win) return t + POLL;
    const c = cycle(t) + WINDOW, probe = probeAt();
    return c + (probe > LEAD ? probe : win.w + LEAD);
  }

  function sleepUntilNext() {
    clearTimeout(timer);
    const head = queue.find((q) => q.state === "queued");
    if (head && !queue.some((q) => q.state === "sending")) {
      timer = setTimeout(pump, Math.max(0, head.sendAt - Date.now()));
    }
  }

  // ms to wait if throttled (0 = unknown), -1 if not throttled
  async function throttleWait(res) {
    let text = "";
    try { text = await res.clone().text(); } catch {}
    if (res.status !== 429 && !(THROTTLE_RE.test(text) && !/"submission_id"/.test(text))) return -1;
    const ra = Number(res.headers.get("retry-after"));
    if (ra > 0) return ra * 1000;
    if (/html/i.test(res.headers.get("content-type") || "")) return 0; // CSS durations aren't hints
    const m = text.match(/(\d+(?:\.\d+)?)\s*(?:s\b|sec|second)/i);
    return m ? Number(m[1]) * 1000 : 0;
  }

  function plan(item, hint) {
    const n = hint > 0 ? { at: Date.now() + Math.min(Math.max(hint, 1000), MAX_AGE) } : nextTry(Date.now());
    item.final = !!n.last;
    setWait(item, n.at - Date.now());
  }

  function setWait(item, ms) {
    item.queuedAt = Date.now();
    item.sendAt = item.queuedAt + ms;
  }

  // one queued item per window so they don't throttle each other
  function reschedule() {
    let prev = 0;
    for (const q of queue) {
      if (q.state === "sending") prev = nextSlot(Date.now());
      if (q.state !== "queued") continue;
      if (q.sendAt < prev) Object.assign(q, { sendAt: prev, final: false });
      prev = nextSlot(q.sendAt);
    }
  }

  function settle(item, res, state) {
    item.state = state;
    item.orphan = !item.waiters.length;
    item.waiters.forEach((w, i) => w.resolve(i ? res.clone() : res));
    item.waiters = [];
    say(state === "sent" ? `${item.title} submitted.` : `${item.title} couldn't be submitted.`);
    if (state === "sent") holdThenRemove(item);
    reschedule();
    render();
    sleepUntilNext();
  }

  // success row lingers 1.5s, longer while hovered/focused
  function holdThenRemove(item) {
    setTimeout(function check() {
      if (item.state !== "sent") return;
      if (host?.matches(":hover") || host?.matches(":focus-within")) return void setTimeout(check, 500);
      remove(item);
    }, 1500);
  }

  function remove(item) {
    if (!queue.includes(item) || item.state === "leaving") return;
    item.state = "leaving";
    render();
    setTimeout(() => {
      const i = queue.indexOf(item);
      if (i > -1) queue.splice(i, 1);
      render();
    }, 200);
  }

  async function pump() {
    if (queue.some((q) => q.state === "sending")) return;
    const item = queue.find((q) => q.state === "queued");
    if (!item) return;
    if (item.sendAt > Date.now() + 50) return sleepUntilNext();
    item.state = "sending";
    item.attempts++;
    render();
    const forced = item.forced;
    item.forced = false;
    let res;
    const t = Date.now();
    try {
      const sig = [item.req.signal, AbortSignal.timeout(TIMEOUT)];
      res = await nativeFetch(item.req.clone(), { signal: AbortSignal.any(sig) });
      timed(t);
    } catch (e) {
      if (item.state !== "sending") return sleepUntilNext(); // cancelled meanwhile
      item.waiters.forEach((w) => w.reject(e));
      item.waiters = [];
      item.state = "error";
      say(`${item.title} couldn't be submitted.`);
      render();
      return sleepUntilNext();
    }
    if (item.state !== "sending") return sleepUntilNext();
    const wait = await throttleWait(res);
    if (item.state !== "sending") return sleepUntilNext();
    if (wait < 0) {
      if (res.ok) learn(t, true);
      return settle(item, res, res.ok ? "sent" : "error");
    }
    learn(t, false);
    if (item.final && !forced && !wait && win) {
      // boundary is later than the bracket says; widen, drop if way off
      win.w += 1000;
      if (win.w > 3000) win = null;
      save();
    }
    item.last = res;
    // newer code for this problem queued meanwhile: hand our callers to it
    const newer = queue.find((q) => q !== item && q.slug === item.slug && q.state === "queued");
    if (newer) {
      newer.waiters.unshift(...item.waiters);
      item.waiters = [];
      item.state = "leaving";
      queue.splice(queue.indexOf(item), 1);
      reschedule();
      render();
      return sleepUntilNext();
    }
    if (item.attempts >= MAX_ATTEMPTS || Date.now() - item.createdAt > MAX_AGE) return settle(item, res, "error");
    plan(item, wait);
    item.state = "queued";
    reschedule();
    if (left(item) > 1) say(`Still rate-limited. Retrying ${item.title} in ${left(item)} seconds.`);
    render();
    sleepUntilNext();
  }

  function meta(body, slug) {
    let lang = "";
    try { lang = JSON.parse(body).lang || ""; } catch {}
    let title = slug.replace(/-/g, " ").replace(/\b\w/g, (c) => c.toUpperCase());
    if (location.pathname.includes(`/problems/${slug}`)) {
      const t = document.title.replace(/\s*-\s*LeetCode\s*$/i, "").trim();
      if (t) title = t;
    }
    return { title, lang: LANGS[lang] || lang };
  }

  // sentAt: when firstRes's request went out
  function enqueue(req, body, slug, firstRes, wait, sentAt = Date.now()) {
    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject };
      // finished rows for this problem are stale now
      queue.filter((q) => q.slug === slug && (q.state === "sent" || q.state === "error")).forEach(remove);
      // resubmit of a queued problem swaps in the new code, keeps the countdown
      let item = queue.find((q) => q.slug === slug && q.state === "queued");
      const replaced = !!item;
      if (item) {
        // older request whose 429 arrived late must not overwrite newer code
        if (item.at <= sentAt) Object.assign(item, { req, at: Date.now(), updatedAt: Date.now() }, meta(body, slug));
        item.waiters.push(waiter);
      } else {
        item = {
          id: ++seq, slug, req, at: Date.now(), createdAt: Date.now(), attempts: firstRes ? 1 : 0,
          last: firstRes, state: "queued", waiters: [waiter], ...meta(body, slug),
        };
        if (firstRes) plan(item, wait);
        else setWait(item, inflight ? nextSlot(Date.now()) - Date.now() : 0); // let the in-flight one finish first
        // keep click order: a direct send only happens with nothing queued,
        // so anything queued now arrived after it
        const i = firstRes ? queue.findIndex((q) => q.state === "queued") : -1;
        if (i < 0) queue.push(item);
        else queue.splice(i, 0, item);
      }
      req.signal?.addEventListener("abort", () => {
        if (!item.waiters.includes(waiter)) return;
        item.waiters = item.waiters.filter((w) => w !== waiter);
        reject(req.signal.reason || new DOMException("Aborted", "AbortError"));
        if (!item.waiters.length && item.state === "queued") remove(item);
        sleepUntilNext();
      }, { once: true });
      reschedule();
      render();
      say(replaced ? `${item.title} updated to latest code.` : `${item.title} queued. Sending in ${left(item)} seconds.`);
      sleepUntilNext();
    });
  }

  window.fetch = async function (input, init) {
    let url;
    try { url = new URL(input instanceof Request ? input.url : String(input), location.href); } catch {}
    const method = (init?.method || (input instanceof Request ? input.method : "GET")).toUpperCase();
    const m = url && url.origin === location.origin && method === "POST" && url.pathname.match(SUBMIT_RE);
    if (!m) return nativeFetch.apply(this, arguments);

    const req = new Request(input, init);
    const body = await req.clone().text().catch(() => "");
    // queue busy: sending now would only get throttled
    if (inflight || queue.some(active)) return enqueue(req, body, m[1], null, 0);
    inflight++;
    let res, wait;
    const t = Date.now();
    try {
      res = await nativeFetch(req.clone());
      timed(t);
      wait = await throttleWait(res);
      if (wait >= 0 || res.ok) learn(t, wait < 0);
    } finally {
      inflight--;
    }
    if (wait < 0) return res;
    return enqueue(req, body, m[1], res, wait, t);
  };

  // ---- actions ----
  function cancel(item) {
    if (active(item)) {
      // hand LeetCode the original throttle error so its UI resets
      const res = item.last;
      item.waiters.forEach((w, i) => (res ? w.resolve(i ? res.clone() : res) : w.reject(new DOMException("Cancelled", "AbortError"))));
      item.waiters = [];
      say(`${item.title} removed from queue.`);
    }
    remove(item);
    reschedule();
    sleepUntilNext();
  }

  function sendNow(item) {
    if (item.state !== "queued") return;
    queue.splice(queue.indexOf(item), 1);
    queue.unshift(item);
    item.forced = true;
    setWait(item, 0);
    reschedule();
    render();
    pump();
  }

  function retry(item) {
    Object.assign(item, { state: "queued", attempts: 0, createdAt: Date.now() });
    setWait(item, 0);
    reschedule();
    render();
    sleepUntilNext();
  }

  window.addEventListener("beforeunload", (e) => {
    if (queue.some(active)) {
      e.preventDefault();
      e.returnValue = "";
    }
  });

  // ---- overlay ----
  let host, panel, list, count, live, tick;

  function ensureHost() {
    if (host?.isConnected) return true;
    if (!document.body) return false;
    if (!host) {
      host = document.createElement("lcq-overlay");
      const root = host.attachShadow({ mode: "closed" });
      root.innerHTML = `<style>${CSS}</style>
<section class="lcq-panel" aria-label="Queued submissions" hidden>
  <div class="lcq-head"><span>Waiting for cooldown</span><span class="lcq-count"></span></div>
  <ul class="lcq-list"></ul>
</section>
<div class="lcq-sr" role="status" aria-live="polite" aria-atomic="true"></div>`;
      panel = root.querySelector(".lcq-panel");
      list = root.querySelector(".lcq-list");
      count = root.querySelector(".lcq-count");
      live = root.querySelector(".lcq-sr");
      list.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-action]");
        const item = btn && queue.find((q) => q.id === Number(btn.closest("li").dataset.id));
        if (!item) return;
        const next = btn.closest("li").nextElementSibling;
        ({ cancel, send: item.state === "error" ? retry : sendNow })[btn.dataset.action](item);
        // keep focus inside the list when the focused row goes away
        if (next && root.activeElement === btn && !btn.isConnected) next.querySelector("button")?.focus();
      });
      const sync = () => (host.dataset.theme = document.documentElement.classList.contains("dark") ? "dark" : "light");
      new MutationObserver(sync).observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
      sync();
    }
    document.body.appendChild(host);
    return true;
  }

  const say = (msg) => { if (live) { live.textContent = ""; setTimeout(() => (live.textContent = msg), 50); } };
  const fmt = (s) => (s >= 60 ? `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}` : `${s}s`);
  const left = (item) => Math.max(0, Math.ceil((item.sendAt - Date.now()) / 1000));

  function row(item) {
    const li = document.createElement("li");
    li.className = "lcq-item";
    li.dataset.id = item.id;
    const tid = `lcq-t-${item.id}`;
    li.innerHTML = `<div class="lcq-inner"><div class="lcq-row">
  <span class="lcq-status" aria-hidden="true">
    <svg class="lcq-ring" viewBox="0 0 20 20"><circle class="lcq-ring__track" cx="10" cy="10" r="8" pathLength="100"/><circle class="lcq-ring__bar" cx="10" cy="10" r="8" pathLength="100"/></svg>
    <svg class="lcq-check" viewBox="0 0 20 20"><circle cx="10" cy="10" r="8"/><path d="M6.5 10.2l2.4 2.4 4.6-5"/></svg>
    <svg class="lcq-alert" viewBox="0 0 20 20"><circle cx="10" cy="10" r="8"/><path d="M10 6v4.5M10 13.6v.1"/></svg>
  </span>
  <span class="lcq-title" id="${tid}"></span>
  <button type="button" class="lcq-btn lcq-btn--cancel" data-action="cancel" aria-describedby="${tid}"><svg viewBox="0 0 14 14"><path d="M3.5 3.5l7 7M10.5 3.5l-7 7"/></svg></button>
  <span class="lcq-meta"><span class="lcq-lang"></span><span aria-hidden="true">·</span><span class="lcq-msg" aria-hidden="true"></span></span>
  <button type="button" class="lcq-btn lcq-btn--send" data-action="send" aria-describedby="${tid}"></button>
</div></div>`;
    return li;
  }

  function paint(li, item) {
    const st = item.state;
    if (li.dataset.state !== st) li.dataset.state = st;
    const title = li.querySelector(".lcq-title");
    if (title.textContent !== item.title) title.textContent = title.title = item.title;
    // brief confirmation that a resubmit swapped in the new code
    const lang = li.querySelector(".lcq-lang");
    const upd = st === "queued" && Date.now() - (item.updatedAt || 0) < 2000;
    lang.textContent = upd ? "Updated" : item.lang;
    lang.classList.toggle("lcq-upd", upd);
    const msg = li.querySelector(".lcq-msg");
    const text =
      st === "queued" ? `in <span class="lcq-time">${fmt(left(item))}</span>`
      : st === "sending" ? "Sending…"
      : st === "sent" ? (item.orphan ? "Submitted · see Submissions" : "Submitted")
      : "Couldn't submit";
    if (msg.innerHTML !== text) msg.innerHTML = text;
    const send = li.querySelector(".lcq-btn--send");
    const x = li.querySelector(".lcq-btn--cancel");
    send.textContent = st === "error" ? "Retry" : "Send now";
    send.disabled = x.disabled = st === "sending";
    const xl = st === "error" ? "Dismiss" : "Cancel";
    if (x.title !== xl) x.title = x.ariaLabel = xl;
    // restart ring animation when a new countdown starts
    if (st === "queued" && li._ring !== item.sendAt) {
      li._ring = item.sendAt;
      const ring = li.querySelector(".lcq-ring");
      const total = Math.max(0.5, (item.sendAt - (item.queuedAt || Date.now())) / 1000);
      const elapsed = Math.max(0, (Date.now() - (item.queuedAt || Date.now())) / 1000);
      ring.style.setProperty("--lcq-total", total);
      ring.style.setProperty("--lcq-elapsed", elapsed);
      const bar = li.querySelector(".lcq-ring__bar");
      bar.style.animation = "none";
      bar.getBoundingClientRect();
      bar.style.animation = "";
    }
  }

  function render() {
    if (!ensureHost()) return void setTimeout(render, 100);
    const shown = queue.filter((q) => q.state !== "leaving");
    count.textContent = shown.length;
    panel.toggleAttribute("data-multi", shown.length > 1);
    const ids = new Set(queue.map((q) => String(q.id)));
    [...list.children].forEach((li) => !ids.has(li.dataset.id) && li.remove());
    queue.forEach((item, i) => {
      let li = list.querySelector(`li[data-id="${item.id}"]`) || row(item);
      if (list.children[i] !== li) list.insertBefore(li, list.children[i] || null);
      if (item.state === "leaving") li.dataset.state = "leaving";
      else paint(li, item);
    });
    if (shown.length) {
      panel.hidden = false;
      panel.removeAttribute("data-leaving");
      if (!tick) tick = setInterval(render, 250);
    } else {
      clearInterval(tick);
      tick = null;
      if (!panel.hidden && !panel.hasAttribute("data-leaving")) {
        panel.setAttribute("data-leaving", "");
        setTimeout(() => { if (!queue.some((q) => q.state !== "leaving")) panel.hidden = true; }, 170);
      }
    }
  }

  const CSS = `:host{all:initial;display:block;position:fixed;right:16px;bottom:56px;z-index:9999;width:260px;max-width:calc(100vw - 32px);pointer-events:none;
  font:400 13px/18px -apple-system,BlinkMacSystemFont,"Segoe UI","Helvetica Neue",Helvetica,Arial,sans-serif;-webkit-font-smoothing:antialiased;
  --bg:#fff;--fg:#262626;--fg2:rgba(60,60,67,.75);--border:rgba(0,0,0,.08);--fill:rgba(0,0,0,.04);--fill2:rgba(0,0,0,.08);--track:rgba(0,0,0,.08);
  --accent:#1f9d55;--danger:#d93025;--focus:#262626;--shadow:0 4px 16px rgba(0,0,0,.08);--ease:cubic-bezier(.2,0,0,1);color:var(--fg)}
:host([data-theme="dark"]){--bg:#303030;--fg:rgba(255,255,255,.88);--fg2:rgba(235,235,245,.6);--border:rgba(255,255,255,.1);--fill:rgba(255,255,255,.06);--fill2:rgba(255,255,255,.1);--track:rgba(255,255,255,.12);
  --accent:#2cbb5d;--danger:#ff7b76;--focus:rgba(255,255,255,.88);--shadow:0 4px 16px rgba(0,0,0,.24)}
*,*::before,*::after{box-sizing:border-box}
.lcq-panel{pointer-events:auto;background:var(--bg);border:1px solid var(--border);border-radius:8px;box-shadow:var(--shadow);overflow:hidden;animation:lcq-in .18s var(--ease) both;transition:opacity .16s,transform .16s var(--ease)}
.lcq-panel[hidden]{display:none}
.lcq-panel[data-leaving]{opacity:0;transform:translateY(4px)}
.lcq-panel:not([data-multi]) .lcq-head{display:none}
.lcq-head{display:flex;justify-content:space-between;padding:8px 12px 0;font-size:12px;line-height:16px;font-weight:500;color:var(--fg2)}
.lcq-count{font-variant-numeric:tabular-nums}
.lcq-list{list-style:none;margin:0;padding:0;max-height:min(40vh,200px);overflow-y:auto;overscroll-behavior:contain}
.lcq-item{display:grid;grid-template-rows:1fr;transition:grid-template-rows .16s var(--ease),opacity .16s}
.lcq-item+.lcq-item{animation:lcq-grow .18s var(--ease) both}
.lcq-item[data-state="leaving"]{grid-template-rows:0fr;opacity:0}
.lcq-inner{min-height:0;overflow:hidden}
.lcq-item+.lcq-item .lcq-row{border-top:1px solid var(--border)}
.lcq-row{display:grid;grid-template-columns:20px minmax(0,1fr) auto;grid-template-areas:"st title cancel" "st meta send";column-gap:10px;row-gap:2px;align-items:center;padding:8px 8px 8px 12px}
.lcq-status{grid-area:st;width:20px;height:20px}
.lcq-status svg{display:block;width:20px;height:20px;fill:none;stroke-width:2}
.lcq-ring{transform:rotate(-90deg)}
.lcq-ring__track{stroke:var(--track)}
.lcq-ring__bar{stroke:var(--accent);stroke-dasharray:100;stroke-dashoffset:0;animation:lcq-drain calc(var(--lcq-total,30)*1s) linear calc(var(--lcq-elapsed,0)*-1s) both}
.lcq-status .lcq-check,.lcq-status .lcq-alert{display:none}
.lcq-check{stroke:var(--accent);stroke-linecap:round;stroke-linejoin:round}
.lcq-alert{stroke:var(--danger);stroke-linecap:round}
.lcq-title{grid-area:title;font-weight:500;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.lcq-meta{grid-area:meta;display:flex;gap:4px;min-width:0;font-size:12px;line-height:16px;color:var(--fg2);white-space:nowrap;overflow:hidden}
.lcq-time{font-variant-numeric:tabular-nums;color:var(--fg)}
.lcq-upd{color:var(--accent);font-weight:500}
.lcq-btn{all:unset;box-sizing:border-box;display:inline-flex;align-items:center;justify-content:center;height:24px;border-radius:5px;font:inherit;font-size:12px;font-weight:500;color:var(--fg2);cursor:pointer;transition:background-color .12s,color .12s}
.lcq-btn:hover{background:var(--fill);color:var(--fg)}
.lcq-btn:active{background:var(--fill2)}
.lcq-btn:focus-visible{outline:2px solid var(--focus);outline-offset:1px}
.lcq-btn:disabled{opacity:.4;cursor:default;pointer-events:none}
.lcq-btn svg{width:14px;height:14px;fill:none;stroke:currentColor;stroke-width:1.75;stroke-linecap:round}
.lcq-btn--cancel{grid-area:cancel;width:24px;justify-self:end}
.lcq-btn--send{grid-area:send;justify-self:end;padding:0 8px;background:var(--fill);color:var(--fg)}
.lcq-btn--send:hover{background:var(--fill2)}
.lcq-item[data-state="sending"] .lcq-ring{animation:lcq-spin .8s linear infinite}
.lcq-item[data-state="sending"] .lcq-ring__bar{animation:none;stroke-dasharray:25 75}
.lcq-item[data-state="sent"] .lcq-ring,.lcq-item[data-state="error"] .lcq-ring{display:none}
.lcq-item[data-state="sent"] .lcq-status .lcq-check{display:block;animation:lcq-pop .2s var(--ease) both}
.lcq-item[data-state="sent"] .lcq-btn{visibility:hidden}
.lcq-item[data-state="error"] .lcq-status .lcq-alert{display:block}
.lcq-item[data-state="error"] .lcq-msg{color:var(--danger)}
.lcq-sr{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
@keyframes lcq-in{from{opacity:0;transform:translateY(8px)}}
@keyframes lcq-grow{from{grid-template-rows:0fr;opacity:0}}
@keyframes lcq-drain{to{stroke-dashoffset:100}}
@keyframes lcq-spin{from{transform:rotate(-90deg)}to{transform:rotate(270deg)}}
@keyframes lcq-pop{from{opacity:0;transform:scale(.6)}}
@keyframes lcq-fade{from{opacity:0}}
@media (prefers-reduced-motion:reduce){
  .lcq-panel,.lcq-item+.lcq-item{animation:lcq-fade .12s linear both}
  .lcq-panel[data-leaving]{transform:none}
  .lcq-item,.lcq-item[data-state="leaving"]{transition:opacity .12s;grid-template-rows:1fr}
  .lcq-item[data-state="sending"] .lcq-ring{animation:none}
  .lcq-item[data-state="sent"] .lcq-check{animation:lcq-fade .12s linear both}
}`;
})();
