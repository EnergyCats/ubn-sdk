// Тести клієнта й сховища без живого сервера UBN: замість нього — локальна заглушка на node:http.
// Запуск (Node 22+ або Bun), після збірки dist:  node test/client.mjs   |   bun test/client.mjs
// Інша збірка: UBN_SDK=/шлях/до/client.js node test/client.mjs
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const sdk = process.env.UBN_SDK ? pathToFileURL(path.resolve(process.env.UBN_SDK)).href : new URL("../dist/client.js", import.meta.url).href;
const { UbnClient, UbnStore, UbnError, verifyWebhook, isOffline } = await import(sdk);
const rt = typeof Bun !== "undefined" ? "bun" : "node";
const dir = fs.mkdtempSync(path.join(os.tmpdir(), `ubn-test-${rt}-`));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const within = (ms, p) => Promise.race([p, sleep(ms).then(() => { throw new Error(`не завершилось за ${ms} мс`); })]);
let failed = 0, passed = 0;
const only = process.env.ONLY;
async function test(name, fn) {
  if (only && !name.includes(only)) return;
  try {
    await within(15_000, fn());
    passed++;
    console.log("OK  ", `[${rt}]`, name);
  } catch (e) {
    failed++;
    console.log("FAIL", `[${rt}]`, name, "—", e?.message ?? e);
  }
}
const eq = (a, b, what = "") => { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(`${what} очікувалось ${JSON.stringify(b)}, отримано ${JSON.stringify(a)}`); };
const ok = (c, what) => { if (!c) throw new Error(what); };

// ── заглушка сервера ──
let handler = (q, s) => json(s, 200, { ok: true });
const seen = []; // усі запити: { method, url, body, auth }
const json = (s, status, obj) => { s.statusCode = status; s.setHeader("content-type", "application/json"); s.end(JSON.stringify(obj)); };
const server = http.createServer((q, s) => {
  let body = "";
  q.on("data", (c) => (body += c));
  q.on("end", () => {
    const rec = { method: q.method, url: q.url, body: body ? JSON.parse(body) : undefined, auth: q.headers.authorization };
    seen.push(rec);
    handler(q, s, rec);
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const BASE = `http://127.0.0.1:${server.address().port}/net`;
const DEAD = "http://127.0.0.1:1/net";
const KEY = "ubn_test_SECRET_KEY_123";
const fast = { readPerSec: 1e6, writePerSec: 1e6 };
const mk = (o = {}) => new UbnClient({ apiKey: KEY, baseUrl: BASE, persist: false, maxRetries: 0, ...fast, ...o });
const down = (q, s) => json(s, 503, { ok: false, error: "down" });
const up = (q, s) => json(s, 200, { ok: true });
const hasSqlite = await (async () => { const s = new UbnStore(path.join(dir, "probe.json")); await s.ready(); const r = s.rows; await s.close(); return r; })();
console.log(`[${rt}] SQLite у рантаймі: ${hasSqlite ? "є" : "немає (тести бази пропущено)"}`);
let n = 0;
const file = (ext = "json") => path.join(dir, `s${++n}.${ext}`);
const sqliteOf = (f) => f.replace(/\.json$/, "") + ".sqlite";

// ── UbnStore ──
for (const backend of hasSqlite ? ["auto", "json"] : ["json"]) {
  const tag = backend === "auto" ? "sqlite" : "json";
  await test(`${tag}: запис, видалення, перезапуск`, async () => {
    const f = file();
    let s = new UbnStore(f, 864e5, backend);
    s.data.extra.a = { x: 1 }; s.mark("extra", "a");
    s.data.extra.b = 2; s.mark("extra", "b");
    s.data.outbox["PUT /x"] = { method: "PUT", path: "/x", body: 1, at: 5 }; s.mark("outbox", "PUT /x");
    s.mark("extra", "lazy", 0, () => ({ made: "late" }));
    await s.close();
    s = new UbnStore(f, 864e5, backend); await s.ready();
    eq(s.data.extra.a, { x: 1 }); eq(s.data.extra.b, 2); eq(s.data.extra.lazy, { made: "late" }); eq(s.data.outbox["PUT /x"].at, 5);
    delete s.data.extra.a; s.mark("extra", "a");
    await s.save();                       // один ключ — без транзакції
    s.data.extra.c = 3; s.mark("extra", "c"); delete s.data.extra.b; s.mark("extra", "b");
    await s.close();
    s = new UbnStore(f, 864e5, backend); await s.ready();
    eq([s.data.extra.a, s.data.extra.b, s.data.extra.c], [undefined, undefined, 3]);
    await s.close();
  });
  await test(`${tag}: ключі "__proto__" і "constructor" — звичайні ключі, прототип не підміняється`, async () => {
    const f = file();
    fs.writeFileSync(f, `{"v":1,"cache":{"constructor":{"at":${Date.now()},"body":7}},"outbox":{},"extra":{"__proto__":{"polluted":1},"toString":5,"n":1}}`);
    let s = new UbnStore(f, 864e5, backend); await s.ready();
    ok(({}).polluted === undefined && s.data.extra.polluted === undefined, "прототип підмінено");
    eq(s.data.extra.toString, 5, "extra.toString"); eq(s.data.cache.constructor?.body, 7, "cache.constructor");
    s.data.extra.hasOwnProperty = 1; s.mark("extra", "hasOwnProperty");
    await s.close();
    s = new UbnStore(f, 864e5, backend); await s.ready();
    eq(s.data.extra.toString, 5); eq(s.data.extra.hasOwnProperty, 1); eq(s.data.cache.constructor?.body, 7); eq(s.data.extra["__proto__"], { polluted: 1 }, "ключ __proto__ зберігся як дані");
    await s.close();
  });
  await test(`${tag}: ключ, видалений до кінця читання з диска, не воскресає`, async () => {
    const f = file();
    let s = new UbnStore(f, 864e5, backend);
    s.data.outbox.X = { method: "PUT", path: "/x", body: 1, at: 1 }; s.mark("outbox", "X");
    s.data.outbox.Y = { method: "PUT", path: "/y", body: 1, at: 2 }; s.mark("outbox", "Y");
    await s.close();
    s = new UbnStore(f, 864e5, backend);
    delete s.data.outbox.X; s.mark("outbox", "X"); // диск ще читається
    await s.ready();
    ok(!("X" in s.data.outbox), "X повернувся з диска в пам'ять"); ok("Y" in s.data.outbox, "Y загубився");
    await s.close();
    s = new UbnStore(f, 864e5, backend); await s.ready();
    ok(!("X" in s.data.outbox), "X лишився на диску");
    await s.close();
  });
  await test(`${tag}: значення, яке не серіалізується, не блокує решту`, async () => {
    const f = file();
    let s = new UbnStore(f, 864e5, backend);
    s.mark("extra", "boom", 0, () => { throw new Error("x"); });
    s.data.extra.good = 1; s.mark("extra", "good");
    if (backend === "auto") { s.data.extra.big = 10n; s.mark("extra", "big"); }
    await s.close();
    s = new UbnStore(f, 864e5, backend); await s.ready();
    eq(s.data.extra.good, 1, "good");
    await s.close();
  });
  await test(`${tag}: файл стану доступний лише власнику (0600)`, async () => {
    if (process.platform === "win32") return;
    const f = file();
    const s = new UbnStore(f, 864e5, backend);
    s.data.cache["/storage/secret"] = { at: Date.now(), body: { value: "s3cr3t" } }; s.mark("cache", "/storage/secret", 0);
    await s.ready(); await s.save();
    const files = backend === "auto" ? [sqliteOf(f), sqliteOf(f) + "-wal", sqliteOf(f) + "-shm"].filter((x) => fs.existsSync(x)) : [f];
    for (const x of files) eq((fs.statSync(x).mode & 0o777).toString(8), "600", path.basename(x));
    await s.close();
  });
  await test(`${tag}: відповіді /presence/ зі старого кешу на диску прибираються`, async () => {
    const f = file();
    fs.writeFileSync(f, JSON.stringify({ v: 1, cache: { "/presence/batch?chatIds=-1": { at: Date.now(), body: { chats: { "-1": [{ data: { token: "PARTNER_TOKEN" } }] } } }, "/storage/a": { at: Date.now(), body: { value: "1" } } }, outbox: {}, extra: {} }));
    let s = new UbnStore(f, 864e5, backend); await s.ready();
    ok(!Object.keys(s.data.cache).some((k) => k.startsWith("/presence/")), "лишилось у пам'яті"); ok("/storage/a" in s.data.cache, "зайве видалено");
    await s.close();
    for (const x of fs.readdirSync(dir)) if (x.startsWith(path.basename(f).replace(/\.json$/, "")) && !x.endsWith(".migrated")) ok(!fs.readFileSync(path.join(dir, x)).includes("PARTNER_TOKEN"), "токен лишився у " + x);
  });
}
await test("json: запис, що не вдався, повторюється, а не губиться", async () => {
  if (process.platform === "win32" || process.getuid?.() === 0) return;
  const sub = path.join(dir, "ro"); fs.mkdirSync(sub);
  const f = path.join(sub, "s.json");
  const s = new UbnStore(f, 864e5, "json"); await s.ready();
  s.data.extra.a = 1; s.mark("extra", "a");
  fs.chmodSync(sub, 0o555);
  await s.save();
  ok(!fs.existsSync(f), "файл не мав записатись");
  fs.chmodSync(sub, 0o755);
  await s.save(); // нових позначок немає — має дописати те, що не вдалося
  ok(fs.existsSync(f) && JSON.parse(fs.readFileSync(f, "utf8")).extra.a === 1, "зміна загубилась після невдалого запису");
  await s.close();
});
await test("кеш у пам'яті (persist: memory) не росте без межі", async () => {
  const s = new UbnStore(null);
  for (let i = 0; i < 9000; i++) { s.data.cache["/k" + i] = { at: Date.now(), body: i }; s.mark("cache", "/k" + i, 15000); }
  const size = Object.keys(s.data.cache).length;
  ok(size <= 2000 + 2048, `у кеші ${size} записів`);
  ok("/k8999" in s.data.cache && !("/k0" in s.data.cache), "викинуто не найстаріші");
});
if (hasSqlite) {
  const openRaw = async (f) => (rt === "bun" ? new (await import("bun:sqlite")).Database(f) : new (await import("node:sqlite")).DatabaseSync(f));
  await test("sqlite: старий JSON прибирається лише після запису в базу", async () => {
    const f = file();
    fs.writeFileSync(f, JSON.stringify({ v: 1, cache: {}, outbox: { "PUT /x": { method: "PUT", path: "/x", body: 1, at: 1 } }, extra: { a: 1 } }));
    let s = new UbnStore(f); await s.ready();
    ok(fs.existsSync(f), "JSON прибрано до того, як дані лягли в SQLite (збій у цю мить = втрата стану)");
    await s.save();
    ok(!fs.existsSync(f) && fs.existsSync(f + ".migrated"), "JSON не перенесено після запису");
    await s.close();
    s = new UbnStore(f); await s.ready();
    eq(s.data.extra.a, 1); ok(s.data.outbox["PUT /x"], "черга не перенеслась");
    await s.close();
  });
  await test("sqlite: порожній старий JSON теж прибирається", async () => {
    const f = file();
    fs.writeFileSync(f, JSON.stringify({ v: 1, cache: {}, outbox: {}, extra: {} }));
    const s = new UbnStore(f); await s.ready(); await s.close();
    ok(!fs.existsSync(f), "порожній JSON лишився й зливатиметься на кожному старті");
  });
  await test("sqlite: непридатна база не валить ready() — працюємо з JSON", async () => {
    const f = file();
    const db = await openRaw(sqliteOf(f)); db.exec("CREATE TABLE kv (x)"); db.close();
    const s = new UbnStore(f);
    await s.ready();
    eq(s.rows, false, "rows");
    s.data.extra.a = 1; s.mark("extra", "a", 0);
    await s.close();
    eq(JSON.parse(fs.readFileSync(f, "utf8")).extra.a, 1);
  });
  await test("sqlite: чужий замок на базі — запис не губиться", async () => {
    const f = file();
    const s = new UbnStore(f); await s.ready();
    s.data.extra.a = 1; s.mark("extra", "a", 60000); s.data.extra.b = 2; s.mark("extra", "b", 60000);
    const other = await openRaw(sqliteOf(f)); other.exec("BEGIN EXCLUSIVE");
    await s.save(); // замкнено — не вийде
    other.exec("COMMIT"); other.close();
    await s.save();
    await s.close();
    const s2 = new UbnStore(f); await s2.ready();
    eq([s2.data.extra.a, s2.data.extra.b], [1, 2]);
    await s2.close();
  });
  await test("sqlite: WAL після великого запису не лишається роздутим", async () => {
    const f = file();
    const s = new UbnStore(f); await s.ready();
    for (let i = 0; i < 4000; i++) { s.data.extra["k" + i] = "x".repeat(2000); s.mark("extra", "k" + i, 60000); }
    await s.save();
    s.data.extra.k0 = 1; s.mark("extra", "k0", 60000); await s.save(); // наступний запис після контрольної точки
    const wal = sqliteOf(f) + "-wal";
    const size = fs.existsSync(wal) ? fs.statSync(wal).size : 0;
    console.log(`     [${rt}] WAL після запису 8 МБ: ${(size / 1e6).toFixed(2)} МБ`);
    ok(size <= 1.2e6, `WAL ${size} байт`);
    await s.close();
  });
  await test("два сховища на одному файлі в одному процесі — попередження", async () => {
    const f = file(); const w = console.warn; let warned = 0; console.warn = () => { warned++; };
    try { const a = new UbnStore(f), b = new UbnStore(f); await a.close(); await b.close(); const c = new UbnStore(f); await c.close(); } finally { console.warn = w; }
    eq(warned, 1);
  });
}

// ── token bucket, send ──
await test("ліміт менший за 1 запит/с не вішає клієнт", async () => {
  const c = mk({ readPerSec: 0.5 }); handler = up;
  await within(1500, c.request("GET", "/a"));
});
await test("ліміт 0 не вішає клієнт", async () => {
  const c = mk({ readPerSec: 0 }); handler = up;
  await within(1500, c.request("GET", "/a"));
});
await test("429 зі сміттям у retryAfterSec не ламає bucket", async () => {
  const c = mk({ maxRetries: 2 }); let k = 0;
  handler = (q, s) => (k++ === 0 ? json(s, 429, { ok: false, error: "rate_limited", message: "m", details: { retryAfterSec: "abc" } }) : json(s, 200, { ok: true, v: 1 }));
  eq(await within(4000, c.request("GET", "/a")), { v: 1 });
  eq(await within(2000, c.request("GET", "/b")), { v: 1 });
});
await test("429 і 5xx: повтор і успіх; помилка 4xx без JSON", async () => {
  const c = mk({ maxRetries: 2 }); let k = 0;
  handler = (q, s) => (k++ === 0 ? json(s, 502, {}) : k === 2 ? json(s, 429, { ok: false, error: "rate_limited", details: { retryAfterSec: 0 } }) : json(s, 200, { ok: true, v: 2 }));
  eq(await c.request("GET", "/a"), { v: 2 }); eq(k, 3);
  handler = (q, s) => { s.statusCode = 404; s.end("<html>nope</html>"); };
  const e = await c.request("GET", "/a").catch((x) => x);
  ok(e instanceof UbnError && e.status === 404 && e.code === "http_404", "код помилки: " + e?.code);
});
await test("200 без JSON (сторінка проксі) — це не успіх", async () => {
  const c = mk(); handler = (q, s) => { s.statusCode = 200; s.setHeader("content-type", "text/html"); s.end("<html>captive portal</html>"); };
  const e = await c.request("GET", "/storage/a").then((r) => ({ returned: r }), (x) => x);
  ok(isOffline(e), "повернулось " + JSON.stringify(e.returned ?? e.message));
  handler = (q, s) => { s.statusCode = 200; s.end("null"); };
  ok(isOffline(await c.request("GET", "/storage/a").catch((x) => x)), "null як відповідь");
  handler = (q, s) => { s.statusCode = 200; s.end(""); };
  ok(isOffline(await c.request("PUT", "/storage/a", { value: "1" }).catch((x) => x)), "порожнє тіло");
});
await test("200 без JSON не затирає кеш і не списує чергу", async () => {
  const c = mk({ persist: "memory" });
  handler = (q, s) => json(s, 200, { ok: true, value: "good" });
  eq(await c.getKey("a"), "good");
  handler = down;
  eq(await c.setKey("b", "1"), { queued: true });
  handler = (q, s) => { s.statusCode = 200; s.end("<html></html>"); };
  eq(await c.getKey("a"), "good", "читання");
  eq(await c.drainQueue(), 1, "черга");
  handler = up; await c.close();
});
await test("сервер віддав заголовки й завис на тілі — спрацьовує таймаут", async () => {
  const c = mk({ timeoutMs: 300 });
  handler = (q, s) => { s.statusCode = 200; s.setHeader("content-type", "application/json"); s.write('{"ok":true,'); };
  const e = await within(3000, c.request("GET", "/a").catch((x) => x));
  ok(isOffline(e), "очікувався offline, отримано " + JSON.stringify(e));
});
await test("timeoutMs: Infinity не обриває запит одразу", async () => {
  const c = mk({ timeoutMs: Infinity }); handler = (q, s) => setTimeout(() => json(s, 200, { ok: true, v: 1 }), 50);
  eq(await c.request("GET", "/a"), { v: 1 });
});
await test("числа в шляху кодуються (нема обходу через ../)", async () => {
  const c = mk(); handler = up; seen.length = 0;
  await c.callResult("1/../../agents/me"); await c.reply("2/../x", {}); await c.childUsage("p", "1&x=2"); await c.history("t", "5&after=0");
  eq(seen.map((r) => r.url), ["/net/requests/1%2F..%2F..%2Fagents%2Fme", "/net/requests/2%2F..%2Fx/reply", "/net/agents/children/p/usage?days=1%26x%3D2", "/net/inbox?tag=t&last=5%26after%3D0"]);
});
await test("тіла запитів без зайвих полів; заголовки; rotateKey міняє ключ", async () => {
  const c = mk(); handler = up; seen.length = 0;
  await c.sendEvent("pub", "t", { a: 1 }, { tag: "x" }); await c.publish("t", {}, { chatId: 5 }); await c.subscribe("pub", { prefix: "g." }); await c.setChildStatus("p", "active"); await c.setChildStatus("p", "suspended", "r");
  eq(seen.map((r) => r.body), [{ to: "pub", type: "t", payload: { a: 1 }, tag: "x" }, { type: "t", payload: {}, chatId: 5 }, { publisher: "pub", prefix: "g." }, { status: "active" }, { status: "suspended", reason: "r" }]);
  ok(seen.every((r) => r.auth === "Bearer " + KEY), "Authorization");
  handler = (q, s) => json(s, 200, { ok: true, apiKey: "NEW" }); await c.rotateKey();
  handler = up; seen.length = 0; await c.grants().catch(() => {}); await c.stats();
  eq(seen.map((r) => r.auth), ["Bearer NEW", undefined]);
  const nokey = new UbnClient({ baseUrl: BASE, persist: false, ...fast });
  eq((await nokey.grants().catch((e) => e)).code, "missing_api_key");
});

// ── черга ──
await test("свіжий запис, що дійшов напряму, не затирається старішим із черги", async () => {
  const c = mk({ persist: "memory" });
  handler = down;
  eq(await c.setKey("k", "old"), { queued: true }); eq(await c.setKey("other", "o"), { queued: true });
  handler = up; seen.length = 0;
  await c.setKey("k", "new");
  await sleep(100); await c.drainQueue();
  const puts = seen.filter((r) => r.url === "/net/storage/k").map((r) => r.body.value);
  eq(puts[puts.length - 1], "new", "останнє значення на сервері"); ok(!puts.includes("old"), "старий запис усе ж надіслано");
  ok(seen.some((r) => r.url === "/net/storage/other"), "решта черги не доїхала"); eq(c.pending, 0);
  await c.close();
});
await test("стан чату з черги не повертає запис після deletePresence / свіжого putPresence", async () => {
  const c = mk({ persist: "memory" });
  handler = down;
  eq((await c.putPresence([{ chatId: "-1", level: 1, data: { activity: 1 } }, { chatId: "-2", level: 1, data: { activity: 1 } }, { chatId: "-3", level: 1, data: { activity: 1 } }])).queued, 3);
  handler = (q, s) => json(s, 200, { ok: true, updated: 1, removed: 1 }); seen.length = 0;
  await c.deletePresence(["-1"]);
  await c.putPresence([{ chatId: "-2", level: 1, data: { activity: 9 } }]);
  await sleep(100); await c.drainQueue();
  const puts = seen.filter((r) => r.method === "PUT").map((r) => r.body.chats.map((x) => `${x.chatId}:${x.data.activity}`).join());
  ok(!puts.includes("-1:1"), "запис чату -1 повернувся на сервер після видалення");
  eq(puts.filter((x) => x.startsWith("-2:")).pop(), "-2:9", "останній стан чату -2 на сервері");
  ok(puts.includes("-3:1"), "чат -3 не доїхав"); eq(c.pending, 0);
  await c.close();
});
await test("доставка не шле старий запис услід за свіжим, який ще летить", async () => {
  const c = mk({ persist: "memory" }); handler = down;
  await c.setKey("k", "old"); await c.putPresence([{ chatId: "-7", level: 1, data: { activity: 1 } }]); await c.setKey("z", "z");
  handler = (q, s, r) => setTimeout(() => json(s, 200, { ok: true, updated: 1 }), r.body?.value === "new" || r.body?.chats?.[0].data.activity === 9 ? 120 : 0); seen.length = 0;
  const a = c.setKey("k", "new"), b = c.putPresence([{ chatId: "-7", level: 1, data: { activity: 9 } }]);
  await sleep(20); await c.drainQueue(); // свіжі записи ще в дорозі
  await a; await b; await sleep(50);
  const got = seen.map((r) => r.body.value ?? "p" + r.body.chats[0].data.activity);
  ok(!got.includes("old") && !got.includes("p1"), "надіслано: " + got.join(",")); ok(got.includes("z"), "решта черги не доїхала"); eq(c.pending, 0);
  await c.close();
});
await test("запис, що довше падав, не витісняє з черги новіший", async () => {
  const c = mk({ persist: "memory" });
  handler = (q, s, r) => setTimeout(() => json(s, 503, {}), r.body.value === "first" ? 150 : 0);
  const a = c.setKey("k", "first"); await sleep(20); const b = c.setKey("k", "second");
  eq([await a, await b], [{ queued: true }, { queued: true }]);
  eq(c.store.data.outbox["PUT /storage/k"].body.value, "second"); eq(c.pending, 1);
  handler = up; await c.close();
});
await test("putPresence офлайн: після першої невдачі решта шматків одразу йде в чергу", async () => {
  const c = new UbnClient({ apiKey: KEY, baseUrl: BASE, persist: "memory", maxRetries: 0 }); // ліміти звичайні: 12 записів/с
  handler = down; seen.length = 0;
  const t = Date.now();
  const r = await c.putPresence(Array.from({ length: 2000 }, (_, i) => ({ chatId: String(-i - 1), level: 1, data: { activity: 1 } })));
  const took = Date.now() - t;
  eq([r.queued, r.updated, c.pending, seen.length], [2000, 0, 2000, 1]); ok(took < 1000, `тривало ${took} мс`);
  await c.reset(); await c.close();
});
await test("черга після перезапуску їде в порядку постановки", async () => {
  const f = file();
  let c = mk({ persist: f }); handler = down;
  await c.setKey("zzz", "1"); await sleep(3); await c.updateMe({ bio: "b" }); await sleep(3); await c.deletePresence(["-5"]); await sleep(3); await c.setKey("aaa", "1");
  eq(c.pending, 4);
  await c.close();
  c = mk({ persist: f }); await c.store.ready(); handler = up; seen.length = 0;
  eq(await c.drainQueue(), 0);
  eq(seen.map((r) => `${r.method} ${r.url.slice(4)}`), ["PUT /storage/zzz", "PATCH /agents/me", "DELETE /presence/batch?chatIds=-5", "PUT /storage/aaa"]);
  await c.reset(); await c.close();
});
await test("429 і 401 під час доставки не викидають записи з черги", async () => {
  const c = mk({ persist: "memory" }); handler = down;
  await c.setKey("a", "1"); await c.setKey("b", "1");
  handler = (q, s) => json(s, 429, { ok: false, error: "rate_limited", details: { retryAfterSec: 0 } });
  eq(await c.drainQueue(), 2, "після 429");
  handler = (q, s) => json(s, 401, { ok: false, error: "invalid_api_key" });
  eq(await c.drainQueue(), 2, "після 401");
  handler = (q, s) => json(s, 400, { ok: false, error: "bad" });
  eq(await c.drainQueue(), 0, "400 — запис викидається");
  await c.close();
});
await test("reset під час доставки зупиняє надсилання старої черги", async () => {
  const c = mk({ persist: "memory" }); handler = down;
  for (const k of ["a", "b", "c", "d"]) await c.setKey(k, "1");
  handler = (q, s) => setTimeout(() => json(s, 200, { ok: true }), 80); seen.length = 0;
  const d = c.drainQueue(); await sleep(20); await c.reset(); await d;
  ok(seen.length <= 1, `після reset надіслано ${seen.length} запитів зі старої черги`); eq(c.pending, 0);
  await c.close();
});
await test("close не чекає повторів, коли сервер лежить, і стан уже на диску", async () => {
  const f = file();
  const c = new UbnClient({ apiKey: KEY, baseUrl: DEAD, persist: f, maxRetries: 0, ...fast });
  await c.setKey("a", "1");
  const c2 = new UbnClient({ apiKey: KEY, baseUrl: DEAD, persist: file(), maxRetries: 3, ...fast });
  c2.store.data.outbox["PUT /storage/a"] = { method: "PUT", path: "/storage/a", body: { value: "1" }, at: Date.now() }; c2.store.mark("outbox", "PUT /storage/a");
  const t = Date.now(); await c2.close(); const took = Date.now() - t;
  ok(took < 1500, `close тривав ${took} мс`);
  await c.close();
  const c3 = new UbnClient({ apiKey: KEY, baseUrl: DEAD, persist: f, maxRetries: 0, ...fast }); await c3.store.ready();
  eq(c3.pending, 1); await c3.reset(); await c3.close();
});
await test("retryQueueEverySec: 0 не крутить таймер без пауз", async () => {
  const c = mk({ persist: "memory", retryQueueEverySec: 0 }); let calls = 0; c.drainQueue = async () => { calls++; return 0; };
  await sleep(300); await c.close();
  ok(calls <= 3, `drainQueue викликано ${calls} разів за 0.3 с`);
});
await test("лічильник черги: pending, конкурентні записи, reset", async () => {
  const c = mk({ persist: "memory" }); handler = down;
  await Promise.all(Array.from({ length: 30 }, (_, i) => c.setKey("k" + (i % 10), String(i))));
  eq(c.pending, 10);
  handler = up; seen.length = 0;
  await c.setKey("fresh", "1"); await sleep(150);
  eq(c.pending, 0); eq(seen.length, 11);
  seen.length = 0; await c.setKey("fresh", "2"); await sleep(50); eq(seen.length, 1, "зайві запити при порожній черзі");
  await c.close();
});
await test("apiKey не потрапляє ні в помилки, ні у файли стану", async () => {
  const f = file();
  const c = mk({ persist: f }); handler = (q, s) => json(s, 200, { ok: true, value: "v", entries: [] });
  await c.getKey("a"); await c.listKeys(); handler = down;
  await c.setKey("b", "2"); await c.putPresence([{ chatId: "-1", level: 1, data: {} }]);
  const e1 = await c.grant("p", 1).catch((x) => x);
  const dead = new UbnClient({ apiKey: KEY, baseUrl: DEAD, persist: false, maxRetries: 0 });
  const e2 = await dead.getKey("a").catch((x) => x);
  for (const e of [e1, e2]) ok(!(String(e.stack) + JSON.stringify(e) + e.message).includes(KEY), "ключ у помилці");
  await c.close();
  for (const x of fs.readdirSync(dir)) if (x.startsWith(path.basename(f).replace(/\.json$/, ""))) ok(!fs.readFileSync(path.join(dir, x)).includes(KEY), "ключ у файлі " + x);
});

// ── рядки, події, вебхук ──
await test("putRows: шматки байт у байт як JSON.stringify, межі ті самі", async () => {
  const rows = [];
  for (let i = 0; i < 6000; i++) rows.push(i % 7 === 0 ? { id: i, t: "спам 😀 " + "я".repeat(i % 40) } : i % 11 === 0 ? undefined : i % 13 === 0 ? "x".repeat(500) : 1000000 + i);
  rows.push("y".repeat(9000));
  const enc = new TextEncoder(); const len = (s) => enc.encode(s).length;
  for (const maxBytes of [2000, 8000, 60000]) {
    const c = mk(); seen.length = 0; handler = (q, s) => json(s, 200, { ok: true, entries: [{ key: "base.2" }, { key: "base.999" }, { key: "basex.5" }] });
    const r = await c.putRows("base", rows, { maxBytes, visibility: "grants" });
    const sent = seen.filter((x) => x.method === "PUT").map((x) => x.body.value);
    const updated = JSON.parse(sent[0]).updated;
    // еталон: алгоритм 0.4.0 до оптимізації
    const head = len(JSON.stringify({ v: 2, updated, items: [] })); const parts = []; let cur = [], size = head;
    for (const row of rows) { const b = len(JSON.stringify(row) ?? "null") + 1; /* undefined у масиві — це null (4 байти); раніше рахувалось як 0 */ if (b + head > maxBytes) continue; if (size + b > maxBytes && cur.length) { parts.push(cur); cur = []; size = head; } cur.push(row); size += b; }
    if (cur.length || !parts.length) parts.push(cur);
    eq(sent.length, parts.length, "кількість шматків");
    for (let i = 0; i < parts.length; i++) if (sent[i] !== JSON.stringify({ v: 2, updated, items: parts[i] })) throw new Error(`шматок ${i} відрізняється (maxBytes ${maxBytes})`);
    ok(sent.every((x) => len(x) <= maxBytes + 8), "шматок більший за ліміт");
    eq(r.keys.length, parts.length); eq(r.count, rows.length);
    eq(seen.filter((x) => x.method === "DELETE").map((x) => x.url), parts.length < 999 ? ["/net/storage/base.999"] : []);
    ok(seen.every((x) => x.method !== "PUT" || x.body.visibility === "grants"), "visibility");
  }
  const c = mk(); seen.length = 0; handler = (q, s) => json(s, 200, { ok: true, updated: 1, entries: [] });
  await c.putRows("e", [], { topic: "t", data: { extra: 1, count: 99 } });
  eq(JSON.parse(seen[0].body.value).items, []);
  const p = seen[seen.length - 1].body.chats[0];
  eq([p.topic, p.level, p.ttlSec, p.data.keys, p.data.count, p.data.extra, p.data.activity], ["t", 1, 93600, ["e"], 99, 1, 0]);
});
await test("getRows: порядок ключів і великий шматок (300 тис. рядків)", async () => {
  const c = mk(); const big = JSON.stringify({ items: Array.from({ length: 300000 }, (_, i) => i) });
  handler = (q, s, r) => r.url.endsWith("/b") ? json(s, 200, { ok: true, value: big }) : setTimeout(() => json(s, 200, { ok: true, value: JSON.stringify({ items: ["first"] }) }), 60);
  const rows = await c.getRows("pub", ["a", "b"]);
  eq([rows.length, rows[0], rows[1], rows[300000]], [300001, "first", 0, 299999]);
  eq(await c.getRows("pub", []), []);
});
await test("readTopicRows: гілка \"__proto__\" і сміття у відповіді не валять клієнт", async () => {
  const c = mk();
  handler = (q, s, r) => r.url.includes("/presence/") ? json(s, 200, { ok: true, chats: { t: [null, { agentPublicId: "p1", data: { keys: ["a", 5] } }, { agentPublicId: "p2", data: { key: "b" } }, { agentPublicId: "p3", data: {} }] } })
    : r.url.includes("/p2/") ? json(s, 403, { ok: false, error: "no_grant" }) : json(s, 200, { ok: true, value: JSON.stringify({ items: [1, 2] }) });
  eq(await c.readTopicRows("__proto__"), []); eq(await c.readTopicRows("constructor"), []);
  eq(await c.readTopicRows("t"), [{ publisher: "p1", rows: [1, 2] }]);
});
await test("listen: зупинка перериває довге опитування; сміття в inbox:after не зациклює", async () => {
  const c = mk({ persist: "memory" }); c.store.data.extra["inbox:after"] = "abc";
  let closed = 0, n1 = 0; const got = [];
  handler = (q, s, r) => { if (n1++ === 0) return json(s, 200, { ok: true, items: [{ seq: 4, kind: "event", type: "t", from: "a", payload: {}, at: 1 }], next: 4 }); s.on("close", () => closed++); /* висить, як довге опитування */ };
  seen.length = 0;
  const stop = c.listen((it) => { got.push(it.seq); });
  await sleep(250);
  eq(seen.map((r) => r.url), ["/net/inbox?after=0&wait=25&limit=50", "/net/inbox?after=4&wait=25&limit=50"]); eq(got, [4]); eq(c.store.data.extra["inbox:after"], 4);
  stop(); await sleep(250);
  eq(closed, 1, "запит не перервано");
  await c.close();
});
await test("verifyWebhook", async () => {
  const body = JSON.stringify({ event: "inbox", payload: { text: "привіт" }, ts: 1 });
  const { createHmac } = await import("node:crypto");
  const sig = createHmac("sha256", "sec").update(body).digest("hex");
  eq(await verifyWebhook(body, sig, "sec"), true); eq(await verifyWebhook(body, sig.toUpperCase(), "sec"), true);
  eq(await verifyWebhook(body + " ", sig, "sec"), false); eq(await verifyWebhook(body, sig, "sec2"), false);
  eq(await verifyWebhook(body, sig.slice(0, 63) + (sig[63] === "0" ? "1" : "0"), "sec"), false);
  eq(await verifyWebhook(body, sig.slice(0, 62), "sec"), false); eq(await verifyWebhook(body, "zz" + sig.slice(2), "sec"), false);
  eq(await verifyWebhook(body, sig + "00", "sec"), false); eq(await verifyWebhook(body, null, "sec"), false); eq(await verifyWebhook(body, "", "sec"), false);
  for (let i = 0; i < 20; i++) eq(await verifyWebhook(body, createHmac("sha256", "s" + i).update(body).digest("hex"), "s" + i), true, "секрет " + i);
});

server.close();
console.log(`[${rt}] пройшло ${passed}, впало ${failed}`);
process.exit(failed ? 1 : 0);
