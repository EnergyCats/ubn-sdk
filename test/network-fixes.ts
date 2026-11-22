// Тести виправлень ядра мережі (аудит 21.11.2026). Кожен тест падав на 0.4.0 і проходить тепер
// (позначені «сумісність» проходять на обох — це запобіжники).
// Запуск: bun test/network-fixes.ts
// Перевірити на еталоні 0.4.0: UBN_IMPL=./network-ref040.js (і UBN_GRAMMY=<шлях до старого grammy.js>).
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Context } from "grammy";
import { createNetwork as createOld } from "./network-ref040.js";
import { UbnStore } from "../src/client.js";

const { createNetwork } = (await import(process.env.UBN_IMPL ?? "../src/network.js")) as typeof import("../src/network.js");
const { ubn } = (await import(process.env.UBN_GRAMMY ?? "../src/grammy.js")) as typeof import("../src/grammy.js");

const realNow = Date.now;
let skew = 0;
Date.now = () => realNow() + skew;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Req = { method: string; path: string; body: any };
let reqs: Req[] = [];
let handler: (r: Req) => any = () => undefined;
(globalThis as any).fetch = async (url: string, init: any) => {
  const u = new URL(url);
  const r: Req = { method: init.method, path: u.pathname.replace(/^\/net/, "") + decodeURIComponent(u.search), body: init.body ? JSON.parse(init.body) : undefined };
  reqs.push(r);
  let out = await handler(r);
  if (out === undefined) out = r.method === "PUT" ? { ok: true, updated: r.body.chats.length } : r.method === "DELETE" ? { ok: true, removed: 1 } : { ok: true, chats: {} };
  const status = out.status ?? 200;
  return new Response(JSON.stringify(out), { status, headers: { "Content-Type": "application/json" } });
};
const puts = () => reqs.filter((r) => r.method === "PUT").flatMap((r) => r.body.chats as any[]);
const dels = () => reqs.filter((r) => r.method === "DELETE");

const rejections: unknown[] = [];
process.on("unhandledRejection", (e) => rejections.push(e));

const dir = mkdtempSync(join(tmpdir(), "ubn-net-"));
let fileN = 0;
const newFile = (extra?: Record<string, unknown>) => {
  const f = join(dir, `s${++fileN}.json`);
  if (extra) writeFileSync(f, JSON.stringify({ v: 1, cache: {}, outbox: {}, extra }));
  return f;
};
const readExtra = (f: string) => JSON.parse(readFileSync(f, "utf8")).extra as Record<string, any>;

const nets: Array<{ stop(): Promise<void> }> = [];
function make(extra: Record<string, unknown> = {}, create: any = createNetwork) {
  const errors: unknown[] = [];
  const net = create({
    apiKey: "k", baseUrl: "http://ubn.test/net", persist: false, maxRetries: 0, writePerSec: 1e6, readPerSec: 1e6, flushEverySec: 1e6,
    onError: (e: unknown) => errors.push(e), ...extra,
  }) as ReturnType<typeof createNetwork>;
  nets.push(net);
  return { net, errors };
}
function eq(a: unknown, b: unknown, what: string) {
  const x = JSON.stringify(a), y = JSON.stringify(b);
  if (x !== y) throw new Error(`${what}: отримано ${x}, очікувалось ${y}`);
}
function ok(v: unknown, what: string) {
  if (!v) throw new Error(what);
}

let failed = 0, passed = 0;
async function test(name: string, fn: () => Promise<void> | void) {
  reqs = [];
  handler = () => undefined;
  skew = 0;
  try {
    await fn();
    passed++;
    console.log("  ok   " + name);
  } catch (e) {
    failed++;
    console.log("  FAIL " + name + " — " + (e instanceof Error ? e.message : e));
  }
}
const minuteNow = () => Math.floor(Date.now() / 60_000);
const dayNow = () => Math.floor(Date.now() / 86_400_000);
const row = (o: Record<string, unknown> = {}) => ({
  minutes: [[minuteNow(), 10]], day: dayNow(), eventsToday: 10, users: [11, 12, 13], lastEventAt: Date.now() - 1000,
  lastSentAt: 0, lastSentActivity: -1, lastSentTtl: 0, ...o,
});

await test("onError, що кидає виняток, не валить flush", async () => {
  const { net } = make({ onError: () => { throw new Error("boom"); } });
  handler = (r) => (r.method === "PUT" ? { status: 400, ok: false, error: "bad" } : undefined);
  net.seen(-1, "supergroup", 1);
  await net.flush(); // на 0.4.0 — відхилений проміс (у таймері це необроблене відхилення й падіння процесу)
});

await test("виняток у data() одного чату не зупиняє оголошення решти", async () => {
  const { net, errors } = make({ level: 2, data: (s: any) => { if (s.chatId === "-2") throw new Error("data"); return { x: 1 }; } });
  for (const id of [-1, -2, -3]) net.seen(id, "group", 5);
  await net.flush();
  eq(puts().map((c) => c.chatId), ["-1", "-2", "-3"], "оголошені чати");
  eq(puts()[1].data, { installed: true, activity: 3, eventsToday: 1, usersToday: 1 }, "запис чату з поламаним data()");
  eq(puts()[0].data.x, 1, "data() інших чатів");
  eq(errors.length, 1, "помилка передана в onError");
});

await test("left() під час відправки: запис у мережі не «воскресає»", async () => {
  const { net } = make();
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  handler = async (r) => { if (r.method === "PUT") await gate; };
  net.seen(-5, "supergroup", 1);
  const p = net.flush();
  while (!reqs.length) await sleep(1);
  net.left(-5);
  await sleep(5);
  release();
  await p;
  await sleep(10);
  eq(reqs.map((r) => r.method), ["PUT", "DELETE", "DELETE"], "запити");
  await net.flush();
  eq(puts().length, 1, "після виходу чат більше не оголошується");
});

await test("пачка, яку сервер відхиляє, не блокує решту й не змушує слати все знову", async () => {
  const { net, errors } = make();
  handler = (r) => (r.method === "PUT" && r.body.chats.some((c: any) => c.chatId === "-1") ? { status: 400, ok: false, error: "invalid" } : undefined);
  for (let i = 1; i <= 120; i++) net.seen(-i, "supergroup", 1);
  await net.flush();
  eq(puts().length, 120, "перша відправка");
  reqs = [];
  await net.flush();
  eq(puts().length, 50, "повторно йде лише відхилена пачка");
  eq(errors.length, 2, "помилка — раз на відправку");
});

await test("дві відхилені пачки поспіль — далі не стукаємо", async () => {
  const { net } = make();
  handler = (r) => (r.method === "PUT" ? { status: 401, ok: false, error: "unauthorized" } : undefined);
  for (let i = 1; i <= 500; i++) net.seen(-i, "supergroup", 1);
  await net.flush();
  eq(reqs.length, 2, "запитів");
});

await test("побитий стан на диску: без винятків, без «вічних» чатів, лічильники розумні", async () => {
  const f = newFile({
    "grammy:chat:-1001": { minutes: [1, 2, 3], day: "x", eventsToday: -5, users: "zzz", lastEventAt: 1e99, lastSentAt: 1e99, lastSentActivity: null, lastSentTtl: -1 },
    "grammy:chat:-1002": row({ minutes: [[NaN, 1], [minuteNow(), "7"], [minuteNow(), 4], [minuteNow() - 500, 9], "x", [minuteNow() + 5000, 3]], eventsToday: 4, users: [1, 2, 2, NaN, "3", null, 0, 1e400] }),
    "grammy:chat:-1003": 5,
    "grammy:chat:": row(),
    ["grammy:chat:" + "9".repeat(500)]: row(),
    "grammy:chat:-1004": row({ minutes: { length: 1e9 }, users: { length: 1e9 }, eventsToday: 1e308, lastEventAt: NaN }),
  });
  const { net, errors } = make({ persist: f, persistBackend: "json", level: 2 });
  await net.flush();
  await sleep(5);
  eq(errors.map((e) => String(e)), [], "onError");
  eq(rejections.length, 0, "необроблені відхилення");
  eq(net.chat(-1002).stats(), { chatId: "-1002", activity: 12, recentEvents: 4, eventsToday: 4, usersToday: 2 }, "stats(-1002)");
  eq(puts().map((c) => c.chatId).sort(), ["-1001", "-1002"], "оголошені");
  for (const c of puts()) ok(Number.isFinite(c.data.activity) && Number.isFinite(c.data.eventsToday), "числа в записі " + c.chatId);
  skew = 8 * 86_400_000;
  reqs = [];
  await net.flush();
  eq(net.chat(-1001).stats(), undefined, "чат із часом із майбутнього забуто через 7 днів");
  eq(puts().length, 0, "забуті чати не оголошуються");
});

await test("негодящі айді чату не стають чатами", async () => {
  const { net } = make();
  for (const id of [undefined, NaN, "", {}, null, Infinity, "x".repeat(200)] as any[]) {
    net.seen(id, "supergroup", 1);
    net.chat(id).track(1);
    net.left(id);
  }
  await net.flush();
  eq(reqs, [], "запити");
});

await test("негодяща вага події не псує лічильники", async () => {
  const { net } = make({ level: 2 });
  net.seen(-7, "group", 1, NaN);
  const api = net.chat(-7);
  api.track("5" as any);
  api.track(-3);
  api.track(Infinity);
  api.track(undefined);
  const st = api.stats()!;
  ok(typeof st.eventsToday === "number" && Number.isFinite(st.eventsToday) && st.eventsToday >= 6, "eventsToday = " + st.eventsToday);
  ok(typeof st.recentEvents === "number" && Number.isFinite(st.activity), "activity");
  await net.flush();
  ok(Number.isFinite(puts()[0].data.activity), "activity у записі");
});

await test("сумісність: айді числом і рядком — той самий чат", async () => {
  const { net } = make({ level: 2 });
  net.seen(-100123, "supergroup", 1);
  net.seen("-100123", "supergroup", 2);
  net.chat("-100123").track(3);
  eq(net.chat(-100123).stats(), { chatId: "-100123", activity: 15, recentEvents: 5, eventsToday: 5, usersToday: 2 }, "stats");
  net.seen("@name", undefined, 1);
  await net.flush();
  eq(puts().map((c) => c.chatId), ["-100123", "@name"], "записи");
});

await test("stop() чекає на відправку, що вже йде, і стан після неї потрапляє на диск", async () => {
  const f = newFile();
  const { net } = make({ persist: f, persistBackend: "json" });
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  handler = async (r) => { if (r.method === "PUT") await gate; };
  net.seen(-9, "supergroup", 1);
  const p = net.flush();
  while (!reqs.length) await sleep(1);
  const st = net.stop();
  setTimeout(release, 30);
  await st;
  await p;
  eq(readExtra(f)["grammy:chat:-9"].lastSentActivity, 3, "lastSentActivity на диску");
  await net.stop(); // удруге — тихо
});

await test("reset() до кінця читання диска: стан не повертається", async () => {
  const f = newFile({ "grammy:chat:-1001": row() });
  const { net } = make({ persist: f, persistBackend: "json" });
  await net.reset();
  eq(net.chat(-1001).stats(), undefined, "stats після reset");
  await net.flush();
  eq(puts().length, 0, "оголошень");
});

await test("сумісність: апдейти до кінця читання диска зливаються зі збереженим", async () => {
  const f = newFile({ "grammy:chat:-1001": row() });
  const { net } = make({ persist: f, persistBackend: "json", level: 2 });
  net.seen(-1001, "supergroup", 11);
  net.seen(-1001, "supergroup", 99);
  await net.flush();
  eq(puts()[0].data, { installed: true, activity: 33, eventsToday: 12, usersToday: 4 }, "запис");
});

await test("вихід із чату до кінця читання диска: запис прибрано, рядок видалено, старе не домішується", async () => {
  const f = newFile({ "grammy:chat:-1001": row(), "grammy:chat:-1002": row() });
  const { net } = make({ persist: f, persistBackend: "json", level: 2 });
  net.left(-1001);
  net.left(-1002);
  net.seen(-1002, "supergroup", 99); // бота одразу повернули
  await net.flush();
  eq(dels().map((r) => r.path), ["/presence/batch?chatIds=-1001"], "видалення");
  eq(puts().map((c) => [c.chatId, c.data.eventsToday]), [["-1002", 1]], "оголошення");
  await net.stop();
  eq(Object.keys(readExtra(f)), ["grammy:chat:-1002"], "рядки на диску");
});

await test("таймер відправки: 0, NaN і завеликі значення не дають нескінченного циклу", async () => {
  const realSI = globalThis.setInterval;
  const delays: number[] = [];
  (globalThis as any).setInterval = (fn: any, ms: number, ...a: any[]) => { if (String(fn).includes("flush") || fn.name === "flush") delays.push(ms); return realSI(fn, 1e8, ...a); };
  try {
    for (const v of [0, NaN, -5, 1e12, "7"]) make({ flushEverySec: v });
  } finally {
    globalThis.setInterval = realSI;
  }
  ok(delays.length === 5 && delays.every((d) => d >= 100 && d <= 2_147_483_647), "затримки: " + delays.join(", "));
});

await test("left() з типом: приват нічого не коштує, невідома група все одно прибирається з мережі", async () => {
  const { net } = make();
  net.left(55, "private");
  eq(reqs.length, 0, "приват");
  net.left(-56, "supergroup");
  net.left(-57);
  await sleep(5);
  eq(dels().map((r) => r.path), ["/presence/batch?chatIds=-56"], "видалення");
});

await test("usersToday точний на великому чаті (айді > 2^32, повтори)", async () => {
  const { net } = make({ level: 2 });
  const want = new Set<number>();
  let x = 12345;
  for (let i = 0; i < 200_000; i++) {
    x = (Math.imul(x, 1103515245) + 12345) >>> 0;
    const id = 5_000_000_000 + (x % 60_000) * 4_294_967_311;
    want.add(id);
    net.seen(-77, "supergroup", id);
  }
  eq(net.chat(-77).stats()!.usersToday, want.size, "usersToday");
  eq(net.chat(-77).stats()!.eventsToday, 200_000, "eventsToday");
});

for (const backend of ["json", "auto"] as const) {
  await test(`сумісність: файл 0.4.0 читається новою версією і навпаки (${backend})`, async () => {
    const feed = (net: any) => {
      for (let i = 0; i < 3000; i++) net.seen(i % 3 ? -100200 : "-100300", "supergroup", 6_000_000_000 + (i * 7919) % 700, i % 50 ? 1 : 2.5);
      net.chat(-100400).track(4);
    };
    const snap = (net: any) => [-100200, -100300, -100400].map((id) => net.chat(id).stats());
    for (const [w, r] of [[createOld, createNetwork], [createNetwork, createOld], [createNetwork, createNetwork]] as any[]) {
      const f = join(dir, `x${++fileN}.json`);
      const a = make({ persist: f, persistBackend: backend, level: 2 }, w).net;
      feed(a);
      const before = snap(a);
      await a.stop();
      const b = make({ persist: f, persistBackend: backend, level: 2 }, r).net;
      await b.client.store!.ready();
      await sleep(5);
      eq(snap(b), before, "stats після перезапуску");
      eq(before[0].usersToday, 700, "usersToday");
      await b.stop();
    }
  });
}

await test("формат рядка на диску не змінився", async () => {
  const f = newFile();
  const { net } = make({ persist: f, persistBackend: "json" });
  for (let u = 1; u <= 20; u++) net.seen(-9, "supergroup", u);
  await net.stop();
  const r = readExtra(f)["grammy:chat:-9"];
  eq(Object.keys(r), ["minutes", "day", "eventsToday", "users", "lastEventAt", "lastSentAt", "lastSentActivity", "lastSentTtl"], "поля");
  eq(r.minutes, [[minuteNow(), 20]], "minutes");
  eq(r.users.slice().sort((a: number, b: number) => a - b), Array.from({ length: 20 }, (_, i) => i + 1), "users");
});

await test("рядок чату на диск — не частіше разу на 5 хв, при stop() і затиханні — одразу", async () => {
  const realRandom = Math.random;
  Math.random = () => 1; // фаза запису: новий чат записується одразу
  try {
    const f = newFile();
    const { net } = make({ persist: f, persistBackend: "json", level: 2 });
    const onDisk = async () => {
      await net.client.store!.save();
      const r = readExtra(f)["grammy:chat:-9"];
      return r && [r.eventsToday, r.users.length];
    };
    for (let u = 1; u <= 5; u++) net.seen(-9, "supergroup", u);
    await net.flush();
    eq(await onDisk(), [5, 5], "перший запис");
    for (let u = 6; u <= 10; u++) net.seen(-9, "supergroup", u);
    await net.flush();
    eq(puts().length, 2, "обидва оголошення пішли");
    eq(await onDisk(), [5, 5], "через хвилину рядок не переписано");
    skew = 5 * 60_000 + 1000;
    net.seen(-9, "supergroup", 11);
    await net.flush();
    eq(await onDisk(), [11, 11], "через 5 хв");
    net.seen(-9, "supergroup", 12);
    await net.stop();
    eq([readExtra(f)["grammy:chat:-9"].eventsToday, readExtra(f)["grammy:chat:-9"].users.length], [12, 12], "після stop()");

    // затихання: відкладене дописується, коли чат іде в чергу тихих
    const g = newFile();
    const b = make({ persist: g, persistBackend: "json" }).net;
    const ttl = async () => {
      await b.client.store!.save();
      return readExtra(g)["grammy:chat:-8"].lastSentTtl;
    };
    skew = 0;
    b.seen(-8, "supergroup", 1);
    await b.flush(); // записано (0 хв)
    skew = 60_000;
    b.seen(-8, "supergroup", 2);
    await b.flush(); // відкладено (1 хв)
    skew = 10 * 60_000;
    await b.flush(); // подія 0-ї хвилини вийшла з вікна — відправка, записано (10 хв)
    eq(await ttl(), 420, "активний запис");
    skew = 11 * 60_000;
    await b.flush(); // подій у вікні немає — тихий запис, відкладено (11 хв)
    eq(await ttl(), 420, "на диску ще активний запис");
    skew = 12 * 60_000;
    await b.flush(); // активність та сама — чат іде в чергу тихих і дописується
    eq(await ttl(), 93_600, "тихий чат дописано");
  } finally {
    Math.random = realRandom;
  }
});

await test("SQLite: великий запис шматками — усе на диску, позначене під час паузи не губиться, reset() не воскрешає", async () => {
  const f = join(dir, `big${++fileN}.json`);
  const reopen = async () => {
    const s = new UbnStore(f, 86_400_000);
    await s.ready();
    return s;
  };
  let s = await reopen();
  if (!(s as any).db) return; // рантайм без SQLite — перевіряти нічого
  for (let i = 0; i < 5000; i++) {
    s.data.extra["k" + i] = i;
    s.mark("extra", "k" + i);
  }
  let p = s.save();
  await sleep(0); // перший шматок записано, далі пауза
  s.data.extra["k4999"] = "new"; // ключ, що ще чекає свого шматка, змінено й позначено знову
  s.mark("extra", "k4999");
  s.data.extra["late"] = 1;
  s.mark("extra", "late");
  await p;
  await s.close();
  s = await reopen();
  eq([Object.keys(s.data.extra).length, s.data.extra["k0"], s.data.extra["k4999"], s.data.extra["late"]], [5001, 0, "new", 1], "на диску");

  for (let i = 0; i < 5000; i++) s.mark("extra", "k" + i, 1000, () => "x");
  p = s.save();
  await sleep(0);
  const r = s.reset(); // посеред запису шматками
  await p;
  await r;
  await s.close();
  s = await reopen();
  eq(Object.keys(s.data.extra).length, 0, "після reset()");
  await s.close();
});

await test("сусіди: дивна відповідь сервера — порожній список без помилки", async () => {
  const { net, errors } = make();
  handler = (r) => (r.method === "GET" ? { ok: true } : undefined);
  eq(await net.chat(-1).neighbors(), [], "neighbors");
  handler = (r) => (r.method === "GET" ? { ok: true, chats: { "-2": "zzz" } } : undefined);
  eq(await net.chat(-2).has("x"), false, "has");
  eq(errors.length, 0, "onError");
});

await test("одночасні flush(): одна відправка, другий виклик чекає на неї", async () => {
  const { net } = make();
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  handler = async (r) => { if (r.method === "PUT") await gate; };
  net.seen(-1, "supergroup", 1);
  const p1 = net.flush();
  let done2 = false;
  const p2 = net.flush().then(() => { done2 = true; });
  await sleep(20);
  ok(!done2, "другий flush() завершився, поки перший ще йде");
  release();
  await Promise.all([p1, p2]);
  eq(reqs.length, 1, "запитів");
});

await test("після stop() нові чати не заводяться", async () => {
  const { net } = make();
  await net.stop();
  net.seen(-1, "supergroup", 1);
  net.chat(-2).track(1);
  eq([net.chat(-1).stats(), net.chat(-2).stats()], [undefined, undefined], "stats");
});

await test("доба змінилась: тихий чат не тримає вчорашніх користувачів, лічильники з нуля", async () => {
  const { net } = make({ level: 2 });
  for (let u = 1; u <= 100; u++) net.seen(-1, "supergroup", u);
  await net.flush();
  skew = 11 * 60_000;
  await net.flush();
  skew += 60_000;
  await net.flush();
  skew += 86_400_000;
  await net.flush();
  eq(net.chat(-1).stats(), { chatId: "-1", activity: 0, recentEvents: 0, eventsToday: 0, usersToday: 0 }, "stats наступної доби");
  net.seen(-1, "supergroup", 7);
  eq(net.chat(-1).stats(), { chatId: "-1", activity: 3, recentEvents: 1, eventsToday: 1, usersToday: 1 }, "після нового повідомлення");
  eq(puts().map((c) => [c.data.activity, c.ttlSec]), [[96, 420], [0, 93600], [0, 93600]], "оголошення: активний, тихий, тихий через добу");
});

// ── grammY ──
const me = { id: 1, is_bot: true, first_name: "B", username: "b" } as any;
const ctxOf = (update: any) => new Context({ update_id: 1, ...update }, {} as any, me) as any;
const msgUpd = (chat: any, from = 7) => ({ message: { message_id: 1, date: 0, chat, from: { id: from, is_bot: false, first_name: "U" }, text: "x" } });
const myMember = (chat: any, status: string, more: any = {}) => ({ my_chat_member: { chat, from: { id: 7, is_bot: false, first_name: "U" }, date: 0, old_chat_member: { status: "member", user: me }, new_chat_member: { status, user: me, ...more } } });
const plugin = (extra: Record<string, unknown> = {}) => {
  const p = ubn<any>({ apiKey: "k", baseUrl: "http://ubn.test/net", persist: false, maxRetries: 0, writePerSec: 1e6, readPerSec: 1e6, flushEverySec: 1e6, onError: () => {}, ...extra } as any);
  nets.push(p);
  return p;
};
const group = { id: -100500, type: "supergroup", title: "G" };
const next = async () => {};

await test("сумісність grammY: ctx.ubn має той самий API, методи працюють і після деструктуризації", async () => {
  const p = plugin({ level: 2 });
  const ctx = ctxOf(msgUpd(group));
  await p(ctx, next);
  eq(Object.keys(ctx.ubn).sort(), ["client", "has", "neighbors", "stats", "track"], "поля ctx.ubn");
  ok(ctx.ubn.client === p.client, "client");
  const { track, stats, neighbors, has } = ctx.ubn;
  track(2);
  track();
  eq(stats(), { chatId: "-100500", activity: 12, recentEvents: 4, eventsToday: 4, usersToday: 1 }, "stats");
  eq([await neighbors(), await has("x")], [[], false], "neighbors/has");
  const priv = ctxOf(msgUpd({ id: 7, type: "private", first_name: "U" }));
  await p(priv, next);
  priv.ubn.track(5);
  eq([priv.ubn.stats(), await priv.ubn.neighbors(), await priv.ubn.has("x")], [undefined, [], false], "приват");
  const inline = ctxOf({ inline_query: { id: "1", from: { id: 7, is_bot: false, first_name: "U" }, query: "", offset: "" } });
  await p(inline, next);
  inline.ubn.track(5);
  eq([inline.ubn.stats(), await inline.ubn.neighbors()], [undefined, []], "без чату");
  const cb = ctxOf({ callback_query: { id: "1", from: { id: 8, is_bot: false, first_name: "U" }, chat_instance: "1", message: { message_id: 1, date: 0, chat: group } } });
  await p(cb, next);
  eq(cb.ubn.stats().usersToday, 2, "callback_query рахується в чаті");
  await p.flush();
  eq(puts().map((c) => c.chatId), ["-100500"], "оголошено лише групу");
});

await test("grammY: restricted з is_member: false — бота в чаті немає", async () => {
  const p = plugin();
  await p(ctxOf(msgUpd(group)), next);
  await p(ctxOf(myMember(group, "restricted", { is_member: false })), next);
  eq(p.net.chat(group.id).stats(), undefined, "чат прибрано");
  await p.flush();
  eq(puts().length, 0, "оголошень");
  eq(dels().length, 1, "видалення запису");
  await p(ctxOf(myMember(group, "restricted", { is_member: true })), next);
  ok(p.net.chat(group.id).stats(), "restricted з is_member: true — чат рахується");
  await p(ctxOf(myMember(group, "kicked")), next);
  eq(p.net.chat(group.id).stats(), undefined, "kicked");
});

await test("grammY: службове повідомлення про вихід бота чи переїзд групи не «воскрешає» чат", async () => {
  const p = plugin();
  const old = { id: -500, type: "group", title: "G" };
  await p(ctxOf(msgUpd(group)), next);
  await p(ctxOf(msgUpd(old)), next);
  await p(ctxOf(myMember(group, "left")), next);
  const svc = msgUpd(group);
  (svc.message as any).left_chat_member = me;
  delete (svc.message as any).text;
  await p(ctxOf(svc), next); // прийшло після my_chat_member
  eq(p.net.chat(group.id).stats(), undefined, "чат після left_chat_member бота");
  const other = msgUpd(old);
  (other.message as any).left_chat_member = { id: 99, is_bot: false, first_name: "X" };
  await p(ctxOf(other), next);
  ok(p.net.chat(old.id).stats(), "вихід іншого учасника — звичайна подія");
  const mig = msgUpd(old);
  (mig.message as any).migrate_to_chat_id = -100777;
  await p(ctxOf(mig), next);
  eq(p.net.chat(old.id).stats(), undefined, "стара група після переїзду");
  await p.flush();
  eq(puts().length, 0, "оголошень");
});

await test("grammY: next() викликається рівно раз, його помилка доходить до бота", async () => {
  const p = plugin();
  let n = 0;
  await p(ctxOf(msgUpd(group)), async () => { n++; });
  eq(n, 1, "next");
  let err = "";
  try {
    await p(ctxOf(msgUpd(group)), async () => { throw new Error("handler"); });
  } catch (e: any) {
    err = e.message;
  }
  eq(err, "handler", "помилка обробника");
});

for (const n of nets) await n.stop().catch(() => {});
eq(rejections.length, 0, "необроблені відхилення за весь прогін");
console.log(`\n${passed} пройшло, ${failed} впало`);
process.exit(failed ? 1 : 0);
