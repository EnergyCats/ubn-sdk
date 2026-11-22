// Бенчмарк гарячого шляху ядра: seen(), flush(), middleware grammY.
// Запуск: bun test/network-bench.ts   або   node --expose-gc <зібраний>/test/network-bench.js
// Порівняти з 0.4.0: UBN_IMPL=./network-ref040.js UBN_GRAMMY=<шлях до старого grammy>.
// Сервер «мертвий» (127.0.0.1:1), стан лише в пам'яті — міряється тільки робота SDK.
import { Context } from "grammy";

const { createNetwork } = (await import(process.env.UBN_IMPL ?? "../src/network.js")) as typeof import("../src/network.js");
const { ubn } = (await import(process.env.UBN_GRAMMY ?? "../src/grammy.js")) as typeof import("../src/grammy.js");

const CHATS = Number(process.env.CHATS ?? 5000);
const CALLS = Number(process.env.CALLS ?? 1_000_000);
const realNow = Date.now;
let skew = 0;
Date.now = () => realNow() + skew;
const gc: () => void = (globalThis as any).Bun ? () => (globalThis as any).Bun.gc(true) : (globalThis as any).gc ?? (() => {});
// купа JS + буфери типізованих масивів (нова реалізація тримає великі набори користувачів саме в них)
const used = () => { const m = process.memoryUsage(); return m.heapUsed + (m.arrayBuffers ?? 0); };
const heap = () => { gc(); gc(); return used(); };
const ns = () => Number(process.hrtime.bigint());
const mb = (b: number) => (b / 1048576).toFixed(1) + " МБ";
const opts = () => ({
  apiKey: "k", baseUrl: "http://127.0.0.1:1/net", persist: "memory", maxRetries: 0, writePerSec: 1e6, level: 2 as const,
  flushEverySec: 1e6, onError: () => {},
});

// реалістичний розподіл: кілька дуже гарячих чатів, довгий хвіст тихих; у гарячих — тисячі різних авторів
let seed = 42;
const rand = () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const chatIds: number[] = [];
for (let i = 0; i < CHATS; i++) chatIds.push(-1001000000000 - i * 7);
const seqChat = new Int32Array(CALLS);
const seqUser = new Float64Array(CALLS);
for (let i = 0; i < CALLS; i++) {
  const c = Math.floor(CHATS * rand() ** 3);
  const pool = Math.max(4, Math.floor(6000 / (1 + c / 2)));
  seqChat[i] = c;
  seqUser[i] = 5_000_000_000 + c * 100_000 + Math.floor(pool * rand() ** 2);
}

function runSeen() {
  const net = createNetwork(opts() as any);
  const before = heap();
  const raw0 = used();
  const t0 = ns();
  for (let i = 0; i < CALLS; i++) net.seen(chatIds[seqChat[i]!]!, "supergroup", seqUser[i]!);
  const t = (ns() - t0) / CALLS;
  const raw = used() - raw0;
  const kept = heap() - before;
  return { net, t, raw, kept };
}

console.log(`рантайм: ${(globalThis as any).Bun ? "Bun " + (globalThis as any).Bun.version : "Node " + process.version}, реалізація: ${process.env.UBN_IMPL ?? "нова"}, чатів ${CHATS}, викликів ${CALLS}`);
runSeen().net.stop().catch(() => {}); // прогрів JIT
let best = runSeen();
for (let i = 0; i < 4; i++) {
  const r = runSeen();
  const worse = r.t < best.t ? best : r;
  if (r.t < best.t) best = r;
  await worse.net.stop().catch(() => {});
}
console.log(`seen(): ${best.t.toFixed(1)} нс/виклик; купа після ${CALLS} викликів: +${mb(best.raw)} до GC, +${mb(best.kept)} після GC (стан ${CHATS} чатів)`);
const net = best.net;
{
  // ті самі події ще раз: усі чати й користувачі вже відомі — чиста вартість гарячого шляху
  let t = Infinity;
  for (let k = 0; k < 3; k++) {
    const t0 = ns();
    for (let i = 0; i < CALLS; i++) net.seen(chatIds[seqChat[i]!]!, "supergroup", seqUser[i]!);
    t = Math.min(t, (ns() - t0) / CALLS);
  }
  let d = Infinity;
  for (let k = 0; k < 3; k++) {
    const t0 = ns();
    let x = 0;
    for (let i = 0; i < CALLS; i++) x += Date.now();
    d = Math.min(d, (ns() - t0) / CALLS);
  }
  console.log(`seen(), повторний прохід (усе вже відоме): ${t.toFixed(1)} нс/виклик; один Date.now() на цій машині: ${d.toFixed(1)} нс`);
}
let users = 0;
for (let i = 0; i < CHATS; i++) users += net.chat(chatIds[i]!).stats()?.usersToday ?? 0;
console.log(`  різних користувачів у всіх чатах: ${users} → ${(best.kept / Math.max(users, 1)).toFixed(1)} Б купи на користувача (разом зі станом чатів)`);

const timeFlush = async () => {
  const t0 = ns();
  await net.flush();
  return (ns() - t0) / 1e6;
};
const quiet = async (n = 7) => {
  let m = Infinity;
  for (let i = 0; i < n; i++) m = Math.min(m, await timeFlush());
  return m;
};
console.log(`flush() №1, усі ${CHATS} чатів змінились, сервер мертвий: ${(await timeFlush()).toFixed(1)} мс (з них більшість — ${Math.ceil(CHATS / 50)} відмов fetch)`);
console.log(`flush() без змін, усі чати активні: ${(await quiet()).toFixed(3)} мс`);
skew += 11 * 60_000;
await timeFlush(); // усі стали тихими → оголошення з довгим ttl
await timeFlush();
console.log(`flush() без змін, усі чати тихі: ${(await quiet()).toFixed(3)} мс`);
for (let i = 0; i < 50; i++) net.seen(chatIds[i]!, "supergroup", 5);
await timeFlush();
console.log(`flush() без змін, 50 активних і ${CHATS - 50} тихих: ${(await quiet()).toFixed(3)} мс`);
await net.stop().catch(() => {});

{
  // один великий чат: 50 000 різних авторів за добу
  const big = createNetwork(opts() as any);
  const before = heap();
  for (let i = 0; i < 50_000; i++) big.seen(-1002000000000, "supergroup", 5_000_000_000 + i * 13);
  const kept = heap() - before;
  console.log(`великий чат, 50 000 користувачів за добу: +${mb(kept)} (${(kept / 50_000).toFixed(1)} Б на користувача), usersToday = ${big.chat(-1002000000000).stats()!.usersToday}`);
  await big.stop().catch(() => {});
}

// ── middleware grammY: 85% повідомлень у групах, 10% приват, 3% callback, 2% без чату ──
const me = { id: 1, is_bot: true, first_name: "B", username: "b" } as any;
const ctxs: any[] = [];
for (let i = 0; i < 20_000; i++) {
  const r = rand();
  const c = chatIds[Math.floor(CHATS * rand() ** 3)]!;
  const from = { id: 5_000_000_000 + Math.floor(rand() * 5000), is_bot: false, first_name: "U" };
  const g = { id: c, type: "supergroup", title: "G" };
  const u: any = r < 0.85 ? { message: { message_id: i, date: 0, chat: g, from, text: "x" } }
    : r < 0.95 ? { message: { message_id: i, date: 0, chat: { id: from.id, type: "private", first_name: "U" }, from, text: "x" } }
    : r < 0.98 ? { callback_query: { id: "1", from, chat_instance: "1", message: { message_id: i, date: 0, chat: g } } }
    : { inline_query: { id: "1", from, query: "", offset: "" } };
  ctxs.push(new Context({ update_id: i, ...u }, {} as any, me));
}
const done = Promise.resolve();
const next = () => done;
async function runMw() {
  const p = ubn<any>(opts() as any);
  const N = CALLS;
  const before = heap();
  const raw0 = used();
  const t0 = ns();
  for (let i = 0, j = 0; i < N; i++) {
    await p(ctxs[j]!, next);
    if (++j === ctxs.length) j = 0;
  }
  const t = (ns() - t0) / N;
  const raw = used() - raw0;
  const kept = heap() - before;
  await p.stop().catch(() => {});
  return { t, raw, kept };
}
// порожній middleware — щоб відняти вартість самого await і циклу
async function runEmpty() {
  const mw = (_ctx: any, nx: () => Promise<void>) => nx();
  const t0 = ns();
  for (let i = 0, j = 0; i < CALLS; i++) {
    await mw(ctxs[j]!, next);
    if (++j === ctxs.length) j = 0;
  }
  return (ns() - t0) / CALLS;
}
await runMw();
let mw = await runMw();
let base = await runEmpty();
for (let i = 0; i < 3; i++) {
  const r = await runMw();
  if (r.t < mw.t) mw = r;
  base = Math.min(base, await runEmpty());
}
console.log(`middleware: ${mw.t.toFixed(1)} нс/апдейт разом з await (порожній middleware: ${base.toFixed(1)} нс → сам плагін ≈ ${(mw.t - base).toFixed(1)} нс); купа: +${mb(mw.raw)} до GC, +${mb(mw.kept)} після GC`);
process.exit(0);
