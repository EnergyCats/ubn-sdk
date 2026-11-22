// Нова реалізація ядра проти еталона 0.4.0 на однаковій послідовності подій із підміненим часом:
// у мережу має піти те саме (ті самі записи, ttl, activity/eventsToday/usersToday, ті самі видалення) у ті самі хвилини.
// Порядок записів усередині однієї відправки не порівнюється (він не має значення для сервера).
// Запуск: bun test/network-diff.ts  (Node: зібрати tsc і запустити .js)
import { createNetwork as createNew } from "../src/network.js";
import { createNetwork as createOld } from "./network-ref040.js";

let T = Date.UTC(2026, 10, 20, 21, 13, 7);
Date.now = () => T;

type Req = { method: string; path: string; body: any };
const sent: Record<string, Req[]> = { old: [], new: [] };
let failChat = "";
(globalThis as any).fetch = async (url: string, init: any) => {
  const u = new URL(url);
  const who = u.hostname === "old.test" ? "old" : "new";
  const body = init.body ? JSON.parse(init.body) : undefined;
  sent[who]!.push({ method: init.method, path: u.pathname + u.search, body });
  let out: any = { ok: true };
  if (init.method === "PUT") {
    const failed = body.chats.filter((c: any) => c.chatId === failChat).map((c: any) => ({ chatId: c.chatId, error: "nope" }));
    out = { ok: true, updated: body.chats.length - failed.length, failed };
  } else if (init.method === "DELETE") out = { ok: true, removed: 1 };
  else out = { ok: true, chats: {} };
  return new Response(JSON.stringify(out), { status: 200, headers: { "Content-Type": "application/json" } });
};

function rng(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const norm = (reqs: Req[]) => {
  const puts: any[] = [];
  const dels: string[] = [];
  for (const r of reqs) {
    if (r.method === "PUT") puts.push(...r.body.chats.map((c: any) => JSON.stringify(c)));
    else if (r.method === "DELETE") dels.push(r.path);
  }
  return JSON.stringify({ puts: puts.sort(), dels: dels.sort() });
};

async function scenario(name: string, seed: number, days: number, extra: Record<string, unknown>, wake = 0.0004) {
  const rand = rng(seed);
  const errs = { old: 0, new: 0 };
  const mk = (create: typeof createNew, who: "old" | "new") =>
    create({
      apiKey: "k", baseUrl: `http://${who}.test/net`, persist: false, writePerSec: 1e9, readPerSec: 1e9, flushEverySec: 1e6,
      onError: () => { errs[who]++; }, ...extra,
    } as any);
  const a = mk(createOld as any, "old");
  const b = mk(createNew, "new");
  const N = 240;
  const ids: Array<number | string> = [];
  for (let i = 0; i < N; i++) ids.push(i % 7 === 3 ? String(-1001000000000 - i) : -1001000000000 - i);
  // кожен чат: «гарячий» до певного часу, потім замовкає (частина — назавжди, щоб дійти до forget)
  const hotUntil = ids.map(() => T + rand() * days * 86_400_000 * 0.5);
  const rate = ids.map(() => (rand() < 0.2 ? 3 : rand() < 0.5 ? 0.3 : 0.02));
  const TYPES = ["supergroup", "group", "private", "channel", undefined];
  const end = T + days * 86_400_000;
  let flushes = 0, puts = 0, dels = 0, events = 0, statChecks = 0;
  while (T < end) {
    // хвилина життя
    const stepEnd = T + 60_000 + (rand() < 0.02 ? Math.floor(rand() * 5_000) : 0);
    for (let c = 0; c < N; c++) {
      const hot = T < hotUntil[c]!;
      let n = hot ? rate[c]! : rand() < wake ? 1 : 0; // тихий чат зрідка оживає
      n = Math.floor(n) + (rand() < n % 1 ? 1 : 0);
      for (let k = 0; k < n; k++) {
        T += Math.floor(rand() * 40);
        const id = ids[c]!;
        const r = rand();
        const user = r < 0.05 ? undefined : 5_000_000_000 + Math.floor(rand() * rand() * 400) * 7 + (c % 3);
        const type = TYPES[r < 0.9 ? 0 : Math.floor(rand() * TYPES.length)];
        events++;
        if (r > 0.97) {
          const w = [5, 0.5, 2.25, 0][Math.floor(rand() * 4)]!;
          a.chat(id, type).track(w);
          b.chat(id, type).track(w);
        } else if (r > 0.9695) {
          a.left(id);
          b.left(id);
        } else if (r > 0.96) {
          a.seen(id, type, user, 3);
          b.seen(id, type, user, 3);
        } else {
          a.seen(id, type, user);
          b.seen(id, type, user);
        }
      }
    }
    if (T < stepEnd) T = stepEnd;
    if (rand() < 0.001) T += Math.floor(rand() * 3 * 3_600_000); // бот «висів» кілька годин
    failChat = rand() < 0.01 ? String(ids[Math.floor(rand() * N)]) : rand() < 0.3 ? "" : failChat;
    sent.old = [];
    sent.new = [];
    await Promise.all([a.flush(), b.flush()]);
    flushes++;
    const x = norm(sent.old), y = norm(sent.new);
    if (x !== y) {
      console.error(`[${name}] розбіжність на відправці №${flushes}, T=${new Date(T).toISOString()}`);
      const X = JSON.parse(x), Y = JSON.parse(y);
      console.error("лише в старій:", X.puts.filter((p: string) => !Y.puts.includes(p)).slice(0, 5), X.dels.filter((p: string) => !Y.dels.includes(p)));
      console.error("лише в новій:", Y.puts.filter((p: string) => !X.puts.includes(p)).slice(0, 5), Y.dels.filter((p: string) => !X.dels.includes(p)));
      process.exit(1);
    }
    const P = JSON.parse(x);
    puts += P.puts.length;
    dels += P.dels.length;
    // stats() назовні — теж однакові
    for (let k = 0; k < 6; k++) {
      const id = ids[Math.floor(rand() * N)]!;
      const sa = JSON.stringify(a.chat(id).stats()), sb = JSON.stringify(b.chat(id).stats());
      statChecks++;
      if (sa !== sb) {
        console.error(`[${name}] stats(${id}) різні: стара ${sa}, нова ${sb}, T=${new Date(T).toISOString()}`);
        process.exit(1);
      }
    }
  }
  if (errs.old !== errs.new) {
    console.error(`[${name}] onError: стара ${errs.old}, нова ${errs.new}`);
    process.exit(1);
  }
  console.log(`[${name}] OK: ${days} діб, ${events} подій, ${flushes} відправок, ${puts} записів, ${dels} видалень, ${statChecks} порівнянь stats(), onError ${errs.new}`);
}

await scenario("level 2 + data + capability", 1, 10, { level: 2, capability: "croc.game", data: (s: any) => ({ games: Math.floor(s.eventsToday / 5), recent: s.recentEvents }) });
await scenario("level 1, дефолти", 2, 9, {});
await scenario("forgetAfterSec 1 год", 3, 3, { level: 2, forgetAfterSec: 3600 });
await scenario("forgetAfterSec 20 год, усі типи чатів", 4, 4, { level: 2, forgetAfterSec: 72_000, chatTypes: ["private", "group", "supergroup", "channel"] }, 0.003);
await scenario("forgetAfterSec 16 год, часті пробудження", 5, 4, { level: 2, forgetAfterSec: 57_600 }, 0.002);
process.exit(0);
