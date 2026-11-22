// Офлайн: сервер падає → записи в черзі, читання з кешу; сервер піднімається → черга доїжджає.
// Керування сервером через файли-сигнали: тест пише /tmp/ubnt/ctl ("stop"/"start"), обгортка в shell слухає.
import { UbnClient } from "../src/index.js";
import { writeFileSync, existsSync, readFileSync } from "node:fs";

const BASE = "http://127.0.0.1:3199/net";
const CTL = "/tmp/ubnt/ctl";
const t0 = Date.now();
const log = (...a: unknown[]) => console.log(`[${((Date.now() - t0) / 1000).toFixed(1)}s]`, ...a);
const waitCtl = async (want: string) => {
  writeFileSync(CTL, want);
  for (let i = 0; i < 60; i++) {
    await new Promise((r) => setTimeout(r, 500));
    if (existsSync(CTL + ".ack") && readFileSync(CTL + ".ack", "utf8") === want) return;
  }
  throw new Error("ctl timeout " + want);
};

const anon = new UbnClient({ baseUrl: BASE, persist: false });
const A = await anon.register({ name: "OfflineA" });
const FILE = "/tmp/ubnt/state.json";
let c = new UbnClient({ apiKey: A.apiKey, baseUrl: BASE, persist: FILE, maxRetries: 1, retryQueueEverySec: 2 });
await c.setJson("k", { v: 1 });
log("online write ok, read:", await c.getJson("k"));

await waitCtl("stop");
log("server stopped");
log("read while offline (cache):", await c.getJson("k"));
log("write while offline:", JSON.stringify(await c.setJson("k", { v: 2 })));
log("presence offline:", JSON.stringify(await c.putPresence([{ chatId: "-1001", level: 1, data: { activity: 5 } }])));
log("pending:", c.pending);
await c.close();                      // «перезапуск бота»
c = new UbnClient({ apiKey: A.apiKey, baseUrl: BASE, persist: FILE, maxRetries: 1, retryQueueEverySec: 2 });
await c.store!.ready();
log("after restart pending:", c.pending);

await waitCtl("start");
log("server started");
await new Promise((r) => setTimeout(r, 3000));
log("pending after auto-drain:", c.pending, "server value:", await c.getJson("k"));
await c.reset();
// із SQLite (Bun, Node 22.13+) стан лежить у state.sqlite, а JSON-файлу немає
log("after reset pending:", c.pending, "file:", existsSync(FILE) ? readFileSync(FILE, "utf8").length + " bytes" : "state.sqlite");
const off = new UbnClient({ apiKey: A.apiKey, baseUrl: "http://127.0.0.1:1/net", persist: false, maxRetries: 0 });
try { await off.getKey("k"); } catch (e: any) { log("persist:false →", e.code); }
await c.close();
process.exit(0);
