// e2e: локальний ubn-core (UBN_URL) + grammY Bot з фейковими апдейтами, без мережі Telegram.
import { Bot } from "grammy";
import { UbnClient, ubn, type UbnFlavor, verifyWebhook } from "../src/index.js";
import type { Context } from "grammy";

const BASE = process.env.UBN_URL ?? "http://127.0.0.1:3199/net";
const t0 = Date.now();
const log = (...a: unknown[]) => console.log(`[${((Date.now() - t0) / 1000).toFixed(1)}s]`, ...a);

const anon = new UbnClient({ baseUrl: BASE });
const A = await anon.register({ name: "TestCroc", agentUsername: "test_croc_bot", tags: ["ігрові"] });
const B = await anon.register({ name: "TestStickers", defaultLevel: 2 });
log("registered", A.publicId, B.publicId);

const plugin = ubn<Context & UbnFlavor>({ apiKey: A.apiKey, baseUrl: BASE, level: 2, flushEverySec: 3600,
  data: (s) => ({ gamesToday: Math.floor(s.eventsToday / 5) }) });
const bot = new Bot<Context & UbnFlavor>("123:fake", {
  botInfo: { id: 123, is_bot: true, first_name: "T", username: "test_croc_bot", can_join_groups: true,
    can_read_all_group_messages: false, supports_inline_queries: false, can_connect_to_business: false,
    has_main_web_app: false } as any,
});
bot.use(plugin);
let seen: any[] = [];
bot.command("who", async (ctx) => { seen = await ctx.ubn.neighbors(); });
bot.on("message", (ctx) => { ctx.ubn.track(2); });

const chat = { id: -100123, type: "supergroup", title: "Test" };
let uid = 1;
const msg = (text: string, from = 7) => ({ update_id: uid++, message: { message_id: uid, date: Math.floor(Date.now() / 1000), chat, from: { id: from, is_bot: false, first_name: "U" }, text, ...(text.startsWith("/") ? { entities: [{ type: "bot_command", offset: 0, length: text.length }] } : {}) } });
for (let i = 0; i < 12; i++) await bot.handleUpdate(msg("hi " + i, 7 + (i % 3)) as any);
// приватний чат не рахується
await bot.handleUpdate({ update_id: uid++, message: { message_id: 1, date: 0, chat: { id: 7, type: "private", first_name: "U" }, from: { id: 7, is_bot: false, first_name: "U" }, text: "x" } } as any);

await plugin.flush();
log("flushed A");
const b = new UbnClient({ apiKey: B.apiKey, baseUrl: BASE });
await b.putPresence([{ chatId: "-100123", level: 2, data: { activity: 40, stickers: true } }]);
log("B published");

// одразу після оголошення читання ще не дозріло → neighbors() = []
await bot.handleUpdate(msg("/who") as any);
log("neighbors before maturity:", seen.length);

// B бачить A? (теж ще ні)
try { await b.getPresence(["-100123"]); } catch (e: any) { log("B read early:", e.code); }

log("waiting 62s for maturity…");
await new Promise((r) => setTimeout(r, 62_000));
// скидаємо кеш сусідів (60 с) — він уже протух
await bot.handleUpdate(msg("/who") as any);
log("A sees:", JSON.stringify(seen));
const r = await b.getPresence(["-100123"]);
log("B sees:", JSON.stringify(r.chats["-100123"]));

// rate-limit: 40 швидких читань не повинні впасти з 429
const many = await Promise.all(Array.from({ length: 40 }, () => anon.discover({ tag: "ігрові" })));
log("40 discover ok, found:", many[0].length);

// storage + json
await b.setJson("cfg", { x: 1 }, "public");
log("public json:", await anon.getPublicKey(B.publicId, "cfg"));
// webhook signature helper
const ok = await verifyWebhook('{"a":1}', "c8c8a1da1b0b0f5e1d07e2e0f3a1f7f84a0b5a0b62b2a4c2d6aa0d1d7c8b1e0a", "s");
log("verify wrong sig:", ok);
const { createHmac } = await import("crypto");
log("verify right sig:", await verifyWebhook('{"a":1}', createHmac("sha256", "s").update('{"a":1}').digest("hex"), "s"));
await plugin.stop();
log("done");
process.exit(0);
