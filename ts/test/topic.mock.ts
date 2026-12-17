// Mock test of readTopic. Run: bun run test/topic.mock.ts  (or: node --experimental-strip-types test/topic.mock.ts)
import assert from "node:assert/strict";
import { UbnClient } from "../src/client.ts";

type Chunk = { value: string; updatedAt: number };
const chunk = (rows: unknown[], updated: number) => JSON.stringify({ v: 2, updated, items: rows });
const order = (b: string, k: string) => (k === b ? 0 : Number(k.slice(b.length + 1)));

function install(opts: { prefix: boolean }) {
    const store = new Map<string, Chunk>();
    const log: Array<{ path: string; inm: string | null }> = [];
    const tag = () => `"${[...store].map(([k, v]) => k + ":" + v.updatedAt).join("|")}"`;
    globalThis.fetch = (async (url: string, init: any) => {
        const u = new URL(url);
        const path = u.pathname + u.search;
        const inm = init.headers["If-None-Match"] ?? null;
        log.push({ path, inm });
        const json = (o: unknown, status = 200) => new Response(JSON.stringify(o), { status, headers: { "content-type": "application/json" } });
        if (u.pathname.endsWith("/presence/batch")) {
            return json({ ok: true, chats: { "antispam:ids": [{ agentPublicId: "agent_x", data: { key: "spam.ids", count: 5, updated: 1700 } }, { agentPublicId: "agent_no", data: { key: "spam.ids" } }] } });
        }
        const m = /\/storage\/(public|shared)\/([^/]+)(?:\/(.+))?$/.exec(u.pathname);
        if (!m) return json({ ok: false, error: "not_found", message: "x" }, 404);
        if (m[2] === "agent_no") return json({ ok: false, error: "grant_required", message: "x" }, 403);
        if (m[3]) {
            const c = store.get(decodeURIComponent(m[3]));
            return c ? json({ ok: true, key: m[3], value: c.value }) : json({ ok: false, error: "storage_key_not_found", message: "x" }, 404);
        }
        if (!opts.prefix) return json({ ok: false, error: "not_found", message: "Такого ендпоінту не існує." }, 404);
        const base = u.searchParams.get("prefix")!;
        const since = u.searchParams.get("since");
        const keys = [...store.keys()].filter((k) => k === base || new RegExp("^" + base.replace(/\./g, "\\.") + "\\.\\d+$").test(k)).sort((a, b) => order(base, a) - order(base, b));
        const et = tag();
        if (inm === et) return new Response(null, { status: 304 });
        const pick = since ? keys.filter((k) => store.get(k)!.updatedAt > Number(since)) : keys;
        return json({ ok: true, items: pick.map((k) => ({ key: k, value: store.get(k)!.value, updatedAt: store.get(k)!.updatedAt, sizeBytes: 1 })), etag: et, truncated: false, nextCursor: null, ...(since ? { keys } : {}) });
    }) as any;
    return { store, log };
}
const mk = () => new UbnClient({ apiKey: "k", persist: false, readPerSec: 100000, writePerSec: 100000, baseUrl: "http://x.test", maxRetries: 0 } as any);

// 1. prefix, ordering, 304, since, removal
{
    const { store, log } = install({ prefix: true });
    store.set("spam.ids", { value: chunk([1, 2], 1000), updatedAt: 1000 });
    store.set("spam.ids.10", { value: chunk([7], 1000), updatedAt: 1000 });
    store.set("spam.ids.2", { value: chunk([3, 4], 1000), updatedAt: 1000 });
    store.set("spam.ids.3", { value: chunk([5, 6], 1000), updatedAt: 1000 });
    const c = mk();
    let r = await c.readTopic<number>("antispam:ids");
    assert.equal(r.length, 1, "publisher without grant is skipped");
    assert.deepEqual(r[0]!.rows, [1, 2, 3, 4, 5, 6, 7]);
    assert.equal(r[0]!.publisher, "agent_x"); assert.equal(r[0]!.key, "spam.ids"); assert.equal(r[0]!.updated, 1700);
    const n0 = log.filter((l) => l.path.includes("prefix=")).length;
    r = await c.readTopic<number>("antispam:ids");
    const last = log.filter((l) => l.path.includes("agent_x?prefix=")).at(-1)!;
    assert.ok(last.inm, "second read sends If-None-Match");
    assert.ok(last.path.includes("since="), "second read sends since");
    assert.deepEqual(r[0]!.rows, [1, 2, 3, 4, 5, 6, 7], "304 uses the cache");
    // change one chunk, remove another
    store.set("spam.ids.2", { value: chunk([30, 40, 41], 2000), updatedAt: 2000 });
    store.delete("spam.ids.3");
    r = await c.readTopic<number>("antispam:ids");
    assert.deepEqual(r[0]!.rows, [1, 2, 30, 40, 41, 7]);
    // nothing fetched by single-key reads
    assert.equal(log.filter((l) => /agent_x\/spam/.test(l.path)).length, 0);
    assert.ok(n0 >= 1);
}
// 2. old server: fallback by keys
{
    const { store } = install({ prefix: false });
    store.set("spam.ids", { value: chunk([1], 1), updatedAt: 1 });
    const c = mk();
    const r = await c.readTopic<number>("antispam:ids");
    assert.deepEqual(r[0]!.rows, [1]);
    await assert.rejects(() => mk().readTopic("antispam:ids", { prefixFallback: false }));
}
console.log("topic.mock OK");
