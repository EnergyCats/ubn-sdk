// Mock test of the incremental Major list sync. Run: bun run test/major.mock.ts  (or: node --experimental-strip-types test/major.mock.ts)
import assert from "node:assert/strict";
import { UbnClient, UbnError, hashChat, rosterDigests } from "../src/client.ts";

const BUCKETS = 4096, MOD52 = 2 ** 52;

/** Behaves like the UBN server for the Major list: PUT/DELETE /presence/batch, heartbeat, digest, buckets. */
class Fake {
    ids = new Set<string>();
    hasList = false;
    seq = 0;
    level = 1;
    log: string[] = [];
    puts = 0; putEntries: any[] = []; dels = 0; delIds: string[] = []; bucketPosts: any[] = []; digestGets = 0; beats = 0;
    sums() {
        let sm = 0, sd = 0;
        for (const id of this.ids) { const h = hashChat(id); sm = (sm + h.m) % MOD52; sd = (sd + h.d) % MOD52; }
        return { membershipDigest: `${this.ids.size}:${sm.toString(16)}`, metadataDigest: `${this.ids.size}:${sd.toString(16)}` };
    }
    block() { return { level: this.level, state: this.hasList ? "active" : "none", count: this.ids.size, sequence: this.seq, cap: 100000 }; }
    reset() { this.puts = this.dels = this.digestGets = this.beats = 0; this.putEntries = []; this.delIds = []; this.bucketPosts = []; this.log = []; }
    async send(method: string, path: string, body: any, _auth?: boolean): Promise<any> {
        this.log.push(method + " " + path.split("?")[0]);
        if (path === "/presence/major/status") {
            return { ok: true, level: this.level, state: this.hasList ? "active" : "none", sequence: this.seq, count: this.ids.size, caps: { chats: 100000 }, ...this.sums() };
        }
        if (path === "/presence/major/heartbeat") {
            this.beats++;
            if (!this.hasList) throw new UbnError(409, "snapshot_required", "no list");
            const s = this.sums();
            if (body.sequence === this.seq && body.membershipDigest === s.membershipDigest && body.metadataDigest === s.metadataDigest)
                return { ok: true, match: true, state: "active", sequence: this.seq, count: this.ids.size };
            throw new UbnError(409, "digest_mismatch", "differs", { server: { sequence: this.seq, count: this.ids.size, ...s } });
        }
        if (path === "/presence/major/digest") {
            this.digestGets++;
            if (!this.hasList) throw new UbnError(409, "snapshot_required", "no list");
            const n = new Array(BUCKETS).fill(0), m = new Array(BUCKETS).fill(0), d = new Array(BUCKETS).fill(0);
            for (const id of this.ids) { const h = hashChat(id); n[h.b]++; m[h.b] = (m[h.b] + h.m) % MOD52; d[h.b] = (d[h.b] + h.d) % MOD52; }
            return { ok: true, sequence: this.seq, count: this.ids.size, ...this.sums(), n, m, d };
        }
        if (path === "/presence/major/buckets") {
            this.bucketPosts.push(body);
            assert.equal(body.sequence, this.seq, "bucket sync needs the current sequence");
            for (const bk of body.buckets) {
                const keep = new Set<string>(bk.records.map((r: any) => r.chatId));
                for (const id of [...this.ids]) if (hashChat(id).b === bk.b && !keep.has(id)) this.ids.delete(id);
                for (const r of bk.records) { assert.equal(hashChat(r.chatId).b, bk.b); this.ids.add(r.chatId); }
            }
            return { ok: true, sequence: this.seq, count: this.ids.size, ...this.sums() };
        }
        if (method === "PUT") {
            this.puts++;
            assert.ok(body.chats.length <= 50);
            for (const c of body.chats) {
                this.putEntries.push(c);
                if (c.mode === "roster" && !this.hasList) { this.hasList = true; }
                if (c.mode === "roster" || this.hasList) if (!this.ids.has(c.chatId)) { this.ids.add(c.chatId); this.seq++; }
            }
            return { ok: true, updated: body.chats.length, ...(this.level > 0 ? { major: this.block() } : {}) };
        }
        if (method === "DELETE") {
            this.dels++;
            const ids = decodeURIComponent(path.split("chatIds=")[1]!).split(",");
            this.delIds.push(...ids);
            for (const id of ids) if (this.ids.delete(id)) this.seq++;
            return { ok: true, removed: ids.length, ...(this.level > 0 ? { major: this.block() } : {}) };
        }
        throw new Error("unexpected " + method + " " + path);
    }
}

const mk = (f: Fake, persist: string | false = "memory") => {
    const c = new UbnClient({ apiKey: "k", persist, writePerSec: 100000, readPerSec: 100000 });
    (c as any).send = f.send.bind(f);
    return c;
};
const range = (a: number, n: number) => Array.from({ length: n }, (_, i) => String(-1000000 - a - i));
const tests: Array<[string, () => Promise<void>]> = [];
const test = (n: string, fn: () => Promise<void>) => tests.push([n, fn]);

test("digest formula equals the server's (fixture computed with major.core.ts hashRecord)", async () => {
    const ids = ["-1001", "-1002", "-100123456789", "42", "-1009876543210"];
    assert.deepEqual(rosterDigests(ids), { membershipDigest: "5:272d67153f9", metadataDigest: "5:2463f9c0e8d" });
    assert.deepEqual(ids.map((i) => hashChat(i).b), [68, 1183, 3948, 1409, 4081]);
    assert.equal(hashChat("-1001").m, 848469168310);
    assert.equal(hashChat("-1001").d, 839581641008);
});

test("first sync is full, the second one with no changes sends 0 PUT / 0 DELETE", async () => {
    const f = new Fake(), c = mk(f), list = range(0, 120);
    const r1 = await c.syncAllChats(list);
    assert.equal(f.puts, 3); assert.equal(r1.count, 120); assert.equal(r1.added, 120);
    assert.equal(f.beats, 1);
    f.reset();
    const r2 = await c.syncAllChats(list);
    assert.equal(f.puts, 0); assert.equal(f.dels, 0); assert.equal(f.bucketPosts.length, 0);
    assert.equal(r2.count, 120); assert.equal(r2.added, 0); assert.equal(r2.removed, 0);
    assert.deepEqual(f.log, ["GET /presence/major/status", "POST /presence/major/heartbeat"]);
});

test("one added and one removed chat: exactly one PUT entry and one DELETE id", async () => {
    const f = new Fake(), c = mk(f), list = range(0, 60);
    await c.syncAllChats(list);
    f.reset();
    const next = list.slice(1).concat(["-777"]);
    const r = await c.syncAllChats(next);
    assert.equal(f.puts, 1); assert.deepEqual(f.putEntries.map((e) => e.chatId), ["-777"]); assert.equal(f.putEntries[0].mode, "roster");
    assert.equal(f.dels, 1); assert.deepEqual(f.delIds, [list[0]]);
    assert.equal(f.bucketPosts.length, 0); assert.equal(r.count, 60);
    assert.equal(f.sums().membershipDigest, rosterDigests(next).membershipDigest);
});

test("the saved list survives a restart: a new client sends nothing", async () => {
    const file = `/tmp/ubn-major-mock-${process.pid}.json`;
    const f = new Fake(), list = range(0, 70);
    const c1 = mk(f, file);
    await c1.syncAllChats(list);
    await c1.close();
    f.ids.add("-31337"); f.seq++; // count differs: without a saved list the client would have to upload everything
    f.reset();
    const c2 = mk(f, file);
    await c2.syncAllChats(list);
    assert.equal(f.puts, 0); assert.equal(f.dels, 0); assert.equal(f.bucketPosts.length, 1); // baseline came from disk, only the bucket was repaired
    assert.equal(f.ids.size, 70);
    await c2.close();
    for (const s of ["", "-wal", "-shm"]) for (const e of [".sqlite", ""]) await import("node:fs").then((fs) => fs.rmSync(file.replace(/\.json$/, e ? e : ".json") + s, { force: true }));
});

test("no saved list and the server count equals: nothing is sent; differs: full upload, then only the differing buckets", async () => {
    const f = new Fake(), list = range(0, 80);
    await mk(f).syncAllChats(list);            // server now holds the list
    f.reset();
    await mk(f).syncAllChats(list);            // a fresh client, same list
    assert.equal(f.puts, 0); assert.equal(f.dels, 0); assert.equal(f.bucketPosts.length, 0);
    f.ids.add("-5555"); f.ids.delete(list[3]!); f.seq += 2; // count equal (80) but the content differs
    f.reset();
    await mk(f).syncAllChats(list);
    assert.equal(f.puts, 0);
    assert.ok(f.bucketPosts.length >= 1 && f.bucketPosts.reduce((s, b) => s + b.buckets.length, 0) <= 2);
    assert.deepEqual([...f.ids].sort(), [...list].sort());
    f.ids.add("-6666"); f.ids.add("-6667"); f.seq += 2;   // count differs
    f.reset();
    await mk(f).syncAllChats(list);
    assert.equal(f.puts, 2); // 80 chats in two PUTs of 50 + 30, then bucket repair removes the two extras
    assert.deepEqual([...f.ids].sort(), [...list].sort());
});

test("the server lost the list (state none): full upload", async () => {
    const f = new Fake(), c = mk(f), list = range(0, 100);
    await c.syncAllChats(list);
    f.ids.clear(); f.hasList = false;
    f.reset();
    await c.syncAllChats(list);
    assert.equal(f.puts, 2); assert.equal(f.ids.size, 100);
});

test("drift: heartbeat mismatch repairs only the differing buckets, no full resend", async () => {
    const f = new Fake(), c = mk(f), list = range(0, 500);
    await c.syncAllChats(list);
    const lost = list[10]!, junk = "-424242";
    f.ids.delete(lost); f.ids.add(junk); f.seq += 2;
    const want = new Set([hashChat(lost).b, hashChat(junk).b]);
    f.reset();
    await (c as any).majorHeartbeat();
    assert.equal(f.puts, 0); assert.equal(f.dels, 0);
    assert.equal(f.digestGets, 1);
    const sent = f.bucketPosts.flatMap((b) => b.buckets.map((x: any) => x.b));
    assert.deepEqual(new Set(sent), want);
    assert.ok(f.bucketPosts.every((b) => b.buckets.every((x: any) => want.has(x.b))));
    assert.deepEqual([...f.ids].sort(), [...list].sort());
    assert.equal(f.sums().membershipDigest, rosterDigests(list).membershipDigest);
    f.reset();
    await (c as any).majorHeartbeat();
    assert.equal(f.bucketPosts.length, 0); // converged
});

test("only the sequence differs: heartbeat takes the server's sequence, no bucket traffic", async () => {
    const f = new Fake(), c = mk(f);
    await c.syncAllChats(range(0, 30));
    f.seq += 5;
    f.reset();
    await (c as any).majorHeartbeat();
    assert.equal(f.digestGets, 0); assert.equal(f.bucketPosts.length, 0); assert.equal(f.puts, 0);
    assert.equal(f.beats, 2);
});

test("live announcements are in the local list and syncAllChats does not remove them; deletePresence does", async () => {
    const f = new Fake(), c = mk(f), list = range(0, 40);
    await c.syncAllChats(list);
    await c.putPresence([{ chatId: "-9001", level: 1, data: { activity: 3 } }]);
    f.reset();
    await c.syncAllChats(list);
    assert.equal(f.dels, 0); assert.equal(f.puts, 0); assert.equal(f.bucketPosts.length, 0);
    assert.ok(f.ids.has("-9001"));
    await c.deletePresence(["-9001"]);
    f.reset();
    await c.syncAllChats(list);
    assert.equal(f.puts, 0); assert.equal(f.dels, 0); assert.equal(f.bucketPosts.length, 0);
});

test("a normal bot (level 0) sends nothing", async () => {
    const f = new Fake(); f.level = 0;
    const r = await mk(f).syncAllChats(["-1"]);
    assert.equal(r.level, 0); assert.equal(f.puts, 0);
});

test("updateMe sends openEvents", async () => {
    const f = new Fake(), c = mk(f);
    let seen: any;
    (c as any).send = async (m: string, p: string, b: any) => { seen = [m, p, b]; return { ok: true }; };
    await c.updateMe({ openEvents: ["game.started", "game."] });
    assert.deepEqual(seen, ["PATCH", "/agents/me", { openEvents: ["game.started", "game."] }]);
});

let bad = 0;
for (const [n, fn] of tests) {
    try { await fn(); console.log("ok   " + n); } catch (e) { bad++; console.log("FAIL " + n + "\n" + (e as Error).stack); }
}
console.log(bad ? `${bad} failed` : `all ${tests.length} passed`);
process.exit(bad ? 1 : 0);
