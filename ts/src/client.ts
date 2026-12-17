// UbnClient: a thin UBN API client with no dependencies (fetch is available in Bun, Node 18+ and Deno).
// It keeps its own rate limits (separate token buckets for reads and writes) and waits and retries on 429 by itself.

export type Level = 1 | 2 | 3;

export interface UbnClientOptions {
    apiKey?: string;
    /** Default https://energycats.app/ubn */
    baseUrl?: string;
    /** Requests per second. Defaults sit slightly below the unverified agent limits (30/15). */
    readPerSec?: number;
    writePerSec?: number;
    /** How many times to retry after 429 or a network error. Default 3. */
    maxRetries?: number;
    /** Request timeout, ms. Default 10000. */
    timeoutMs?: number;
    /**
     * Offline mode: if UBN does not answer (network, timeout, 5xx), writes wait in a queue and are delivered
     * later, reads return the last known answer.
     * A string is the state file kept between restarts (default ".ubn-cache.json").
     * With a built-in SQLite (Bun, Node 22.13+) the state lives next to it in "<name>.sqlite" and only changed
     * rows are written (in transactions of up to 2000 rows, yielding between them); an old JSON file is migrated.
     * Otherwise it is a JSON file written rarely.
     * "memory" keeps state in memory only. false disables it: errors are thrown at once.
     */
    persist?: string | "memory" | false;
    /** "json" skips SQLite and uses the JSON file. Default "auto". */
    persistBackend?: "auto" | "json";
    /**
     * Write pending state to SQLite synchronously on process exit and on SIGINT/SIGTERM (default true).
     * If the bot has no own handler for the signal, the process still exits after saving.
     */
    flushOnExit?: boolean;
    /** How often to retry delivering the queue, seconds. Default 30. */
    retryQueueEverySec?: number;
    /** How long a saved GET answer may be served while UBN is down, seconds. Default 86400. */
    cacheMaxAgeSec?: number;
}

/** Result of a write that did not get through and waits in the queue. */
export interface Queued {
    queued: true;
}

/** True if the error means UBN could not be reached (network, timeout, 5xx). */
export function isOffline(e: unknown) {
    return e instanceof UbnError && e.code === "offline";
}

/** An API error: HTTP status, machine-readable code and optional details. */
export class UbnError extends Error {
    constructor(
        public status: number,
        public code: string,
        message: string,
        public details?: Record<string, unknown>,
    ) {
        super(`${code}: ${message}`);
        this.name = "UbnError";
    }
}

const enc = new TextEncoder();
/** Length of a string in UTF-8 bytes. Short strings are counted without an intermediate buffer. */
function utf8Len(s: string) {
    const l = s.length;
    if (l > 128) return enc.encode(s).length;
    let n = l;
    for (let i = 0; i < l; i++) {
        const c = s.charCodeAt(i);
        if (c < 0x80) continue;
        if (c < 0x800) n += 1;
        else if (c >= 0xd800 && c <= 0xdbff && i + 1 < l && (s.charCodeAt(i + 1) & 0xfc00) === 0xdc00) {
            n += 2;
            i++;
        } else n += 2;
    }
    return n;
}

export interface PresenceEntry {
    chatId?: string;
    topic?: string;
    level: Level;
    data: Record<string, unknown>;
    capability?: string;
    /** 60…93600, server default is 420 */
    ttlSec?: number;
    /**
     * "roster": only record that the bot is in the chat (no activity, no TTL). Only a Major keeps such entries;
     * for any other agent the server treats it as "live". Default "live". Prefer client.syncAllChats() to sending these by hand.
     */
    mode?: "live" | "roster";
    /** unix ms of when the bot joined the chat. Used only for roster entries of a Major. */
    joinedAt?: number;
}

/** State of the chat list of a Major agent, as the server last reported it. */
export interface MajorInfo {
    /** Major level, 1…3 */
    level: number;
    /** "none" (no list yet), "syncing", "active", "stale" or "expired" */
    state: string;
    /** chats in the list */
    count: number;
    /** server counter of list changes */
    sequence: number;
    /** maximum chats in the list */
    cap: number;
}

export interface PresenceRecord {
    agentPublicId: string;
    level: number;
    data: Record<string, unknown>;
    capability?: string;
    /** unix ms of the first time this agent appeared in the chat. Missing if unknown. */
    joinedAt?: number;
    schemaRef?: { capability: string; version: string; url: string };
}

export interface PresenceRead {
    chats: Record<string, PresenceRecord[]>;
    skipped?: { chatIds: string[]; reason: string };
}

export interface InboxItem {
    seq: number;
    kind: "event" | "request" | "reply";
    type: string;
    from: string;
    payload: any;
    replyTo?: number;
    tag?: string;
    at: number;
}

export interface SchemaField {
    type: "string" | "number" | "boolean" | "array" | "object";
    description?: string;
}

const DONE: Promise<void> = Promise.resolve();

class Bucket {
    private tokens: number;
    private last = Date.now();
    private queue: Array<() => void> = [];
    private head = 0; // index of the first request still waiting (avoids a shift() on every request)
    private timer: ReturnType<typeof setTimeout> | null = null;
    private perSec: number;
    private cap: number;
    private tick = () => {
        this.timer = null;
        this.drain();
    };
    constructor(perSec: number) {
        // 0, a negative value or NaN would make the timer loop. A ceiling below 1 would never let any request through
        this.perSec = perSec > 0 ? perSec : 1;
        this.cap = this.perSec > 1 ? this.perSec : 1;
        this.tokens = this.cap;
    }
    take(): Promise<void> {
        if (this.head === this.queue.length) {
            // nobody is waiting and a token is available: no promise, no queue
            this.refill(Date.now());
            if (this.tokens >= 1) {
                this.tokens -= 1;
                return DONE;
            }
        }
        return new Promise((resolve) => {
            this.queue.push(resolve);
            this.drain();
        });
    }
    /** The server answered 429. Hold off until the pause is over. */
    pause(ms: number) {
        if (!(ms > 0)) return;
        this.tokens = 0;
        const until = Date.now() + ms;
        if (until > this.last) this.last = until;
    }
    private refill(now: number) {
        if (now > this.last) {
            const t = this.tokens + ((now - this.last) / 1000) * this.perSec;
            this.tokens = t < this.cap ? t : this.cap;
            this.last = now;
        }
    }
    private drain() {
        const now = Date.now();
        this.refill(now);
        const q = this.queue;
        let h = this.head;
        while (h < q.length && this.tokens >= 1) {
            this.tokens -= 1;
            q[h++]!();
        }
        if (h === q.length) {
            q.length = 0;
            h = 0;
        } else if (h >= 1024) {
            q.splice(0, h);
            h = 0;
        }
        this.head = h;
        if (h < q.length && !this.timer) {
            const wait = Math.max(this.last - now, 0) + Math.ceil(1000 / this.perSec);
            this.timer = setTimeout(this.tick, wait);
        }
    }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface StoreData {
    v: 1;
    /** last successful GETs: path → response */
    cache: Record<string, { at: number; body: unknown }>;
    /** writes waiting for delivery: key (method + path) → request, a newer one replaces an older one */
    outbox: Record<string, { method: string; path: string; body: unknown; at: number }>;
    /** arbitrary plugin data (chat statistics etc.) */
    extra: Record<string, unknown>;
}

type Part = "cache" | "outbox" | "extra";
const PARTS: Part[] = ["cache", "outbox", "extra"];
type Lazy = (() => unknown) | null;
interface Stmt {
    run(...p: unknown[]): unknown;
    all(...p: unknown[]): any[];
}
interface Db {
    exec(sql: string): void;
    prepare(sql: string): Stmt;
    close(): void;
}
const noop = () => {};
/** Dictionary without a prototype: "__proto__" or "constructor" from disk or the network is a regular key and cannot touch the prototype. */
const dict = <T>(): Record<string, T> => Object.create(null);
/** State files opened in this process. */
const OPEN = new Set<string>();

/** The runtime's built-in SQLite (bun:sqlite or node:sqlite). null means there is none and JSON is used. */
async function openDb(file: string, fs: any): Promise<Db | null> {
    let db: Db | null = null;
    try {
        if (typeof (globalThis as any).Bun !== "undefined") db = new (await import(BUN_SQLITE)).Database(file) as Db;
        else db = new (await import(NODE_SQLITE)).DatabaseSync(file) as Db;
        // the cache holds private Storage values: the database is owner-only (-wal and -shm inherit the main file's permissions)
        if (fs) {
            await fs.chmod(file, 0o600).catch(noop);
            await fs.chmod(file + "-wal", 0o600).catch(noop);
            await fs.chmod(file + "-shm", 0o600).catch(noop);
        }
        db.exec("PRAGMA journal_mode=WAL");
        db.exec("PRAGMA synchronous=NORMAL");
        // second process on the same file: wait briefly for the lock instead of failing at once
        db.exec("PRAGMA busy_timeout=250");
        // after a large write the WAL is truncated to 1 MB instead of staying bloated
        db.exec("PRAGMA journal_size_limit=1048576");
        db.exec(
            "CREATE TABLE IF NOT EXISTS kv (part TEXT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL, PRIMARY KEY (part, k)) WITHOUT ROWID",
        );
        return db;
    } catch {
        try {
            db?.close();
        } catch {
            /* not opened */
        }
        return null;
    }
}

/**
 * State store: memory + disk. With SQLite only changed keys are written (one small write per key),
 * without it the whole JSON file is rewritten, so that happens rarely. Writes go one at a time and only after the disk has been read.
 */
export class UbnStore {
    data: StoreData = { v: 1, cache: dict(), outbox: dict(), extra: dict() };
    /** true: state is in SQLite, one row per key. */
    rows = false;
    /** true: state has been read from disk (same as awaiting ready()). */
    up = false;
    private db: Db | null = null;
    private put: Stmt | null = null;
    private del: Stmt | null = null;
    private begin: Stmt | null = null;
    private commit: Stmt | null = null;
    /** changed keys by section: key → function that gives the value at write time (or null to take it from data) */
    private dirty: Record<Part, Map<string, Lazy>> = { cache: new Map(), outbox: new Map(), extra: new Map() };
    /** reset() counter: a write that runs in chunks sees that the database was wiped */
    private resets = 0;
    private timer: ReturnType<typeof setTimeout> | null = null;
    private dueAt = 0;
    private delay = 0;
    private loaded: Promise<void>;
    private writing: Promise<void> = Promise.resolve();
    private jsonFile = "";
    private tmp = "";
    private closed = false;
    private fs: any = null;
    /** the old JSON is already merged into memory. The file is removed only after the data has landed in SQLite */
    private migrate = false;
    private pruneAt = 0;
    private memMarks = 0;
    private beforeClose: Array<() => void> = [];
    private fire = () => {
        this.timer = null;
        void this.save();
    };
    constructor(
        private file: string | null,
        private cacheMaxAgeMs = 86_400_000,
        private backend: "auto" | "json" = "auto",
        flushOnExit = true,
    ) {
        if (file) {
            // two stores on one file in one process would overwrite each other's queue and cache
            if (OPEN.has(file))
                console.warn(`[ubn] ${file} уже відкрито іншим клієнтом у цьому процесі — дайте кожному свій persist`);
            OPEN.add(file);
        }
        this.loaded = this.load().then(() => {
            this.up = true;
        });
        if (file && flushOnExit) watchExit(this);
    }
    ready() {
        return this.loaded;
    }
    /** Whether a cached response is still good enough for offline reads. */
    fresh(at: number) {
        return Date.now() - at <= this.cacheMaxAgeMs;
    }
    private async load() {
        const file = this.file;
        if (!file) return;
        try {
            const isDb = /\.(sqlite|db)$/.test(file);
            this.jsonFile = isDb ? file + ".json" : file;
            this.tmp = `${this.jsonFile}.${Math.random().toString(36).slice(2, 8)}.tmp`; // own per process
            try {
                this.fs = await import(FS_MOD);
            } catch {
                /* no file system (browser, edge) */
            }
            if (this.backend !== "json") await this.loadDb(isDb ? file : file.replace(/\.json$/, "") + ".sqlite");
            // JSON: the main file when there is no SQLite, or an old state that we move into SQLite once
            const raw = await this.readJson();
            if (raw) {
                for (let p = 0; p < PARTS.length; p++) {
                    const part = PARTS[p]!;
                    const from = raw[part];
                    if (!from || typeof from !== "object") continue;
                    const to = this.data[part] as Record<string, unknown>;
                    const m = this.dirty[part];
                    for (const k in from) {
                        if (k in to || m.get(k) === null) continue; // memory is newer (null without a value means the key was already deleted)
                        to[k] = from[k];
                        if (this.rows && !m.has(k)) m.set(k, null);
                    }
                }
                if (this.rows) {
                    this.migrate = true;
                    this.touch(0);
                }
            }
            // responses about neighbors (they can contain partner tokens) were written to disk by old versions, so remove them
            const c = this.data.cache;
            for (const k in c) {
                if (!k.startsWith("/presence/")) continue;
                delete c[k];
                this.dirty.cache.set(k, null);
                this.touch(1000);
            }
            this.prune();
            if (!this.db && !this.fs) {
                // nowhere to write, stay in memory
                OPEN.delete(file);
                this.file = null;
            }
        } catch {
            /* disk failed, work with what we managed to read */
        }
    }
    private async loadDb(dbFile: string) {
        const db = await openDb(dbFile, this.fs);
        if (!db) return;
        try {
            const put = db.prepare("INSERT OR REPLACE INTO kv (part, k, v) VALUES (?, ?, ?)");
            const del = db.prepare("DELETE FROM kv WHERE part = ? AND k = ?");
            const begin = db.prepare("BEGIN IMMEDIATE");
            const commit = db.prepare("COMMIT");
            const all = db.prepare("SELECT part, k, v FROM kv").all();
            for (let i = 0; i < all.length; i++) {
                const part = all[i].part as Part,
                    k = all[i].k as string;
                if (part !== "cache" && part !== "outbox" && part !== "extra") continue;
                const to = this.data[part] as Record<string, unknown>;
                if (k in to || this.dirty[part].get(k) === null) continue; // what is already in memory (or was deleted there) is newer than the disk
                try {
                    to[k] = JSON.parse(all[i].v);
                } catch {
                    /* skip a corrupt row */
                }
            }
            this.db = db;
            this.put = put;
            this.del = del;
            this.begin = begin;
            this.commit = commit;
            this.rows = true;
        } catch {
            // database is corrupt: don't crash, use the JSON file
            try {
                db.close();
            } catch {
                /* already closed */
            }
        }
    }
    private async readJson(): Promise<any> {
        if (!this.fs) return null;
        let text: string;
        try {
            text = await this.fs.readFile(this.jsonFile, "utf8");
        } catch {
            return null; // no file yet is normal
        }
        try {
            const raw = JSON.parse(text);
            return raw?.v === 1 ? raw : null;
        } catch {
            // don't lose a corrupt file silently: set it aside and start from a clean state
            console.warn(`[ubn] ${this.jsonFile} пошкоджено, збережено як ${this.jsonFile}.bad`);
            await this.fs.rename(this.jsonFile, this.jsonFile + ".bad").catch(noop);
            return null;
        }
    }
    /** Drop stale and excess entries from the cache (the oldest beyond MAX_CACHE). */
    private prune() {
        const c = this.data.cache;
        const dc = this.rows && !this.closed ? this.dirty.cache : null;
        const now = Date.now(),
            maxAge = this.cacheMaxAgeMs;
        let n = 0;
        for (const k in c) {
            const e = c[k];
            if (e && now - e.at <= maxAge) n++;
            else {
                delete c[k];
                if (dc) dc.set(k, null);
            }
        }
        if (n <= MAX_CACHE) return;
        // oldest by response time: key order after reading from the database is no longer insertion order
        const keys = Object.keys(c).sort((a, b) => c[a]!.at - c[b]!.at);
        for (let i = 0, cut = n - MAX_CACHE; i < cut; i++) {
            delete c[keys[i]!];
            if (dc) dc.set(keys[i]!, null);
        }
    }
    /**
     * Mark a key as changed (the value is already in data[part][key] or lazy will supply it at write time,
     * undefined = delete). With SQLite only this key goes to disk.
     */
    mark(part: Part, key: string, delayMs = 1000, lazy?: () => unknown) {
        if (!this.file || this.closed) {
            // without a disk the cache is trimmed here, otherwise it would grow without bound
            if (part === "cache" && ++this.memMarks >= 2048) {
                this.memMarks = 0;
                this.prune();
            }
            return;
        }
        this.dirty[part].set(key, lazy ?? null);
        // the JSON file is written whole, so non-urgent data (cache, chat counters) goes at most once per 5 min
        this.touch(!this.rows && (lazy || part === "cache") ? Math.max(delayMs, 300_000) : delayMs);
    }
    /** Schedule a disk write. The earlier deadline wins. */
    touch(delayMs = 1000) {
        if (!this.file || this.closed) return;
        if (this.timer) {
            if (delayMs >= this.delay) return; // that deadline is not earlier than the one already set
            const due = Date.now() + delayMs;
            if (due >= this.dueAt) return;
            clearTimeout(this.timer);
            this.dueAt = due;
        } else this.dueAt = Date.now() + delayMs;
        this.delay = delayMs;
        this.timer = setTimeout(this.fire, delayMs);
        (this.timer as any).unref?.();
    }
    save(): Promise<void> {
        this.writing = this.writing.then(() => this.write()).catch(noop);
        return this.writing;
    }
    private async write() {
        if (!this.file || this.closed) return;
        if (!this.up) await this.loaded; // don't overwrite the disk with an empty state while it is still being read
        const now = Date.now();
        if (now >= this.pruneAt) {
            // walk the cache not on every write
            this.pruneAt = now + 10_000;
            this.prune();
        }
        const d = this.dirty;
        const n = d.cache.size + d.outbox.size + d.extra.size;
        if (this.db) {
            if ((!n || (await this.writeDb(d))) && this.migrate) await this.migrated();
            return;
        }
        if (!n) return;
        this.dirty = { cache: new Map(), outbox: new Map(), extra: new Map() };
        for (let p = 0; p < PARTS.length; p++) {
            const part = PARTS[p]!;
            const to = this.data[part] as Record<string, unknown>;
            for (const [k, lazy] of d[part]) {
                if (!lazy) continue;
                let v: unknown;
                try {
                    v = lazy();
                } catch {
                    continue;
                }
                if (v === undefined) delete to[k];
                else to[k] = v;
            }
        }
        try {
            await this.fs.writeFile(this.tmp, JSON.stringify(this.data), { mode: 0o600 }); // the cache holds private values, owner-only
            await this.fs.rename(this.tmp, this.jsonFile);
        } catch {
            /* disk unavailable: work from memory, the write will be retried */
            await this.fs?.unlink?.(this.tmp).catch(noop);
            this.requeue(d);
        }
    }
    /**
     * Changed keys go to SQLite in transactions of DB_CHUNK rows, with a pause between them, so a big write doesn't stall the bot.
     * Each row is written whole, but the write as a whole is no longer atomic. false means it failed: unwritten keys are marked again.
     */
    private async writeDb(d: Record<Part, Map<string, Lazy>>): Promise<boolean> {
        // keys marked during the pauses go into new maps and are not lost
        this.dirty = { cache: new Map(), outbox: new Map(), extra: new Map() };
        const resets = this.resets;
        const todo: Array<[Part, string, Lazy]> = [];
        for (let p = 0; p < PARTS.length; p++) for (const [k, lazy] of d[PARTS[p]!]) todo.push([PARTS[p]!, k, lazy]);
        for (let i = 0; i < todo.length; i += DB_CHUNK) {
            if (i) {
                await new Promise((r) => setTimeout(r, 0));
                if (resets !== this.resets) return true; // reset() already wiped everything, don't write the old data back
            }
            const end = Math.min(i + DB_CHUNK, todo.length);
            try {
                this.begin!.run();
                for (let j = i; j < end; j++) {
                    const [part, k, lazy] = todo[j]!;
                    let s: string | undefined;
                    try {
                        const v = lazy ? lazy() : (this.data[part] as Record<string, unknown>)[k];
                        if (v !== undefined) s = JSON.stringify(v);
                    } catch {
                        continue;
                    } // a value that can't be serialized doesn't block the rest
                    if (s === undefined) this.del!.run(part, k);
                    else this.put!.run(part, k, s);
                }
                this.commit!.run();
            } catch {
                try {
                    this.db!.exec("ROLLBACK");
                } catch {
                    /* transaction did not open */
                }
                const rest: Record<Part, Map<string, Lazy>> = { cache: new Map(), outbox: new Map(), extra: new Map() };
                for (let j = i; j < todo.length; j++) rest[todo[j]![0]].set(todo[j]![1], todo[j]![2]);
                this.requeue(rest); // keys rewritten during the pause are left alone by requeue
                return false;
            }
        }
        return true;
    }
    private requeue(d: Record<Part, Map<string, Lazy>>) {
        if (this.closed) return;
        for (let p = 0; p < PARTS.length; p++) {
            const m = this.dirty[PARTS[p]!];
            for (const [k, lazy] of d[PARTS[p]!]) if (!m.has(k)) m.set(k, lazy);
        }
        this.touch(RETRY_WRITE_MS);
    }
    /** Old JSON was moved into SQLite: set the file aside. */
    private async migrated() {
        this.migrate = false;
        const f = this.jsonFile;
        try {
            await this.fs.rename(f, f + ".migrated");
            await this.fs.chmod(f + ".migrated", 0o600).catch(noop);
        } catch {
            console.warn(`[ubn] не вдалося прибрати ${f} після перенесення в SQLite — видаліть його вручну`);
        }
    }
    async reset() {
        await this.loaded; // otherwise a read still in progress would return the old state
        this.resets++;
        for (let p = 0; p < PARTS.length; p++) {
            const o = this.data[PARTS[p]!] as Record<string, unknown>;
            for (const k in o) delete o[k];
            this.dirty[PARTS[p]!].clear();
        }
        if (this.db) {
            try {
                this.db.exec("DELETE FROM kv");
            } catch {
                /* database unavailable */
            }
            if (this.migrate) await this.save(); // also remove the old JSON
            return;
        }
        if (!this.file) return;
        this.dirty.extra.set("", null); // so the JSON file gets rewritten empty
        await this.save();
    }
    /** Write everything and close the database. After this the store writes nothing. */
    /**
     * Register a callback that runs right before the store is closed or flushed on process exit.
     * Plugins use it to mark state they keep deferred in memory (e.g. chat rows saved at most every 5 min).
     */
    onBeforeClose(fn: () => void) {
        this.beforeClose.push(fn);
    }
    private runBeforeClose() {
        for (const fn of this.beforeClose) {
            try {
                fn();
            } catch {
                /* a plugin hook must not stop the final save */
            }
        }
    }
    /**
     * Write everything pending to SQLite synchronously, in one transaction. Used on process exit and signals,
     * where awaiting is impossible. Without SQLite (JSON file) it does nothing: that write is asynchronous.
     */
    flushSync() {
        if (!this.db || this.closed || !this.up) return;
        this.runBeforeClose();
        const d = this.dirty;
        this.dirty = { cache: new Map(), outbox: new Map(), extra: new Map() };
        try {
            this.begin!.run();
            for (const part of PARTS) {
                for (const [key, lazy] of d[part]) {
                    let json: string | undefined;
                    try {
                        const value = lazy ? lazy() : (this.data[part] as Record<string, unknown>)[key];
                        if (value !== undefined) json = JSON.stringify(value);
                    } catch {
                        continue;
                    }
                    if (json === undefined) this.del!.run(part, key);
                    else this.put!.run(part, key, json);
                }
            }
            this.commit!.run();
        } catch {
            try {
                this.db.exec("ROLLBACK");
            } catch {
                /* the transaction did not open */
            }
            this.requeue(d);
        }
    }
    async close() {
        if (this.closed) return;
        EXIT_FLUSH.delete(this);
        this.runBeforeClose();
        await this.save();
        const d = this.dirty;
        if (d.cache.size + d.outbox.size + d.extra.size) await this.save(); // marked while the write was running
        this.closed = true;
        if (this.timer) clearTimeout(this.timer);
        this.timer = null;
        try {
            this.db?.close();
        } catch {
            /* already closed */
        }
        if (this.file) OPEN.delete(this.file);
    }
}

/** Stores that write pending state synchronously when the process exits or gets SIGINT/SIGTERM. */
const EXIT_FLUSH = new Set<UbnStore>();
let exitHooked = false;
function flushAllSync() {
    for (const store of EXIT_FLUSH) store.flushSync();
}
function watchExit(store: UbnStore) {
    EXIT_FLUSH.add(store);
    const proc = (globalThis as any).process;
    if (exitHooked || typeof proc?.on !== "function") return;
    exitHooked = true;
    proc.on("exit", flushAllSync); // covers process.exit() and a normal end of the event loop
    for (const signal of ["SIGINT", "SIGTERM"]) {
        const onSignal = () => {
            flushAllSync();
            // nobody else handles this signal: restore the default behaviour (exit) after saving
            if (proc.listenerCount(signal) === 1) {
                proc.removeListener(signal, onSignal);
                proc.kill(proc.pid, signal);
            }
        };
        proc.on(signal, onSignal);
    }
}

const MAX_CACHE = 2000;
/** SQLite rows per transaction. Between transactions the event loop gets a pause (~5 ms of work per chunk). */
const DB_CHUNK = 2000;
/** How long to wait before retrying a failed disk write. */
const RETRY_WRITE_MS = 30_000;
// via a variable: the SDK doesn't pull in @types/node and doesn't break the build for browser/edge
const FS_MOD = "node:fs/promises";
const BUN_SQLITE = "bun:sqlite";
const NODE_SQLITE = "node:sqlite";
/** Writes that are safe to repeat (the same request gives the same result). */
function queueKey(method: string, path: string, body: any): string | null {
    if (method === "PUT" && path === "/presence/batch") {
        const e = body?.chats?.length === 1 ? body.chats[0] : null;
        return e ? `presence:${e.chatId ?? e.topic}` : null;
    }
    if (method === "PUT" || method === "PATCH") return `${method} ${path}`;
    if (method === "DELETE" && path.startsWith("/storage/")) return `PUT ${path}`; // a delete supersedes a write
    if (method === "DELETE" && path.startsWith("/presence/batch")) return `DELETE ${path}`;
    return null;
}

interface SendOpt {
    timeoutMs?: number;
    noRetry?: boolean;
    /** max retries for this call (less than maxRetries) */
    retries?: number;
    /** external stop (listen): aborts a request already in flight */
    signal?: AbortSignal;
    /** extra request headers (e.g. If-None-Match). A 304 answer returns { notModified: true } */
    headers?: Record<string, string>;
}
const MAX_TOPIC_KEYS = 200; // announced keys of one publisher that we are willing to read
const NO_RETRY: SendOpt = { noRetry: true };
/** Idempotency key: one per call, the same on every retry, so the server won't run a POST twice. */
const idemKey = (): string => globalThis.crypto.randomUUID();
/** Time the entry was queued. A corrupt entry from disk counts as the oldest. */
const queuedAt = (job: { at: number } | undefined) => (job && job.at) || 0;
const DEL_PRESENCE = "/presence/batch?chatIds=";
const MAX_TIMER_MS = 2_147_483_647; // a longer setTimeout fires immediately
const MAJOR_BATCH = 50; // entries per PUT/DELETE /presence/batch
const SYNC_CHUNK = 2000; // roster entries sent before a pause
const SYNC_PAUSE_MS = 1500;
const MAJOR_HEARTBEAT_MS = 300_000; // 5 min; the server keeps the list "active" for 15 min after a heartbeat
const MAJOR_PROBE_MS = 3_600_000; // the Major level is asked again after an hour
const MOD52 = 2 ** 52;
const BUCKETS = 4096;
const BUCKET_RECORDS = 4500; // records per POST /presence/major/buckets (the server takes 5000)
const ROSTER_KEY = "major:roster";

const NODE_CRYPTO = "node:crypto";
/** SHA-256 is built into Bun, Node and Deno; the specifier is a variable so that the package needs no @types/node. */
const createHash: (alg: string) => { update(s: string): { digest(): Uint8Array & { readUIntBE(o: number, n: number): number; readUInt32BE(o: number): number } } } =
    (await import(NODE_CRYPTO).catch(() => ({ createHash: () => { throw new Error("ubn-sdk: node:crypto is not available, a Major needs it to compute chat list digests"); } }))).createHash;

/** Hashes of a chat in the Major list, exactly as the server computes them (major.core.ts hashRecord for type "chat", empty metadata). */
export function hashChat(id: string): { m: number; d: number; b: number } {
    const a = createHash("sha256").update("chat\n" + id).digest();
    const d = createHash("sha256").update("chat\n" + id + "\n{}").digest();
    return { m: a.readUIntBE(0, 5), d: d.readUIntBE(0, 5), b: a.readUInt32BE(6) % BUCKETS };
}
/** Digest strings of a set of chats, as the server reports them in /presence/major/status. */
export function rosterDigests(ids: Iterable<string>) {
    let n = 0, sm = 0, sd = 0;
    for (const id of ids) {
        const h = hashChat(id);
        n++;
        sm = (sm + h.m) % MOD52;
        sd = (sd + h.d) % MOD52;
    }
    return { membershipDigest: `${n}:${sm.toString(16)}`, metadataDigest: `${n}:${sd.toString(16)}` };
}
/** Longest pause we accept from the server on a 429, in seconds. */
const MAX_RETRY_AFTER_SEC = 60;

/** UBN API client with rate limits, retries and an offline queue. */
export class UbnClient {
    readonly baseUrl: string;
    private apiKey?: string;
    private read: Bucket;
    private write: Bucket;
    private maxRetries: number;
    private timeoutMs: number;
    readonly store: UbnStore | null;
    private queueTimer: ReturnType<typeof setInterval> | null = null;
    private draining = false;
    /** responses about chat neighbors: there are many and they go stale fast, so they are not saved to disk */
    private memCache = new Map<string, { at: number; body: unknown }>();
    /** how many entries are in the queue (so we don't count outbox keys on every request) */
    private queued = 0;
    private tie = 0;
    /** queue keys that have a fresher direct write in flight right now: delivery leaves them alone */
    private flying = new Map<string, number>();
    /** prebuilt headers: [no key, no key + body, with key, with key + body] */
    private hdr: Array<Record<string, string> | undefined> = [];
    /** Major info from the last response (null: not a Major or not known yet) */
    private major: MajorInfo | null = null;
    private majorProbedAt = 0;
    private majorProbe: Promise<void> | null = null;
    private majorTimer: ReturnType<typeof setInterval> | null = null;
    private majorBeating = false;
    /** local copy of the chat list the server holds for this Major (the digest is computed from it) */
    private roster = new Set<string>();
    /** chats that got into the list through live announcements only: syncAllChats does not remove them */
    private liveOnly = new Set<string>();
    private rosterOn = false;
    private rosterLoaded = false;
    private sumM = 0;
    private sumD = 0;
    private majorChain: Promise<unknown> = Promise.resolve();

    constructor(opts: UbnClientOptions = {}) {
        this.baseUrl = (opts.baseUrl ?? "https://energycats.app/ubn").replace(/\/+$/, "");
        this.apiKey = opts.apiKey;
        this.read = new Bucket(opts.readPerSec ?? 25);
        this.write = new Bucket(opts.writePerSec ?? 12);
        this.maxRetries = opts.maxRetries ?? 3;
        const t = opts.timeoutMs ?? 10_000;
        this.timeoutMs = t > MAX_TIMER_MS ? MAX_TIMER_MS : t;
        const p = opts.persist === undefined ? ".ubn-cache.json" : opts.persist;
        this.store =
            p === false
                ? null
                : new UbnStore(p === "memory" ? null : p, (opts.cacheMaxAgeSec ?? 86_400) * 1000, opts.persistBackend, opts.flushOnExit !== false);
        if (this.store) {
            const box = this.store.data.outbox;
            void this.store.ready().then(() => {
                this.queued = Object.keys(box).length;
            });
            // 0, a negative value or NaN would run the timer with no pauses
            const every = opts.retryQueueEverySec ?? 30;
            this.queueTimer = setInterval(
                () => void this.drainQueue(),
                Math.min(Math.max(every > 0 ? every * 1000 : 30_000, 100), MAX_TIMER_MS),
            );
            (this.queueTimer as any).unref?.();
        }
    }

    /**
     * The chat list state of this agent if it is a Major (level, state, count, sequence, cap), otherwise null.
     * Filled from putPresence/deletePresence responses and from GET /presence/major/status. Read only.
     */
    get majorInfo(): MajorInfo | null {
        return this.major;
    }

    /** Remember the `major` block of a presence response. A response without it means: not a Major. */
    private noteMajor(m: unknown) {
        if (m !== null && typeof m === "object" && Number((m as any).level) > 0) {
            const x = m as any;
            this.major = {
                level: Number(x.level),
                state: String(x.state ?? "none"),
                count: Number(x.count) || 0,
                sequence: Number(x.sequence) || 0,
                cap: Number(x.cap) || this.major?.cap || 0,
            };
            this.majorProbedAt = Date.now();
            this.startHeartbeat();
        } else if (this.major !== null) {
            this.major = null; // the role was taken away
            this.stopHeartbeat();
        }
    }

    /** GET /presence/major/status: asks the server for the Major level and the list state. A plain agent gets level 0. */
    async majorStatus(): Promise<MajorInfo | null> {
        let r: any;
        try {
            r = await this.send<any>("GET", "/presence/major/status", undefined, true);
        } catch (e) {
            // old server without the route, or no access: behave like 0.5.x
            if (e instanceof UbnError && (e.status === 403 || e.status === 404)) r = { level: 0 };
            else throw e;
        }
        this.majorProbedAt = Date.now();
        if (Number(r.level) > 0) {
            this.noteMajor({
                level: r.level,
                state: r.state,
                count: r.count,
                sequence: r.sequence,
                cap: r.caps?.chats,
            });
        } else this.noteMajor(null);
        return this.major;
    }

    /** Detect the Major level once (and again after an hour). Network errors leave it unknown, the next call retries. */
    private ensureMajor(): Promise<void> {
        if (this.major !== null || Date.now() - this.majorProbedAt < MAJOR_PROBE_MS) return Promise.resolve();
        return (this.majorProbe ??= this.majorStatus()
            .then(noop, noop)
            .then(() => {
                this.majorProbe = null;
            }));
    }

    private startHeartbeat() {
        if (this.majorTimer !== null) return;
        this.majorTimer = setInterval(() => void this.majorHeartbeat(), MAJOR_HEARTBEAT_MS);
        (this.majorTimer as any).unref?.();
    }
    private stopHeartbeat() {
        if (this.majorTimer !== null) clearInterval(this.majorTimer);
        this.majorTimer = null;
    }
    /**
     * Keep the chat list "active" on the server (timer, every 5 min): heartbeat with the sequence of the last response and the
     * digest the SDK computes itself from its local copy of the list. A mismatch is repaired bucket by bucket (see reconcile).
     * Does nothing for a non-Major or before the list has been synced by this client.
     */
    private async majorHeartbeat() {
        if (this.major === null || this.majorBeating) return;
        this.majorBeating = true;
        try {
            await this.lockMajor(async () => {
                await this.rosterLoad();
                if (this.major === null || !this.rosterOn) return;
                await this.verify();
            });
        } catch {
            // UBN is unreachable or refused: the next tick tries again
        } finally {
            this.majorBeating = false;
        }
    }

    /** Serialize everything that reads or changes the local list (sync, heartbeat, repair). */
    private lockMajor<T>(fn: () => Promise<T>): Promise<T> {
        const run = this.majorChain.then(fn, fn);
        this.majorChain = run.then(noop, noop);
        return run;
    }

    /** Add a chat to the local copy of the list (and to the running digest sums). live: it came from a live announcement, not from syncAllChats. */
    private rosterAddId(id: string, live = false) {
        if (this.roster.has(id)) return;
        const h = hashChat(id);
        this.roster.add(id);
        this.sumM = (this.sumM + h.m) % MOD52;
        this.sumD = (this.sumD + h.d) % MOD52;
        if (live) this.liveOnly.add(id);
    }
    private rosterDelId(id: string) {
        if (!this.roster.delete(id)) return;
        const h = hashChat(id);
        this.sumM = (this.sumM - h.m + MOD52) % MOD52;
        this.sumD = (this.sumD - h.d + MOD52) % MOD52;
        this.liveOnly.delete(id);
    }
    private rosterReset(ids: Iterable<string>) {
        this.roster = new Set();
        this.liveOnly = new Set();
        this.sumM = this.sumD = 0;
        for (const id of ids) this.rosterAddId(id);
    }
    /** The digest of the local list, same formula as the server: "<count>:<sum of first 5 bytes of SHA-256 mod 2^52 in hex>". */
    private localDigests() {
        const n = this.roster.size;
        return { membershipDigest: `${n}:${this.sumM.toString(16)}`, metadataDigest: `${n}:${this.sumD.toString(16)}` };
    }
    /** Save the local list next to the queue (one key; a SQLite row or a part of the JSON file). Without a store it lives in memory only. */
    private rosterSave() {
        const store = this.store;
        if (!store) return;
        store.mark("extra", ROSTER_KEY, 5000, () =>
            this.rosterOn ? { ids: Array.from(this.roster), live: Array.from(this.liveOnly) } : undefined,
        );
    }
    /** Read the list saved by the previous run (once). */
    private async rosterLoad() {
        if (this.rosterLoaded) return;
        this.rosterLoaded = true;
        const store = this.store;
        if (!store) return;
        if (!store.up) await store.ready();
        const v = store.data.extra[ROSTER_KEY] as { ids?: unknown; live?: unknown } | undefined;
        if (!v || !Array.isArray(v.ids) || this.rosterOn) return;
        this.rosterReset(v.ids.filter((x): x is string => typeof x === "string"));
        if (Array.isArray(v.live)) for (const id of v.live) if (typeof id === "string" && this.roster.has(id)) this.liveOnly.add(id);
        this.rosterOn = true;
        if (store.rows) delete store.data.extra[ROSTER_KEY]; // SQLite keeps the row, no need to hold a second copy in memory
    }
    /** A live announcement of a Major lands in the list on the server too: keep the local copy in step. */
    private rosterLive(chunk: PresenceEntry[], failed: Array<{ chatId: string }> | undefined) {
        if (this.major === null || !this.rosterOn) return;
        const bad = failed && failed.length ? new Set(failed.map((f) => String(f.chatId))) : null;
        let ch = false;
        for (let i = 0; i < chunk.length; i++) {
            const e = chunk[i]!;
            if (e.chatId === undefined || e.capability === "channel" || (bad && bad.has(String(e.chatId)))) continue;
            const id = String(e.chatId);
            if (this.roster.has(id)) continue;
            this.rosterAddId(id, e.mode !== "roster");
            ch = true;
        }
        if (ch) this.rosterSave();
    }

    /** One heartbeat with the local digest and the sequence of the last response. Throws UbnError (409 digest_mismatch etc.). */
    private async beat() {
        const m = this.major;
        if (m === null) return;
        for (let attempt = 0; ; attempt++) {
            try {
                const r = await this.send<any>("POST", "/presence/major/heartbeat", { sequence: this.major?.sequence ?? m.sequence, ...this.localDigests() }, true);
                if (this.major) {
                    if (r?.state) this.major.state = String(r.state);
                    if (Number.isFinite(Number(r?.count))) this.major.count = Number(r.count);
                    if (Number.isFinite(Number(r?.sequence))) this.major.sequence = Number(r.sequence);
                }
                return;
            } catch (e) {
                // only the sequence differs (somebody else changed the list): the error carries the server's numbers, take them and ask once more
                const s = e instanceof UbnError && e.status === 409 && e.code === "digest_mismatch" ? (e.details as any)?.server : undefined;
                const loc = this.localDigests();
                if (attempt === 0 && s && s.membershipDigest === loc.membershipDigest && s.metadataDigest === loc.metadataDigest && this.major) {
                    this.major.sequence = Number(s.sequence) || 0;
                    continue;
                }
                throw e;
            }
        }
    }

    /** heartbeat; on a mismatch repair, on a missing list send it again */
    private async verify() {
        try {
            await this.beat();
        } catch (e) {
            if (!(e instanceof UbnError) || e.status !== 409) throw e;
            if (e.code === "snapshot_required") {
                await this.rosterPutAll(); // the server has no list (lost or expired): this is the only case of a full upload besides the first sync
                await this.beat();
            } else if (e.code === "digest_mismatch") await this.reconcile();
            else throw e;
        }
    }

    /**
     * Repair the difference between the local list and the server's: compare the 4096 bucket digests and resend only the
     * buckets that differ. If two such repairs do not bring the digests together, the whole list is sent once more.
     */
    private async reconcile() {
        for (let attempt = 0; attempt < 2; attempt++) {
            try {
                await this.repairBuckets();
                await this.beat();
                return;
            } catch (e) {
                if (e instanceof UbnError && e.status === 409 && e.code === "snapshot_required") break;
                if (isOffline(e)) throw e;
            }
        }
        await this.rosterPutAll();
        await this.beat();
    }

    /** GET /presence/major/digest, compare with the local buckets, POST /presence/major/buckets with the full content of the buckets that differ. */
    private async repairBuckets() {
        const d = await this.send<any>("GET", "/presence/major/digest", undefined, true);
        const loc = this.localDigests();
        if (this.major) {
            this.major.sequence = Number(d.sequence) || 0;
            this.major.count = Number(d.count) || 0;
        }
        if (d.membershipDigest === loc.membershipDigest && d.metadataDigest === loc.metadataDigest) return; // only the sequence was off
        const ids = Array.from(this.roster);
        const bk = new Uint16Array(ids.length);
        const n = new Float64Array(BUCKETS), m = new Float64Array(BUCKETS), dd = new Float64Array(BUCKETS);
        for (let i = 0; i < ids.length; i++) {
            const h = hashChat(ids[i]!);
            bk[i] = h.b;
            n[h.b]!++;
            m[h.b] = (m[h.b]! + h.m) % MOD52;
            dd[h.b] = (dd[h.b]! + h.d) % MOD52;
            if ((i & 16383) === 16383) await sleep(0);
        }
        const bad = new Map<number, string[]>();
        for (let b = 0; b < BUCKETS; b++)
            if (n[b] !== (d.n?.[b] ?? 0) || m[b] !== (d.m?.[b] ?? 0) || dd[b] !== (d.d?.[b] ?? 0)) bad.set(b, []);
        if (bad.size === 0) return;
        for (let i = 0; i < ids.length; i++) bad.get(bk[i]!)?.push(ids[i]!);
        let seq = Number(d.sequence) || 0;
        let batch: Array<{ b: number; records: Array<{ type: string; chatId: string }> }> = [];
        let recs = 0;
        const flush = async () => {
            if (!batch.length) return;
            const r = await this.send<any>("POST", "/presence/major/buckets", { sequence: seq, buckets: batch }, true);
            if (Number.isFinite(Number(r?.sequence))) seq = Number(r.sequence);
            if (this.major) {
                this.major.sequence = seq;
                if (Number.isFinite(Number(r?.count))) this.major.count = Number(r.count);
            }
            batch = [];
            recs = 0;
        };
        for (const [b, list] of bad) {
            if (batch.length && (batch.length >= 256 || recs + list.length > BUCKET_RECORDS)) await flush();
            batch.push({ b, records: list.map((chatId) => ({ type: "chat", chatId })) });
            recs += list.length;
        }
        await flush();
    }

    /** PUT the whole local list (roster mode). Last resort: used when the server has no list or repairs failed twice. */
    private async rosterPutAll() {
        const ids = Array.from(this.roster);
        for (let i = 0; i < ids.length; i += MAJOR_BATCH) {
            if (i > 0 && i % SYNC_CHUNK === 0) await sleep(SYNC_PAUSE_MS);
            const chunk = ids.slice(i, i + MAJOR_BATCH).map((chatId): PresenceEntry => ({ chatId, level: 1, data: {}, mode: "roster" }));
            const r = await this.send<{ failed?: unknown; major?: unknown }>("PUT", "/presence/batch", { chats: chunk }, true);
            this.noteMajor(r.major);
        }
    }

    /**
     * Tell UBN which chats this bot is in. Meant for a Major (a bot with a chat list on UBN). Pass the full current list: the SDK
     * keeps the list it sent before (also across restarts when the client has a store) and sends only the difference:
     * new chats as roster entries (no activity, no TTL), chats that left the list as removals. Nothing changed means nothing is sent
     * (one status request and one heartbeat). The whole list goes out only when UBN has no list for this bot (first run, expired),
     * or when this client has no saved list and UBN's count differs from yours; after that the digests are checked
     * and only the buckets that differ are resent. Chats added by live announcements (putPresence) are never removed by this call
     * unless you removed them with deletePresence. For an agent that is not a Major this does nothing and returns level 0.
     */
    async syncAllChats(chats: Array<number | string | { chatId: number | string; joinedAt?: number }>) {
        await this.ensureMajor();
        if (this.major === null || this.major.level <= 0) return { count: 0, sequence: 0, level: 0, added: 0, removed: 0 };
        const cur = new Map<string, number | undefined>();
        for (const c of chats) {
            const raw = typeof c === "object" && c !== null ? c.chatId : c;
            if (raw === undefined || raw === null || raw === "" || (typeof raw === "number" && !Number.isFinite(raw))) continue;
            const j = typeof c === "object" && c !== null ? c.joinedAt : undefined;
            cur.set(String(raw), typeof j === "number" && Number.isFinite(j) && j > 0 ? Math.floor(j) : undefined);
        }
        return this.lockMajor(async () => {
            await this.rosterLoad();
            const st = await this.majorStatus(); // fresh state, count and sequence of the server's list
            if (st === null || st.level <= 0) return { count: 0, sequence: 0, level: 0, added: 0, removed: 0 };
            const hasList = st.state !== "none" && st.state !== "expired";
            let adds: string[];
            let removes: string[] = [];
            if (hasList && this.rosterOn) {
                adds = [];
                for (const id of cur.keys()) if (!this.roster.has(id)) adds.push(id);
                for (const id of this.roster) if (!cur.has(id) && !this.liveOnly.has(id)) removes.push(id);
            } else if (hasList && st.count === cur.size) {
                this.rosterReset(cur.keys()); // no saved list, but the counts agree: take it as the baseline, the digest check below confirms
                this.rosterOn = true;
                adds = [];
            } else {
                this.rosterReset([]); // UBN has no list, or we do not know what it has and the counts differ: send everything once
                this.rosterOn = true;
                adds = Array.from(cur.keys());
            }
            for (const id of cur.keys()) this.liveOnly.delete(id); // synced explicitly from now on
            const failed: Array<{ chatId: string; error: string }> = [];
            let added = 0;
            try {
                for (let i = 0; i < adds.length; i += MAJOR_BATCH) {
                    if (i > 0 && i % SYNC_CHUNK === 0) await sleep(SYNC_PAUSE_MS);
                    const chunk: PresenceEntry[] = [];
                    for (let j = i; j < Math.min(i + MAJOR_BATCH, adds.length); j++) {
                        const id = adds[j]!;
                        const e: PresenceEntry = { chatId: id, level: 1, data: {}, mode: "roster" };
                        const ja = cur.get(id);
                        if (ja !== undefined) e.joinedAt = ja;
                        chunk.push(e);
                    }
                    const r = await this.send<{ updated: number; failed?: Array<{ chatId: string; error: string }>; major?: unknown }>(
                        "PUT",
                        "/presence/batch",
                        { chats: chunk },
                        true,
                    );
                    this.noteMajor(r.major);
                    const bad = new Set<string>();
                    if (Array.isArray(r.failed)) for (const f of r.failed) (bad.add(String(f.chatId)), failed.push(f));
                    for (const e of chunk) if (!bad.has(String(e.chatId))) (this.rosterAddId(String(e.chatId)), added++);
                }
                for (let i = 0; i < removes.length; i += MAJOR_BATCH) {
                    if (i > 0 && i % SYNC_CHUNK === 0) await sleep(SYNC_PAUSE_MS);
                    const part = removes.slice(i, i + MAJOR_BATCH);
                    const r = await this.send<{ major?: unknown }>("DELETE", DEL_PRESENCE + encodeURIComponent(part.join(",")), undefined, true);
                    this.noteMajor(r.major);
                    for (const id of part) this.rosterDelId(id);
                }
            } finally {
                this.rosterSave();
            }
            if (failed.length)
                throw new UbnError(
                    422,
                    failed[0]!.error,
                    `${failed.length} of ${adds.length} chats were not accepted: ` + JSON.stringify(failed.slice(0, 5)),
                );
            await this.verify(); // confirm the lease and the digest; repairs only the buckets that differ
            const m = this.major as MajorInfo | null;
            return { count: m?.count ?? cur.size, sequence: m?.sequence ?? 0, level: m?.level ?? 0, added, removed: removes.length };
        });
    }

    /** How many entries are waiting for delivery. */
    get pending() {
        return this.store ? (this.queued = Object.keys(this.store.data.outbox).length) : 0;
    }

    /** Try to deliver the queue now. Returns how many are left. */
    drainQueue(): Promise<number> {
        return this.drain(false);
    }
    private async drain(last: boolean): Promise<number> {
        const store = this.store;
        if (!store) return 0;
        if (this.draining) return this.queued;
        this.draining = true;
        try {
            if (!store.up) await store.ready();
            const box = store.data.outbox;
            const keys = Object.keys(box);
            // oldest to newest: after reading from the database keys come in alphabetical order, not by time
            for (let i = 1; i < keys.length; i++) {
                if (queuedAt(box[keys[i]!]) >= queuedAt(box[keys[i - 1]!])) continue;
                keys.sort((a, b) => queuedAt(box[a]) - queuedAt(box[b]));
                break;
            }
            for (let i = 0; i < keys.length; i++) {
                const key = keys[i]!;
                const job = box[key];
                if (job === undefined) continue; // already delivered directly or the queue was cleared
                if (this.flying.has(key)) continue; // a fresher write is in flight: if it lands it removes this one, if not it replaces it
                if (job && typeof job.method === "string" && typeof job.path === "string") {
                    try {
                        await this.send(job.method, job.path, job.body, true, last ? NO_RETRY : undefined);
                    } catch (e) {
                        // server is down, asks to wait (429) or rejects the key: keep the entry and try later
                        if (
                            e instanceof UbnError &&
                            (e.code === "offline" ||
                                e.status === 429 ||
                                e.status === 401 ||
                                e.code === "missing_api_key")
                        )
                            break;
                        // a retry won't fix another server error (400/403/...): drop the entry
                    }
                }
                if (box[key] === job) {
                    delete box[key];
                    this.queued--;
                    store.mark("outbox", key);
                }
            }
        } finally {
            this.draining = false;
        }
        return this.pending;
    }

    /** Clear the queue, cache and saved state (the file too). */
    async reset() {
        this.memCache.clear();
        await this.store?.reset();
        this.rosterReset([]);
        this.rosterOn = false;
        this.queued = 0;
    }

    /** Stop background timers and save state. */
    async close() {
        if (this.queueTimer) clearInterval(this.queueTimer);
        this.queueTimer = null;
        this.stopHeartbeat();
        const store = this.store;
        if (!store) return;
        await store.save(); // state goes to disk first: the last delivery attempt can run as long as the timeout
        if (this.pending) await this.drain(true).catch(noop);
        await store.close();
    }

    /** Queue a write. A newer one replaces an older one with the same key. */
    private enqueue(key: string, method: string, path: string, body: unknown, sentAt: number) {
        const store = this.store!;
        const box = store.data.outbox;
        const old = box[key];
        if (old === undefined) this.queued++;
        else if (old.at >= sentAt + 1) return; // the queue already has a write sent later than this one (this one just took longer to fail)
        // at is when the request started sending. The fractional part separates writes within one millisecond.
        // It restores delivery order after a restart.
        this.tie = (this.tie + 1) % 1000;
        box[key] = { method, path, body, at: sentAt + this.tie / 1000 };
        store.mark("outbox", key);
    }
    /** A write went through directly, so an older write with the same key in the queue is no longer needed (it would overwrite the new one). */
    private supersede(key: string, sentAt: number) {
        const store = this.store!;
        const job = store.data.outbox[key];
        if (!job || job.at > sentAt) return;
        delete store.data.outbox[key];
        this.queued--;
        store.mark("outbox", key);
    }

    private fly(key: string, d: 1 | -1) {
        const n = (this.flying.get(key) ?? 0) + d;
        if (n > 0) this.flying.set(key, n);
        else this.flying.delete(key);
    }
    /** Deleting presence overrides the state of these chats waiting in the queue (it would put the entry back on the server). */
    private dropPresence(path: string, sentAt: number) {
        if (!path.startsWith(DEL_PRESENCE)) return;
        let ids: string[];
        try {
            ids = decodeURIComponent(path.slice(DEL_PRESENCE.length)).split(",");
        } catch {
            return;
        }
        for (let i = 0; i < ids.length && this.queued > 0; i++) this.supersede("presence:" + ids[i], sentAt);
    }

    /**
     * API request. Returns the body without the ok field or throws UbnError.
     * When UBN is unreachable: GET returns the last known response, safe writes are queued
     * (returns { queued: true }), others throw UbnError with code "offline".
     */
    async request<T = any>(method: string, path: string, body?: unknown, auth = true): Promise<T> {
        const store = this.store;
        if (!store) return this.send<T>(method, path, body, auth);
        const get = method === "GET";
        const sentAt = get ? 0 : Date.now();
        // queue not empty: mark the key so delivery doesn't send an older write after this one
        const fly = !get && this.queued > 0 ? queueKey(method, path, body) : null;
        if (fly !== null) this.fly(fly, 1);
        let r: T;
        try {
            r = await this.send<T>(method, path, body, auth);
        } catch (e) {
            if (fly !== null) this.fly(fly, -1);
            if (!isOffline(e)) throw e;
            if (!store.up) await store.ready();
            if (get) {
                const hit = this.memCache.get(path) ?? store.data.cache[path];
                if (hit && store.fresh(hit.at)) return hit.body as T; // an old response (e.g. an expired token) is not returned
                throw e;
            }
            const key = queueKey(method, path, body);
            if (key === null) throw e;
            if (this.queued > 0 && method === "DELETE") this.dropPresence(path, sentAt);
            this.enqueue(key, method, path, body, sentAt);
            return { queued: true } as T;
        }
        if (get) {
            if (path.startsWith("/presence/")) {
                const m = this.memCache;
                m.delete(path);
                m.set(path, { at: Date.now(), body: r });
                if (m.size > MAX_CACHE) m.delete(m.keys().next().value!);
            } else {
                store.data.cache[path] = { at: Date.now(), body: r };
                store.mark("cache", path, 15_000); // the cache is not urgent
            }
        } else {
            if (fly !== null) this.fly(fly, -1);
            if (!store.up) await store.ready();
            if (this.queued > 0) {
                const key = fly !== null ? fly : queueKey(method, path, body);
                if (key !== null) this.supersede(key, sentAt);
                if (method === "DELETE") this.dropPresence(path, sentAt);
                if (this.queued > 0 && !this.draining) void this.drainQueue(); // server is back, catch up on the queue
            }
        }
        return r;
    }

    private async send<T>(method: string, path: string, body: unknown, auth: boolean, opt?: SendOpt): Promise<T> {
        // long polling: its own timeout and no retries. POST is safe to retry: the same Idempotency-Key
        // on every attempt, and a server that already ran the request returns the stored response instead of a duplicate.
        let maxRetries = opt !== undefined && opt.noRetry ? 0 : this.maxRetries;
        if (opt !== undefined && opt.retries !== undefined && opt.retries < maxRetries) maxRetries = opt.retries;
        const idem = method === "POST" ? idemKey() : undefined;
        const timeoutMs = opt !== undefined && opt.timeoutMs !== undefined ? opt.timeoutMs : this.timeoutMs;
        const ext = opt !== undefined ? opt.signal : undefined;
        const bucket = method === "GET" ? this.read : this.write;
        const hasBody = body !== undefined;
        const payload = hasBody ? JSON.stringify(body) : undefined; // once for all attempts
        for (let attempt = 0; ; attempt++) {
            await bucket.take();
            const hi = (auth ? 2 : 0) + (hasBody ? 1 : 0);
            let headers = this.hdr[hi];
            if (headers === undefined) {
                if (auth && !this.apiKey) throw new UbnError(0, "missing_api_key", "UbnClient створено без apiKey");
                headers = {};
                if (hasBody) headers["Content-Type"] = "application/json";
                if (auth) headers.Authorization = `Bearer ${this.apiKey}`;
                this.hdr[hi] = headers;
            }
            if (idem !== undefined) headers = { ...headers, "Idempotency-Key": idem };
            if (opt !== undefined && opt.headers !== undefined) headers = { ...headers, ...opt.headers };
            const ctrl = new AbortController();
            const abort = () => ctrl.abort();
            const t = setTimeout(abort, timeoutMs);
            if (ext !== undefined) {
                if (ext.aborted) abort();
                else ext.addEventListener("abort", abort, { once: true });
            }
            let res: Response | null = null;
            let json: any;
            let fail: string | null = null; // why we think UBN is unreachable
            let status = 0;
            try {
                res = await fetch(this.baseUrl + path, { method, headers, body: payload, signal: ctrl.signal });
                if (res.status === 304) {
                    res.body?.cancel().catch(noop);
                    return { notModified: true } as T;
                }
                // the body is read under the same timeout: a server that sent headers and hung doesn't hold the request forever
                if (res.status < 500) json = await res.json();
                else fail = `HTTP ${(status = res.status)}`;
            } catch (e) {
                if (res !== null && e instanceof SyntaxError)
                    json = undefined; // response is not JSON
                else fail = e instanceof Error ? e.message : "network error";
            } finally {
                clearTimeout(t);
                if (ext !== undefined) ext.removeEventListener("abort", abort);
            }
            const isObj = json !== null && typeof json === "object" && !Array.isArray(json);
            // a 2xx without a JSON object came from something other than UBN (proxy page, provider stub), so it doesn't count as success
            if (fail === null && !isObj && res!.ok) fail = `не-JSON відповідь (HTTP ${(status = res!.status)})`;
            // network error, timeout or 5xx: short pause and retry, then "offline"
            if (fail !== null) {
                if (status >= 500) res!.body?.cancel().catch(noop); // release the connection
                if (attempt < maxRetries) {
                    await sleep(Math.min(500 * 2 ** attempt, 30_000));
                    continue;
                }
                throw new UbnError(status, "offline", `UBN недоступний: ${fail}`);
            }
            if (!isObj) json = {};
            if (res!.ok && json.ok !== false) {
                const { ok: _ok, ...rest } = json;
                return rest as T;
            }
            const code = typeof json.error === "string" ? json.error : `http_${res!.status}`;
            if (res!.status === 429 && code === "rate_limited" && attempt < maxRetries) {
                const ra = json.details?.retryAfterSec;
                let sec = ra == null ? 1 : Number(ra);
                if (!(sec >= 0))
                    sec = 1; // NaN or a negative value would break the bucket
                else if (sec > MAX_RETRY_AFTER_SEC) sec = MAX_RETRY_AFTER_SEC;
                bucket.pause(sec * 1000);
                await sleep(sec * 1000);
                continue;
            }
            // the previous attempt is still running on the server (its response was lost): wait and ask again
            if (res!.status === 409 && code === "idempotency_in_progress" && attempt < maxRetries) {
                await sleep(Math.min(500 * 2 ** attempt, 30_000));
                continue;
            }
            throw new UbnError(
                res!.status,
                code,
                typeof json.message === "string" ? json.message : res!.statusText,
                json.details,
            );
        }
    }

    // ── Agents ─────────────────────────────────────────────
    /** Register a new agent. Save the apiKey from the response: it won't be shown again. */
    register(body: {
        name: string;
        defaultLevel?: Level;
        level?: 0 | 1;
        agentUsername?: string;
        ownerTelegramId?: number;
        bio?: string;
        tags?: string[];
        features?: string[];
    }) {
        return this.request<{ agentId: string; publicId: string; apiKey: string; level: number; message: string }>(
            "POST",
            "/agents/register",
            body,
            false,
        );
    }
    updateMe(body: {
        bio?: string;
        tags?: string[];
        capabilities?: string[];
        features?: string[];
        /** true: show the bot by name in public statistics */ public?: boolean;
        /** Event types (exact, or a prefix ending with ".", up to 20) that any agent may subscribe to without a grant. Also returned by agent(), discover() and schemas(). */
        openEvents?: string[];
    }) {
        return this.request("PATCH", "/agents/me", body);
    }
    setLevel(level: 0 | 1) {
        return this.request("PUT", "/agents/level", { level });
    }
    rotateKey() {
        return this.request<{ apiKey: string }>("POST", "/agents/rotate-key").then((r) => {
            this.apiKey = r.apiKey;
            this.hdr = []; // headers with the old key are no longer valid
            return r;
        });
    }
    discover(q: { tag?: string; q?: string; capability?: string; feature?: string; features?: string[] } = {}) {
        const p = new URLSearchParams();
        for (const k in q) {
            const v = (q as Record<string, unknown>)[k];
            if (v != null) p.set(k, Array.isArray(v) ? v.join(",") : String(v));
        }
        const qs = p.toString();
        return this.request<{ agents: any[] }>("GET", "/agents/discover" + (qs ? "?" + qs : ""), undefined, false).then(
            (r) => r.agents,
        );
    }
    agent(publicId: string) {
        return this.request<{ agent: any }>("GET", `/agents/${encodeURIComponent(publicId)}`, undefined, false).then(
            (r) => r.agent,
        );
    }

    // ── Presence ───────────────────────────────────────────
    /** Up to 50 entries per call. Longer lists are split into chunks by the client. */
    async putPresence(entries: PresenceEntry[]) {
        let updated = 0;
        let queued = 0;
        const failed: Array<{ chatId: string; error: string }> = [];
        const store = this.store;
        let down = false; // server didn't answer: skip the remaining chunks (each attempt would wait on the limit) and queue them right away
        for (let i = 0; i < entries.length; i += 50) {
            const chunk = i === 0 && entries.length <= 50 ? entries : entries.slice(i, i + 50);
            const sentAt = Date.now();
            // queue not empty: delivery must not send an older state of these chats after the fresh one
            const fly = !down && this.queued > 0;
            if (fly)
                for (let j = 0; j < chunk.length; j++) this.fly(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, 1);
            let r: { updated: number; failed?: typeof failed; major?: unknown } | null = null;
            if (!down) {
                try {
                    r = await this.send<{ updated: number; failed?: typeof failed; major?: unknown }>(
                        "PUT",
                        "/presence/batch",
                        { chats: chunk },
                        true,
                    );
                } catch (e) {
                    if (fly)
                        for (let j = 0; j < chunk.length; j++)
                            this.fly(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, -1);
                    if (!store || !isOffline(e)) throw e;
                    down = true;
                }
            }
            if (r === null) {
                // queue each entry separately: a newer chat state replaces an older one in the queue
                if (!store!.up) await store!.ready();
                for (let j = 0; j < chunk.length; j++) {
                    const c = chunk[j]!;
                    this.enqueue(`presence:${c.chatId ?? c.topic}`, "PUT", "/presence/batch", { chats: [c] }, sentAt);
                }
                queued += chunk.length;
                continue;
            }
            if (fly)
                for (let j = 0; j < chunk.length; j++) this.fly(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, -1);
            updated += r.updated;
            this.noteMajor(r.major);
            this.rosterLive(chunk, r.failed);
            if (Array.isArray(r.failed)) for (let j = 0; j < r.failed.length; j++) failed.push(r.failed[j]!);
            if (store) {
                if (!store.up) await store.ready();
                if (this.queued > 0) {
                    // fresh chat state went through: the older one in the queue is no longer needed
                    for (let j = 0; j < chunk.length && this.queued > 0; j++)
                        this.supersede(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, sentAt);
                    if (this.queued > 0 && !this.draining) void this.drainQueue();
                }
            }
        }
        return { updated, failed, queued };
    }
    /** Remove own entries (the bot left a chat etc.). */
    async deletePresence(chatIds: string[]) {
        const r = await this.request<{ removed: number; major?: unknown }>(
            "DELETE",
            "/presence/batch?chatIds=" + encodeURIComponent(chatIds.join(",")),
        );
        if (!(r as any).queued) this.noteMajor(r.major);
        if (this.rosterOn && !(r as any).queued) {
            for (let i = 0; i < chatIds.length; i++) this.rosterDelId(chatIds[i]!);
            this.rosterSave();
        }
        return r;
    }
    /** Public network statistics (agents and channels that agreed to be shown). */
    stats() {
        return this.request<{ totals: any; agents: any[]; channels: any[] }>("GET", "/stats", undefined, false);
    }
    getPresence(chatIds: string[]) {
        return this.request<PresenceRead>("GET", "/presence/batch?chatIds=" + encodeURIComponent(chatIds.join(",")));
    }

    // ── Grants ─────────────────────────────────────────────
    grant(granteePublicId: string, level: Level) {
        return this.request("POST", "/grants", { granteePublicId, level });
    }
    revokeGrant(granteePublicId: string) {
        return this.request("DELETE", `/grants/${encodeURIComponent(granteePublicId)}`);
    }
    grants() {
        return this.request<{ grants: any[] }>("GET", "/grants").then((r) => r.grants);
    }

    // ── Schemas ──────────────────────────────────────────────
    putSchema(capability: string, schemaVersion: string, schema: Record<string, SchemaField>) {
        return this.request("PUT", "/schemas", { capability, schemaVersion, schema });
    }
    schemas(publicId: string) {
        return this.request<{ schemas: any[] }>(
            "GET",
            `/schemas/${encodeURIComponent(publicId)}`,
            undefined,
            false,
        ).then((r) => r.schemas);
    }
    schema(publicId: string, capability: string) {
        return this.request<{ schema: any }>(
            "GET",
            `/schemas/${encodeURIComponent(publicId)}/${encodeURIComponent(capability)}`,
            undefined,
            false,
        ).then((r) => r.schema);
    }

    // ── Storage ────────────────────────────────────────────
    /** A Storage value is a string. For objects there are setJson/getJson. */
    setKey(key: string, value: string, visibility: "private" | "public" | "grants" = "private") {
        return this.request("PUT", `/storage/${encodeURIComponent(key)}`, { value, visibility });
    }
    getKey(key: string) {
        return this.request<{ value: string }>("GET", `/storage/${encodeURIComponent(key)}`).then((r) => r.value);
    }
    setJson(key: string, value: unknown, visibility: "private" | "public" | "grants" = "private") {
        return this.setKey(key, JSON.stringify(value), visibility);
    }
    async getJson<T = unknown>(key: string): Promise<T> {
        return JSON.parse(await this.getKey(key)) as T;
    }
    deleteKey(key: string) {
        return this.request("DELETE", `/storage/${encodeURIComponent(key)}`);
    }
    listKeys() {
        return this.request("GET", "/storage");
    }
    /** Key of the trusted level (visibility "grants"): needs a level 3 grant from the owner. */
    getSharedKey(publicId: string, key: string) {
        return this.request<{ value: string }>(
            "GET",
            `/storage/shared/${encodeURIComponent(publicId)}/${encodeURIComponent(key)}`,
        ).then((r) => r.value);
    }
    getPublicKey(publicId: string, key: string) {
        return this.request<{ value: string }>(
            "GET",
            `/storage/public/${encodeURIComponent(publicId)}/${encodeURIComponent(key)}`,
            undefined,
            false,
        ).then((r) => r.value);
    }

    // ── Large sets of strings (anti-spam bases etc.) ─────────
    /**
     * Put any number of strings in one call. The SDK splits them into keys of up to ~60 KB
     * (base, base.2, base.3…), removes extra old chunks and, if topic is given, announces
     * all keys in the branch (data.keys). Put newer strings at the end of the array: if the quota runs out,
     * the server rejects the last chunks while the first ones are already stored.
     */
    async putRows(
        base: string,
        rows: unknown[],
        opts: {
            visibility?: "private" | "public" | "grants";
            topic?: string;
            version?: number;
            maxBytes?: number;
            capability?: string;
            ttlSec?: number;
            data?: Record<string, unknown>;
        } = {},
    ): Promise<{ keys: string[]; count: number }> {
        const maxBytes = Math.min(opts.maxBytes ?? 60_000, 63_000);
        const v = opts.version ?? 2;
        const updated = Math.floor(Date.now() / 1000);
        // build the chunk as a string right away: each row is serialized once, for both the size and the write
        const open = `{"v":${JSON.stringify(v)},"updated":${updated},"items":[`;
        const head = utf8Len(open) + 2;
        const parts: string[] = [];
        let cur = "";
        let size = head;
        for (let i = 0; i < rows.length; i++) {
            const s = JSON.stringify(rows[i]) ?? "null";
            const b = utf8Len(s) + 1;
            if (b + head > maxBytes) continue; // one row is bigger than a key: skip it
            if (size + b > maxBytes && cur !== "") {
                parts.push(cur);
                cur = "";
                size = head;
            }
            cur = cur === "" ? s : cur + "," + s;
            size += b;
        }
        if (cur !== "" || !parts.length) parts.push(cur);
        const keys: string[] = [];
        for (let i = 0; i < parts.length; i++) keys.push(i ? `${base}.${i + 1}` : base);
        const vis = opts.visibility ?? "public";
        for (let i = 0; i < parts.length; i++) await this.setKey(keys[i]!, open + parts[i] + "]}", vis);
        // old chunks that no longer exist
        const esc = base.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
        const re = new RegExp(`^${esc}\\.(\\d+)$`);
        try {
            const own = await this.request<{ entries: Array<{ key: string }> }>("GET", "/storage");
            const list = Array.isArray(own.entries) ? own.entries : [];
            for (let i = 0; i < list.length; i++) {
                const m = re.exec(list[i]!.key);
                if (m && Number(m[1]) > parts.length) await this.deleteKey(list[i]!.key).catch(noop);
            }
        } catch {
            /* not critical */
        }
        if (opts.topic) {
            const data: Record<string, unknown> = {
                activity: Math.min(100, rows.length),
                keys,
                count: rows.length,
                updated,
            };
            if (opts.data) Object.assign(data, opts.data);
            await this.putPresence([
                { topic: opts.topic, level: 1, capability: opts.capability, ttlSec: opts.ttlSec ?? 93_600, data },
            ]);
        }
        return { keys, count: rows.length };
    }

    /** Read all chunks of one publisher (public ones, or trusted ones with visibility "grants"). */
    async getRows<T = unknown>(publicId: string, keys: string[], shared = false): Promise<T[]> {
        // fetch chunks together (the bucket sets the pace), assemble in key order
        const jobs: Array<Promise<string>> = [];
        for (let i = 0; i < keys.length; i++)
            jobs.push(shared ? this.getSharedKey(publicId, keys[i]!) : this.getPublicKey(publicId, keys[i]!));
        const raws = await Promise.all(jobs);
        const out: T[] = [];
        for (let i = 0; i < raws.length; i++) {
            const items = (JSON.parse(raws[i]!) as { items?: T[] } | null)?.items;
            if (Array.isArray(items)) for (let j = 0; j < items.length; j++) out.push(items[j]!);
        }
        return out;
    }

    /**
     * All publishers of a branch and their rows. First announce yourself in this branch (putPresence or putRows with topic)
     * and wait a minute: only its participants can read a branch. Publishers without your grant (for "grants") are skipped.
     */
    async readTopicRows<T = unknown>(
        topic: string,
        opts: { shared?: boolean } = {},
    ): Promise<Array<{ publisher: string; rows: T[] }>> {
        const r = await this.getPresence([topic]);
        const recs: unknown = (r as PresenceRead).chats?.[topic];
        const out: Array<{ publisher: string; rows: T[] }> = [];
        if (!Array.isArray(recs)) return out;
        const jobs: Array<Promise<{ publisher: string; rows: T[] } | null>> = [];
        for (let i = 0; i < recs.length; i++) {
            const rec = recs[i];
            const publisher = String(rec?.agentPublicId ?? "");
            const src: unknown[] = Array.isArray(rec?.data?.keys) ? rec.data.keys : [rec?.data?.key];
            const keys: string[] = [];
            for (let j = 0; j < src.length; j++) if (typeof src[j] === "string") keys.push(src[j] as string);
            if (!publisher || !keys.length) continue;
            // read publishers together, skip those with no grant or no key
            jobs.push(
                this.getRows<T>(publisher, keys, opts.shared).then(
                    (rows) => ({ publisher, rows }),
                    () => null,
                ),
            );
        }
        const got = await Promise.all(jobs);
        for (let i = 0; i < got.length; i++) if (got[i]) out.push(got[i]!);
        return out;
    }

    /**
     * All publishers of a topic with their rows, read efficiently: one request per publisher.
     * Publishers are found through presence (data.key or data.keys, as putRows announces them), then all chunks
     * (base, base.2, base.3…) come in one prefix read. The SDK remembers the ETag and the newest chunk time per
     * publisher: an unchanged base costs one cheap 304, a changed one returns only the changed chunks.
     * An older UBN without prefix reads: with prefixFallback (default true) chunks are read one by one, as getRows does.
     * Publishers without your grant (for "grants") are skipped. Result: one item per publisher and base.
     */
    async readTopic<T = unknown>(
        topic: string,
        opts: { shared?: boolean; prefixFallback?: boolean } = {},
    ): Promise<Array<{ publisher: string; key: string; rows: T[]; updated: number }>> {
        const shared = opts.shared === true;
        const fallback = opts.prefixFallback !== false;
        const r = await this.getPresence([topic]);
        const recs: unknown = (r as PresenceRead).chats?.[topic];
        const out: Array<{ publisher: string; key: string; rows: T[]; updated: number }> = [];
        if (!Array.isArray(recs)) return out;
        const jobs: Array<Promise<{ publisher: string; key: string; rows: T[]; updated: number } | null>> = [];
        for (let i = 0; i < recs.length; i++) {
            const rec = recs[i];
            const publisher = String(rec?.agentPublicId ?? "");
            const d = rec?.data;
            const src: unknown[] = Array.isArray(d?.keys) ? d.keys : [d?.key];
            // the announcement is written by a foreign agent: the list is capped
            const keys: string[] = [];
            for (let j = 0; j < src.length && j < MAX_TOPIC_KEYS; j++) if (typeof src[j] === "string") keys.push(src[j] as string);
            if (!publisher || !keys.length) continue;
            const announced = Number(d?.updated);
            jobs.push(
                this.readChunks<T>(publisher, keys, shared, fallback).then(
                    (g) => ({ publisher, key: keys[0]!, rows: g.rows, updated: Number.isFinite(announced) && announced > 0 ? announced : g.updated }),
                    (e) => {
                        if (!fallback && e instanceof UbnError && e.code === "not_found") throw e; // old server and no fallback
                        return null;
                    },
                ),
            );
        }
        const got = await Promise.all(jobs);
        for (let i = 0; i < got.length; i++) if (got[i]) out.push(got[i]!);
        return out;
    }

    private topicCache = new Map<
        string,
        { etag: string; since: number; chunks: Map<string, { rows: unknown[]; updatedAt: number; updated: number }> }
    >();
    private noPrefix = false;

    private async readChunks<T>(publisher: string, keys: string[], shared: boolean, fallback: boolean): Promise<{ rows: T[]; updated: number }> {
        const base = keys[0]!;
        if (this.noPrefix) {
            if (!fallback) throw new UbnError(404, "not_found", "UBN has no prefix reads");
            return this.chunksByKeys<T>(publisher, keys, shared);
        }
        const ck = `${shared ? "s" : "p"}|${publisher}|${base}`;
        const c = this.topicCache.get(ck);
        const root = `/storage/${shared ? "shared" : "public"}/${encodeURIComponent(publisher)}?prefix=${encodeURIComponent(base)}`;
        const fresh = new Map<string, { rows: unknown[]; updatedAt: number; updated: number }>();
        let allKeys: string[] | null = null;
        let etag = "";
        let cursor = "";
        for (let page = 0; page < 1000; page++) {
            const path = root + "&limit=50" + (c && c.since ? `&since=${c.since}` : "") + (cursor ? `&cursor=${encodeURIComponent(cursor)}` : "");
            let res: any;
            try {
                res = await this.send<any>("GET", path, undefined, shared, {
                    headers: c && !cursor ? { "If-None-Match": c.etag } : undefined,
                });
            } catch (e) {
                if (e instanceof UbnError && e.status === 404 && e.code === "not_found") {
                    this.noPrefix = true; // older UBN: the route does not exist
                    if (!fallback) throw e;
                    return this.chunksByKeys<T>(publisher, keys, shared);
                }
                throw e;
            }
            if (res.notModified && c) return this.mergeChunks<T>(c.chunks);
            if (page === 0) etag = String(res.etag ?? "");
            if (Array.isArray(res.keys)) allKeys = res.keys;
            const items: Array<{ key: string; value: string; updatedAt: number }> = Array.isArray(res.items) ? res.items : [];
            for (let i = 0; i < items.length; i++) {
                let rows: unknown[] = [];
                let updated = 0;
                try {
                    const j = JSON.parse(items[i]!.value);
                    if (Array.isArray(j?.items)) rows = j.items;
                    updated = Number(j?.updated) || 0;
                } catch {
                    /* a broken chunk gives no rows */
                }
                fresh.set(items[i]!.key, { rows, updatedAt: Number(items[i]!.updatedAt) || 0, updated });
            }
            if (!res.truncated || !res.nextCursor) break;
            cursor = String(res.nextCursor);
        }
        // merge: with since the answer has only changed chunks, unchanged ones stay from the cache
        const chunks = new Map<string, { rows: unknown[]; updatedAt: number; updated: number }>();
        if (c && allKeys) {
            for (let i = 0; i < allKeys.length; i++) {
                const k = allKeys[i]!;
                const h = fresh.get(k) ?? c.chunks.get(k);
                if (h) chunks.set(k, h);
            }
        } else for (const [k, v] of fresh) chunks.set(k, v);
        let max = 0;
        for (const v of chunks.values()) if (v.updatedAt > max) max = v.updatedAt;
        this.topicCache.set(ck, { etag, since: max > 0 ? max - 1 : 0, chunks });
        if (this.topicCache.size > 500) this.topicCache.delete(this.topicCache.keys().next().value!);
        return this.mergeChunks<T>(chunks);
    }

    private mergeChunks<T>(chunks: Map<string, { rows: unknown[]; updated: number }>): { rows: T[]; updated: number } {
        // chunk order: base, base.2, base.3… (numeric, not alphabetical: base.10 goes after base.9)
        const ord = (k: string) => {
            const m = /\.(\d+)$/.exec(k);
            return m ? Number(m[1]) : 0;
        };
        const ks = [...chunks.keys()].sort((a, b) => ord(a) - ord(b));
        const rows: T[] = [];
        let updated = 0;
        for (let i = 0; i < ks.length; i++) {
            const ch = chunks.get(ks[i]!)!;
            for (let j = 0; j < ch.rows.length; j++) rows.push(ch.rows[j] as T);
            if (ch.updated > updated) updated = ch.updated;
        }
        return { rows, updated };
    }

    private async chunksByKeys<T>(publisher: string, keys: string[], shared: boolean): Promise<{ rows: T[]; updated: number }> {
        const raws = await Promise.all(keys.map((k) => (shared ? this.getSharedKey(publisher, k) : this.getPublicKey(publisher, k))));
        const rows: T[] = [];
        let updated = 0;
        for (let i = 0; i < raws.length; i++) {
            try {
                const j = JSON.parse(raws[i]!);
                if (Array.isArray(j?.items)) for (let x = 0; x < j.items.length; x++) rows.push(j.items[x]);
                if (Number(j?.updated) > updated) updated = Number(j.updated);
            } catch {
                /* skip a broken chunk */
            }
        }
        return { rows, updated };
    }

    // ── Events and requests between agents ────────────────────────
    /** Send an event to an agent (needs its grant to you, or it is your parent/child agent). */
    sendEvent(
        to: string,
        type: string,
        payload: Record<string, unknown> = {},
        opts: { tag?: string; ttlSec?: number } = {},
    ) {
        return this.request<{ seq: number }>("POST", "/events", {
            to,
            type,
            payload,
            tag: opts.tag,
            ttlSec: opts.ttlSec,
        });
    }
    // ── Subscriptions: publish once, UBN delivers to all subscribers ──
    /** Publish an event to subscribers. chatId is for "my chats only" subscriptions. Default TTL is 30 min. */
    publish(
        type: string,
        payload: Record<string, unknown> = {},
        opts: { chatId?: string | number; tag?: string; ttlSec?: number } = {},
    ) {
        return this.request<{ delivered: number; skipped: number }>("POST", "/publish", {
            type,
            payload,
            chatId: opts.chatId,
            tag: opts.tag,
            ttlSec: opts.ttlSec,
        });
    }
    /** Subscribe to an agent's events (it must issue you a grant). prefix "game." limits events to game.*, chatsOnly limits them to chats where you are present. */
    subscribe(publisher: string, opts: { prefix?: string; chatsOnly?: boolean } = {}) {
        return this.request<{ publisher: string; prefix: string; chatsOnly: boolean }>("POST", "/subscriptions", {
            publisher,
            prefix: opts.prefix,
            chatsOnly: opts.chatsOnly,
        });
    }
    /** Unsubscribe. Without prefix, from all of the agent's events. */
    unsubscribe(publisher: string, prefix?: string) {
        return this.request<{ removed: number }>(
            "DELETE",
            `/subscriptions?publisher=${encodeURIComponent(publisher)}${prefix !== undefined ? `&prefix=${encodeURIComponent(prefix)}` : ""}`,
        );
    }
    /** My subscriptions and how many agents are subscribed to me. */
    subscriptions() {
        return this.request<{
            subscriptions: Array<{ publisher: string; prefix: string; chatsOnly: boolean; at: number }>;
            subscribers: number;
        }>("GET", "/subscriptions");
    }
    /** Last N events with the given tag (e.g. a conversation with one client), oldest to newest. */
    history(tag: string, last = 50, type?: string) {
        return this.request<{ items: InboxItem[] }>(
            "GET",
            `/inbox?tag=${encodeURIComponent(tag)}&last=${encodeURIComponent(last)}${type ? `&type=${encodeURIComponent(type)}` : ""}`,
        );
    }
    /** Inbox entries after seq=after. waitSec up to 25 is long polling, like getUpdates in Telegram. */
    inbox(after = 0, waitSec = 0, limit = 50) {
        return this.send<{ items: InboxItem[]; next: number }>(
            "GET",
            `/inbox?after=${encodeURIComponent(after)}&wait=${encodeURIComponent(waitSec)}&limit=${encodeURIComponent(limit)}`,
            undefined,
            true,
            waitSec > 0 ? { timeoutMs: (waitSec + 10) * 1000, noRetry: true } : undefined,
        );
    }
    /** Request to an agent. waitSec > 0 waits for the reply in the same call (up to 25 s). */
    call(to: string, method: string, params: Record<string, unknown> = {}, waitSec = 20) {
        return this.send<{ id: number; done: boolean; reply?: any }>(
            "POST",
            "/requests",
            { to, method, params, wait: waitSec },
            true,
            { timeoutMs: (waitSec + 10) * 1000, retries: 1 },
        ); // one retry, otherwise the call could take (waitSec+10)×(1+maxRetries)
    }
    callResult(id: number) {
        return this.request<{ id: number; done: boolean; reply?: any }>("GET", `/requests/${encodeURIComponent(id)}`);
    }
    /** Reply to a request from the inbox (the request's seq). */
    reply(requestSeq: number, result: Record<string, unknown> = {}) {
        return this.request<{ seq: number }>("POST", `/requests/${encodeURIComponent(requestSeq)}/reply`, { result });
    }
    /**
     * Listen to the inbox in the background. handler is called for each event or request in turn. It remembers the position itself
     * (also across restarts unless persist is disabled). Returns a stop function.
     */
    listen(handler: (item: InboxItem) => unknown | Promise<unknown>): () => void {
        let stop = false;
        let wake: (() => void) | null = null;
        let timer: ReturnType<typeof setTimeout> | undefined;
        const ctrl = new AbortController();
        const opt: SendOpt = { timeoutMs: 35_000, noRetry: true, signal: ctrl.signal };
        const pause = (r: () => void) => {
            wake = r;
            timer = setTimeout(r, 5000);
        };
        void (async () => {
            const store = this.store;
            if (store) await store.ready();
            let after = Number(store?.data.extra["inbox:after"]) || 0; // junk in the file must not make polling loop
            while (!stop) {
                try {
                    const r = await this.send<{ items: InboxItem[]; next: number }>(
                        "GET",
                        `/inbox?after=${after}&wait=25&limit=50`,
                        undefined,
                        true,
                        opt,
                    );
                    const items = r.items;
                    let moved = false;
                    for (let i = 0; i < items.length && !stop; i++) {
                        const it = items[i]!;
                        try {
                            await handler(it);
                        } catch (e) {
                            console.warn("[ubn] inbox handler:", e instanceof Error ? e.message : e);
                        }
                        after = it.seq;
                        moved = true;
                    }
                    if (moved && store) {
                        store.data.extra["inbox:after"] = after;
                        store.mark("extra", "inbox:after");
                    }
                } catch {
                    if (!stop) await new Promise<void>(pause);
                }
            }
        })();
        // stop aborts both a request hanging on the server and the pause after an error, so the process doesn't wait up to 35 s
        return () => {
            stop = true;
            ctrl.abort();
            if (wake) {
                clearTimeout(timer);
                wake();
            }
        };
    }

    // ── Child agents (system agents only) ──────────────
    createChild(body: {
        name: string;
        agentUsername?: string;
        ownerTelegramId?: string;
        bio?: string;
        tags?: string[];
    }) {
        return this.request<{ publicId: string; apiKey: string }>("POST", "/agents/children", body);
    }
    children() {
        return this.request<{ max: number; children: any[] }>("GET", "/agents/children");
    }
    childUsage(publicId: string, days = 30) {
        return this.request<{ total: any; byDay: any[] }>(
            "GET",
            `/agents/children/${encodeURIComponent(publicId)}/usage?days=${encodeURIComponent(days)}`,
        );
    }
    setChildStatus(publicId: string, status: "active" | "suspended", reason?: string) {
        return this.request(
            "POST",
            `/agents/children/${encodeURIComponent(publicId)}/status`,
            reason ? { status, reason } : { status },
        );
    }
    setChildLimits(publicId: string, limits: { throttleMultiplier?: number; storageQuotaBytes?: number }) {
        return this.request("POST", `/agents/children/${encodeURIComponent(publicId)}/limits`, limits);
    }

    // ── Webhooks ───────────────────────────────────────────
    addWebhook(url: string, events: Array<"grant_received" | "grant_revoked" | "agent_verified" | "inbox">) {
        return this.request<{ webhookId: string; secret: string }>("POST", "/webhooks", { url, events });
    }
    webhooks() {
        return this.request<{ webhooks: any[] }>("GET", "/webhooks").then((r) => r.webhooks);
    }
    deleteWebhook(id: string) {
        return this.request("DELETE", `/webhooks/${encodeURIComponent(id)}`);
    }
}

const HMAC = { name: "HMAC", hash: "SHA-256" };
/** HMAC keys by secret: import is more expensive than the check itself. */
const hookKeys = new Map<string, Promise<CryptoKey>>();
function hookKey(secret: string) {
    let k = hookKeys.get(secret);
    if (k === undefined) {
        k = crypto.subtle.importKey("raw", enc.encode(secret), HMAC, false, ["verify"]);
        if (hookKeys.size >= 8) hookKeys.clear();
        hookKeys.set(secret, k);
        k.catch(() => hookKeys.delete(secret)); // a failed import is not cached
    }
    return k;
}
/** hex digit → 0…15, anything else → -1 */
function hexVal(code: number) {
    if (code >= 48 && code <= 57) return code - 48; // 0-9
    const lower = code | 32;
    if (lower >= 97 && lower <= 102) return lower - 87; // a-f, A-F
    return -1;
}

/** Check a webhook signature (X-UBN-Signature, HMAC-SHA256 of the raw body). */
export async function verifyWebhook(rawBody: string, signature: string | null | undefined, secret: string) {
    if (!signature || signature.length !== 64) return false;
    const sig = new Uint8Array(32);
    for (let i = 0; i < 32; i++) {
        const hi = hexVal(signature.charCodeAt(2 * i)),
            lo = hexVal(signature.charCodeAt(2 * i + 1));
        if (hi < 0 || lo < 0) return false;
        sig[i] = (hi << 4) | lo;
    }
    // WebCrypto compares in constant time itself
    return crypto.subtle.verify("HMAC", await hookKey(secret), sig, enc.encode(rawBody));
}
