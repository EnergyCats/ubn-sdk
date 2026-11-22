// UbnClient — тонкий клієнт до UBN API без залежностей (fetch є в Bun, Node 18+, Deno).
// Сам тримає ліміти (token bucket окремо на читання й запис) і сам чекає та повторює запит на 429.

export type Level = 1 | 2 | 3;

export interface UbnClientOptions {
    apiKey?: string;
    /** За замовчуванням https://felixcard.online/net */
    baseUrl?: string;
    /** Запитів на секунду. Дефолт — трохи нижче ліміту неперевіреного агента (30/15). */
    readPerSec?: number;
    writePerSec?: number;
    /** Скільки разів повторити запит після 429. Дефолт 3. */
    maxRetries?: number;
    timeoutMs?: number;
    /**
     * Офлайн-режим: якщо UBN не відповідає (мережа, таймаут, 5xx), записи чекають у черзі
     * й доїжджають самі, а читання повертають останню відому відповідь.
     * Рядок — файл, де це зберігати між перезапусками (дефолт ".ubn-cache.json").
     * Якщо в рантаймі є вбудований SQLite (Bun, Node 22.13+), стан лежить поруч у "<ім'я>.sqlite" і на диск
     * пишуться лише змінені рядки; старий JSON переноситься сам. Інакше — JSON-файл, який пишеться рідко.
     * "memory" — лише в пам'яті. false — вимкнути, помилки летять одразу.
     */
    persist?: string | "memory" | false;
    /** "json" — не пробувати SQLite, одразу JSON-файл. Дефолт "auto". */
    persistBackend?: "auto" | "json";
    /** Як часто пробувати доставити чергу, секунд. Дефолт 30. */
    retryQueueEverySec?: number;
    /** Скільки секунд збережена відповідь GET годиться, коли UBN недоступний. Дефолт 86400 (доба). */
    cacheMaxAgeSec?: number;
}

/** Результат запису, який не дійшов і стоїть у черзі. */
export interface Queued {
    queued: true;
}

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

export interface PresenceEntry {
    chatId?: string;
    topic?: string;
    level: Level;
    data: Record<string, unknown>;
    capability?: string;
    /** 60…93600, дефолт сервера 420 */
    ttlSec?: number;
}

export interface PresenceRecord {
    agentPublicId: string;
    level: number;
    data: Record<string, unknown>;
    capability?: string;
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

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function isOffline(e: unknown) {
    return e instanceof UbnError && e.code === "offline";
}

const enc = new TextEncoder();
const NodeBuf = (globalThis as any).Buffer as { byteLength(s: string, enc: "utf8"): number } | undefined;
let scratch: Uint8Array | undefined;
/** Довжина рядка в байтах UTF-8. Buffer.byteLength — нативно, без алокації; інакше encodeInto у спільний буфер (3 байти на UTF-16 одиницю — гарантована межа). */
function utf8Len(s: string): number {
    if (NodeBuf) return NodeBuf.byteLength(s, "utf8");
    if (s.length > 65_536) return enc.encode(s).length; // великий рядок — не тримаємо величезний буфер
    return enc.encodeInto(s, (scratch ??= new Uint8Array(196_608))).written;
}

const DONE: Promise<void> = Promise.resolve();

class Bucket {
    private tokens: number;
    private last = Date.now();
    private queue: Array<() => void> = [];
    private head = 0; // перший, хто ще чекає (щоб не робити shift на кожен запит)
    private timer: ReturnType<typeof setTimeout> | null = null;
    private perSec: number;
    private cap: number;
    private tick = () => {
        this.timer = null;
        this.drain();
    };
    constructor(perSec: number) {
        // 0, від'ємне чи NaN зациклили б таймер; стеля нижче 1 ніколи не дала б жодного запиту
        this.perSec = perSec > 0 ? perSec : 1;
        this.cap = this.perSec > 1 ? this.perSec : 1;
        this.tokens = this.cap;
    }
    take(): Promise<void> {
        if (this.head === this.queue.length) {
            // ніхто не чекає й токен є — без обіцянки й черги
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
    /** Сервер сказав 429 — не стукаємо, доки не мине пауза. */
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

interface StoreData {
    v: 1;
    /** останні успішні GET: шлях → відповідь */
    cache: Record<string, { at: number; body: unknown }>;
    /** записи, що чекають доставки: ключ (метод+шлях) → запит; новіший замінює старіший */
    outbox: Record<string, { method: string; path: string; body: unknown; at: number }>;
    /** довільні дані плагінів (статистика чатів тощо) */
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
/** Словник без прототипу: "__proto__" чи "constructor" з диска або мережі — звичайний ключ, а не підміна прототипу. */
const dict = <T>(): Record<string, T> => Object.create(null);
/** Файли стану, відкриті в цьому процесі. */
const OPEN = new Set<string>();

/** Вбудований SQLite рантайму (bun:sqlite або node:sqlite). null — його немає, працюємо з JSON. */
async function openDb(file: string, fs: any): Promise<Db | null> {
    let db: Db | null = null;
    try {
        if (typeof (globalThis as any).Bun !== "undefined") db = new (await import(BUN_SQLITE)).Database(file) as Db;
        else db = new (await import(NODE_SQLITE)).DatabaseSync(file) as Db;
        // у кеші лежать приватні значення Storage: база лише для власника (-wal і -shm успадковують права основного файлу)
        if (fs) {
            await fs.chmod(file, 0o600).catch(noop);
            await fs.chmod(file + "-wal", 0o600).catch(noop);
            await fs.chmod(file + "-shm", 0o600).catch(noop);
        }
        db.exec("PRAGMA journal_mode=WAL");
        db.exec("PRAGMA synchronous=NORMAL");
        // другий процес на тому ж файлі: коротко чекаємо на замок, а не падаємо одразу
        db.exec("PRAGMA busy_timeout=250");
        // після великого запису WAL обрізається до 1 МБ, а не лишається роздутим
        db.exec("PRAGMA journal_size_limit=1048576");
        db.exec(
            "CREATE TABLE IF NOT EXISTS kv (part TEXT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL, PRIMARY KEY (part, k)) WITHOUT ROWID",
        );
        return db;
    } catch {
        try {
            db?.close();
        } catch {
            /* не відкрилась */
        }
        return null;
    }
}

/**
 * Сховище стану: пам'ять + диск. З SQLite пишуться лише змінені ключі (один маленький запис на ключ),
 * без нього — JSON-файл цілком, тому рідко. Записи йдуть по одному й лише після читання з диска.
 */
export class UbnStore {
    data: StoreData = { v: 1, cache: dict(), outbox: dict(), extra: dict() };
    /** true — стан у SQLite: кожен ключ окремим рядком. */
    rows = false;
    /** true — стан із диска вже прочитано (те саме, що дочекатися ready()). */
    up = false;
    private db: Db | null = null;
    private put: Stmt | null = null;
    private del: Stmt | null = null;
    private begin: Stmt | null = null;
    private commit: Stmt | null = null;
    /** змінені ключі за розділами: ключ → функція, що дає значення в момент запису (або null — узяти з data) */
    private dirty: Record<Part, Map<string, Lazy>> = { cache: new Map(), outbox: new Map(), extra: new Map() };
    /** лічильник reset(): запис, що йде шматками, бачить, що базу вже стерли */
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
    /** старий JSON уже злито в пам'ять; файл прибираємо лише після того, як дані ляжуть у SQLite */
    private migrate = false;
    private pruneAt = 0;
    private memMarks = 0;
    private fire = () => {
        this.timer = null;
        void this.save();
    };
    constructor(
        private file: string | null,
        private cacheMaxAgeMs = 86_400_000,
        private backend: "auto" | "json" = "auto",
    ) {
        if (file) {
            // два сховища на одному файлі в одному процесі затирали б одне одному чергу й кеш
            if (OPEN.has(file))
                console.warn(`[ubn] ${file} уже відкрито іншим клієнтом у цьому процесі — дайте кожному свій persist`);
            OPEN.add(file);
        }
        this.loaded = this.load().then(() => {
            this.up = true;
        });
    }
    ready() {
        return this.loaded;
    }
    /** Чи відповідь із кешу ще годиться для офлайн-читання. */
    fresh(at: number) {
        return Date.now() - at <= this.cacheMaxAgeMs;
    }
    private async load() {
        const file = this.file;
        if (!file) return;
        try {
            const isDb = /\.(sqlite|db)$/.test(file);
            this.jsonFile = isDb ? file + ".json" : file;
            this.tmp = `${this.jsonFile}.${Math.random().toString(36).slice(2, 8)}.tmp`; // свій на процес
            try {
                this.fs = await import(FS_MOD);
            } catch {
                /* файлової системи немає (браузер, edge) */
            }
            if (this.backend !== "json") await this.loadDb(isDb ? file : file.replace(/\.json$/, "") + ".sqlite");
            // JSON: основний файл без SQLite або старий стан, який один раз переносимо в SQLite
            const raw = await this.readJson();
            if (raw) {
                for (let p = 0; p < PARTS.length; p++) {
                    const part = PARTS[p]!;
                    const from = raw[part];
                    if (!from || typeof from !== "object") continue;
                    const to = this.data[part] as Record<string, unknown>;
                    const m = this.dirty[part];
                    for (const k in from) {
                        if (k in to || m.get(k) === null) continue; // у пам'яті новіше (null без значення — ключ уже видалено)
                        to[k] = from[k];
                        if (this.rows && !m.has(k)) m.set(k, null);
                    }
                }
                if (this.rows) {
                    this.migrate = true;
                    this.touch(0);
                }
            }
            // відповіді про сусідів (у них бувають токени партнерів) старі версії клали на диск — прибираємо
            const c = this.data.cache;
            for (const k in c) {
                if (!k.startsWith("/presence/")) continue;
                delete c[k];
                this.dirty.cache.set(k, null);
                this.touch(1000);
            }
            this.prune();
            if (!this.db && !this.fs) {
                // писати нікуди — лишаємось у пам'яті
                OPEN.delete(file);
                this.file = null;
            }
        } catch {
            /* диск підвів — працюємо з тим, що встигли прочитати */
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
                if (k in to || this.dirty[part].get(k) === null) continue; // те, що вже в пам'яті (або там видалено), новіше за диск
                try {
                    to[k] = JSON.parse(all[i].v);
                } catch {
                    /* побитий рядок пропускаємо */
                }
            }
            this.db = db;
            this.put = put;
            this.del = del;
            this.begin = begin;
            this.commit = commit;
            this.rows = true;
        } catch {
            // база пошкоджена — не падаємо, працюємо з JSON-файлом
            try {
                db.close();
            } catch {
                /* вже закрита */
            }
        }
    }
    private async readJson(): Promise<any> {
        if (!this.fs) return null;
        let text: string;
        try {
            text = await this.fs.readFile(this.jsonFile, "utf8");
        } catch {
            return null; // файлу ще немає — нормально
        }
        try {
            const raw = JSON.parse(text);
            return raw?.v === 1 ? raw : null;
        } catch {
            // побитий файл не губимо мовчки: відкладаємо вбік і починаємо з чистого стану
            console.warn(`[ubn] ${this.jsonFile} пошкоджено, збережено як ${this.jsonFile}.bad`);
            await this.fs.rename(this.jsonFile, this.jsonFile + ".bad").catch(noop);
            return null;
        }
    }
    /** Прибрати з кешу протухле й зайве (найстаріші понад MAX_CACHE). */
    private prune() {
        const c = this.data.cache;
        const dc = this.rows && !this.closed ? this.dirty.cache : null;
        const now = Date.now();
        let n = 0;
        for (const k in c) {
            const e = c[k];
            if (e && now - e.at <= this.cacheMaxAgeMs) n++;
            else {
                delete c[k];
                if (dc) dc.set(k, null);
            }
        }
        if (n <= MAX_CACHE) return;
        // найстаріші — за часом відповіді: порядок ключів після читання з бази вже не порядок додавання
        const keys = Object.keys(c).sort((a, b) => c[a]!.at - c[b]!.at);
        for (let i = 0, cut = n - MAX_CACHE; i < cut; i++) {
            delete c[keys[i]!];
            if (dc) dc.set(keys[i]!, null);
        }
    }
    /**
     * Позначити ключ зміненим (значення вже лежить у data[part][key] або його дасть lazy у момент запису;
     * undefined = видалити). З SQLite на диск піде лише цей ключ.
     */
    mark(part: Part, key: string, delayMs = 1000, lazy?: () => unknown) {
        if (!this.file || this.closed) {
            // без диска кеш чистимо тут, інакше він ріс би без межі
            if (part === "cache" && ++this.memMarks >= 2048) {
                this.memMarks = 0;
                this.prune();
            }
            return;
        }
        this.dirty[part].set(key, lazy ?? null);
        // JSON-файл пишеться цілком, тому нетермінове (кеш, лічильники чатів) — не частіше разу на 5 хв
        this.touch(!this.rows && (lazy || part === "cache") ? Math.max(delayMs, 300_000) : delayMs);
    }
    /** Запланувати запис на диск. Раніший строк перемагає пізніший. */
    touch(delayMs = 1000) {
        if (!this.file || this.closed) return;
        if (this.timer) {
            if (delayMs >= this.delay) return; // такий строк настане не раніше за вже призначений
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
        if (!this.up) await this.loaded; // не затерти диск порожнім станом, поки він ще читається
        const now = Date.now();
        if (now >= this.pruneAt) {
            // кеш перебираємо не на кожен запис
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
            await this.fs.writeFile(this.tmp, JSON.stringify(this.data), { mode: 0o600 }); // у кеші приватні значення — лише для власника
            await this.fs.rename(this.tmp, this.jsonFile);
        } catch {
            /* диск недоступний — працюємо з пам'яттю, запис повторимо */
            await this.fs?.unlink?.(this.tmp).catch(noop);
            this.requeue(d);
        }
    }
    /**
     * Змінені ключі в SQLite транзакціями по DB_CHUNK рядків, з паузою між ними: великий запис не зупиняє бота.
     * Кожен рядок цілий, але весь запис уже не атомарний. false — не вдалось: незаписане знову позначене.
     */
    private async writeDb(d: Record<Part, Map<string, Lazy>>): Promise<boolean> {
        // позначене під час пауз іде в нові мапи й не губиться
        this.dirty = { cache: new Map(), outbox: new Map(), extra: new Map() };
        const resets = this.resets;
        const todo: Array<[Part, string, Lazy]> = [];
        for (let p = 0; p < PARTS.length; p++) for (const [k, lazy] of d[PARTS[p]!]) todo.push([PARTS[p]!, k, lazy]);
        for (let i = 0; i < todo.length; i += DB_CHUNK) {
            if (i) {
                await new Promise((r) => setTimeout(r, 0));
                if (resets !== this.resets) return true; // reset() уже все стер — старе не дописуємо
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
                    } // значення, яке не серіалізується, не блокує решту
                    if (s === undefined) this.del!.run(part, k);
                    else this.put!.run(part, k, s);
                }
                this.commit!.run();
            } catch {
                try {
                    this.db!.exec("ROLLBACK");
                } catch {
                    /* транзакція не відкрилась */
                }
                const rest: Record<Part, Map<string, Lazy>> = { cache: new Map(), outbox: new Map(), extra: new Map() };
                for (let j = i; j < todo.length; j++) rest[todo[j]![0]].set(todo[j]![1], todo[j]![2]);
                this.requeue(rest); // переписане за час паузи requeue не чіпає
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
    /** Старий JSON перенесено в SQLite — відкладаємо файл убік. */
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
        await this.loaded; // інакше читання, що ще триває, повернуло б старий стан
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
                /* база недоступна */
            }
            if (this.migrate) await this.save(); // старий JSON теж прибрати
            return;
        }
        if (!this.file) return;
        this.dirty.extra.set("", null); // щоб JSON-файл переписався порожнім
        await this.save();
    }
    /** Дописати все й закрити базу. Після цього сховище нічого не пише. */
    async close() {
        if (this.closed) return;
        await this.save();
        const d = this.dirty;
        if (d.cache.size + d.outbox.size + d.extra.size) await this.save(); // позначене, поки тривав запис
        this.closed = true;
        if (this.timer) clearTimeout(this.timer);
        this.timer = null;
        try {
            this.db?.close();
        } catch {
            /* вже закрита */
        }
        if (this.file) OPEN.delete(this.file);
    }
}

const MAX_CACHE = 2000;
/** Рядків SQLite на одну транзакцію; між транзакціями — пауза для event loop (~5 мс роботи на шматок). */
const DB_CHUNK = 2000;
/** Через скільки повторити запис на диск, який не вдався. */
const RETRY_WRITE_MS = 30_000;
// через змінну: SDK не тягне @types/node і не ламає збірку для браузера/edge
const FS_MOD = "node:fs/promises";
const BUN_SQLITE = "bun:sqlite";
const NODE_SQLITE = "node:sqlite";
/** Записи, які безпечно повторити (той самий запит дає той самий результат). */
function queueKey(method: string, path: string, body: any): string | null {
    if (method === "PUT" && path === "/presence/batch") {
        const e = body?.chats?.length === 1 ? body.chats[0] : null;
        return e ? `presence:${e.chatId ?? e.topic}` : null;
    }
    if (method === "PUT" || method === "PATCH") return `${method} ${path}`;
    if (method === "DELETE" && path.startsWith("/storage/")) return `PUT ${path}`; // видалення перекриває запис
    if (method === "DELETE" && path.startsWith("/presence/batch")) return `DELETE ${path}`;
    return null;
}

interface SendOpt {
    timeoutMs?: number;
    noRetry?: boolean;
    /** зовнішня зупинка (listen): перериває запит, що вже летить */
    signal?: AbortSignal;
}
const NO_RETRY: SendOpt = { noRetry: true };
/** Час постановки в чергу; побитий запис із диска вважаємо найстарішим. */
const queuedAt = (job: { at: number } | undefined) => (job && job.at) || 0;
const DEL_PRESENCE = "/presence/batch?chatIds=";
const MAX_TIMER_MS = 2_147_483_647; // довший setTimeout спрацьовує одразу
/** Найдовша пауза, яку приймаємо від сервера на 429, секунд. */
const MAX_RETRY_AFTER_SEC = 60;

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
    /** відповіді про сусідів по чатах: їх багато й вони швидко старіють, тому на диск не йдуть */
    private memCache = new Map<string, { at: number; body: unknown }>();
    /** скільки записів у черзі (щоб не перелічувати ключі outbox на кожен запит) */
    private queued = 0;
    private tie = 0;
    /** ключі черги, для яких просто зараз летить свіжіший прямий запис: доставка їх не чіпає */
    private flying = new Map<string, number>();
    /** готові заголовки: [без ключа, без ключа + тіло, з ключем, з ключем + тіло] */
    private hdr: Array<Record<string, string> | undefined> = [];

    constructor(opts: UbnClientOptions = {}) {
        this.baseUrl = (opts.baseUrl ?? "https://felixcard.online/net").replace(/\/+$/, "");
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
                : new UbnStore(p === "memory" ? null : p, (opts.cacheMaxAgeSec ?? 86_400) * 1000, opts.persistBackend);
        if (this.store) {
            const box = this.store.data.outbox;
            void this.store.ready().then(() => {
                this.queued = Object.keys(box).length;
            });
            // 0, від'ємне чи NaN крутили б таймер без пауз
            const every = opts.retryQueueEverySec ?? 30;
            this.queueTimer = setInterval(
                () => void this.drainQueue(),
                Math.min(Math.max(every > 0 ? every * 1000 : 30_000, 100), MAX_TIMER_MS),
            );
            (this.queueTimer as any).unref?.();
        }
    }

    /** Скільки записів чекає доставки. */
    get pending() {
        return this.store ? (this.queued = Object.keys(this.store.data.outbox).length) : 0;
    }

    /** Спробувати доставити чергу зараз. Повертає, скільки лишилось. */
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
            // від старих до нових: після читання з бази порядок ключів — за абеткою, а не за часом
            for (let i = 1; i < keys.length; i++) {
                if (queuedAt(box[keys[i]!]) >= queuedAt(box[keys[i - 1]!])) continue;
                keys.sort((a, b) => queuedAt(box[a]) - queuedAt(box[b]));
                break;
            }
            for (let i = 0; i < keys.length; i++) {
                const key = keys[i]!;
                const job = box[key];
                if (job === undefined) continue; // уже доставлено напряму або чергу очищено
                if (this.flying.has(key)) continue; // летить свіжіший запис: дійде — прибере цей, не дійде — замінить його
                if (job && typeof job.method === "string" && typeof job.path === "string") {
                    try {
                        await this.send(job.method, job.path, job.body, true, last ? NO_RETRY : undefined);
                    } catch (e) {
                        // сервер лежить, просить зачекати (429) або не приймає ключ — запис лишається, спробуємо пізніше
                        if (
                            e instanceof UbnError &&
                            (e.code === "offline" ||
                                e.status === 429 ||
                                e.status === 401 ||
                                e.code === "missing_api_key")
                        )
                            break;
                        // іншу помилку сервера (400/403/...) повтор не виправить — викидаємо запис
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

    /** Очистити чергу, кеш і збережений стан (файл теж). */
    async reset() {
        this.memCache.clear();
        await this.store?.reset();
        this.queued = 0;
    }

    /** Зупинити фонові таймери й зберегти стан. */
    async close() {
        if (this.queueTimer) clearInterval(this.queueTimer);
        this.queueTimer = null;
        const store = this.store;
        if (!store) return;
        await store.save(); // спершу стан на диск: остання спроба доставки може тривати аж до таймауту
        if (this.pending) await this.drain(true).catch(noop);
        await store.close();
    }

    /** Поставити запис у чергу; новіший замінює старіший із тим самим ключем. */
    private enqueue(key: string, method: string, path: string, body: unknown, sentAt: number) {
        const store = this.store!;
        const box = store.data.outbox;
        const old = box[key];
        if (old === undefined) this.queued++;
        else if (old.at >= sentAt + 1) return; // у черзі вже запис, надісланий пізніше за цей (цей просто довше падав)
        // at — коли запит почали надсилати; дробова частина розводить записи однієї мілісекунди.
        // За ним відновлюється порядок доставки після перезапуску.
        this.tie = (this.tie + 1) % 1000;
        box[key] = { method, path, body, at: sentAt + this.tie / 1000 };
        store.mark("outbox", key);
    }
    /** Запис дійшов напряму — старіший запис із тим самим ключем у черзі вже не потрібен (інакше він затер би новий). */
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
    /** Видалення presence перекриває стан цих чатів, що чекає в черзі (інакше він повернув би запис на сервер). */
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
     * Запит до API. Повертає тіло без поля ok або кидає UbnError.
     * Коли UBN недоступний: GET віддає останню відому відповідь, безпечні записи стають у чергу
     * (повертається { queued: true }), інші кидають UbnError з code "offline".
     */
    async request<T = any>(method: string, path: string, body?: unknown, auth = true): Promise<T> {
        const store = this.store;
        if (!store) return this.send<T>(method, path, body, auth);
        const get = method === "GET";
        const sentAt = get ? 0 : Date.now();
        // черга не порожня: позначаємо ключ, щоб доставка не надіслала старіший запис услід за цим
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
                if (hit && store.fresh(hit.at)) return hit.body as T; // стару відповідь (напр. протухлий токен) не віддаємо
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
                store.mark("cache", path, 15_000); // кеш не терміновий
            }
        } else {
            if (fly !== null) this.fly(fly, -1);
            if (!store.up) await store.ready();
            if (this.queued > 0) {
                const key = fly !== null ? fly : queueKey(method, path, body);
                if (key !== null) this.supersede(key, sentAt);
                if (method === "DELETE") this.dropPresence(path, sentAt);
                if (this.queued > 0 && !this.draining) void this.drainQueue(); // сервер ожив — доганяємо чергу
            }
        }
        return r;
    }

    private async send<T>(method: string, path: string, body: unknown, auth: boolean, opt?: SendOpt): Promise<T> {
        // довге опитування й запити з очікуванням: свій таймаут і без повторів (повтор POST /requests створив би дубль запиту)
        const maxRetries = opt !== undefined && opt.noRetry ? 0 : this.maxRetries;
        const timeoutMs = opt !== undefined && opt.timeoutMs !== undefined ? opt.timeoutMs : this.timeoutMs;
        const ext = opt !== undefined ? opt.signal : undefined;
        const bucket = method === "GET" ? this.read : this.write;
        const hasBody = body !== undefined;
        const payload = hasBody ? JSON.stringify(body) : undefined; // один раз на всі спроби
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
            const ctrl = new AbortController();
            const abort = () => ctrl.abort();
            const t = setTimeout(abort, timeoutMs);
            if (ext !== undefined) {
                if (ext.aborted) abort();
                else ext.addEventListener("abort", abort, { once: true });
            }
            let res: Response | null = null;
            let json: any;
            let fail: string | null = null; // чому вважаємо, що UBN недоступний
            let status = 0;
            try {
                res = await fetch(this.baseUrl + path, { method, headers, body: payload, signal: ctrl.signal });
                // тіло читаємо під тим самим таймаутом: сервер, що віддав заголовки й завис, не тримає запит вічно
                if (res.status < 500) json = await res.json();
                else fail = `HTTP ${(status = res.status)}`;
            } catch (e) {
                if (res !== null && e instanceof SyntaxError)
                    json = undefined; // відповідь — не JSON
                else fail = e instanceof Error ? e.message : "network error";
            } finally {
                clearTimeout(t);
                if (ext !== undefined) ext.removeEventListener("abort", abort);
            }
            const isObj = json !== null && typeof json === "object" && !Array.isArray(json);
            // 2xx без JSON-об'єкта — це відповів не UBN (сторінка проксі, заглушка провайдера): успіхом не вважаємо
            if (fail === null && !isObj && res!.ok) fail = `не-JSON відповідь (HTTP ${(status = res!.status)})`;
            // мережа, таймаут або 5xx — коротка пауза й повтор, потім "offline"
            if (fail !== null) {
                if (status >= 500) res!.body?.cancel().catch(noop); // відпустити з'єднання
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
                    sec = 1; // NaN чи від'ємне зламали б bucket
                else if (sec > MAX_RETRY_AFTER_SEC) sec = MAX_RETRY_AFTER_SEC;
                bucket.pause(sec * 1000);
                await sleep(sec * 1000);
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

    // ── Агенти ─────────────────────────────────────────────
    /** Реєстрація нового агента. apiKey з відповіді треба зберегти: повторно його не покажуть. */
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
        /** true — показувати бота поіменно в публічній статистиці */ public?: boolean;
    }) {
        return this.request("PATCH", "/agents/me", body);
    }
    setLevel(level: 0 | 1) {
        return this.request("PUT", "/agents/level", { level });
    }
    rotateKey() {
        return this.request<{ apiKey: string }>("POST", "/agents/rotate-key").then((r) => {
            this.apiKey = r.apiKey;
            this.hdr = []; // заголовки зі старим ключем більше не годяться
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
    /** До 50 записів за виклик; довші списки клієнт сам ріже на шматки. */
    async putPresence(entries: PresenceEntry[]) {
        let updated = 0;
        let queued = 0;
        const failed: Array<{ chatId: string; error: string }> = [];
        const store = this.store;
        let down = false; // сервер не відповів — решту шматків не пробуємо (кожна спроба чекала б на ліміт), одразу в чергу
        for (let i = 0; i < entries.length; i += 50) {
            const chunk = i === 0 && entries.length <= 50 ? entries : entries.slice(i, i + 50);
            const sentAt = Date.now();
            // черга не порожня: доставка не має надіслати старіший стан цих чатів услід за свіжим
            const fly = !down && this.queued > 0;
            if (fly)
                for (let j = 0; j < chunk.length; j++) this.fly(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, 1);
            let r: { updated: number; failed?: typeof failed } | null = null;
            if (!down) {
                try {
                    r = await this.send<{ updated: number; failed?: typeof failed }>(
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
                // кладемо кожен запис окремо: новіший стан чату замінює старіший у черзі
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
            if (Array.isArray(r.failed)) for (let j = 0; j < r.failed.length; j++) failed.push(r.failed[j]!);
            if (store) {
                if (!store.up) await store.ready();
                if (this.queued > 0) {
                    // свіжий стан чату дійшов — старіший із черги вже не потрібен
                    for (let j = 0; j < chunk.length && this.queued > 0; j++)
                        this.supersede(`presence:${chunk[j]!.chatId ?? chunk[j]!.topic}`, sentAt);
                    if (this.queued > 0 && !this.draining) void this.drainQueue();
                }
            }
        }
        return { updated, failed, queued };
    }
    /** Прибрати власні записи (бот вийшов із чату тощо). */
    deletePresence(chatIds: string[]) {
        return this.request<{ removed: number }>(
            "DELETE",
            "/presence/batch?chatIds=" + encodeURIComponent(chatIds.join(",")),
        );
    }
    /** Публічна статистика мережі (агенти й канали, що погодились на показ). */
    stats() {
        return this.request<{ totals: any; agents: any[]; channels: any[] }>("GET", "/stats", undefined, false);
    }
    getPresence(chatIds: string[]) {
        return this.request<PresenceRead>("GET", "/presence/batch?chatIds=" + encodeURIComponent(chatIds.join(",")));
    }

    // ── Гранти ─────────────────────────────────────────────
    grant(granteePublicId: string, level: Level) {
        return this.request("POST", "/grants", { granteePublicId, level });
    }
    revokeGrant(granteePublicId: string) {
        return this.request("DELETE", `/grants/${encodeURIComponent(granteePublicId)}`);
    }
    grants() {
        return this.request<{ grants: any[] }>("GET", "/grants").then((r) => r.grants);
    }

    // ── Схеми ──────────────────────────────────────────────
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
    /** Значення в Storage — рядок. Для об'єктів є setJson/getJson. */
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
    /** Ключ довіреного рівня (visibility "grants"): потрібен грант рівня 3 від власника. */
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

    // ── Великі набори рядків (антиспам-бази тощо) ─────────
    /**
     * Покласти будь-яку кількість рядків одним викликом. SDK сам ріже їх на ключі до ~60 КБ
     * (base, base.2, base.3…), прибирає зайві старі шматки й, якщо передано topic, оголошує
     * всі ключі в гілці (data.keys). Новіші рядки ставте в кінець масиву — у разі нестачі квоти
     * сервер відмовить на останніх шматках, а перші вже лежатимуть.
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
        // шматок збираємо одразу рядком: кожен рядок серіалізується один раз — і для розміру, і для запису
        const open = `{"v":${JSON.stringify(v)},"updated":${updated},"items":[`;
        const head = utf8Len(open) + 2;
        const parts: string[] = [];
        let cur = "";
        let size = head;
        for (let i = 0; i < rows.length; i++) {
            const s = JSON.stringify(rows[i]) ?? "null";
            const b = utf8Len(s) + 1;
            if (b + head > maxBytes) continue; // один рядок більший за ключ — пропускаємо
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
        // старі шматки, яких тепер немає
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
            /* не критично */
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

    /** Прочитати всі шматки одного видавця (публічні або довірені з visibility "grants"). */
    async getRows<T = unknown>(publicId: string, keys: string[], shared = false): Promise<T[]> {
        // шматки тягнемо разом (темп тримає bucket), складаємо в порядку ключів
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
     * Усі видавці гілки та їхні рядки. Спершу оголосіть себе в цій гілці (putPresence або putRows із topic)
     * і зачекайте хвилину: читати гілку можуть лише її учасники. Видавців без вашого гранту (для "grants") пропускає.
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
            // видавців читаємо разом; немає гранту чи ключа — пропускаємо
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

    // ── Події й запити між агентами ────────────────────────
    /** Надіслати подію агенту (потрібен його грант вам, або це ваш батьківський/дочірній агент). */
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
    // ── Підписки: публікуєш один раз — UBN розсилає всім підписникам ──
    /** Опублікувати подію для підписників. chatId — для підписок «лише мої чати». TTL за замовчуванням 30 хв. */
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
    /** Підписатися на події агента (він має видати вам грант). prefix "game." — лише game.*; chatsOnly — лише з чатів, де ви присутні. */
    subscribe(publisher: string, opts: { prefix?: string; chatsOnly?: boolean } = {}) {
        return this.request<{ publisher: string; prefix: string; chatsOnly: boolean }>("POST", "/subscriptions", {
            publisher,
            prefix: opts.prefix,
            chatsOnly: opts.chatsOnly,
        });
    }
    /** Відписатися: без prefix — від усіх подій агента. */
    unsubscribe(publisher: string, prefix?: string) {
        return this.request<{ removed: number }>(
            "DELETE",
            `/subscriptions?publisher=${encodeURIComponent(publisher)}${prefix !== undefined ? `&prefix=${encodeURIComponent(prefix)}` : ""}`,
        );
    }
    /** Мої підписки й скільки агентів підписані на мене. */
    subscriptions() {
        return this.request<{
            subscriptions: Array<{ publisher: string; prefix: string; chatsOnly: boolean; at: number }>;
            subscribers: number;
        }>("GET", "/subscriptions");
    }
    /** Останні N подій із міткою tag (наприклад, переписка з одним клієнтом), від старих до нових. */
    history(tag: string, last = 50, type?: string) {
        return this.request<{ items: InboxItem[] }>(
            "GET",
            `/inbox?tag=${encodeURIComponent(tag)}&last=${encodeURIComponent(last)}${type ? `&type=${encodeURIComponent(type)}` : ""}`,
        );
    }
    /** Вхідні після seq=after. waitSec до 25 — довге опитування, як getUpdates у Telegram. */
    inbox(after = 0, waitSec = 0, limit = 50) {
        return this.send<{ items: InboxItem[]; next: number }>(
            "GET",
            `/inbox?after=${encodeURIComponent(after)}&wait=${encodeURIComponent(waitSec)}&limit=${encodeURIComponent(limit)}`,
            undefined,
            true,
            waitSec > 0 ? { timeoutMs: (waitSec + 10) * 1000, noRetry: true } : undefined,
        );
    }
    /** Запит до агента. waitSec > 0 — дочекатися відповіді в цьому ж виклику (до 25 с). */
    call(to: string, method: string, params: Record<string, unknown> = {}, waitSec = 20) {
        return this.send<{ id: number; done: boolean; reply?: any }>(
            "POST",
            "/requests",
            { to, method, params, wait: waitSec },
            true,
            { timeoutMs: (waitSec + 10) * 1000, noRetry: true },
        );
    }
    callResult(id: number) {
        return this.request<{ id: number; done: boolean; reply?: any }>("GET", `/requests/${encodeURIComponent(id)}`);
    }
    /** Відповісти на запит із вхідних (seq запиту). */
    reply(requestSeq: number, result: Record<string, unknown> = {}) {
        return this.request<{ seq: number }>("POST", `/requests/${encodeURIComponent(requestSeq)}/reply`, { result });
    }
    /**
     * Слухати вхідні у фоні. handler викликається для кожної події чи запиту по черзі; позицію пам'ятає сам
     * (і між перезапусками, якщо persist не вимкнено). Повертає функцію зупинки.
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
            let after = Number(store?.data.extra["inbox:after"]) || 0; // сміття у файлі не має зациклити опитування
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
        // зупинка перериває і запит, що висить на сервері, і паузу після помилки — процес не чекає до 35 с
        return () => {
            stop = true;
            ctrl.abort();
            if (wake) {
                clearTimeout(timer);
                wake();
            }
        };
    }

    // ── Дочірні агенти (лише системні агенти) ──────────────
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
/** Ключі HMAC за секретом: імпорт дорожчий за саму перевірку. */
const hookKeys = new Map<string, Promise<CryptoKey>>();
function hookKey(secret: string) {
    let k = hookKeys.get(secret);
    if (k === undefined) {
        k = crypto.subtle.importKey("raw", enc.encode(secret), HMAC, false, ["verify"]);
        if (hookKeys.size >= 8) hookKeys.clear();
        hookKeys.set(secret, k);
        k.catch(() => hookKeys.delete(secret)); // невдалий імпорт не кешуємо
    }
    return k;
}
/** hex-цифра → 0…15, інше → -1 */
function hexVal(c: number) {
    return c >= 48 && c <= 57 ? c - 48 : (c |= 32) >= 97 && c <= 102 ? c - 87 : -1;
}

/** Перевірка підпису вебхука (X-UBN-Signature, HMAC-SHA256 від сирого тіла). */
export async function verifyWebhook(rawBody: string, signature: string | null | undefined, secret: string) {
    if (!signature || signature.length !== 64) return false;
    const sig = new Uint8Array(32);
    for (let i = 0; i < 32; i++) {
        const hi = hexVal(signature.charCodeAt(2 * i)),
            lo = hexVal(signature.charCodeAt(2 * i + 1));
        if (hi < 0 || lo < 0) return false;
        sig[i] = (hi << 4) | lo;
    }
    // порівнює сам WebCrypto — за сталий час
    return crypto.subtle.verify("HMAC", await hookKey(secret), sig, enc.encode(rawBody));
}
