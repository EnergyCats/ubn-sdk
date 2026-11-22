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
export declare function isOffline(e: unknown): boolean;
export declare class UbnError extends Error {
    status: number;
    code: string;
    details?: Record<string, unknown> | undefined;
    constructor(status: number, code: string, message: string, details?: Record<string, unknown> | undefined);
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
    schemaRef?: {
        capability: string;
        version: string;
        url: string;
    };
}
export interface PresenceRead {
    chats: Record<string, PresenceRecord[]>;
    skipped?: {
        chatIds: string[];
        reason: string;
    };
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
interface StoreData {
    v: 1;
    /** останні успішні GET: шлях → відповідь */
    cache: Record<string, {
        at: number;
        body: unknown;
    }>;
    /** записи, що чекають доставки: ключ (метод+шлях) → запит; новіший замінює старіший */
    outbox: Record<string, {
        method: string;
        path: string;
        body: unknown;
        at: number;
    }>;
    /** довільні дані плагінів (статистика чатів тощо) */
    extra: Record<string, unknown>;
}
type Part = "cache" | "outbox" | "extra";
/**
 * Сховище стану: пам'ять + диск. З SQLite пишуться лише змінені ключі (один маленький запис на ключ),
 * без нього — JSON-файл цілком, тому рідко. Записи йдуть по одному й лише після читання з диска.
 */
export declare class UbnStore {
    private file;
    private cacheMaxAgeMs;
    private backend;
    data: StoreData;
    /** true — стан у SQLite: кожен ключ окремим рядком. */
    rows: boolean;
    /** true — стан із диска вже прочитано (те саме, що дочекатися ready()). */
    up: boolean;
    private db;
    private put;
    private del;
    private begin;
    private commit;
    /** змінені ключі за розділами: ключ → функція, що дає значення в момент запису (або null — узяти з data) */
    private dirty;
    private timer;
    private dueAt;
    private delay;
    private loaded;
    private writing;
    private jsonFile;
    private tmp;
    private closed;
    private fs;
    /** старий JSON уже злито в пам'ять; файл прибираємо лише після того, як дані ляжуть у SQLite */
    private migrate;
    private pruneAt;
    private memMarks;
    private fire;
    constructor(file: string | null, cacheMaxAgeMs?: number, backend?: "auto" | "json");
    ready(): Promise<void>;
    /** Чи відповідь із кешу ще годиться для офлайн-читання. */
    fresh(at: number): boolean;
    private load;
    private loadDb;
    private readJson;
    /** Прибрати з кешу протухле й зайве (найстаріші понад MAX_CACHE). */
    private prune;
    /**
     * Позначити ключ зміненим (значення вже лежить у data[part][key] або його дасть lazy у момент запису;
     * undefined = видалити). З SQLite на диск піде лише цей ключ.
     */
    mark(part: Part, key: string, delayMs?: number, lazy?: () => unknown): void;
    /** Запланувати запис на диск. Раніший строк перемагає пізніший. */
    touch(delayMs?: number): void;
    save(): Promise<void>;
    private write;
    /** Змінені ключі одним записом у SQLite. false — не вдалось: ключі лишаються позначеними, спробуємо пізніше. */
    private writeDb;
    private requeue;
    /** Старий JSON перенесено в SQLite — відкладаємо файл убік. */
    private migrated;
    reset(): Promise<void>;
    /** Дописати все й закрити базу. Після цього сховище нічого не пише. */
    close(): Promise<void>;
}
export declare class UbnClient {
    readonly baseUrl: string;
    private apiKey?;
    private read;
    private write;
    private maxRetries;
    private timeoutMs;
    readonly store: UbnStore | null;
    private queueTimer;
    private draining;
    /** відповіді про сусідів по чатах: їх багато й вони швидко старіють, тому на диск не йдуть */
    private memCache;
    /** скільки записів у черзі (щоб не перелічувати ключі outbox на кожен запит) */
    private queued;
    private tie;
    /** ключі черги, для яких просто зараз летить свіжіший прямий запис: доставка їх не чіпає */
    private flying;
    /** готові заголовки: [без ключа, без ключа + тіло, з ключем, з ключем + тіло] */
    private hdr;
    constructor(opts?: UbnClientOptions);
    /** Скільки записів чекає доставки. */
    get pending(): number;
    /** Спробувати доставити чергу зараз. Повертає, скільки лишилось. */
    drainQueue(): Promise<number>;
    private drain;
    /** Очистити чергу, кеш і збережений стан (файл теж). */
    reset(): Promise<void>;
    /** Зупинити фонові таймери й зберегти стан. */
    close(): Promise<void>;
    /** Поставити запис у чергу; новіший замінює старіший із тим самим ключем. */
    private enqueue;
    /** Запис дійшов напряму — старіший запис із тим самим ключем у черзі вже не потрібен (інакше він затер би новий). */
    private supersede;
    private fly;
    /** Видалення presence перекриває стан цих чатів, що чекає в черзі (інакше він повернув би запис на сервер). */
    private dropPresence;
    /**
     * Запит до API. Повертає тіло без поля ok або кидає UbnError.
     * Коли UBN недоступний: GET віддає останню відому відповідь, безпечні записи стають у чергу
     * (повертається { queued: true }), інші кидають UbnError з code "offline".
     */
    request<T = any>(method: string, path: string, body?: unknown, auth?: boolean): Promise<T>;
    private send;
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
    }): Promise<{
        agentId: string;
        publicId: string;
        apiKey: string;
        level: number;
        message: string;
    }>;
    updateMe(body: {
        bio?: string;
        tags?: string[];
        capabilities?: string[];
        features?: string[]; /** true — показувати бота поіменно в публічній статистиці */
        public?: boolean;
    }): Promise<any>;
    setLevel(level: 0 | 1): Promise<any>;
    rotateKey(): Promise<{
        apiKey: string;
    }>;
    discover(q?: {
        tag?: string;
        q?: string;
        capability?: string;
        feature?: string;
        features?: string[];
    }): Promise<any[]>;
    agent(publicId: string): Promise<any>;
    /** До 50 записів за виклик; довші списки клієнт сам ріже на шматки. */
    putPresence(entries: PresenceEntry[]): Promise<{
        updated: number;
        failed: {
            chatId: string;
            error: string;
        }[];
        queued: number;
    }>;
    /** Прибрати власні записи (бот вийшов із чату тощо). */
    deletePresence(chatIds: string[]): Promise<{
        removed: number;
    }>;
    /** Публічна статистика мережі (агенти й канали, що погодились на показ). */
    stats(): Promise<{
        totals: any;
        agents: any[];
        channels: any[];
    }>;
    getPresence(chatIds: string[]): Promise<PresenceRead>;
    grant(granteePublicId: string, level: Level): Promise<any>;
    revokeGrant(granteePublicId: string): Promise<any>;
    grants(): Promise<any[]>;
    putSchema(capability: string, schemaVersion: string, schema: Record<string, SchemaField>): Promise<any>;
    schemas(publicId: string): Promise<any[]>;
    schema(publicId: string, capability: string): Promise<any>;
    /** Значення в Storage — рядок. Для об'єктів є setJson/getJson. */
    setKey(key: string, value: string, visibility?: "private" | "public" | "grants"): Promise<any>;
    getKey(key: string): Promise<string>;
    setJson(key: string, value: unknown, visibility?: "private" | "public" | "grants"): Promise<any>;
    getJson<T = unknown>(key: string): Promise<T>;
    deleteKey(key: string): Promise<any>;
    listKeys(): Promise<any>;
    /** Ключ довіреного рівня (visibility "grants"): потрібен грант рівня 3 від власника. */
    getSharedKey(publicId: string, key: string): Promise<string>;
    getPublicKey(publicId: string, key: string): Promise<string>;
    /**
     * Покласти будь-яку кількість рядків одним викликом. SDK сам ріже їх на ключі до ~60 КБ
     * (base, base.2, base.3…), прибирає зайві старі шматки й, якщо передано topic, оголошує
     * всі ключі в гілці (data.keys). Новіші рядки ставте в кінець масиву — у разі нестачі квоти
     * сервер відмовить на останніх шматках, а перші вже лежатимуть.
     */
    putRows(base: string, rows: unknown[], opts?: {
        visibility?: "private" | "public" | "grants";
        topic?: string;
        version?: number;
        maxBytes?: number;
        capability?: string;
        ttlSec?: number;
        data?: Record<string, unknown>;
    }): Promise<{
        keys: string[];
        count: number;
    }>;
    /** Прочитати всі шматки одного видавця (публічні або довірені з visibility "grants"). */
    getRows<T = unknown>(publicId: string, keys: string[], shared?: boolean): Promise<T[]>;
    /**
     * Усі видавці гілки та їхні рядки. Спершу оголосіть себе в цій гілці (putPresence або putRows із topic)
     * і зачекайте хвилину: читати гілку можуть лише її учасники. Видавців без вашого гранту (для "grants") пропускає.
     */
    readTopicRows<T = unknown>(topic: string, opts?: {
        shared?: boolean;
    }): Promise<Array<{
        publisher: string;
        rows: T[];
    }>>;
    /** Надіслати подію агенту (потрібен його грант вам, або це ваш батьківський/дочірній агент). */
    sendEvent(to: string, type: string, payload?: Record<string, unknown>, opts?: {
        tag?: string;
        ttlSec?: number;
    }): Promise<{
        seq: number;
    }>;
    /** Опублікувати подію для підписників. chatId — для підписок «лише мої чати». TTL за замовчуванням 30 хв. */
    publish(type: string, payload?: Record<string, unknown>, opts?: {
        chatId?: string | number;
        tag?: string;
        ttlSec?: number;
    }): Promise<{
        delivered: number;
        skipped: number;
    }>;
    /** Підписатися на події агента (він має видати вам грант). prefix "game." — лише game.*; chatsOnly — лише з чатів, де ви присутні. */
    subscribe(publisher: string, opts?: {
        prefix?: string;
        chatsOnly?: boolean;
    }): Promise<{
        publisher: string;
        prefix: string;
        chatsOnly: boolean;
    }>;
    /** Відписатися: без prefix — від усіх подій агента. */
    unsubscribe(publisher: string, prefix?: string): Promise<{
        removed: number;
    }>;
    /** Мої підписки й скільки агентів підписані на мене. */
    subscriptions(): Promise<{
        subscriptions: Array<{
            publisher: string;
            prefix: string;
            chatsOnly: boolean;
            at: number;
        }>;
        subscribers: number;
    }>;
    /** Останні N подій із міткою tag (наприклад, переписка з одним клієнтом), від старих до нових. */
    history(tag: string, last?: number, type?: string): Promise<{
        items: InboxItem[];
    }>;
    /** Вхідні після seq=after. waitSec до 25 — довге опитування, як getUpdates у Telegram. */
    inbox(after?: number, waitSec?: number, limit?: number): Promise<{
        items: InboxItem[];
        next: number;
    }>;
    /** Запит до агента. waitSec > 0 — дочекатися відповіді в цьому ж виклику (до 25 с). */
    call(to: string, method: string, params?: Record<string, unknown>, waitSec?: number): Promise<{
        id: number;
        done: boolean;
        reply?: any;
    }>;
    callResult(id: number): Promise<{
        id: number;
        done: boolean;
        reply?: any;
    }>;
    /** Відповісти на запит із вхідних (seq запиту). */
    reply(requestSeq: number, result?: Record<string, unknown>): Promise<{
        seq: number;
    }>;
    /**
     * Слухати вхідні у фоні. handler викликається для кожної події чи запиту по черзі; позицію пам'ятає сам
     * (і між перезапусками, якщо persist не вимкнено). Повертає функцію зупинки.
     */
    listen(handler: (item: InboxItem) => unknown | Promise<unknown>): () => void;
    createChild(body: {
        name: string;
        agentUsername?: string;
        ownerTelegramId?: string;
        bio?: string;
        tags?: string[];
    }): Promise<{
        publicId: string;
        apiKey: string;
    }>;
    children(): Promise<{
        max: number;
        children: any[];
    }>;
    childUsage(publicId: string, days?: number): Promise<{
        total: any;
        byDay: any[];
    }>;
    setChildStatus(publicId: string, status: "active" | "suspended", reason?: string): Promise<any>;
    setChildLimits(publicId: string, limits: {
        throttleMultiplier?: number;
        storageQuotaBytes?: number;
    }): Promise<any>;
    addWebhook(url: string, events: Array<"grant_received" | "grant_revoked" | "agent_verified" | "inbox">): Promise<{
        webhookId: string;
        secret: string;
    }>;
    webhooks(): Promise<any[]>;
    deleteWebhook(id: string): Promise<any>;
}
/** Перевірка підпису вебхука (X-UBN-Signature, HMAC-SHA256 від сирого тіла). */
export declare function verifyWebhook(rawBody: string, signature: string | null | undefined, secret: string): Promise<boolean>;
export {};
