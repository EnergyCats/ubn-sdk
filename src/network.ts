// UbnNetwork — ядро плагінів UBN без прив'язки до фреймворку.
// Рахує активність чатів, оголошує бота в мережі, віддає сусідів по чату, переживає падіння UBN.
// Адаптери (grammY, свій цикл getUpdates тощо) лише викликають seen()/left()/chat().
import { UbnClient, UbnError, type Level, type PresenceRecord, type UbnClientOptions } from "./client.js";

export interface ChatStats {
  chatId: string;
  /** 0–100 */
  activity: number;
  /** Апдейтів за останні 10 хвилин */
  recentEvents: number;
  /** Апдейтів за поточну добу (UTC) */
  eventsToday: number;
  /** Різних користувачів за добу (лише кількість, айді нікуди не йдуть) */
  usersToday: number;
}

export interface UbnNetworkOptions extends UbnClientOptions {
  apiKey: string;
  /** Рівень записів. 1: тільки activity. 2: + eventsToday, usersToday. 3: + те, що поверне data(). */
  level?: Level;
  /** Додаткові поля для запису чату (зливаються поверх автоматичних). */
  data?: (stats: ChatStats) => Record<string, unknown> | undefined;
  /** capability для записів, щоб читачі отримали schemaRef. */
  capability?: string;
  /** Як часто відправляти оголошення, секунд. Дефолт 60. */
  flushEverySec?: number;
  /** Скільки секунд «тихий» чат вважається нашим після останнього руху. Дефолт 7 днів. */
  forgetAfterSec?: number;
  /** Типи чатів, які оголошувати. Дефолт: group, supergroup. */
  chatTypes?: Array<"private" | "group" | "supergroup" | "channel">;
  /** Скільки секунд кешувати сусідів чату. Дефолт 60. */
  neighborsCacheSec?: number;
  /**
   * Офлайн-режим і збереження стану (успадковано від клієнта): дефолт ".ubn-cache.json".
   * Якщо UBN не відповідає, оголошення чекають у черзі, а neighbors() віддає останню відому відповідь.
   * false — вимкнути, "memory" — лише в пам'яті.
   */
  /** Куди писати помилки фонової відправки. Дефолт console.warn. */
  onError?: (err: unknown) => void;
}

export interface UbnContextApi {
  /** Інші агенти мережі в цьому чаті. Порожньо, поки наше оголошення «дозріває» (~1–2 хв). */
  neighbors(): Promise<PresenceRecord[]>;
  /** Чи є в цьому чаті агент з таким publicId. */
  has(publicId: string): Promise<boolean>;
  /** Додати вагу події (напр. зіграна гра рахується як 5 повідомлень). */
  track(weight?: number): void;
  /** Поточна статистика чату, яку бачить мережа. */
  stats(): ChatStats | undefined;
  /** Повний клієнт для всього іншого: гранти, Storage, схеми, пошук. */
  client: UbnClient;
}


const WINDOW_MIN = 10;
const ACTIVE_TTL = 420; // 7 хв — запис активного чату
const IDLE_TTL = 93_600; // 26 год — тихий чат оголошуємо раз на добу
const IDLE_DUE = IDLE_TTL * 0.6; // після стількох секунд тихий запис оновлюємо
const BATCH = 50; // стільки записів сервер бере за один запит
const MAX_WEIGHT = 1e6; // більша вага події — помилка в коді бота
const MAX_ID_LEN = 64;
const MAX_USERS = 1 << 20; // стільки айді з диска читаємо щонайбільше
const FEW_USERS = 8; // до стількох користувачів — простий масив, далі хеш-таблиця
const MAX_NEIGHBORS = 5000;
const SAVE_MS = 300_000; // рядок чату на диск — не частіше
const MAX_TIMER_MS = 2_147_483_647;

/** Ключ чату в Map: число, якщо айді числовий (без String() на кожен апдейт), інакше рядок. */
type Key = number | string;

interface ChatState {
  /** айді рядком — так він іде в мережу й на диск */
  id: string;
  key: Key;
  /** події поточної хвилини `min` */
  cur: number;
  /** хвилина, до якої прокручено лічильники; -1 у тихого чату */
  min: number;
  /** події дев'яти попередніх хвилин: ring[хвилина % 10]; null — їх не було */
  ring: number[] | null;
  day: number;
  eventsToday: number;
  /** хто писав за добу: до FEW_USERS — масив, далі відкрита хеш-таблиця (0 = порожньо) */
  few: number[] | null;
  many: Float64Array | null;
  userCount: number;
  lastEventAt: number;
  lastSentAt: number;
  lastSentActivity: number;
  lastSentTtl: number;
  /** коли рядок чату востаннє позначено до запису на диск */
  savedAt: number;
  /** є зміни, які save() відклав через SAVE_MS */
  unsaved: boolean;
  /** тихий і вже оголошений як тихий: лежить у черзі idle, flush його щохвилини не чіпає */
  idle: boolean;
  /** бота прибрали з чату */
  gone: boolean;
  api: UbnContextApi | null;
  rowKey: string | null;
  row: (() => unknown) | null;
}

function activityFormula(recent: number) {
  // ~10 подій за 10 хв ≈ 28, ~50 ≈ 81, 100+ ≈ 96+
  return Math.round(100 * (1 - Math.exp(-recent / 30)));
}
// цілі значення — з таблиці (ті самі числа, без Math.exp на кожен чат)
const ACTIVITY = new Uint8Array(512);
for (let i = 0; i < 512; i++) ACTIVITY[i] = activityFormula(i);
function activityOf(recent: number) {
  return recent >= 0 && recent < 512 && (recent | 0) === recent ? ACTIVITY[recent]! : activityFormula(recent);
}

function hashId(id: number) {
  const h = Math.imul((id >>> 0) ^ Math.imul((id / 4294967296) | 0, 0x9e3779b1), 0x85ebca6b);
  return h ^ (h >>> 15);
}
function tablePut(t: Float64Array, id: number) {
  const mask = t.length - 1;
  let i = hashId(id) & mask;
  let v: number;
  while ((v = t[i]!) !== 0) {
    if (v === id) return false;
    i = (i + 1) & mask;
  }
  t[i] = id;
  return true;
}
/** Запам'ятати користувача (id — скінченне число, не 0). Дублікати не рахуються. */
function addUser(s: ChatState, id: number) {
  const t = s.many;
  if (t !== null) {
    if (!tablePut(t, id)) return;
    if (++s.userCount * 4 > t.length * 3) {
      const big = new Float64Array(t.length * 2);
      for (let i = 0; i < t.length; i++) if (t[i] !== 0) tablePut(big, t[i]!);
      s.many = big;
    }
    return;
  }
  const a = s.few;
  if (a === null) {
    s.few = [id];
    s.userCount = 1;
    return;
  }
  for (let i = 0; i < a.length; i++) if (a[i] === id) return;
  s.userCount++;
  if (a.length < FEW_USERS) {
    a.push(id);
    return;
  }
  const big = new Float64Array(FEW_USERS * 4);
  for (let i = 0; i < a.length; i++) tablePut(big, a[i]!);
  tablePut(big, id);
  s.few = null;
  s.many = big;
}
function usersOf(s: ChatState, copy: boolean): number[] {
  if (s.few !== null) return copy ? s.few.slice() : s.few;
  const out: number[] = [];
  const t = s.many;
  if (t !== null) for (let i = 0; i < t.length; i++) if (t[i] !== 0) out.push(t[i]!);
  return out;
}

/** Айді чату → ключ. undefined — це не айді (порожньо, NaN, об'єкт, задовгий рядок). */
function keyOf(chatId: unknown): Key | undefined {
  if (typeof chatId === "number") return chatId - chatId === 0 ? chatId : undefined;
  if (typeof chatId === "bigint") chatId = String(chatId);
  if (typeof chatId !== "string" || chatId === "" || chatId.length > MAX_ID_LEN) return undefined;
  const n = +chatId;
  return n - n === 0 && String(n) === chatId ? n : chatId; // "-100123" і -100123 — той самий чат
}

const finite = (v: unknown, d: number) => (typeof v === "number" && v - v === 0 ? v : d);

export function createNetwork(opts: UbnNetworkOptions) {
  const client = new UbnClient(opts);
  const level = opts.level ?? 1;
  const capability = opts.capability;
  const dataFn = opts.data;
  const types = new Set<string>(opts.chatTypes ?? ["group", "supergroup"]);
  const okSuper = types.has("supergroup");
  const okGroup = types.has("group");
  const okPrivate = types.has("private");
  const okChannel = types.has("channel");
  /** Чи оголошуємо чати такого типу (без пошуку в Set на кожен апдейт). */
  function typeOk(t: string) {
    switch (t) {
      case "supergroup": return okSuper;
      case "group": return okGroup;
      case "private": return okPrivate;
      case "channel": return okChannel;
      default: return types.has(t);
    }
  }
  // NaN, 0 чи від'ємне в налаштуваннях не мають перетворити таймер на нескінченний цикл
  const sec = (v: unknown, d: number, min: number) => (typeof v === "number" && v >= min && v - v === 0 ? v : d);
  const forgetMs = sec(opts.forgetAfterSec, 7 * 86_400, 0) * 1000;
  const cacheMs = sec(opts.neighborsCacheSec, 60, 0) * 1000;
  const flushMs = Math.min(Math.max(sec(opts.flushEverySec, 60, 0) * 1000, 100), MAX_TIMER_MS);
  const onError = opts.onError ?? ((e) => console.warn("[ubn]", e instanceof Error ? e.message : e));
  /** onError користувача не має валити фонову роботу (і процес — необробленим відхиленням). */
  function report(e: unknown) {
    try {
      onError(e);
    } catch {
      /* обробник помилок сам упав */
    }
  }
  const chats = new Map<Key, ChatState>();
  // «Живі» чати flush обходить щохвилини; тихі й уже оголошені лежать у черзі за часом оголошення,
  // і з неї дивимось лише голову. Якщо чати забуваються раніше, ніж тихий запис оновлюється, черга не потрібна.
  const live = new Set<ChatState>();
  const idle = new Set<ChatState>();
  const useIdle = forgetMs >= IDLE_DUE * 1000;
  let idleTailAt = 0;
  let idleUnsorted = false;
  let idleDay = -1;
  let lastFlushAt = 0; // час останнього обходу чатів у flush
  let stopped = false;
  const store = client.store;

  // ── Годинник: хвилина й доба рахуються раз на хвилину, а не на кожен апдейт ──
  let curMin = 0;
  let curDay = 0;
  let minStart = 0;
  let minEnd = 0;
  function tick(now: number) {
    curMin = Math.floor(now / 60_000);
    curDay = Math.floor(now / 86_400_000);
    minStart = curMin * 60_000;
    minEnd = minStart + 60_000;
  }
  function clock() {
    const now = Date.now();
    if (now >= minEnd || now < minStart) tick(now);
    return now;
  }

  /** Прокрутити лічильники чату до поточної хвилини й доби; тихий чат стає живим. Рідкий шлях. */
  function advance(s: ChatState) {
    const d = curMin - s.min;
    if (d > 0) {
      if (d >= WINDOW_MIN) s.ring = null;
      else {
        let g = s.ring;
        if (g === null && s.cur !== 0) g = s.ring = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        if (g !== null) {
          g[s.min % WINDOW_MIN] = s.cur;
          for (let k = s.min + 1; k <= curMin; k++) g[k % WINDOW_MIN] = 0;
        }
      }
      s.cur = 0;
      s.min = curMin;
    } // d < 0: годинник перевели назад — рахуємо далі в тій самій хвилині
    if (s.day !== curDay) {
      s.day = curDay;
      s.eventsToday = 0;
      s.few = null;
      s.many = null;
      s.userCount = 0;
    }
    if (s.idle) {
      s.idle = false;
      idle.delete(s);
      live.add(s);
      if (lastFlushAt - s.lastEventAt > forgetMs) {
        // відправка після строку забуття вже була: чат починає з чистого аркуша, ніби його забули тоді
        s.eventsToday = 0;
        s.few = null;
        s.many = null;
        s.userCount = 0;
        s.lastSentAt = 0;
        s.lastSentActivity = -1;
        s.lastSentTtl = 0;
      }
    }
  }

  /** Події за останні 10 хвилин. Годинник має бути свіжий (clock()). */
  function recentOf(s: ChatState) {
    if (s.min !== curMin) {
      if (s.idle) return 0;
      advance(s);
    }
    const g = s.ring;
    if (g === null) return s.cur;
    let r = 0;
    let i = s.min % WINDOW_MIN; // від найстарішої хвилини до найновішої — та сама сума, що й раніше
    for (let n = 1; n < WINDOW_MIN; n++) {
      i = i === WINDOW_MIN - 1 ? 0 : i + 1;
      r += g[i]!;
    }
    if (r === 0) s.ring = null;
    return r + s.cur;
  }

  function newState(key: Key): ChatState {
    return {
      id: typeof key === "string" ? key : String(key), key, cur: 0, min: curMin, ring: null, day: curDay, eventsToday: 0,
      few: null, many: null, userCount: 0, lastEventAt: 0, lastSentAt: 0, lastSentActivity: -1, lastSentTtl: 0,
      // випадкова фаза: інакше чати, що з'явились разом, і далі ходили б на запис в одну хвилину
      savedAt: Date.now() - Math.random() * SAVE_MS, unsaved: false, idle: false, gone: false, api: null, rowKey: null, row: null,
    };
  }
  // останній чат: апдейти часто йдуть серіями з одного чату — тоді обходимось без пошуку в Map
  let lastKey = NaN;
  let lastState: ChatState | undefined;
  function find(chatId: unknown): ChatState | undefined {
    if (typeof chatId !== "number") return open(chatId);
    const s = chats.get(chatId) ?? open(chatId);
    if (s !== undefined) {
      lastKey = chatId;
      lastState = s;
    }
    return s;
  }
  /** Стан чату; створює, якщо його ще немає. undefined — айді негодящий або мережу вже зупинено. */
  function open(chatId: unknown): ChatState | undefined {
    const key = keyOf(chatId);
    if (key === undefined) return undefined;
    let s = chats.get(key);
    if (s !== undefined) return s;
    if (stopped) return undefined; // після stop() нових чатів не заводимо: їх уже ніхто не відправить
    clock();
    s = newState(key);
    chats.set(key, s);
    live.add(s);
    return s;
  }

  // стан чатів переживає перезапуск бота (якщо persist не вимкнено)
  const CHAT_KEY = "grammy:chat:"; // кожен чат — окремий ключ сховища: на диск іде лише той, що змінився
  /** Значення чату для диска — збирається лише в момент запису; формат той самий, що й у 0.4.0. */
  function rowOf(s: ChatState) {
    const minutes: Array<[number, number]> = [];
    if (!s.idle) {
      const g = s.ring;
      if (g !== null) {
        for (let k = s.min - WINDOW_MIN + 1; k < s.min; k++) {
          const v = g[((k % WINDOW_MIN) + WINDOW_MIN) % WINDOW_MIN]!;
          if (v !== 0) minutes.push([k, v]);
        }
      }
      if (s.cur !== 0) minutes.push([s.min, s.cur]);
    }
    return {
      minutes, day: s.day, eventsToday: s.eventsToday, users: usersOf(s, !store!.rows),
      lastEventAt: s.lastEventAt, lastSentAt: s.lastSentAt, lastSentActivity: s.lastSentActivity, lastSentTtl: s.lastSentTtl,
    };
  }
  /** undefined (чату вже немає) = видалити рядок. */
  function rowNow(key: Key) {
    const s = chats.get(key);
    return s === undefined ? undefined : rowOf(s);
  }
  /**
   * Рядок чату (з усіма користувачами доби) — на диск не частіше SAVE_MS: у великому чаті це сотні КБ,
   * а відправка йде щохвилини. Після падіння може бракувати змін за останні хвилини. force — одразу.
   */
  function save(s: ChatState, delayMs = 1000, force = false) {
    if (!store) return;
    const now = Date.now();
    if (!force && now - s.savedAt < SAVE_MS) {
      s.unsaved = true;
      return;
    }
    s.savedAt = now;
    s.unsaved = false;
    if (s.row === null) {
      const key = s.key;
      s.rowKey = CHAT_KEY + s.id;
      s.row = () => rowNow(key);
    }
    store.mark("extra", s.rowKey!, delayMs, s.row);
  }
  function saveKey(key: Key, id: string) {
    store?.mark("extra", CHAT_KEY + id, 1000, () => rowNow(key));
  }

  // чати, з яких бота прибрали ще до того, як файл прочитано; true — запис у мережі вже прибирали
  const goneEarly = new Map<Key, boolean>();
  let isRestored = !store;
  /** Влити збережений стан чату в пам'ять. Дані з диска можуть бути побиті — беремо лише те, що має сенс. */
  function restoreChat(id: string, x: any, now: number) {
    if (!x || typeof x !== "object") return;
    const key = keyOf(id);
    if (key === undefined) {
      store!.mark("extra", CHAT_KEY + id, 1000, () => undefined);
      return;
    }
    const early = goneEarly.get(key);
    if (early !== undefined) {
      // збережене — з часів до виходу з чату; воно вже не потрібне
      if (!early && !chats.has(key)) {
        goneEarly.set(key, true);
        client.deletePresence([String(key)]).catch(() => {});
      }
      return;
    }
    // Чат міг отримати апдейти, поки стан читався з диска: зливаємо збережене з новим, а не губимо його.
    let s = chats.get(key);
    if (s === undefined) {
      s = newState(key);
      chats.set(key, s);
      live.add(s);
    } else if (s.min !== curMin) advance(s);
    const mins = x.minutes;
    if (Array.isArray(mins)) {
      for (let i = 0; i < mins.length && i < 64; i++) {
        const p = mins[i];
        if (!Array.isArray(p)) continue;
        const k = p[0], v = p[1];
        if (typeof k !== "number" || typeof v !== "number" || !(v > 0) || v > 1e12 || (k | 0) !== k) continue;
        if (k === s.min) s.cur += v;
        else if (k >= 0 && k < s.min && k > s.min - WINDOW_MIN) (s.ring ??= [0, 0, 0, 0, 0, 0, 0, 0, 0, 0])[k % WINDOW_MIN]! += v;
      }
    }
    if (x.day === s.day) {
      const ev = finite(x.eventsToday, 0);
      if (ev > 0 && ev <= 1e15) s.eventsToday += ev;
      const us = x.users;
      if (Array.isArray(us)) {
        for (let i = 0; i < us.length && i < MAX_USERS; i++) {
          const u = us[i];
          if (typeof u === "number" && u !== 0 && u - u === 0) addUser(s, u);
        }
      }
    }
    // час із майбутнього зробив би чат «вічним»
    s.lastEventAt = Math.max(s.lastEventAt, Math.min(Math.max(finite(x.lastEventAt, 0), 0), now));
    s.lastSentAt = Math.min(Math.max(finite(x.lastSentAt, 0), 0), now);
    s.lastSentActivity = finite(x.lastSentActivity, -1);
    s.lastSentTtl = Math.max(finite(x.lastSentTtl, 0), 0);
  }
  function restoreAll() {
    isRestored = true;
    const now = clock();
    const extra = store!.data.extra;
    for (const k in extra) {
      if (!k.startsWith(CHAT_KEY)) continue;
      try {
        restoreChat(k.slice(CHAT_KEY.length), extra[k], now);
      } catch (e) {
        report(e);
      }
      if (store!.rows) delete extra[k]; // живий стан — у chats; другу копію в пам'яті не тримаємо
    }
    // старий формат (усі чати одним значенням) — переносимо один раз
    if ("grammy:chats" in extra) {
      const legacy = extra["grammy:chats"] as Record<string, any> | undefined;
      if (legacy && typeof legacy === "object") {
        for (const id in legacy) {
          try {
            restoreChat(id, legacy[id], now);
            const s = chats.get(keyOf(id)!);
            if (s !== undefined) save(s, 5_000);
          } catch (e) {
            report(e);
          }
        }
      }
      delete extra["grammy:chats"];
      store!.mark("extra", "grammy:chats");
    }
    for (const key of goneEarly.keys()) saveKey(key, String(key));
    goneEarly.clear();
  }
  const restored = store
    ? store.ready().then(restoreAll).catch((e) => {
        isRestored = true;
        goneEarly.clear();
        report(e);
      })
    : null;

  const neighborsCache = new Map<string, { at: number; list: Promise<PresenceRecord[]> }>();

  function fixWeight(weight: unknown) {
    const w = typeof weight === "number" ? weight : Number(weight);
    return w >= 0 ? (w > MAX_WEIGHT ? MAX_WEIGHT : w) : -1; // NaN і від'ємне → -1 = не рахувати
  }

  /** Найгарячіше місце: один Date.now(), одна перевірка хвилини, два додавання. */
  function bump(s: ChatState, userId: number | undefined, weight: number) {
    if (weight !== 1 && (weight = fixWeight(weight)) < 0) return;
    const now = Date.now();
    if (now >= minEnd || now < minStart) tick(now);
    if (s.min !== curMin) advance(s);
    s.cur += weight;
    s.eventsToday += weight;
    if (typeof userId === "number") {
      if (userId !== 0 && userId - userId === 0) addUser(s, userId);
    } else if (userId) {
      const u = typeof userId === "string" || typeof userId === "bigint" ? Number(userId) : 0;
      if (u !== 0 && u - u === 0) addUser(s, u);
    }
    s.lastEventAt = now;
  }

  function statsOf(s: ChatState): ChatStats {
    clock();
    const recent = recentOf(s);
    const today = s.day === curDay;
    return {
      chatId: s.id,
      activity: activityOf(recent),
      recentEvents: recent,
      eventsToday: today ? s.eventsToday : 0,
      usersToday: today ? s.userCount : 0,
    };
  }

  function statsNow(key: Key) {
    const s = chats.get(key);
    if (s === undefined) return undefined;
    if (s.idle && lastFlushAt - s.lastEventAt > forgetMs) {
      forget(s); // тихий чат, якому вже час забутись: черга дійшла б до нього пізніше
      return undefined;
    }
    return statsOf(s);
  }

  function entryData(st: ChatStats) {
    const base: Record<string, unknown> = { installed: true, activity: st.activity };
    if (level >= 2) {
      base.eventsToday = st.eventsToday;
      base.usersToday = st.usersToday;
    }
    if (dataFn === undefined) return base;
    let more: unknown;
    try {
      more = dataFn(st);
    } catch (e) {
      report(e); // помилка в data() одного чату не має зупиняти оголошення решти
      return base;
    }
    return more && typeof more === "object" ? Object.assign(base, more) : base;
  }

  function forget(s: ChatState) {
    lastKey = NaN;
    chats.delete(s.key);
    live.delete(s);
    idle.delete(s);
    saveKey(s.key, s.id);
  }
  /** Тихий чат, оголошений як тихий: до наступного руху чи оновлення запису його не чіпаємо. */
  function settle(s: ChatState) {
    if (s.unsaved) save(s, 1000, true); // тихий чат flush більше не зберігає — дописуємо відкладене зараз
    live.delete(s);
    s.idle = true;
    s.min = -1;
    s.cur = 0;
    s.ring = null;
    if (s.lastSentAt < idleTailAt) idleUnsorted = true;
    else idleTailAt = s.lastSentAt;
    idle.add(s);
  }
  function sortIdle() {
    const a = Array.from(idle);
    a.sort((x, y) => x.lastSentAt - y.lastSentAt);
    idle.clear();
    for (let i = 0; i < a.length; i++) idle.add(a[i]!);
    idleTailAt = a.length ? a[a.length - 1]!.lastSentAt : 0;
    idleUnsorted = false;
  }

  async function flushRun() {
    if (!isRestored) await restored;
    const now = clock();
    const due: ChatState[] = [];
    const entries: any[] = [];
    const acts: number[] = [];
    const add = (s: ChatState, recent: number, activity: number, ttl: number) => {
      const today = s.day === curDay;
      const data = entryData({ chatId: s.id, activity, recentEvents: recent, eventsToday: today ? s.eventsToday : 0, usersToday: today ? s.userCount : 0 });
      const e: any = { chatId: s.id, level, data, ttlSec: ttl };
      if (capability) e.capability = capability;
      due.push(s);
      entries.push(e);
      acts.push(activity);
    };
    for (const s of live) {
      if (now - s.lastEventAt > forgetMs) {
        forget(s);
        continue;
      }
      const recent = recentOf(s);
      const activity = activityOf(recent);
      const ttl = recent > 0 ? ACTIVE_TTL : IDLE_TTL;
      // активний чат: оновлюємо, коли змінилась активність або запис скоро протухне;
      // тихий: раз на ~добу
      if (activity !== s.lastSentActivity || ttl !== s.lastSentTtl || (now - s.lastSentAt) / 1000 > s.lastSentTtl * 0.6) add(s, recent, activity, ttl);
      else if (recent === 0 && useIdle) settle(s);
    }
    if (idleUnsorted) sortIdle();
    if (idleDay !== curDay) {
      // нова доба: учорашні списки користувачів тихих чатів більше не потрібні
      idleDay = curDay;
      for (const s of idle) {
        if (s.day === curDay) continue;
        s.day = curDay;
        s.eventsToday = 0;
        s.few = null;
        s.many = null;
        s.userCount = 0;
      }
    }
    for (const s of idle) {
      if ((now - s.lastSentAt) / 1000 <= IDLE_DUE) break; // далі в черзі лише свіжіші
      if (now - s.lastEventAt > forgetMs) forget(s);
      else add(s, 0, 0, IDLE_TTL);
    }
    lastFlushAt = now;
    const n = due.length;
    if (!n) return;
    let firstErr: unknown;
    let hasErr = false;
    let errsInRow = 0;
    let failedAll: Array<{ chatId: string; error: string }> | null = null;
    let goneIds: string[] | null = null;
    for (let i = 0; i < n; i += BATCH) {
      const end = i + BATCH < n ? i + BATCH : n;
      // чат, з якого бота прибрали, поки йшли попередні пачки, уже не оголошуємо
      let part: any[] | null = null;
      for (let j = i; j < end; j++) {
        if (due[j]!.gone) {
          part = [];
          for (let q = i; q < end; q++) if (!due[q]!.gone) part.push(entries[q]);
          break;
        }
      }
      if (part === null) part = i === 0 && end === n ? entries : entries.slice(i, end);
      if (!part.length) continue;
      let failed: Array<{ chatId: string; error: string }>;
      try {
        // якщо UBN лежить, записи вже в черзі клієнта: вважаємо їх відправленими, вони доїдуть самі
        failed = (await client.putPresence(part)).failed;
        errsInRow = 0;
      } catch (e) {
        // одна погана пачка не блокує решту; дві поспіль — сервер відмовляє всім, далі не стукаємо
        if (!hasErr) {
          hasErr = true;
          firstErr = e;
        }
        if (++errsInRow >= 2) break;
        continue;
      }
      let bad: Set<string> | null = null;
      if (failed && failed.length) {
        bad = new Set();
        failedAll ??= [];
        for (let j = 0; j < failed.length; j++) {
          bad.add(String(failed[j]!.chatId));
          if (failedAll.length < 5) failedAll.push(failed[j]!);
        }
      }
      for (let j = i; j < end; j++) {
        const s = due[j]!;
        if (chats.get(s.key) !== s) {
          // чат прибрали (left) або забули (reset), поки запит летів: запис у мережі не має «воскреснути»
          if (s.gone && !chats.has(s.key)) (goneIds ??= []).push(s.id);
          continue;
        }
        if (bad !== null && bad.has(s.id)) continue;
        s.lastSentAt = now;
        s.lastSentActivity = acts[j]!;
        s.lastSentTtl = entries[j].ttlSec;
        save(s);
        if (s.idle) {
          // оновлений тихий запис — у хвіст черги
          idle.delete(s);
          idle.add(s);
          if (now > idleTailAt) idleTailAt = now;
        }
      }
    }
    if (goneIds !== null) for (let i = 0; i < goneIds.length; i += BATCH) client.deletePresence(goneIds.slice(i, i + BATCH)).catch(() => {});
    if (failedAll !== null) report(new Error("presence failed: " + JSON.stringify(failedAll)));
    if (hasErr) throw firstErr;
  }

  let flushing: Promise<void> | null = null;
  /** Одночасно йде лише одна відправка; повторний виклик чекає на ту саму. */
  function flush(): Promise<void> {
    if (flushing !== null) return flushing;
    const p = flushRun().catch(report).then(() => {
      flushing = null;
    });
    flushing = p;
    return p;
  }

  const timer = setInterval(flush, flushMs);
  (timer as any).unref?.();
  // перше оголошення — швидко, щоб читання «дозріло» раніше
  const firstTimer = setTimeout(flush, 5_000);
  (firstTimer as any).unref?.();

  async function loadNeighbors(chatId: string): Promise<PresenceRecord[]> {
    try {
      const r = await client.getPresence([chatId]);
      const list = r.chats?.[chatId];
      return Array.isArray(list) ? list : [];
    } catch (e) {
      if (e instanceof UbnError && (e.code === "no_presence_in_chat" || e.code === "presence_not_matured" || e.code === "offline")) return [];
      report(e);
      return [];
    }
  }

  function neighbors(chatId: string) {
    const now = Date.now();
    const hit = neighborsCache.get(chatId);
    if (hit !== undefined) {
      if (now - hit.at < cacheMs) return hit.list;
      neighborsCache.delete(chatId); // оновлений запис — у хвіст, щоб його не витіснили першим
    }
    const list = loadNeighbors(chatId);
    neighborsCache.set(chatId, { at: now, list });
    if (neighborsCache.size > MAX_NEIGHBORS) neighborsCache.delete(neighborsCache.keys().next().value!);
    return list;
  }

  function seen(chatId: string | number, chatType?: string, userId?: number, weight = 1) {
    if (chatType && !typeOk(chatType)) return;
    const s = chatId === lastKey ? lastState : find(chatId);
    if (s !== undefined) bump(s, userId, weight);
  }

  /** chatType необов'язковий: з ним вихід із чату, який ми не оголошуємо (приват, канал), нічого не коштує. */
  function left(chatId: string | number, chatType?: string) {
    const key = keyOf(chatId);
    if (key === undefined) return;
    const s = chats.get(key);
    if (s === undefined && chatType && !typeOk(chatType)) return;
    const id = s !== undefined ? s.id : String(key);
    neighborsCache.delete(id);
    if (s !== undefined) {
      lastKey = NaN;
      chats.delete(key);
      live.delete(s);
      idle.delete(s);
      s.gone = true;
    }
    // прибрати запис одразу, а не чекати, поки протухне; відомий тип — прибираємо й запис минулого запуску
    const drop = s !== undefined || !!chatType;
    if (!isRestored) {
      if (drop || !goneEarly.has(key)) goneEarly.set(key, drop); // запис цього чату може лежати на диску, який ще читається
    } else if (s !== undefined) saveKey(key, id);
    if (drop) client.deletePresence([id]).catch(() => {});
  }

  const noNeighbors = () => Promise.resolve<PresenceRecord[]>([]);
  const hasNone = () => Promise.resolve(false);
  const noTrack = () => {};
  const noStats = () => undefined;
  /** Без чату (inline-запит тощо) — один спільний об'єкт. */
  const NO_CHAT: UbnContextApi = { client, neighbors: noNeighbors, has: hasNone, track: noTrack, stats: noStats };
  function trackedApi(key: Key, id: string): UbnContextApi {
    return {
      client,
      neighbors: () => neighbors(id),
      has: async (publicId) => {
        const list = await neighbors(id);
        for (let i = 0; i < list.length; i++) if (list[i]!.agentPublicId === publicId) return true;
        return false;
      },
      track: (weight = 1) => {
        const s = chats.get(key) ?? open(key);
        if (s !== undefined) bump(s, undefined, weight);
      },
      stats: () => statsNow(key),
    };
  }
  function untrackedApi(key: Key): UbnContextApi {
    return {
      client, neighbors: noNeighbors, has: hasNone, track: noTrack,
      stats: () => statsNow(key),
    };
  }

  function chat(chatId: string | number | undefined, chatType: string | undefined = "supergroup"): UbnContextApi {
    const key = keyOf(chatId);
    if (key === undefined) return NO_CHAT;
    if (!chatType || !typeOk(chatType)) return untrackedApi(key);
    const s = chats.get(key);
    // об'єкт із замиканнями створюється раз на чат, а не на кожен апдейт
    return s === undefined ? trackedApi(key, String(key)) : (s.api ??= trackedApi(key, s.id));
  }

  /** seen() і chat() одним викликом — для адаптерів на кшталт grammY: один пошук чату на апдейт. */
  function visit(chatId: string | number | undefined, chatType?: string, userId?: number): UbnContextApi {
    if (chatType === undefined || (chatType !== "" && typeOk(chatType))) {
      const s = chatId === lastKey ? lastState : find(chatId);
      if (s !== undefined) {
        bump(s, userId, 1);
        return (s.api ??= trackedApi(s.key, s.id));
      }
    } else if (chatId !== undefined) seen(chatId, chatType, userId);
    return chat(chatId, chatType);
  }

  let stopping: Promise<void> | null = null;
  async function stopRun() {
    clearInterval(timer);
    clearTimeout(firstTimer);
    if (flushing !== null) await flushing; // відправка, що вже йде, має дописати свій стан до закриття сховища
    await flush();
    stopped = true;
    for (const s of live) save(s, 0, true); // лічильники, що змінились після останньої відправки (тихі вже на диску)
    await client.close();
  }

  return {
    client,
    /** Викликайте на кожен апдейт: чат, тип чату, хто написав. */
    seen,
    /** Бота прибрали з чату. */
    left,
    /** API мережі в межах одного чату (те саме, що ctx.ubn у grammY). */
    chat,
    visit,
    /** Відправити накопичене зараз. */
    flush,
    /** Зупинити таймери, відправити й зберегти все; викличте перед зупинкою бота. Повторний виклик нічого не робить. */
    stop(): Promise<void> {
      return (stopping ??= stopRun());
    },
    /** Забути всю статистику чатів, кеш і чергу (файл теж). */
    async reset() {
      if (!isRestored) await restored; // інакше стан, що ще читається з диска, повернувся б після очищення
      lastKey = NaN;
      chats.clear();
      live.clear();
      idle.clear();
      idleTailAt = 0;
      idleUnsorted = false;
      lastFlushAt = 0;
      neighborsCache.clear();
      await client.reset();
    },
  };
}

export type UbnNetwork = ReturnType<typeof createNetwork>;
