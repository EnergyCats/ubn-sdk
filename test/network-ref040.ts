// Еталон для тестів network-*: реалізація ядра з версії 0.4.0 (до аудиту 21.11.2026), дослівно.
// Змінено лише шлях імпорту клієнта. У пакет не входить.
import { UbnClient, UbnError, type Level, type PresenceRecord, type UbnClientOptions } from "../src/client.js";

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

interface ChatState {
  minutes: Map<number, number>; // хвилина → події
  day: number;
  eventsToday: number;
  users: Set<number>;
  lastEventAt: number;
  lastSentAt: number;
  lastSentActivity: number;
  lastSentTtl: number;
}

function activityOf(recent: number) {
  // ~10 подій за 10 хв ≈ 28, ~50 ≈ 81, 100+ ≈ 96+
  return Math.round(100 * (1 - Math.exp(-recent / 30)));
}

export function createNetwork(opts: UbnNetworkOptions) {
  const client = new UbnClient(opts);
  const level = opts.level ?? 1;
  const types = new Set(opts.chatTypes ?? ["group", "supergroup"]);
  const forgetMs = (opts.forgetAfterSec ?? 7 * 86_400) * 1000;
  const cacheMs = (opts.neighborsCacheSec ?? 60) * 1000;
  const onError = opts.onError ?? ((e) => console.warn("[ubn]", e instanceof Error ? e.message : e));
  const chats = new Map<string, ChatState>();
  const store = client.store;
  // стан чатів переживає перезапуск бота (якщо persist не вимкнено)
  const num = (v: unknown, d = 0) => (Number.isFinite(Number(v)) ? Number(v) : d);
  const goneEarly = new Set<string>(); // чати, з яких бота прибрали ще до того, як файл прочитано
  let isRestored = !store;
  const CHAT_KEY = "grammy:chat:"; // кожен чат — окремий ключ сховища: на диск іде лише той, що змінився
  function restoreChat(id: string, x: any) {
    if (!x || typeof x !== "object") return;
    if (goneEarly.has(id)) {
      client.deletePresence([id]).catch(() => {});
      return;
    }
    const old: ChatState = {
      minutes: new Map(Array.isArray(x.minutes) ? x.minutes : []), day: num(x.day), eventsToday: num(x.eventsToday),
      users: new Set(Array.isArray(x.users) ? x.users : []), lastEventAt: num(x.lastEventAt), lastSentAt: num(x.lastSentAt),
      lastSentActivity: num(x.lastSentActivity, -1), lastSentTtl: num(x.lastSentTtl),
    };
    const cur = chats.get(id);
    if (!cur) {
      chats.set(id, old);
      return;
    }
    // Чат уже отримав апдейти, поки стан читався з диска: зливаємо збережене з новим, а не губимо його.
    for (const [m, v] of old.minutes) cur.minutes.set(m, (cur.minutes.get(m) ?? 0) + v);
    if (old.day === cur.day) {
      cur.eventsToday += old.eventsToday;
      for (const u of old.users) cur.users.add(u);
    }
    cur.lastEventAt = Math.max(cur.lastEventAt, old.lastEventAt);
    cur.lastSentAt = old.lastSentAt;
    cur.lastSentActivity = old.lastSentActivity;
    cur.lastSentTtl = old.lastSentTtl;
  }
  const restored = store?.ready().then(() => {
    isRestored = true;
    const extra = store.data.extra;
    for (const k in extra) {
      if (!k.startsWith(CHAT_KEY)) continue;
      restoreChat(k.slice(CHAT_KEY.length), extra[k]);
      if (store.rows) delete extra[k]; // живий стан — у chats; другу копію в пам'яті не тримаємо
    }
    // старий формат (усі чати одним значенням) — переносимо один раз
    const legacy = extra["grammy:chats"] as Record<string, any> | undefined;
    if (legacy !== undefined) {
      if (legacy && typeof legacy === "object") {
        for (const id in legacy) {
          restoreChat(id, legacy[id]);
          saveChat(id, 5_000);
        }
      }
      delete extra["grammy:chats"];
      store.mark("extra", "grammy:chats");
    }
    for (const id of goneEarly) saveChat(id);
    goneEarly.clear();
  });
  /** Значення чату для диска — збирається лише в момент запису; undefined (чату вже немає) = видалити. */
  function chatRow(id: string) {
    const s = chats.get(id);
    if (!s) return undefined;
    return {
      minutes: Array.from(s.minutes), day: s.day, eventsToday: s.eventsToday, users: Array.from(s.users),
      lastEventAt: s.lastEventAt, lastSentAt: s.lastSentAt, lastSentActivity: s.lastSentActivity, lastSentTtl: s.lastSentTtl,
    };
  }
  function saveChat(id: string, delayMs = 1000) {
    store?.mark("extra", CHAT_KEY + id, delayMs, () => chatRow(id));
  }
  const neighborsCache = new Map<string, { at: number; list: Promise<PresenceRecord[]> }>();

  const minuteNow = () => Math.floor(Date.now() / 60_000);
  const dayNow = () => Math.floor(Date.now() / 86_400_000);

  function bump(chatId: string, userId: number | undefined, weight: number) {
    let s = chats.get(chatId);
    const m = minuteNow();
    const d = dayNow();
    if (!s) {
      s = { minutes: new Map(), day: d, eventsToday: 0, users: new Set(), lastEventAt: 0, lastSentAt: 0, lastSentActivity: -1, lastSentTtl: 0 };
      chats.set(chatId, s);
    }
    if (s.day !== d) {
      s.day = d;
      s.eventsToday = 0;
      s.users.clear();
    }
    goneEarly.delete(chatId);
    s.minutes.set(m, (s.minutes.get(m) ?? 0) + weight);
    s.eventsToday += weight;
    if (userId) s.users.add(userId);
    s.lastEventAt = Date.now();
  }

  function statsOf(chatId: string, s: ChatState): ChatStats {
    const m = minuteNow();
    let recent = 0;
    for (const [k, v] of s.minutes) {
      if (k <= m - WINDOW_MIN) s.minutes.delete(k);
      else recent += v;
    }
    const today = s.day === dayNow();
    return {
      chatId,
      activity: activityOf(recent),
      recentEvents: recent,
      eventsToday: today ? s.eventsToday : 0,
      usersToday: today ? s.users.size : 0,
    };
  }

  function entryData(st: ChatStats) {
    const base: Record<string, unknown> = { installed: true, activity: st.activity };
    if (level >= 2) {
      base.eventsToday = st.eventsToday;
      base.usersToday = st.usersToday;
    }
    const more = opts.data?.(st);
    return more ? Object.assign(base, more) : base;
  }

  let flushing = false;
  async function flush() {
    if (flushing) return;
    flushing = true;
    try {
      await restored;
      const now = Date.now();
      const due: Array<{ chatId: string; s: ChatState; st: ChatStats; ttl: number }> = [];
      for (const [chatId, s] of chats) {
        if (now - s.lastEventAt > forgetMs) {
          chats.delete(chatId);
          saveChat(chatId);
          continue;
        }
        const st = statsOf(chatId, s);
        const ttl = st.recentEvents > 0 ? ACTIVE_TTL : IDLE_TTL;
        const age = (now - s.lastSentAt) / 1000;
        const changed = st.activity !== s.lastSentActivity || ttl !== s.lastSentTtl;
        // активний чат: оновлюємо, коли змінилась активність або запис скоро протухне;
        // тихий: раз на ~добу
        if (changed || age > s.lastSentTtl * 0.6) due.push({ chatId, s, st, ttl });
      }
      if (!due.length) return;
      const entries = new Array(due.length);
      for (let i = 0; i < due.length; i++) {
        const d = due[i]!;
        const e: any = { chatId: d.chatId, level, data: entryData(d.st), ttlSec: d.ttl };
        if (opts.capability) e.capability = opts.capability;
        entries[i] = e;
      }
      // якщо UBN лежить, записи вже в черзі клієнта: вважаємо їх відправленими, вони доїдуть самі
      const { failed } = await client.putPresence(entries);
      const bad = new Set<string>();
      for (let i = 0; i < failed.length; i++) bad.add(failed[i]!.chatId);
      for (let i = 0; i < due.length; i++) {
        const d = due[i]!;
        if (bad.has(d.chatId)) continue;
        d.s.lastSentAt = now;
        d.s.lastSentActivity = d.st.activity;
        d.s.lastSentTtl = d.ttl;
        saveChat(d.chatId);
      }
      if (failed.length) onError(new Error("presence failed: " + JSON.stringify(failed.slice(0, 5))));
    } catch (e) {
      onError(e);
    } finally {
      flushing = false;
    }
  }

  const timer = setInterval(flush, (opts.flushEverySec ?? 60) * 1000);
  (timer as any).unref?.();
  // перше оголошення — швидко, щоб читання «дозріло» раніше
  const firstTimer = setTimeout(flush, 5_000);
  (firstTimer as any).unref?.();

  async function loadNeighbors(chatId: string): Promise<PresenceRecord[]> {
    try {
      const r = await client.getPresence([chatId]);
      return r.chats[chatId] ?? [];
    } catch (e) {
      if (e instanceof UbnError && (e.code === "no_presence_in_chat" || e.code === "presence_not_matured" || e.code === "offline")) return [];
      onError(e);
      return [];
    }
  }

  function neighbors(chatId: string) {
    const hit = neighborsCache.get(chatId);
    if (hit && Date.now() - hit.at < cacheMs) return hit.list;
    const list = loadNeighbors(chatId);
    neighborsCache.set(chatId, { at: Date.now(), list });
    if (neighborsCache.size > 5000) neighborsCache.delete(neighborsCache.keys().next().value!);
    return list;
  }

  function seen(chatId: string | number, chatType?: string, userId?: number, weight = 1) {
    if (chatType && !types.has(chatType as any)) return;
    bump(String(chatId), userId, weight);
  }

  function left(chatId: string | number) {
    const id = String(chatId);
    const known = chats.delete(id);
    neighborsCache.delete(id);
    if (!isRestored) goneEarly.add(id); // запис цього чату може лежати на диску, який ще читається
    else saveChat(id);
    if (known) client.deletePresence([id]).catch(() => {}); // прибрати запис одразу, а не чекати, поки протухне
  }

  function chat(chatId: string | number | undefined, chatType: string | undefined = "supergroup"): UbnContextApi {
    const id = chatId === undefined ? undefined : String(chatId);
    const tracked = !!id && !!chatType && types.has(chatType as any);
    return {
      client,
      neighbors: () => (id && tracked ? neighbors(id) : Promise.resolve([])),
      has: async (publicId) => (id && tracked ? (await neighbors(id)).some((r) => r.agentPublicId === publicId) : false),
      track: (weight = 1) => {
        if (id && tracked) bump(id, undefined, weight);
      },
      stats: () => {
        const s = id ? chats.get(id) : undefined;
        return s && id ? statsOf(id, s) : undefined;
      },
    };
  }

  return {
    client,
    /** Викликайте на кожен апдейт: чат, тип чату, хто написав. */
    seen,
    /** Бота прибрали з чату. */
    left,
    /** API мережі в межах одного чату (те саме, що ctx.ubn у grammY). */
    chat,
    /** Відправити накопичене зараз. */
    flush,
    /** Зупинити таймери, відправити й зберегти все; викличте перед зупинкою бота. */
    async stop() {
      clearInterval(timer);
      clearTimeout(firstTimer);
      await flush();
      for (const id of chats.keys()) saveChat(id, 0); // лічильники, що змінились після останньої відправки
      await client.close();
    },
    /** Забути всю статистику чатів, кеш і чергу (файл теж). */
    async reset() {
      chats.clear();
      neighborsCache.clear();
      await client.reset();
    },
  };
}

export type UbnNetwork = ReturnType<typeof createNetwork>;
