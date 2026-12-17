// UbnNetwork: the UBN plugin core, independent of any framework.
// Counts chat activity, announces the bot to the network, returns chat neighbors, survives UBN outages.
// Adapters (grammY, a custom getUpdates loop etc.) only call seen()/left()/chat().
import { UbnClient, UbnError, type Level, type PresenceRecord, type UbnClientOptions } from "./client.js";

/** What the network sees about one chat. */
export interface ChatStats {
  chatId: string;
  /** 0–100 */
  activity: number;
  /** Updates in the last 10 minutes. */
  recentEvents: number;
  /** Updates during the current UTC day. */
  eventsToday: number;
  /** Distinct users during the day (a count only; user ids never leave the bot). */
  usersToday: number;
}

export interface UbnNetworkOptions extends UbnClientOptions {
  apiKey: string;
  /** Record level. 1: activity only. 2: + eventsToday, usersToday. 3: + whatever data() returns. */
  level?: Level;
  /** Extra fields for a chat record (merged over the automatic ones). */
  data?: (stats: ChatStats) => Record<string, unknown> | undefined;
  /** Capability of the records, so readers get a schemaRef. */
  capability?: string;
  /** How often to send announcements, seconds. Default 60. */
  flushEverySec?: number;
  /** How long a quiet chat stays ours after its last update, seconds. Default 7 days. */
  forgetAfterSec?: number;
  /** Chat types to announce. Default: group, supergroup. */
  chatTypes?: Array<"private" | "group" | "supergroup" | "channel">;
  /** How long to cache a chat's neighbors, seconds. Default 60. */
  neighborsCacheSec?: number;
  /**
   * Offline mode and state persistence come from the client options (default ".ubn-cache.json").
   * Chat rows are written to disk at most every 5 minutes; stop(), client.close() and process exit write the rest.
   */
  /** Where background errors go. Default console.warn. */
  onError?: (err: unknown) => void;
}

export interface UbnContextApi {
  /** Other network agents in this chat. Empty while our announcement matures (~1–2 min). */
  neighbors(): Promise<PresenceRecord[]>;
  /** Whether an agent with this publicId is in the chat. */
  has(publicId: string): Promise<boolean>;
  /** Add event weight (e.g. a finished game counts as 5 messages). */
  track(weight?: number): void;
  /** Current chat statistics as the network sees them. */
  stats(): ChatStats | undefined;
  /** The full client for everything else: grants, Storage, schemas, discovery. */
  client: UbnClient;
}


const WINDOW_MIN = 10;
const ACTIVE_TTL = 420; // 7 min: TTL of an active chat entry
const IDLE_TTL = 93_600; // 26 h: a quiet chat is announced once a day
const IDLE_DUE = IDLE_TTL * 0.6; // after this many seconds a quiet entry is refreshed
const BATCH = 50; // how many entries the server takes per request
const MAX_WEIGHT = 1e6; // a larger event weight is a bug in the bot code
const MAX_ID_LEN = 64;
const MAX_USERS = 1 << 20; // max number of ids read from disk
const FEW_USERS = 8; // up to this many users a plain array is used, beyond that a hash table
const MAX_NEIGHBORS = 5000;
const SAVE_MS = 300_000; // chat row goes to disk no more often than this
const MAX_TIMER_MS = 2_147_483_647;

/** Chat key in the Map: a number if the id is numeric (avoids String() on every update), otherwise a string. */
type Key = number | string;

interface ChatState {
  /** id as a string: this is how it goes to the network and to disk */
  id: string;
  key: Key;
  /** events of the current minute `min` */
  cur: number;
  /** minute the counters are rolled up to, -1 for a quiet chat */
  min: number;
  /** events of the nine previous minutes: ring[minute % 10], null means there were none */
  ring: number[] | null;
  day: number;
  eventsToday: number;
  /** who wrote during the day: up to FEW_USERS an array, beyond that an open hash table (0 = empty) */
  few: number[] | null;
  many: Float64Array | null;
  userCount: number;
  lastEventAt: number;
  lastSentAt: number;
  lastSentActivity: number;
  lastSentTtl: number;
  /** when the chat row was last marked for writing to disk */
  savedAt: number;
  /** there are changes that save() postponed because of SAVE_MS */
  unsaved: boolean;
  /** quiet and already announced as quiet: sits in the idle queue, flush doesn't touch it every minute */
  idle: boolean;
  /** the bot was removed from the chat */
  gone: boolean;
  api: UbnContextApi | null;
  rowKey: string | null;
  row: (() => unknown) | null;
}

function activityFormula(recent: number) {
  // ~10 events in 10 min ≈ 28, ~50 ≈ 81, 100+ ≈ 96+
  return Math.round(100 * (1 - Math.exp(-recent / 30)));
}
// whole values come from a table (same numbers, no Math.exp per chat)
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
/** Remember a user (id is a finite number, not 0). Duplicates are not counted. */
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

/** Chat id → key. undefined means it is not an id (empty, NaN, object, too long a string). */
function keyOf(chatId: unknown): Key | undefined {
  if (typeof chatId === "number") return chatId - chatId === 0 ? chatId : undefined;
  if (typeof chatId === "bigint") chatId = String(chatId);
  if (typeof chatId !== "string" || chatId === "" || chatId.length > MAX_ID_LEN) return undefined;
  const n = +chatId;
  return n - n === 0 && String(n) === chatId ? n : chatId; // "-100123" and -100123 are the same chat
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
  /** Whether we announce chats of this type (no Set lookup on every update). */
  function typeOk(t: string) {
    switch (t) {
      case "supergroup": return okSuper;
      case "group": return okGroup;
      case "private": return okPrivate;
      case "channel": return okChannel;
      default: return types.has(t);
    }
  }
  // NaN, 0 or a negative value in settings must not turn the timer into an endless loop
  const sec = (v: unknown, d: number, min: number) => (typeof v === "number" && v >= min && v - v === 0 ? v : d);
  const forgetMs = sec(opts.forgetAfterSec, 7 * 86_400, 0) * 1000;
  const cacheMs = sec(opts.neighborsCacheSec, 60, 0) * 1000;
  const flushMs = Math.min(Math.max(sec(opts.flushEverySec, 60, 0) * 1000, 100), MAX_TIMER_MS);
  const onError = opts.onError ?? ((e) => console.warn("[ubn]", e instanceof Error ? e.message : e));
  /** The user's onError must not break background work (or the process, via an unhandled rejection). */
  function report(e: unknown) {
    try {
      onError(e);
    } catch {
      /* the error handler itself threw */
    }
  }
  const chats = new Map<Key, ChatState>();
  // "Live" chats are walked by flush every minute. Quiet ones that are already announced sit in a queue by announce time,
  // and only its head is checked. If chats are forgotten before a quiet entry gets refreshed, the queue isn't needed.
  const live = new Set<ChatState>();
  const idle = new Set<ChatState>();
  const useIdle = forgetMs >= IDLE_DUE * 1000;
  let idleTailAt = 0;
  let idleUnsorted = false;
  let idleDay = -1;
  let lastFlushAt = 0; // time of the last chat walk in flush
  let stopped = false;
  const store = client.store;

  // ── Clock: minute and day are computed once a minute, not on every update ──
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

  /** Roll the chat's counters up to the current minute and day. A quiet chat becomes live. Rare path. */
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
    } // d < 0: the clock was set back, keep counting in the same minute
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
        // a send after the forget deadline already happened: the chat starts clean, as if it had been forgotten then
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

  /** Events in the last 10 minutes. The clock must be fresh (clock()). */
  function recentOf(s: ChatState) {
    if (s.min !== curMin) {
      if (s.idle) return 0;
      advance(s);
    }
    const g = s.ring;
    if (g === null) return s.cur;
    let r = 0;
    let i = s.min % WINDOW_MIN; // from the oldest minute to the newest: same sum as before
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
      // random phase: otherwise chats that appeared together would keep writing in the same minute
      savedAt: Date.now() - Math.random() * SAVE_MS, unsaved: false, idle: false, gone: false, api: null, rowKey: null, row: null,
    };
  }
  // last chat: updates often come in runs from one chat, so we skip the Map lookup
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
  /** Chat state, created if missing. undefined means the id is invalid or the network is already stopped. */
  function open(chatId: unknown): ChatState | undefined {
    const key = keyOf(chatId);
    if (key === undefined) return undefined;
    let s = chats.get(key);
    if (s !== undefined) return s;
    if (stopped) return undefined; // after stop() no new chats are created: nobody would send them anyway
    clock();
    s = newState(key);
    chats.set(key, s);
    live.add(s);
    return s;
  }

  // chat state survives a bot restart (unless persist is disabled)
  const CHAT_KEY = "grammy:chat:"; // each chat is a separate store key: only the one that changed goes to disk
  /** Chat value for disk, built only at write time. Same format as in 0.4.0. */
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
  /** undefined (the chat is gone) = delete the row. */
  function rowNow(key: Key) {
    const s = chats.get(key);
    return s === undefined ? undefined : rowOf(s);
  }
  /**
   * Chat row (with all users of the day) goes to disk no more often than SAVE_MS: in a large chat it is hundreds of KB,
   * and sending runs every minute. After a crash the last few minutes of changes may be missing. force writes immediately.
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

  // chats the bot was removed from before the file was read. true means the network entry was already removed
  const goneEarly = new Map<Key, boolean>();
  let isRestored = !store;
  /** Merge a saved chat state into memory. Data from disk may be corrupt, so take only what makes sense. */
  function restoreChat(id: string, x: any, now: number) {
    if (!x || typeof x !== "object") return;
    const key = keyOf(id);
    if (key === undefined) {
      store!.mark("extra", CHAT_KEY + id, 1000, () => undefined);
      return;
    }
    const early = goneEarly.get(key);
    if (early !== undefined) {
      // what was saved predates leaving the chat, it is no longer needed
      if (!early && !chats.has(key)) {
        goneEarly.set(key, true);
        client.deletePresence([String(key)]).catch(() => {});
      }
      return;
    }
    // A chat may have received updates while its state was being read from disk: merge the saved state with the new one instead of losing it.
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
        const minute = p[0];
        const events = p[1];
        if (typeof minute !== "number" || typeof events !== "number" || !(events > 0) || events > 1e12 || (minute | 0) !== minute) continue;
        if (minute === s.min) s.cur += events;
        else if (minute >= 0 && minute < s.min && minute > s.min - WINDOW_MIN) {
          s.ring ??= [0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
          s.ring[minute % WINDOW_MIN]! += events;
        }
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
    // a time from the future would make the chat "eternal"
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
      if (store!.rows) delete extra[k]; // live state is in chats: no second copy in memory
    }
    // old format (all chats in one value): migrate once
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
    return w >= 0 ? (w > MAX_WEIGHT ? MAX_WEIGHT : w) : -1; // NaN and negative → -1 = don't count
  }

  /** The hottest spot: one Date.now(), one minute check, two additions. */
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
      forget(s); // a quiet chat that is already due to be forgotten: the queue would reach it later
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
      report(e); // an error in one chat's data() must not stop announcing the rest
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
  /** A quiet chat announced as quiet: not touched until the next activity or entry refresh. */
  function settle(s: ChatState) {
    if (s.unsaved) save(s, 1000, true); // a quiet chat is no longer saved by flush, so write the postponed changes now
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
      // active chat: refresh when activity changed or the entry is about to expire,
      // quiet: about once a day
      if (activity !== s.lastSentActivity || ttl !== s.lastSentTtl || (now - s.lastSentAt) / 1000 > s.lastSentTtl * 0.6) add(s, recent, activity, ttl);
      else if (recent === 0 && useIdle) settle(s);
    }
    if (idleUnsorted) sortIdle();
    if (idleDay !== curDay) {
      // new day: yesterday's user lists of quiet chats are no longer needed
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
      if ((now - s.lastSentAt) / 1000 <= IDLE_DUE) break; // later in the queue there are only fresher ones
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
      // a chat the bot was removed from during earlier batches is no longer announced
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
        // if UBN is down the entries are already in the client's queue: count them as sent, they'll arrive on their own
        failed = (await client.putPresence(part)).failed;
        errsInRow = 0;
      } catch (e) {
        // one bad batch doesn't block the rest. Two in a row mean the server is refusing everything, so stop sending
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
          // the chat was removed (left) or forgotten (reset) while the request was in flight: the network entry must not come back
          if (s.gone && !chats.has(s.key)) (goneIds ??= []).push(s.id);
          continue;
        }
        if (bad !== null && bad.has(s.id)) continue;
        s.lastSentAt = now;
        s.lastSentActivity = acts[j]!;
        s.lastSentTtl = entries[j].ttlSec;
        save(s);
        if (s.idle) {
          // refreshed quiet entry goes to the tail of the queue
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
  /** Only one send runs at a time. A repeated call waits for the same one. */
  function flush(): Promise<void> {
    if (flushing !== null) return flushing;
    const p = flushRun().catch(report).then(() => {
      flushing = null;
    });
    flushing = p;
    return p;
  }

  // client.close() and exit/signal hooks: rows deferred by SAVE_MS go to disk too, not only on stop()
  store?.onBeforeClose(() => {
    for (const s of live) if (s.unsaved) save(s, 0, true);
  });

  const timer = setInterval(flush, flushMs);
  (timer as any).unref?.();
  // first announcement is fast so reads "mature" sooner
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
      neighborsCache.delete(chatId); // refreshed entry goes to the tail so it isn't evicted first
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

  /** chatType is optional: with it, leaving a chat we don't announce (private, channel) costs nothing. */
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
    // remove the entry right away instead of waiting for it to expire. With a known type, also remove the entry from the previous run
    // a Major also removes the chat from its chat list, even for a chat that this process has not seen
    const drop = s !== undefined || !!chatType || (client.majorInfo !== null && client.majorInfo.level > 0);
    if (!isRestored) {
      if (drop || !goneEarly.has(key)) goneEarly.set(key, drop); // this chat's entry may be on a disk that is still being read
    } else if (s !== undefined) saveKey(key, id);
    if (drop) client.deletePresence([id]).catch(() => {});
  }

  const noNeighbors = () => Promise.resolve<PresenceRecord[]>([]);
  const hasNone = () => Promise.resolve(false);
  const noTrack = () => {};
  const noStats = () => undefined;
  /** No chat (inline query etc.): one shared object. */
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
    // the object with closures is created once per chat, not on every update
    return s === undefined ? trackedApi(key, String(key)) : (s.api ??= trackedApi(key, s.id));
  }

  /** seen() and chat() in one call, for adapters like grammY: one chat lookup per update. */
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
    if (flushing !== null) await flushing; // a send already in progress must finish writing its state before the store closes
    await flush();
    stopped = true;
    for (const s of live) save(s, 0, true); // counters changed after the last send (quiet ones are already on disk)
    await client.close();
  }

  return {
    client,
    /** Call on every update: chat id, chat type, author id. */
    seen,
    /** The bot was removed from a chat. */
    left,
    /** Network API scoped to one chat (the same as ctx.ubn in grammY). */
    chat,
    /** seen() and chat() in one call, for framework adapters. */
    visit,
    /** Send what has accumulated now. */
    flush,
    /**
     * Send the full list of chats the bot is in (a Major only; for other agents it does nothing and returns level 0).
     * Entries are chat ids or { chatId, joinedAt }. Returns the list size and sequence reported by UBN.
     */
    syncAllChats: (chats: Parameters<UbnClient["syncAllChats"]>[0]) => client.syncAllChats(chats),
    /** Chat list state of a Major (level, state, count, sequence, cap), or null for other agents. */
    get majorInfo() {
      return client.majorInfo;
    },
    /** Stop timers, send and save everything; call before the bot stops. Repeated calls do nothing. */
    stop(): Promise<void> {
      return (stopping ??= stopRun());
    },
    /** Forget all chat statistics, the cache and the queue (the file too). */
    async reset() {
      if (!isRestored) await restored; // otherwise state still being read from disk would come back after the clear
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
