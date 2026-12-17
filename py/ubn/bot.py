"""UBN plugin for bots: one line, then it runs by itself.

aiogram 3:
    net = UBN(api_key=os.environ["UBN_KEY"])
    net.setup(dp)                       # or dp.update.outer_middleware(net)

    @dp.message(Command("partners"))
    async def partners(message: Message, ubn: UbnChat):
        near = await ubn.neighbors()

python-telegram-bot 20+:
    app.add_handler(net.ptb_handler(), group=-1)
    ... ubn = net.chat(update.effective_chat.id)

Any other framework:
    net.seen(chat_id, chat_type, user_id)   # on every update
    ubn = net.chat(chat_id)

Events and requests from other agents (the inbox is listened to in the background, the position is saved):
    @net.on_event("order.paid")             # "order.*" matches all types with that prefix, "*" matches everything
    async def paid(item): print(item["from"], item["payload"])

    @net.on_request("price")                # whatever the handler returns goes back as the reply
    async def price(item): return {"uah": 120}

    net.setup(dp)                           # aiogram: the listener starts together with the bot
    net.start_listening()                   # other frameworks: call inside the event loop
"""
from __future__ import annotations

import asyncio
import json
import math
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

from .client import UbnClient, UbnError, Persist, _dumps

WINDOW_MIN = 10
ACTIVE_TTL = 420       # 7 min: record of an active chat
IDLE_TTL = 93_600      # 26 h: a quiet chat is announced once a day
MAX_USERS = 10_000     # distinct users per day remembered in one chat (beyond this usersToday stops growing)
_PART = "chats"        # store part: one counter row per chat, only the changed ones go to disk
_UPART = "users"       # users of the day: rows "<chat>/<n>", each holds only the new ids since the previous write
_UCHUNK = 80           # ids per row: such a row fits whole in one database page, with no overflow pages
SAVE_EVERY = 300       # write changed chats to disk at most once per 5 min...
SAVE_AFTER = 200_000   # ...or sooner, once this many chats have changed
DB_CHUNK = 2000        # rows per transaction: the event loop gets control between transactions


def _activity(recent: float) -> int:
    if not recent > 0:  # covers negative values and NaN
        return 0
    return round(100 * (1 - math.exp(-recent / 30)))


def _num(v: Any, d: Any = 0) -> Any:
    return v if type(v) in (int, float) and v == v else d


class _ChatState:
    __slots__ = ("minutes", "m", "mv", "day", "events_today", "users", "last_event_at", "last_sent_at",
                 "last_sent_activity", "last_sent_ttl", "clean", "raw", "cid", "unew", "useq", "uday")

    def __init__(self) -> None:
        self.minutes: Dict[int, float] = {}  # previous minutes of the window: minute -> events
        self.m = 0                # current minute...
        self.mv: float = 0        # ...and its events: no dict per event
        self.day = 0
        self.events_today: float = 0
        self.users: set = set()
        self.last_event_at: float = 0
        self.last_sent_at: float = 0
        self.last_sent_activity = -1
        self.last_sent_ttl = 0
        self.clean = False         # True: this exact state is on disk
        self.raw: Any = None       # chat_id as the framework gives it (key for fast lookup)
        self.cid = ""              # the same as a string
        self.unew: Optional[list] = None  # users not on disk yet
        self.useq = 0              # how many user rows of this chat are on disk
        self.uday = 0              # which day those rows belong to


@dataclass
class ChatStats:
    __slots__ = ("chat_id", "activity", "recent_events", "events_today", "users_today")
    chat_id: str
    activity: int
    recent_events: float
    events_today: float
    users_today: int


class UbnChat:
    """What a handler sees: the network within one chat."""

    __slots__ = ("_net", "chat_id", "_tracked", "client")

    def __init__(self, net: "UBN", chat_id: Optional[str], tracked: bool):
        self._net, self.chat_id, self._tracked = net, chat_id, tracked
        self.client = net.client

    async def neighbors(self) -> list:
        """Other agents of the network in this chat. Empty while the announcement is still "maturing" (~1–2 min). Each item is a dict with agentPublicId, level, data and, when known, joinedAt (unix ms of the first time that agent appeared in this chat)."""
        if not (self.chat_id and self._tracked):
            return []
        return await self._net._neighbors(self.chat_id)

    async def has(self, public_id: str) -> bool:
        """Whether a specific partner is in the chat."""
        for r in await self.neighbors():
            if isinstance(r, dict) and r.get("agentPublicId") == public_id:
                return True
        return False

    def track(self, weight: float = 1) -> None:
        """Add event weight: a finished game can weigh as much as 5 messages."""
        if self.chat_id and self._tracked and weight == weight:  # NaN would corrupt the counters for good
            self._net._bump(self.chat_id, None, weight)

    def stats(self) -> Optional[ChatStats]:
        s = self._net._chats.get(self.chat_id) if self.chat_id else None
        return self._net._stats(self.chat_id, s) if s else None


class UBN:
    def __init__(
        self,
        api_key: str,
        *,
        level: int = 1,
        data: Optional[Callable[[ChatStats], Optional[dict]]] = None,
        capability: Optional[str] = None,
        flush_every: float = 60,
        forget_after: float = 7 * 86_400,
        chat_types: tuple = ("group", "supergroup"),
        neighbors_cache: float = 60,
        persist: Persist = ".ubn-cache.json",
        on_error: Optional[Callable[[BaseException], Any]] = None,
        **client_options: Any,
    ):
        """
        level      1: activity, 2: + eventsToday, usersToday, 3: + whatever data() returns
        data       custom fields for the chat record: data=lambda s: {"gamesToday": games(s.chat_id)}
        persist    ".ubn-cache.json" (default) | "memory" | False: offline queue and saved stats
                              (on disk it is SQLite next to it: ".ubn-cache.sqlite", an old JSON is migrated automatically)
        """
        self.client = UbnClient(api_key, persist=persist, **client_options)
        self.level, self._data, self.capability = level, data, capability
        self.flush_every, self.forget_after = flush_every, forget_after
        self.chat_types = set(chat_types)
        self.cache_sec = neighbors_cache
        self.on_error = on_error or (lambda e: print(f"[ubn] {e}"))
        self._chats: Dict[str, _ChatState] = {}
        self._alias: Dict[Any, _ChatState] = {}  # chat_id as is (int) -> state: no str() on every update
        self._ncache: Dict[str, tuple] = {}
        self._nflight: Dict[str, Any] = {}  # neighbour requests already in flight: a second call waits for the same one
        self._loop_task: Optional[asyncio.Task] = None
        self._handlers: list = []  # (kind, pattern, fn)
        self._listen_task: Optional[asyncio.Task] = None
        self._flushing = False
        self._up = False  # background tasks are running: on every update we only check this flag
        self._late: list = []  # chats the bot was removed from while a flush was running
        self._saved_at = time.time()  # when changed chats were last written to disk
        self._restore()
        st = self.client.store
        if st is not None and st.path:
            st.on_before_close(self._save)  # on process exit and in client.close() pending data is written to disk too

    # ── state between restarts ──────────────────────────
    def _load_chat(self, cid: Any, x: Any) -> None:
        """Chat state from disk. Everything is validated, the file may have been corrupted."""
        if not isinstance(x, dict) or not isinstance(cid, str) or cid in self._chats:
            return
        s = _ChatState()
        mins = x.get("minutes")
        if isinstance(mins, dict):
            for k, v in mins.items():
                try:
                    k = int(k)
                except (TypeError, ValueError):
                    continue
                if type(v) in (int, float) and v == v:
                    s.minutes[k] = v
        users = x.get("users")
        if isinstance(users, list):
            s.users = {u for u in users[:MAX_USERS] if type(u) in (int, str)}
        s.day = int(_num(x.get("day")))
        s.events_today = _num(x.get("events_today"))
        s.last_event_at = _num(x.get("last_event_at"))
        s.last_sent_at = _num(x.get("last_sent_at"))
        s.last_sent_activity = _num(x.get("last_sent_activity"), -1)
        s.last_sent_ttl = _num(x.get("last_sent_ttl"))
        s.clean = True
        s.uday = s.day
        self._chats[cid] = s

    def _restore(self) -> None:
        st = self.client.store
        if st is None or not st.path:
            return
        if not st.rows:  # JSON file: all chats in one value
            saved = st.data["extra"].get("bot:chats")
            if isinstance(saved, dict):
                for cid, x in saved.items():
                    self._load_chat(cid, x)
            return
        chats = self._chats
        for cid, v in st.read_part(_PART):
            try:
                self._load_chat(cid, json.loads(v))
            except (ValueError, RecursionError):
                pass  # skip a corrupt row
        orphans = []
        for k, v in st.read_part(_UPART):
            cid, _, n = k.rpartition("/")
            s = chats.get(cid)
            try:
                ids = json.loads(v)
                if s is None or not isinstance(ids, list):
                    raise ValueError
                s.useq = max(s.useq, int(n) + 1)
            except (ValueError, RecursionError):
                orphans.append((_UPART, k))  # a row with no chat, or a corrupt one
                continue
            try:
                s.users.update(ids)
            except TypeError:  # the list holds something that can't be an id
                pass
            while len(s.users) > MAX_USERS:
                s.users.pop()
        if orphans:
            st.write_rows((), orphans)
        # old format (all chats in one value): migrate once
        legacy = st.data["extra"].get("bot:chats")
        if legacy is not None:
            moved = []
            if isinstance(legacy, dict):
                for cid, x in legacy.items():
                    if cid not in chats:
                        self._load_chat(cid, x)
                        s = chats.get(cid)
                        if s is not None:
                            s.unew = list(s.users) or None
                            self._rows(cid, s, moved, moved)  # nothing to delete here: useq == 0
            if not moved or st.write_rows(moved):
                del st.data["extra"]["bot:chats"]
                st.mark("extra", "bot:chats")
                st.save()

    @staticmethod
    def _rows(cid: str, s: _ChatState, puts: list, dels: list) -> None:
        """Rows of a chat for disk: counters (a small row) and only the users added since the previous write."""
        mins = s.minutes
        if s.mv:
            mins = dict(mins)
            mins[s.m] = mins.get(s.m, 0) + s.mv
        puts.append((_PART, cid, _dumps({
            "minutes": mins, "day": s.day, "events_today": s.events_today,
            "last_event_at": s.last_event_at, "last_sent_at": s.last_sent_at,
            "last_sent_activity": s.last_sent_activity, "last_sent_ttl": s.last_sent_ttl})))
        s.clean = True
        new = s.unew
        if s.uday != s.day:  # disk holds users of another day (or the write failed): clean them up
            for i in range(s.useq):
                dels.append((_UPART, f"{cid}/{i}"))
            s.useq, s.uday = 0, s.day
        if not new:
            return
        s.unew = None
        if s.useq > 32 + len(s.users) // _UCHUNK:  # too many small rows: compact into one full list
            for i in range(s.useq):
                dels.append((_UPART, f"{cid}/{i}"))
            s.useq = 0
            new = list(s.users)
        for i in range(0, len(new), _UCHUNK):
            puts.append((_UPART, f"{cid}/{s.useq}", _dumps(new[i:i + _UCHUNK] if len(new) > _UCHUNK else new)))
            s.useq += 1

    @staticmethod
    def _unsaved(s: _ChatState) -> None:
        """The write failed, so next time we write the chat again in full."""
        s.clean, s.uday = False, -1
        s.unew = list(s.users) or None

    @staticmethod
    def _gone(cid: str, s: _ChatState, dels: list) -> None:
        dels.append((_PART, cid))
        for i in range(s.useq):
            dels.append((_UPART, f"{cid}/{i}"))

    def _save_blob(self, st: Any) -> None:
        """Without SQLite: all chats in one value in a JSON file, as in versions before 0.5."""
        blob = {}
        for cid, s in self._chats.items():
            mins = s.minutes
            if s.mv:
                mins = dict(mins)
                mins[s.m] = mins.get(s.m, 0) + s.mv
            s.unew, s.useq = None, 0
            blob[cid] = {"minutes": mins, "day": s.day, "events_today": s.events_today, "users": list(s.users),
                         "last_event_at": s.last_event_at, "last_sent_at": s.last_sent_at,
                         "last_sent_activity": s.last_sent_activity, "last_sent_ttl": s.last_sent_ttl}
            s.clean = True
        st.data["extra"]["bot:chats"] = blob
        st.mark("extra", "bot:chats")
        st.save()

    def _save(self) -> None:
        """Write changed chats to disk now (synchronously)."""
        st = self.client.store
        if st is None or not st.path:
            return
        if not st.rows:
            self._save_blob(st)
            return
        puts: list = []
        dels: list = []
        done = []
        for cid, s in self._chats.items():
            if not s.clean:
                self._rows(cid, s, puts, dels)
                done.append(s)
        if puts and not st.write_rows(puts, dels):
            for s in done:
                self._unsaved(s)

    async def _persist(self, dirty: list, dels: list) -> None:
        """Changed chats go to disk: one row per chat, one transaction. A big batch is written outside the event loop."""
        st = self.client.store
        if st is None or not st.path:
            for _cid, s in dirty:
                s.clean = True  # nowhere to save: don't carry these chats from list to list
            return
        if not st.rows:
            if dirty or dels:
                self._save_blob(st)
            return
        now = time.time()
        if dirty and now - self._saved_at < SAVE_EVERY and len(dirty) < SAVE_AFTER:
            dirty = []  # counters stay "dirty" in memory and go with the next write (or on exit)
        if dirty or dels:
            if dirty:
                self._saved_at = now
            chats, rows = self._chats, self._rows
            for start in range(0, max(len(dirty), 1), DB_CHUNK):
                part = dirty[start:start + DB_CHUNK]
                puts: list = []
                for cid, s in part:
                    if chats.get(cid) is s:
                        rows(cid, s, puts, dels)
                # a separate transaction per chunk: a big write doesn't hold the database or the whole event loop
                if not await st.awrite_rows(puts, dels):
                    for _cid, s in part:
                        self._unsaved(s)  # not written, try again next time
                dels = []
                await asyncio.sleep(0)
        if self._late:
            # the bot was removed from a chat while the batch was being written: rows may have returned to disk, remove them again
            late, self._late = self._late, []
            st.write_rows((), late)

    # ── accounting ──────────────────────────────────────
    def _state(self, chat_id: Any) -> _ChatState:
        """Chat state (new if none yet) and a fast key for later updates."""
        cid = chat_id if type(chat_id) is str else str(chat_id)
        s = self._chats.get(cid)
        if s is None:
            s = self._chats[cid] = _ChatState()
        if s.raw is None:
            s.raw, s.cid = chat_id, cid
            self._alias[chat_id] = s
        return s

    def _drop(self, cid: str) -> Optional[_ChatState]:
        s = self._chats.pop(cid, None)
        if s is not None and s.raw is not None:
            self._alias.pop(s.raw, None)
        return s

    @staticmethod
    def _roll(s: _ChatState, m: int) -> None:
        """A new minute began (and maybe a new day): the current counter goes into the window, the old one is dropped."""
        mins = s.minutes
        if s.mv:
            mins[s.m] = mins.get(s.m, 0) + s.mv
            s.mv = 0
        s.m = m
        if mins:
            lim = m - WINDOW_MIN
            for k in [k for k in mins if k <= lim]:
                del mins[k]
        d = m // 1440
        if s.day != d:
            s.day, s.events_today = d, 0
            s.users.clear()
            s.unew = None

    def _bump(self, chat_id: str, user_id: Optional[int], weight: float) -> None:
        s = self._chats.get(chat_id)
        if s is None:
            s = self._state(chat_id)
        now = time.time()
        m = int(now // 60)
        if s.m != m:
            self._roll(s, m)
        s.mv += weight
        s.events_today += weight
        if user_id:
            u = s.users
            if user_id not in u and len(u) < MAX_USERS:
                u.add(user_id)
                if s.unew is None:
                    s.unew = [user_id]
                else:
                    s.unew.append(user_id)
        s.last_event_at = now
        s.clean = False

    @staticmethod
    def _recent(s: _ChatState, m: int) -> float:
        """Events for the last WINDOW_MIN minutes. Also removes expired minutes."""
        lim = m - WINDOW_MIN
        recent = s.mv if s.m > lim else 0
        mins = s.minutes
        if mins:
            dead = 0
            for k, v in mins.items():
                if k > lim:
                    recent += v
                else:
                    dead += 1
            if dead:
                if dead == len(mins):
                    mins.clear()
                else:
                    for k in [k for k in mins if k <= lim]:
                        del mins[k]
        return recent

    def _stats(self, chat_id: str, s: _ChatState) -> ChatStats:
        m = int(time.time() // 60)
        recent = self._recent(s, m)
        today = s.day == m // 1440
        return ChatStats(chat_id, _activity(recent), recent,
                         s.events_today if today else 0, len(s.users) if today else 0)

    def seen(self, chat_id: Any, chat_type: Optional[str], user_id: Optional[int] = None) -> None:
        """Call on every update (the aiogram/PTB adapters do it themselves)."""
        if not self._up:
            self._start()
        if chat_type in self.chat_types:
            s = self._alias.get(chat_id)
            if s is None:
                s = self._state(chat_id)
            now = time.time()
            m = int(now // 60)
            if s.m != m:
                self._roll(s, m)
            s.mv += 1
            s.events_today += 1
            if user_id:
                u = s.users
                if user_id not in u and len(u) < MAX_USERS:
                    u.add(user_id)
                    if s.unew is None:
                        s.unew = [user_id]
                    else:
                        s.unew.append(user_id)
            s.last_event_at = now
            s.clean = False

    def left(self, chat_id: Any) -> None:
        """The bot was removed from a chat: forget it and remove its network record right away."""
        cid = str(chat_id)
        s = self._drop(cid)
        self._ncache.pop(cid, None)
        if s is not None:
            st = self.client.store
            if st is not None and st.rows:
                dels: list = []
                self._gone(cid, s, dels)
                st.write_rows((), dels)  # right away: after a restart the chat must not "come back to life"
                if self._flushing:
                    self._late += dels
            elif st is not None and st.path:
                self._save_blob(st)
            self.client._spawn(self._forget([cid]))

    async def _forget(self, ids: list) -> None:
        try:
            await self.client.delete_presence(ids)
        except Exception:  # noqa: BLE001
            pass

    @staticmethod
    async def _quiet(coro: Any) -> None:
        try:
            await coro
        except Exception:
            pass

    def chat(self, chat_id: Any, chat_type: Optional[str] = "supergroup") -> UbnChat:
        cid = None if chat_id is None else str(chat_id)
        return UbnChat(self, cid, chat_type in self.chat_types)

    # ── background sending ──────────────────────────────
    def _down(self, _t: Any = None) -> None:
        self._up = False

    def _start(self) -> None:
        self.start_listening()
        t = self._loop_task
        if t is None or t.done():
            try:
                t = self._loop_task = asyncio.get_running_loop().create_task(self._loop())
            except RuntimeError:
                return
            t.add_done_callback(self._down)
        lt = self._listen_task
        self._up = not self._handlers or (lt is not None and not lt.done())

    async def _loop(self) -> None:
        await asyncio.sleep(5)  # first announcement fast, so reads "mature" sooner
        while True:
            await self.flush()
            await asyncio.sleep(self.flush_every)

    async def flush(self) -> None:
        """Send what has accumulated now."""
        if self._flushing:
            return  # the previous flush is still waiting on the network: a second one would send the same chats again
        self._flushing = True
        try:
            now = time.time()
            m = int(now // 60)
            today = m // 1440
            forget = now - self.forget_after
            level, data_fn, cap = self.level, self._data, self.capability
            chats, recent_of = self._chats, self._recent
            due: list = []      # (cid, state, activity, ttl)
            entries: list = []
            dirty: list = []    # (cid, state): changed, but not yet time to announce
            dels: list = []
            dead: list = []
            n = 0
            # on copies: the data() handler is foreign code, and on big sets we also yield to the event loop
            for cid, s in list(chats.items()):
                n += 1
                if n % 1000 == 0:
                    await asyncio.sleep(0)
                    if chats.get(cid) is not s:
                        continue
                if s.last_event_at < forget:
                    dead.append(cid)
                    continue
                recent = recent_of(s, m)
                act = _activity(recent)
                ttl = ACTIVE_TTL if recent > 0 else IDLE_TTL
                # active chat: update when activity changed or the record is about to expire. Quiet chat: about once a day
                if act != s.last_sent_activity or ttl != s.last_sent_ttl or now - s.last_sent_at > s.last_sent_ttl * 0.6:
                    d: Dict[str, Any] = {"installed": True, "activity": act}
                    if level >= 2 or data_fn:
                        ev, us = (s.events_today, len(s.users)) if s.day == today else (0, 0)
                        if level >= 2:
                            d["eventsToday"] = ev
                            d["usersToday"] = us
                        if data_fn:
                            try:
                                more = data_fn(ChatStats(cid, act, recent, ev, us))
                                if more:
                                    d.update(more)
                            except Exception as e:  # noqa: BLE001 (a broken data() of one chat doesn't stop the rest)
                                self.on_error(e)
                    e = {"chatId": cid, "level": level, "data": d, "ttlSec": ttl}
                    if cap:
                        e["capability"] = cap
                    entries.append(e)
                    due.append((cid, s, act, ttl))
                elif not s.clean:
                    dirty.append((cid, s))
            for cid in dead:
                gs = self._drop(cid)
                if gs is not None:
                    self._gone(cid, gs, dels)
                self._ncache.pop(cid, None)
            err: Optional[BaseException] = None
            if entries:
                failed: Any = None
                try:
                    # if UBN is down the records are already in the client's queue: count them as sent, they'll arrive on their own
                    failed = (await self.client.put_presence(entries))["failed"]
                except Exception as e:  # noqa: BLE001 (we'll save the counters anyway)
                    err = e
                bad = {f.get("chatId") for f in failed if isinstance(f, dict)} if failed else ()
                gone = []
                for cid, s, act, ttl in due:
                    if chats.get(cid) is not s:
                        # the bot was removed from a chat while the request was in flight: our record may have landed after the delete
                        if cid not in chats and err is None:
                            gone.append(cid)
                        continue
                    if err is None and cid not in bad:
                        s.last_sent_at, s.last_sent_activity, s.last_sent_ttl = now, act, ttl
                        s.clean = False
                    if not s.clean:
                        dirty.append((cid, s))
                if gone:
                    self.client._spawn(self._forget(gone))
                if failed and err is None:
                    err = UbnError(400, "presence_failed", str(failed[:5]))
            await self._persist(dirty, dels)
            if err is not None:
                self.on_error(err)
        except Exception as e:  # noqa: BLE001 (a background task must not crash)
            self.on_error(e)
        finally:
            self._flushing = False

    async def _fetch_neighbors(self, chat_id: str) -> list:
        lst: Any = None
        try:
            r = await self.client.get_presence([chat_id])
            chats = r.get("chats")
            lst = chats.get(chat_id) if isinstance(chats, dict) else None
        except UbnError as e:
            if e.code not in ("no_presence_in_chat", "presence_not_matured", "offline"):
                self.on_error(e)
        except Exception as e:  # noqa: BLE001
            self.on_error(e)
        if not isinstance(lst, list):
            lst = []
        c = self._ncache
        c.pop(chat_id, None)  # a fresh write goes to the end, so the truly oldest one is evicted
        c[chat_id] = (time.time(), lst)
        if len(c) > 5000:
            del c[next(iter(c))]
        return lst

    async def _neighbors(self, chat_id: str) -> list:
        hit = self._ncache.get(chat_id)
        if hit is not None and time.time() - hit[0] < self.cache_sec:
            return hit[1]
        t = self._nflight.get(chat_id)
        if t is None:
            t = self.client._spawn(self._fetch_neighbors(chat_id))
            self._nflight[chat_id] = t
            t.add_done_callback(lambda _t, c=chat_id: self._nflight.pop(c, None))  # type: ignore[union-attr]
        return await asyncio.shield(t)

    # ── events and requests from other agents ───────────
    def on_event(self, type: str = "*") -> Callable[[Callable], Callable]:
        """Decorator: handler for events of the given type ("order.paid", "order.*" or "*"). Receives item (dict)."""
        return self._on("event", type)

    def on_request(self, method: str = "*") -> Callable[[Callable], Callable]:
        """Decorator: handler for requests of the given method. What it returns (dict) goes back as the reply to the requester.

        None → empty reply {}. Non-dict → {"result": value}. An exception → {"error": "handler_error"}.
        """
        return self._on("request", method)

    def _on(self, kind: str, pattern: str) -> Callable[[Callable], Callable]:
        def deco(fn: Callable) -> Callable:
            self._handlers.append((kind, pattern, fn))
            self._up = False
            self.start_listening()
            return fn
        return deco

    def start_listening(self) -> bool:
        """Start the background inbox listener (if there are handlers and an event loop is running). setup(dp) does this itself."""
        if not self._handlers or (self._listen_task and not self._listen_task.done()):
            return bool(self._listen_task)
        try:
            self._listen_task = self.client.listen(self._dispatch, on_error=self.on_error)
        except RuntimeError:  # the loop is not running yet: we start later (setup / first update)
            return False
        self._listen_task.add_done_callback(self._down)
        return True

    def stop_listening(self) -> None:
        self._up = False
        if self._listen_task:
            self._listen_task.cancel()
            self._listen_task = None

    async def _dispatch(self, item: dict) -> None:
        kind, typ = item.get("kind"), str(item.get("type", ""))
        for k, pat, fn in self._handlers:
            if k != kind or not (pat == typ or pat == "*" or (pat.endswith("*") and typ.startswith(pat[:-1]))):
                continue
            try:
                res = fn(item)
                if hasattr(res, "__await__"):
                    res = await res
            except Exception as e:  # noqa: BLE001
                self.on_error(e)
                res = {"error": "handler_error"}
                if kind != "request":
                    return
            if kind == "request":
                await self.client.reply(item["seq"], res if isinstance(res, dict) else {} if res is None else {"result": res})
            return  # the first matching handler

    async def close(self) -> None:
        """Before the bot stops: send what has accumulated and save state."""
        self.stop_listening()
        t, self._loop_task = self._loop_task, None
        self._up = False
        if t is not None and not t.done() and t is not asyncio.current_task():
            t.cancel()
            await asyncio.wait([t], timeout=2)  # wait, so its flush doesn't overlap with the last one
        await self.flush()
        self._save()
        await self.client.close()

    async def reset(self) -> None:
        """Forget chat stats, the cache and the queue (the file too)."""
        self._chats.clear()
        self._alias.clear()
        self._ncache.clear()
        await self.client.reset()

    # ── aiogram 3 ───────────────────────────────────────
    async def __call__(self, handler: Callable[[Any, Dict[str, Any]], Awaitable[Any]], event: Any, data: Dict[str, Any]) -> Any:
        """Outer middleware for dp.update: dp.update.outer_middleware(net)."""
        chat = data.get("event_chat")
        user = data.get("event_from_user")
        mcm = getattr(event, "my_chat_member", None)
        if mcm is not None and mcm.new_chat_member.status in ("left", "kicked"):
            self.left(mcm.chat.id)
            self._start()
        elif chat is not None:
            cid = chat.id
            self.seen(cid, chat.type, user.id if user else None)
            s = self._alias.get(cid)  # a tracked chat: the string id already exists, no str() on every update
            data["ubn"] = UbnChat(self, s.cid, True) if s is not None else self.chat(cid, chat.type)
            return await handler(event, data)
        data["ubn"] = self.chat(chat.id if chat else None, chat.type if chat else None)
        return await handler(event, data)

    async def _on_startup(self) -> None:
        self.start_listening()

    def setup(self, dp: Any) -> "UBN":
        """aiogram 3: hook up in one line (middleware + save on shutdown)."""
        dp.update.outer_middleware(self)
        dp.startup.register(self._on_startup)
        dp.shutdown.register(self.close)
        return self

    # ── python-telegram-bot 20+ ─────────────────────────
    def ptb_handler(self) -> Any:
        """app.add_handler(net.ptb_handler(), group=-1)"""
        from telegram import Update  # type: ignore
        from telegram.ext import TypeHandler  # type: ignore

        async def cb(update: Any, _ctx: Any) -> None:
            mcm = update.my_chat_member
            if mcm is not None and mcm.new_chat_member.status in ("left", "kicked"):
                self.left(mcm.chat.id)
            elif update.effective_chat is not None:
                u = update.effective_user
                self.seen(update.effective_chat.id, update.effective_chat.type, u.id if u else None)

        return TypeHandler(Update, cb)
