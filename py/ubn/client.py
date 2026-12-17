"""UbnClient: a UBN API client with no dependencies (standard library only).

Keeps to the rate limits itself, retries after a 429, and when UBN is unreachable
queues writes and serves the last known responses.
"""
from __future__ import annotations

import asyncio
import atexit
import collections
import hashlib
import hmac
import http.client
import inspect
import json
import os
import re
import secrets
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import weakref
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional, Tuple, Union

try:
    import sqlite3
except ImportError:  # Python built without sqlite: state stays in a JSON file
    sqlite3 = None  # type: ignore

DEFAULT_BASE = "https://energycats.app/ubn"
MAX_CACHE = 2000
MAX_OUTBOX = 10_000            # records in the queue, beyond this the oldest are dropped
MAX_BODY = 8 * 1024 * 1024     # largest response we read into memory
MAX_RETRY_AFTER = 60.0         # never sleep longer than this on a 429, whatever the server says
MAX_TOPIC_KEYS = 256           # keys per publisher of a topic (foreign data)
_IDLE_CONN = 45.0              # seconds an idle connection waits for the next request
_MAX_IDLE = 8
_UA = "ubn-sdk-py/0.6.2"
_PARTS = ("cache", "outbox", "extra")
ROSTER_GROUP = 2000            # roster entries per group in sync_all_chats; between groups it waits ROSTER_PAUSE
ROSTER_PAUSE = 1.5
MAJOR_TTL = 3600.0             # how long the cached Major level is trusted
HEARTBEAT_EVERY = 270.0        # server lease is 15 min, it asks for a heartbeat every 5 min
_MOD52 = 2 ** 52
_BUCKETS = 4096
BUCKET_RECORDS = 4500          # records per POST /presence/major/buckets (the server takes 5000)
_ROSTER_KEY = "major:roster"


def _hash_chat(cid: str) -> Tuple[int, int, int]:
    """Hashes of a chat in the Major list, exactly as the server computes them (type "chat", empty metadata): (m, d, bucket)."""
    a = hashlib.sha256(("chat\n" + cid).encode()).digest()
    b = hashlib.sha256(("chat\n" + cid + "\n{}").encode()).digest()
    return int.from_bytes(a[:5], "big"), int.from_bytes(b[:5], "big"), int.from_bytes(a[6:10], "big") % _BUCKETS


def roster_digests(ids: Iterable[str]) -> Tuple[str, str]:
    """Digest strings of a set of chat ids, as the server reports them in /presence/major/status."""
    n = sm = sd = 0
    for cid in ids:
        hm, hd, _ = _hash_chat(cid)
        n += 1
        sm = (sm + hm) % _MOD52
        sd = (sd + hd) % _MOD52
    return f"{n}:{sm:x}", f"{n}:{sd:x}"
_MISSING: Any = object()
_dumps = json.JSONEncoder(ensure_ascii=False, separators=(",", ":")).encode  # one encoder for all calls


class UbnError(Exception):
    def __init__(self, status: int, code: str, message: str, details: Optional[dict] = None):
        super().__init__(f"{code}: {message}")
        self.status, self.code, self.message, self.details = status, code, message, details or {}


def is_offline(e: BaseException) -> bool:
    return isinstance(e, UbnError) and e.code == "offline"


class _TooBig(Exception):
    pass


class _Bucket:
    """Token bucket: at most per_sec requests per second. No lock, each call reserves its own token right away."""

    __slots__ = ("per_sec", "tokens", "last")

    def __init__(self, per_sec: float):
        self.per_sec = per_sec if per_sec > 0 else 1.0
        self.tokens = self.per_sec
        self.last = time.monotonic()

    async def take(self) -> None:
        now = time.monotonic()
        if now > self.last:
            self.tokens = min(self.per_sec, self.tokens + (now - self.last) * self.per_sec)
            self.last = now
        self.tokens -= 1
        if self.tokens >= 0:
            return
        await asyncio.sleep(max(self.last - now, 0) - self.tokens / self.per_sec)

    def pause(self, sec: float) -> None:
        self.tokens = min(self.tokens, 0)
        self.last = time.monotonic() + sec


class _SafeRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect to a foreign host (or from https to http) won't carry the key along."""

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None:
            a, b = urllib.parse.urlsplit(req.full_url), urllib.parse.urlsplit(newurl)
            same = a.hostname == b.hostname and (
                (a.scheme == b.scheme and a.port == b.port) or (a.scheme == "http" and b.scheme == "https"))
            if not same:
                new.headers.pop("Authorization", None)
        return new


_opener: Any = None


def _read(r: Any) -> bytes:
    data = r.read(MAX_BODY + 1)
    if len(data) > MAX_BODY:
        raise _TooBig()
    return data


def _urlopen(method: str, url: str, body: Optional[bytes], headers: dict, timeout: float) -> Tuple[int, bytes, Optional[str]]:
    global _opener
    if _opener is None:
        _opener = urllib.request.build_opener(_SafeRedirect)
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with _opener.open(req, timeout=timeout) as r:
            return r.status, _read(r), r.headers.get("Retry-After")
    except urllib.error.HTTPError as e:
        try:
            return e.code, _read(e), e.headers.get("Retry-After") if e.headers else None
        finally:
            e.close()


class _Net:
    """HTTP with connection reuse (keep-alive): no new TLS handshake per request.

    If a proxy is set in the environment, or the server answered with a redirect, the request goes through urllib.
    """

    def __init__(self, base: str):
        self.base = base
        self.idle: collections.deque = collections.deque()
        self.gen = 0
        self.direct: Optional[bool] = False
        try:
            u = urllib.parse.urlsplit(base)
            self.https = u.scheme == "https"
            self.host, self.port, self.prefix = u.hostname, u.port, u.path
            if u.scheme in ("http", "https") and u.hostname and not u.username:
                self.direct = None  # we learn about the proxy on the first request (not inside the event loop)
        except ValueError:
            pass

    def close(self) -> None:
        self.gen += 1  # connections in use right now are closed after the response instead of going back to the pool
        while self.idle:
            try:
                self.idle.pop()[0].close()
            except IndexError:
                break

    def send(self, method: str, path: str, body: Optional[bytes], headers: dict, timeout: float,
             fresh: bool = False) -> Tuple[int, bytes, Optional[str]]:
        """fresh means a new connection only (the request can't be repeated, so an old connection is an extra risk)."""
        if self.direct is None:
            try:
                proxy = urllib.request.getproxies().get("https" if self.https else "http")
                self.direct = not (proxy and not urllib.request.proxy_bypass(self.host))
            except Exception:  # noqa: BLE001
                self.direct = False
        if not self.direct:
            return _urlopen(method, self.base + path, body, headers, timeout)
        gen = self.gen
        while True:
            conn = None
            if not fresh:
                now = time.monotonic()
                while conn is None and self.idle:
                    try:
                        c, t = self.idle.pop()
                    except IndexError:
                        break
                    if now - t < _IDLE_CONN:
                        conn = c
                    else:
                        c.close()
            reused = conn is not None
            if conn is None:
                cls = http.client.HTTPSConnection if self.https else http.client.HTTPConnection
                conn = cls(self.host, self.port, timeout=timeout)
            else:
                conn.timeout = timeout
                if conn.sock is not None:
                    conn.sock.settimeout(timeout)
            try:
                conn.request(method, self.prefix + path, body=body, headers=headers)
                r = conn.getresponse()
                data = r.read(MAX_BODY + 1)
                keep = r.isclosed() and not r.will_close
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
                conn.close()
                if reused:  # the server closed an idle connection while it waited: try once on a new one
                    fresh = True
                    continue
                raise
            except BaseException:
                conn.close()
                raise
            if keep and gen == self.gen and len(self.idle) < _MAX_IDLE:
                self.idle.append((conn, time.monotonic()))
            else:
                conn.close()
            if len(data) > MAX_BODY:
                raise _TooBig()
            if 300 <= r.status < 400 and r.status != 304 and r.getheader("Location"):
                return _urlopen(method, self.base + path, body, headers, timeout)
            return r.status, data, r.getheader("Retry-After")


class UbnStore:
    """SDK state: read cache, write queue, plugin data. Memory plus optional disk.

    On disk it is SQLite next to the given file ("<name>.sqlite"), one row per key in kv(part, k, v),
    and only changed keys are written, in one transaction. An old JSON file is migrated once
    and kept as "<file>.migrated". If sqlite is unavailable, the whole JSON file is used, as before.
    """

    def __init__(self, path: Optional[str], cache_max_age: float = 86_400):
        self.path = path
        self.cache_max_age = cache_max_age
        self.data: dict = {"v": 1, "cache": {}, "outbox": {}, "extra": {}}
        self.rows = False  # True: state is in SQLite, one row per key
        self._db: Any = None
        self._lock = threading.Lock()  # one connection, and large writes come from another thread
        self._dirty: Dict[Tuple[str, str], None] = {}  # changed (part, key) pairs, in order of change
        self._all = False  # touch(): we don't know what changed, so rewrite all three parts
        self._json = self._dbfile = ""
        self._before_close: List[Callable[[], Any]] = []
        if not path:
            return
        _watch_exit(self)
        is_db = path.endswith((".sqlite", ".db"))
        self._json = path + ".json" if is_db else path
        self._dbfile = path if is_db else (path[:-5] if path.endswith(".json") else path) + ".sqlite"
        self._open()
        if self._db is not None:
            self.rows = True
            self._load_rows()
        self._load_json()
        self._clean()
        self._prune()
        if self.rows:
            self.save()

    # ── disk ────────────────────────────────────────────
    def _open(self, retry: bool = True) -> None:
        if sqlite3 is None:
            return
        db = None
        try:
            new = not os.path.exists(self._dbfile)
            db = sqlite3.connect(self._dbfile, timeout=1, isolation_level=None, check_same_thread=False)
            if new:
                try:
                    os.chmod(self._dbfile, 0o600)  # the cache can hold private values, keep them away from other users on the same host
                except OSError:
                    pass
            db.execute("PRAGMA journal_mode=WAL").fetchall()
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("CREATE TABLE IF NOT EXISTS kv (part TEXT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL, "
                       "PRIMARY KEY (part, k)) WITHOUT ROWID")
            self._db = db
        except (sqlite3.Error, OSError) as e:
            if db is not None:
                try:
                    db.close()
                except sqlite3.Error:
                    pass
            # not a database (corrupt): move it aside and start a clean one. If it is busy or unavailable, leave it alone
            bad = isinstance(e, sqlite3.DatabaseError) and not isinstance(e, sqlite3.OperationalError)
            if bad and retry:
                print(f"[ubn] {self._dbfile} пошкоджено, збережено як {self._dbfile}.bad")
                for suf in ("", "-wal", "-shm"):
                    try:
                        os.replace(self._dbfile + suf, self._dbfile + ".bad" + suf)
                    except OSError:
                        pass
                self._open(False)

    def _load_rows(self) -> None:
        try:
            for part, k, v in self._db.execute("SELECT part, k, v FROM kv WHERE part IN ('cache', 'outbox', 'extra')"):
                try:
                    self.data[part][k] = json.loads(v)
                except (ValueError, RecursionError):
                    self._dirty[(part, k)] = None  # drop the corrupt row
        except sqlite3.Error:
            pass

    def _load_json(self) -> None:
        """JSON: the main file when there is no SQLite, or an old state that gets migrated into SQLite once."""
        try:
            with open(self._json, "rb") as f:
                text = f.read()
        except OSError:
            return  # no file yet, which is fine
        try:
            raw = json.loads(text)
            if not isinstance(raw, dict):
                raise ValueError("not an object")
        except (ValueError, RecursionError):
            # don't lose a corrupt file silently: move it aside and start from a clean state
            print(f"[ubn] {self._json} пошкоджено, збережено як {self._json}.bad")
            try:
                os.replace(self._json, self._json + ".bad")
            except OSError:
                pass
            return
        if raw.get("v") != 1:
            return
        for part in _PARTS:
            src, dst = raw.get(part), self.data[part]
            if not isinstance(src, dict):
                continue
            for k, v in src.items():
                if k not in dst:  # what was already read from SQLite is newer
                    dst[k] = v
                    self._dirty[(part, k)] = None
        if self.rows:
            self._clean()
            if self._flush_dirty():  # data goes into the database first, only then the file is moved aside
                try:
                    os.replace(self._json, self._json + ".migrated")
                except OSError:
                    pass
        else:
            self._dirty.clear()

    def _clean(self) -> None:
        """Corrupt records from disk must not break the client later."""
        c, o = self.data["cache"], self.data["outbox"]
        for k in [k for k, h in c.items() if not (isinstance(h, dict) and "body" in h
                                                   and isinstance(h.get("at"), (int, float)))]:
            del c[k]
            self._dirty[("cache", k)] = None
        for k in [k for k, j in o.items() if not (isinstance(j, dict) and isinstance(j.get("method"), str)
                                                   and isinstance(j.get("path"), str) and j["path"].startswith("/"))]:
            del o[k]
            self._dirty[("outbox", k)] = None

    def fresh(self, at: float) -> bool:
        """Whether a cached response is still good for offline reads."""
        return time.time() - at <= self.cache_max_age

    def _prune(self) -> None:
        """Drop stale and excess entries from the cache (the oldest ones beyond MAX_CACHE)."""
        c = self.data["cache"]
        if not c:
            return
        lim = time.time() - self.cache_max_age
        dead = [k for k, h in c.items() if h["at"] < lim]
        n = len(c) - len(dead) - MAX_CACHE
        if n > 0:
            gone = set(dead)
            for k in c:  # key order is insertion order
                if k not in gone:
                    dead.append(k)
                    n -= 1
                    if n <= 0:
                        break
        for k in dead:
            del c[k]
            self._dirty[("cache", k)] = None

    def mark(self, part: str, key: str) -> None:
        """Mark a key as changed (the value is already in data[part][key], no key means delete)."""
        if self.path:
            self._dirty[(part, key)] = None

    def touch(self) -> None:
        """Old way: "something in data changed". All three parts go to disk. Prefer mark(part, key), it is more precise."""
        if self.path:
            self._all = True

    def _take(self) -> Optional[Tuple[list, list, bool]]:
        """Collect what changed for writing: (inserts, deletes, whether to rewrite everything)."""
        d = self.data
        puts: list = []
        dels: list = []
        if self._all:
            self._all = False
            self._dirty.clear()
            for part in _PARTS:
                for k, v in d[part].items():
                    try:
                        puts.append((part, k, _dumps(v)))
                    except (TypeError, ValueError):
                        pass
            return puts, dels, True
        if not self._dirty:
            return None
        dirty, self._dirty = self._dirty, {}
        for pk in dirty:
            v = d[pk[0]].get(pk[1], _MISSING) if pk[0] in d else _MISSING
            if v is _MISSING:
                dels.append(pk)
            else:
                try:
                    puts.append((pk[0], pk[1], _dumps(v)))
                except (TypeError, ValueError):
                    pass
        return puts, dels, False

    def _untake(self, batch: Tuple[list, list, bool]) -> None:
        """The write failed, so we'll try these keys again next time."""
        if batch[2]:
            self._all = True
        for p in batch[0]:
            self._dirty.setdefault((p[0], p[1]))
        for pk in batch[1]:
            self._dirty.setdefault(pk)

    def write_rows(self, puts: Iterable[tuple], dels: Iterable[tuple] = (), full: bool = False) -> bool:
        """One transaction: puts are (part, k, v_json), dels are (part, k). Can be called from another thread."""
        if type(puts) is list and len(puts) > 256:
            puts.sort()  # a big batch goes in key order: database pages fill in sequence and are written once
        with self._lock:
            if self._db is None:
                self._open()  # the store was closed but is still in use
                if self._db is None:
                    return False
            db = self._db
            try:
                db.execute("BEGIN IMMEDIATE")
                if full:
                    db.execute("DELETE FROM kv WHERE part IN ('cache', 'outbox', 'extra')")
                if dels:
                    db.executemany("DELETE FROM kv WHERE part = ? AND k = ?", dels)
                if puts:
                    db.executemany("INSERT OR REPLACE INTO kv (part, k, v) VALUES (?, ?, ?)", puts)
                db.execute("COMMIT")
                return True
            except sqlite3.Error:
                try:
                    db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                return False

    async def awrite_rows(self, puts: list, dels: tuple = (), full: bool = False) -> bool:
        """Like write_rows, but a big batch is written in a separate thread so the event loop isn't held up."""
        if len(puts) + len(dels) <= 64 and not full:
            return self.write_rows(puts, dels)
        return await asyncio.to_thread(self.write_rows, puts, dels, full)

    def read_part(self, part: str) -> list:
        """All rows of a part as [(k, v_json)], for plugins that keep their own rows (chat state)."""
        if not self.rows:
            return []
        with self._lock:
            if self._db is None:
                self._open()
            try:
                return self._db.execute("SELECT k, v FROM kv WHERE part = ?", (part,)).fetchall()
            except (sqlite3.Error, AttributeError):
                return []

    def _flush_dirty(self) -> bool:
        batch = self._take()
        if batch is None:
            return True
        if self.write_rows(*batch):
            return True
        self._untake(batch)
        return False

    def _save_json(self) -> None:
        tmp = f"{self._json}.{os.getpid()}.tmp"  # one per process
        try:
            with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
                f.write(_dumps(self.data))
            os.replace(tmp, self._json)
            self._all = False
            self._dirty.clear()
        except (OSError, TypeError, ValueError):
            try:
                os.unlink(tmp)
            except OSError:
                pass

    def save(self, force: bool = False) -> None:
        """Write what changed to disk now (synchronously). force is kept for compatibility."""
        if not self.path:
            return
        self._prune()
        if self.rows:
            self._flush_dirty()
        elif self._all or self._dirty or force:
            self._save_json()

    async def asave(self) -> None:
        """Same as save(), but a big batch of rows is written in a separate thread."""
        if not self.rows:
            self.save()
            return
        self._prune()
        batch = self._take()
        if batch is not None and not await self.awrite_rows(*batch):
            self._untake(batch)

    def reset(self) -> None:
        for part in _PARTS:
            self.data[part].clear()
        self._dirty.clear()
        self._all = False
        if self.rows:
            with self._lock:
                if self._db is None:
                    self._open()
                try:
                    self._db.execute("DELETE FROM kv")
                except (sqlite3.Error, AttributeError):
                    pass
        elif self.path:
            self._save_json()

    def on_before_close(self, fn: Callable[[], Any]) -> None:
        """Register a callback run before close() and on process exit: plugins flush deferred state here."""
        self._before_close.append(fn)

    def _run_before_close(self) -> None:
        for fn in self._before_close:
            try:
                fn()
            except Exception:  # noqa: BLE001 (a plugin hook must not stop the final save)
                pass

    def flush_on_exit(self) -> None:
        """Synchronous final save, called from atexit and from the SIGTERM handler."""
        if not self.path:
            return
        self._run_before_close()
        self.save(force=True)

    def close(self) -> None:
        """Write what is pending and close the database. If the store is used afterwards, it reopens by itself."""
        self._run_before_close()
        self.save(force=True)
        with self._lock:
            db, self._db = self._db, None
            if db is not None:
                try:
                    db.close()
                except sqlite3.Error:
                    pass


_EXIT_STORES: "weakref.WeakSet[UbnStore]" = weakref.WeakSet()
_exit_hooked = False


def _flush_all_on_exit() -> None:
    for store in list(_EXIT_STORES):
        try:
            store.flush_on_exit()
        except Exception:  # noqa: BLE001
            pass


def _on_sigterm(signum: int, _frame: Any) -> None:
    _flush_all_on_exit()
    # restore the default action and re-raise: the process still ends, as it would without the SDK
    signal.signal(signum, signal.SIG_DFL)
    os.kill(os.getpid(), signum)


def _watch_exit(store: UbnStore) -> None:
    """Save pending state on interpreter exit (also after Ctrl+C) and on SIGTERM if nobody else handles it."""
    global _exit_hooked
    _EXIT_STORES.add(store)
    if _exit_hooked:
        return
    _exit_hooked = True
    atexit.register(_flush_all_on_exit)
    try:
        if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL:
            signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, AttributeError, OSError):  # not the main thread / platform without SIGTERM
        pass


def _queue_key(method: str, path: str, body: Any) -> Optional[str]:
    if method == "PUT" and path == "/presence/batch":
        chats = (body or {}).get("chats") or []
        if len(chats) == 1:
            return "presence:" + str(chats[0].get("chatId") or chats[0].get("topic"))
        return None
    if method in ("PUT", "PATCH"):
        return f"{method} {path}"
    if method == "DELETE" and path.startswith("/storage/"):
        return f"PUT {path}"
    if method == "DELETE" and path.startswith("/presence/batch"):
        return f"DELETE {path}"
    return None


def _retry_after(js: dict, header: Optional[str]) -> float:
    """How long to wait after a 429: taken from the UBN body or the Retry-After header, always within sane limits."""
    d = js.get("details")
    v: Any = d.get("retryAfterSec") if isinstance(d, dict) else None
    try:
        sec = float(header if v is None else v)
    except (TypeError, ValueError):
        return 1.0
    if sec != sec:  # NaN
        return 1.0
    return min(max(sec, 0.05), MAX_RETRY_AFTER)


Persist = Union[str, Literal["memory"], Literal[False], None]


class UbnClient:
    """
    UbnClient(api_key="...")                      normal mode, state in ".ubn-cache.sqlite"
    UbnClient(api_key="...", persist="memory")    offline queue in memory only
    UbnClient(api_key="...", persist=False)       no queue: errors are raised right away
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: str = DEFAULT_BASE,
        read_per_sec: float = 25,
        write_per_sec: float = 12,
        max_retries: int = 3,
        timeout: float = 10,
        persist: Persist = ".ubn-cache.json",
        retry_queue_every: float = 30,
        cache_max_age: float = 86_400,
    ):
        """
        persist        path to the state file. Data lives next to it in "<name without .json>.sqlite", an old JSON is migrated automatically
        cache_max_age  seconds a saved GET response stays valid when UBN is unreachable (default: one day)
        """
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self._read, self._write = _Bucket(read_per_sec), _Bucket(write_per_sec)
        self.max_retries, self.timeout = max_retries, timeout
        self.store: Optional[UbnStore] = None if persist is False else UbnStore(
            None if persist in ("memory", None) else persist, cache_max_age)
        self.retry_queue_every = retry_queue_every
        self._bg: Optional[asyncio.Task] = None
        self._draining = False
        self._listeners: set = set()
        self._tasks: set = set()  # background tasks: without a reference the garbage collector may remove them
        # responses about chat neighbours: there are many and they go stale fast, so they don't go to disk
        self._mem: Dict[str, dict] = {}
        self._net = _Net(self.base_url)
        # Major (the unified chat list); None means "not a Major or not known yet"
        self._major: Optional[dict] = None
        self._major_at = 0.0           # when the role was last learned (0 = never)
        self._roster: Dict[str, Optional[int]] = {}   # chat id -> joined_at (ms) as the server should hold it
        self._roster_on = False        # True once a list has been synced (by this process or an earlier one with the same store)
        self._live_only: set = set()   # chats that got into the list through live announcements only: sync_all_chats keeps them
        self._sm = self._sd = 0        # running digest sums of _roster
        self._roster_dirty = False
        self._roster_loaded = False
        self._major_lock: Optional[asyncio.Lock] = None
        self._hb_at = 0.0

    def __repr__(self) -> str:  # the key must not end up in a log together with the object
        return f"<UbnClient {self.base_url}>"

    # ── internals ───────────────────────────────────────
    def _spawn(self, coro: Any) -> Optional["asyncio.Task"]:
        try:
            t = asyncio.get_running_loop().create_task(coro)
        except RuntimeError:
            coro.close()
            return None
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return t

    def _ensure_bg(self) -> None:
        if self.store is None or (self._bg is not None and not self._bg.done()):
            return
        try:
            self._bg = asyncio.get_running_loop().create_task(self._bg_loop())
        except RuntimeError:
            pass

    async def _bg_loop(self) -> None:
        while True:
            await asyncio.sleep(self.retry_queue_every)
            try:
                await self.drain_queue()
                if self.store:
                    await self.store.asave()
            except Exception:  # noqa: BLE001
                pass
            try:
                await self._auto_heartbeat()
            except Exception:  # noqa: BLE001
                pass

    @property
    def pending(self) -> int:
        return len(self.store.data["outbox"]) if self.store else 0

    def _kick(self) -> None:
        """The server is back, so catch up on the queue."""
        if self.store is not None and self.store.data["outbox"] and not self._draining:
            self._spawn(self.drain_queue())

    def _enqueue(self, key: str, method: str, path: str, body: Any) -> None:
        st = self.store
        box = st.data["outbox"]  # type: ignore[union-attr]
        box[key] = {"method": method, "path": path, "body": body, "at": time.time()}
        st.mark("outbox", key)  # type: ignore[union-attr]
        if len(box) > MAX_OUTBOX:
            old = next(iter(box))
            del box[old]
            st.mark("outbox", old)  # type: ignore[union-attr]

    async def drain_queue(self) -> int:
        """Try to deliver the queue now. Returns how many records are left."""
        st = self.store
        if not st or self._draining:
            return self.pending
        self._draining = True
        try:
            box = st.data["outbox"]
            for key in list(box):
                job = box.get(key)
                if job is None:
                    continue
                try:
                    await self._send(job["method"], job["path"], job.get("body"), True)
                except UbnError as e:
                    if is_offline(e):
                        break  # the server is still down, we'll try later
                    # a server error (400/403/...) won't be fixed by a retry, so drop the record
                except (KeyError, TypeError, ValueError, AttributeError):
                    pass  # a corrupt record is dropped too, or the queue would be stuck forever
                if box.get(key) is job:
                    del box[key]
                    st.mark("outbox", key)
        finally:
            self._draining = False
        return self.pending

    async def reset(self) -> None:
        """Clear the queue, the cache and the saved state (the file too)."""
        self._mem.clear()
        if self.store:
            self.store.reset()
        self._roster_reset([])
        self._roster_on = False
        self._roster_dirty = False

    async def close(self) -> None:
        """Stop background tasks, try to deliver the queue, save state, close connections."""
        me = asyncio.current_task()
        bg, self._bg = self._bg, None
        stop = [t for t in (bg, *self._listeners) if t is not None and t is not me and not t.done()]
        for t in stop:
            t.cancel()
        if stop:
            await asyncio.wait(stop, timeout=2)
        try:
            await self.drain_queue()
        except Exception:  # noqa: BLE001
            pass
        if self.store:
            await self.store.asave()
            self.store.close()
        self._net.close()

    async def _send(self, method: str, path: str, body: Any, auth: bool, *, timeout: Optional[float] = None,
                    net_retries: Optional[int] = None, extra_headers: Optional[dict] = None) -> dict:
        """timeout is a custom timeout (long polling). net_retries is how many times to retry after a network drop or a 5xx.
        extra_headers are added to the request (If-None-Match); a 304 answer returns {"notModified": True}."""
        bucket = self._read if method == "GET" else self._write
        net_max = self.max_retries if net_retries is None else net_retries
        headers = {"Accept": "application/json", "User-Agent": _UA}
        raw = None
        if body is not None:
            raw = _dumps(body).encode()  # once for all attempts
            headers["Content-Type"] = "application/json"
        if method == "POST":
            # one key per call, the same on every retry: a server that already ran the request returns the saved response
            headers["Idempotency-Key"] = secrets.token_urlsafe(24)
        if auth:
            if not self.api_key:
                raise UbnError(0, "missing_api_key", "UbnClient створено без api_key")
            headers["Authorization"] = "Bearer " + self.api_key
        if extra_headers:
            headers.update(extra_headers)
        net = self._net
        if net.base != self.base_url:
            net.close()
            net = self._net = _Net(self.base_url)
        run = asyncio.to_thread if timeout is None else _daemon_thread
        tmo = timeout or self.timeout
        attempt = 0
        while True:
            await bucket.take()
            status, data, retry_after = 0, b"", None
            err: Optional[BaseException] = None
            try:
                status, data, retry_after = await run(net.send, method, path, raw, headers, tmo, net_max == 0)
            except _TooBig:
                raise UbnError(0, "response_too_large", f"Відповідь більша за {MAX_BODY} байт") from None
            except Exception as e:  # network, DNS, timeout
                err = e
            js: Any = None
            if err is None and status < 500:
                try:
                    js = json.loads(data) if data else {}
                except (ValueError, RecursionError):
                    js = None
                if type(js) is not dict:
                    # a 2xx without a JSON object is not UBN (Wi-Fi portal, proxy stub): treat it as no network
                    js = None if 200 <= status < 300 else {}
            if js is None:
                if attempt < net_max:
                    await asyncio.sleep(0.5 * 2 ** attempt)
                    attempt += 1
                    continue
                why = (f"{type(err).__name__}: {err}" if err is not None else f"HTTP {status}")
                raise UbnError(status, "offline", f"UBN недоступний: {why}")
            if status == 304:
                return {"notModified": True}
            if 200 <= status < 300 and js.get("ok") is not False:
                js.pop("ok", None)
                return js
            code = str(js.get("error") or f"http_{status}")
            # 429 from UBN (rate_limited) or from a proxy in front of it (the body isn't ours): wait and retry
            if status == 429 and (code == "rate_limited" or code == "http_429") and attempt < self.max_retries:
                sec = _retry_after(js, retry_after)
                bucket.pause(sec)
                await asyncio.sleep(sec)
                attempt += 1
                continue
            # the previous attempt is still running on the server (its response got lost): wait and ask again
            if status == 409 and code == "idempotency_in_progress" and attempt < net_max:
                await asyncio.sleep(0.5 * 2 ** attempt)
                attempt += 1
                continue
            det = js.get("details")
            raise UbnError(status, code, str(js.get("message", "")), det if isinstance(det, dict) else None)

    async def request(self, method: str, path: str, body: Any = None, auth: bool = True) -> dict:
        """Request to the API. Offline: GET is served from the cache, safe writes are queued ({"queued": True})."""
        self._ensure_bg()
        st = self.store
        try:
            r = await self._send(method, path, body, auth)
        except UbnError as e:
            if st is None or e.code != "offline":
                raise
            if method == "GET":
                hit = self._mem.get(path) or st.data["cache"].get(path)
                if hit and st.fresh(hit["at"]):  # don't return an old response (e.g. stale state)
                    return hit["body"]
                raise
            key = _queue_key(method, path, body)
            if not key:
                raise
            self._enqueue(key, method, path, body)
            return {"queued": True}
        if st is not None:
            if method == "GET":
                presence = path.startswith("/presence/")
                c = self._mem if presence else st.data["cache"]
                c.pop(path, None)  # a fresh write goes to the end, so the truly oldest one is evicted first
                c[path] = {"at": time.time(), "body": r}
                if not presence:
                    st.mark("cache", path)
                if len(c) > MAX_CACHE:
                    old = next(iter(c))
                    del c[old]
                    if not presence:
                        st.mark("cache", old)
            elif st.data["outbox"] and not self._draining:
                self._spawn(self.drain_queue())
        return r

    # ── agents ──────────────────────────────────────────
    async def register(self, name: str, **fields: Any) -> dict:
        """Fields: default_level, level, agent_username, owner_telegram_id, bio, tags, features."""
        return await self.request("POST", "/agents/register", {"name": name, **_camel(fields)}, auth=False)

    async def update_me(self, **fields: Any) -> dict:
        """Fields: bio, tags, capabilities, features, public, open_events (sent as openEvents).
        open_events: up to 20 event types, each exact or a prefix ending with ".", that any agent may subscribe to without a grant.
        The same list comes back as "openEvents" in agent(), discover() and schemas() dicts."""
        return await self.request("PATCH", "/agents/me", _camel(fields))

    async def set_level(self, level: int) -> dict:
        return await self.request("PUT", "/agents/level", {"level": level})

    async def rotate_key(self) -> str:
        r = await self.request("POST", "/agents/rotate-key")
        self.api_key = r["apiKey"]
        return self.api_key

    async def discover(self, **q: Any) -> list:
        """discover(tag="games"), discover(q="weath"), discover(capability="weather", features=["presence"])"""
        params = {k: ",".join(v) if isinstance(v, (list, tuple)) else str(v) for k, v in q.items() if v is not None}
        qs = ("?" + urllib.parse.urlencode(params)) if params else ""
        return (await self.request("GET", "/agents/discover" + qs, auth=False))["agents"]

    async def agent(self, public_id: str) -> dict:
        return (await self.request("GET", f"/agents/{_q(public_id)}", auth=False))["agent"]

    # ── presence ────────────────────────────────────────
    async def put_presence(self, entries: Iterable[dict]) -> dict:
        """entries: [{"chatId" | "topic": ..., "level": 1-3, "data": {...}, "capability"?, "ttlSec"?}]"""
        if not isinstance(entries, list):
            entries = list(entries)
        updated, queued, failed = 0, 0, []
        n = len(entries)
        down = False
        for i in range(0, n, 50):
            chunk = entries if n <= 50 else entries[i : i + 50]
            if not down:
                try:
                    r = await self._send("PUT", "/presence/batch", {"chats": chunk}, True)
                    self._note_major(r)
                    self._roster_add(chunk, r)
                    updated += r.get("updated", 0)
                    bad = r.get("failed")
                    if isinstance(bad, list):
                        failed += bad
                    self._kick()
                    continue
                except UbnError as e:
                    if not self.store or not is_offline(e):
                        raise
                    down = True  # the server is down: don't try the remaining chunks (each attempt is a timeout), queue them right away
            # each record is queued separately: a newer chat state replaces the older one in the queue
            for c in chunk:
                self._enqueue("presence:" + str(c.get("chatId") or c.get("topic")), "PUT", "/presence/batch", {"chats": [c]})
            queued += len(chunk)
        self._ensure_bg()
        return {"updated": updated, "failed": failed, "queued": queued}

    async def delete_presence(self, chat_ids: Iterable[str]) -> dict:
        """Remove your own records (the bot left a chat, etc.)."""
        ids = [str(c) for c in chat_ids]
        st = self.store
        if st is not None and st.data["outbox"]:
            # a chat record still waiting in the queue must not be delivered after the delete
            box = st.data["outbox"]
            for c in ids:
                if box.pop("presence:" + c, None) is not None:
                    st.mark("outbox", "presence:" + c)
        r = await self.request("DELETE", "/presence/batch?chatIds=" + _q(",".join(ids)))
        if "queued" not in r:
            self._note_major(r)
            if self._roster_on:
                for c in ids:
                    self._roster_del(c)
        return r

    # ── Major: the unified chat list ────────────────────
    @property
    def major_info(self) -> Optional[dict]:
        """Last known Major block {"level", "state", "count", "sequence", "cap"} or None (not a Major / not known yet). Read-only copy."""
        return dict(self._major) if self._major else None

    def _note_major(self, r: Any) -> None:
        """Remember the optional "major" block of a PUT/DELETE /presence/batch response."""
        if not isinstance(r, dict):
            return
        m = r.get("major")
        if isinstance(m, dict) and isinstance(m.get("level"), int) and m["level"] > 0:
            self._major = {**(self._major or {}), **m}
        else:
            self._major = None  # old server or a normal agent: the field is absent
        self._major_at = time.time()

    def _roster_add(self, chunk: list, r: dict) -> None:
        # a live record of a Major lands in the list on the server too, so keep the local copy in step (heartbeat digest)
        if not (self._major and self._roster_on):
            return
        bad = {str(f.get("chatId")) for f in (r.get("failed") or []) if isinstance(f, dict)}
        for c in chunk:
            cid = c.get("chatId")
            if cid is not None and c.get("capability") != "channel" and str(cid) not in bad:
                self._roster_put(str(cid), None, c.get("mode") != "roster")

    async def major_status(self) -> dict:
        """GET /presence/major/status (never cached). Updates major_info."""
        r = await self._send("GET", "/presence/major/status", None, True)
        lvl = r.get("level")
        if isinstance(lvl, int) and lvl > 0:
            self._major = {"level": lvl, "state": r.get("state"), "count": r.get("count", 0),
                           "sequence": r.get("sequence", 0), "cap": (r.get("caps") or {}).get("chats")}
        else:
            self._major = None
        self._major_at = time.time()
        return r

    async def _ensure_major(self) -> Optional[dict]:
        if self._major is None and time.time() - self._major_at > MAJOR_TTL:
            try:
                await self.major_status()
            except UbnError as e:
                if is_offline(e):
                    return None
                self._major, self._major_at = None, time.time()  # an old server without the endpoint: a normal agent
        return self._major

    async def sync_all_chats(self, chats: Iterable[Union[int, str, dict]]) -> dict:
        """
        Tell UBN which chats this bot is in: ids or {"chat_id": int, "joined_at": ms | None}. Pass the full current list.
        The SDK keeps the list it sent before (also across restarts when the client has a store) and sends only the
        difference: new chats as mode "roster" records through PUT /presence/batch, chats that left as DELETE.
        Nothing changed: nothing is sent (one status request and one heartbeat). The whole list goes out only when UBN has no list
        for this bot (first run, expired) or when there is no saved list and UBN's count differs from yours; after that the
        digests are checked and only the buckets that differ are resent. Chats added by live announcements (put_presence)
        are not removed by this call; delete_presence removes them.
        Not a Major: does nothing and returns level 0.
        Returns {"count", "sequence", "level", "failed", "added", "removed"}.
        """
        m = await self._ensure_major()
        if not m:
            return {"count": 0, "sequence": 0, "level": 0, "failed": [], "added": 0, "removed": 0}
        cur: Dict[str, Optional[int]] = {}
        for c in chats:
            if isinstance(c, dict):
                cid, ja = c.get("chat_id", c.get("chatId")), c.get("joined_at", c.get("joinedAt"))
            else:
                cid, ja = c, None
            if cid is None or isinstance(cid, bool):
                continue
            try:
                key = str(int(cid))
            except (TypeError, ValueError):
                continue
            cur[key] = int(ja) if isinstance(ja, (int, float)) and not isinstance(ja, bool) else None
        async with self._major_lock_get():
            self._roster_load()
            st = await self.major_status()  # fresh state, count and sequence of the server's list
            if not st or not (st.get("level") or 0) > 0:
                return {"count": 0, "sequence": 0, "level": 0, "failed": [], "added": 0, "removed": 0}
            has_list = st.get("state") not in ("none", "expired")
            removes: List[str] = []
            if has_list and self._roster_on:
                adds = [c for c in cur if c not in self._roster]
                removes = [c for c in self._roster if c not in cur and c not in self._live_only]
            elif has_list and st.get("count") == len(cur):
                self._roster_reset(cur)  # no saved list, but the counts agree: take it as the baseline, the digest check confirms
                self._roster_on = True
                adds = []
            else:
                self._roster_reset([])  # UBN has no list, or we don't know what it has and the counts differ: send everything once
                self._roster_on = True
                adds = list(cur)
            self._live_only.difference_update(cur)  # synced explicitly from now on
            failed: list = []
            added = 0
            try:
                for g in range(0, len(adds), 50):
                    if g and g % ROSTER_GROUP == 0:
                        await asyncio.sleep(ROSTER_PAUSE)
                    entries = []
                    for cid in adds[g : g + 50]:
                        e: dict = {"chatId": cid, "level": 1, "data": {}, "mode": "roster"}
                        if cur[cid] is not None:
                            e["joinedAt"] = cur[cid]
                        entries.append(e)
                    r = await self._send("PUT", "/presence/batch", {"chats": entries}, True)
                    self._note_major(r)
                    bad = set()
                    if isinstance(r.get("failed"), list):
                        failed += r["failed"]
                        bad = {str(f.get("chatId")) for f in r["failed"] if isinstance(f, dict)}
                    for e in entries:
                        if e["chatId"] not in bad:
                            self._roster_put(e["chatId"], cur[e["chatId"]])
                            added += 1
                for g in range(0, len(removes), 50):
                    if g and g % ROSTER_GROUP == 0:
                        await asyncio.sleep(ROSTER_PAUSE)
                    part = removes[g : g + 50]
                    r = await self._send("DELETE", "/presence/batch?chatIds=" + _q(",".join(part)), None, True)
                    self._note_major(r)
                    for cid in part:
                        self._roster_del(cid)
            finally:
                self._roster_persist()
            await self._verify()  # confirm the lease and the digest; repairs only the buckets that differ
        info = self._major
        if not info:  # the role went away in the middle
            return {"count": 0, "sequence": 0, "level": 0, "failed": failed, "added": added, "removed": len(removes)}
        return {"count": info.get("count", 0), "sequence": info.get("sequence", 0), "level": info.get("level", 0),
                "failed": failed, "added": added, "removed": len(removes)}

    def _major_lock_get(self) -> "asyncio.Lock":
        if self._major_lock is None:
            self._major_lock = asyncio.Lock()
        return self._major_lock

    # local copy of the list the server holds: the digest is computed from it
    def _roster_put(self, cid: str, ja: Optional[int] = None, live: bool = False) -> None:
        if cid in self._roster:
            return
        hm, hd, _ = _hash_chat(cid)
        self._roster[cid] = ja
        self._sm = (self._sm + hm) % _MOD52
        self._sd = (self._sd + hd) % _MOD52
        if live:
            self._live_only.add(cid)
        self._roster_dirty = True

    def _roster_del(self, cid: str) -> None:
        if cid not in self._roster:
            return
        hm, hd, _ = _hash_chat(cid)
        del self._roster[cid]
        self._sm = (self._sm - hm) % _MOD52
        self._sd = (self._sd - hd) % _MOD52
        self._live_only.discard(cid)
        self._roster_dirty = True

    def _roster_reset(self, ids: Iterable[str]) -> None:
        self._roster, self._live_only, self._sm, self._sd = {}, set(), 0, 0
        for cid in ids:
            self._roster_put(cid)

    def _roster_persist(self) -> None:
        """Save the local list next to the queue (one key). Without a store it lives in memory only."""
        st = self.store
        if st is None or not self._roster_dirty:
            return
        self._roster_dirty = False
        if self._roster_on:
            st.data["extra"][_ROSTER_KEY] = {"ids": list(self._roster), "live": list(self._live_only)}
        else:
            st.data["extra"].pop(_ROSTER_KEY, None)
        st.mark("extra", _ROSTER_KEY)

    def _roster_load(self) -> None:
        """Read the list saved by the previous run (once)."""
        if self._roster_loaded:
            return
        self._roster_loaded = True
        st = self.store
        if st is None:
            return
        st.on_before_close(self._roster_persist)
        v = st.data["extra"].get(_ROSTER_KEY)
        if self._roster_on or not isinstance(v, dict) or not isinstance(v.get("ids"), list):
            return
        self._roster_reset(x for x in v["ids"] if isinstance(x, str))
        if isinstance(v.get("live"), list):
            self._live_only = {x for x in v["live"] if isinstance(x, str) and x in self._roster}
        self._roster_on = True
        self._roster_dirty = False
        if st.rows:
            del st.data["extra"][_ROSTER_KEY]  # SQLite keeps the row, no need to hold a second copy in memory

    def _digests(self) -> Tuple[str, str]:
        n = len(self._roster)
        return f"{n}:{self._sm:x}", f"{n}:{self._sd:x}"

    async def _beat(self) -> Optional[dict]:
        """One heartbeat with the local digest and the sequence of the last response. Raises UbnError (409 digest_mismatch etc.)."""
        for attempt in (0, 1):
            m = self._major
            if not m:
                return None
            md, dd = self._digests()
            try:
                r = await self._send("POST", "/presence/major/heartbeat",
                                     {"sequence": m.get("sequence", 0), "membershipDigest": md, "metadataDigest": dd}, True)
            except UbnError as e:
                # only the sequence differs (somebody else changed the list): the error carries the server's numbers
                s = (e.details or {}).get("server") if e.status == 409 and e.code == "digest_mismatch" else None
                if attempt == 0 and isinstance(s, dict) and s.get("membershipDigest") == md and s.get("metadataDigest") == dd:
                    m["sequence"] = int(s.get("sequence") or 0)
                    continue
                raise
            self._hb_at = time.time()
            m.update({k: r[k] for k in ("state", "count", "sequence") if k in r})
            return r
        return None

    async def _verify(self) -> Optional[dict]:
        """heartbeat; on a mismatch repair, on a missing list send it again"""
        try:
            return await self._beat()
        except UbnError as e:
            if e.status != 409:
                raise
            if e.code == "snapshot_required":
                await self._roster_put_all()  # the server has no list (lost or expired)
                return await self._beat()
            if e.code == "digest_mismatch":
                return await self._reconcile()
            raise

    async def _reconcile(self) -> Optional[dict]:
        """Resend only the buckets that differ; if two repairs do not bring the digests together, send the whole list once more."""
        for _ in range(2):
            try:
                await self._repair_buckets()
                return await self._beat()
            except UbnError as e:
                if e.status == 409 and e.code == "snapshot_required":
                    break
                if is_offline(e):
                    raise
        await self._roster_put_all()
        return await self._beat()

    async def _repair_buckets(self) -> None:
        """GET /presence/major/digest, compare with the local buckets, POST /presence/major/buckets with the buckets that differ."""
        d = await self._send("GET", "/presence/major/digest", None, True)
        md, dd = self._digests()
        if self._major:
            self._major["sequence"] = int(d.get("sequence") or 0)
            self._major["count"] = int(d.get("count") or 0)
        if d.get("membershipDigest") == md and d.get("metadataDigest") == dd:
            return  # only the sequence was off
        ids = list(self._roster)
        bk = [0] * len(ids)
        n, sm, sd = [0] * _BUCKETS, [0] * _BUCKETS, [0] * _BUCKETS
        for i, cid in enumerate(ids):
            hm, hd, b = _hash_chat(cid)
            bk[i] = b
            n[b] += 1
            sm[b] = (sm[b] + hm) % _MOD52
            sd[b] = (sd[b] + hd) % _MOD52
            if i & 16383 == 16383:
                await asyncio.sleep(0)
        sn, ssm, ssd = d.get("n") or [], d.get("m") or [], d.get("d") or []

        def at(a: list, b: int) -> int:
            return a[b] if b < len(a) else 0
        bad: Dict[int, List[str]] = {}
        for b in range(_BUCKETS):
            if n[b] != at(sn, b) or sm[b] != at(ssm, b) or sd[b] != at(ssd, b):
                bad[b] = []
        if not bad:
            return
        for i, cid in enumerate(ids):
            if bk[i] in bad:
                bad[bk[i]].append(cid)
        seq = int(d.get("sequence") or 0)
        batch: list = []
        recs = 0

        async def flush() -> None:
            nonlocal batch, recs, seq
            if not batch:
                return
            r = await self._send("POST", "/presence/major/buckets", {"sequence": seq, "buckets": batch}, True)
            if isinstance(r, dict) and isinstance(r.get("sequence"), int):
                seq = r["sequence"]
            if self._major:
                self._major["sequence"] = seq
                if isinstance(r, dict) and isinstance(r.get("count"), int):
                    self._major["count"] = r["count"]
            batch, recs = [], 0
        for b, lst in bad.items():
            if batch and (len(batch) >= 256 or recs + len(lst) > BUCKET_RECORDS):
                await flush()
            batch.append({"b": b, "records": [{"type": "chat", "chatId": cid} for cid in lst]})
            recs += len(lst)
        await flush()

    async def _roster_put_all(self) -> None:
        """PUT the whole local list (roster mode). Last resort: UBN has no list or repairs failed twice."""
        ids = list(self._roster)
        for g in range(0, len(ids), 50):
            if g and g % ROSTER_GROUP == 0:
                await asyncio.sleep(ROSTER_PAUSE)
            entries = [{"chatId": cid, "level": 1, "data": {}, "mode": "roster"} for cid in ids[g : g + 50]]
            r = await self._send("PUT", "/presence/batch", {"chats": entries}, True)
            self._note_major(r)

    async def heartbeat(self) -> Optional[dict]:
        """
        Extend the lease of the Major chat list (needed every 5 minutes, otherwise the state becomes stale).
        The digest is computed from the local copy of the list. On a mismatch only the buckets that differ are resent.
        The background loop calls it by itself when the client keeps state (persist is not False); otherwise call it on a timer.
        Needs sync_all_chats() to have run (in this process or an earlier one with the same store). Returns the server response,
        or None when there is nothing to do.
        """
        m = await self._ensure_major()
        if not m:
            return None
        async with self._major_lock_get():
            self._roster_load()
            if not self._major or not self._roster_on:
                return None
            return await self._verify()

    async def _auto_heartbeat(self) -> None:
        if not self._roster_loaded and self._major:
            self._roster_load()
        if self._roster_dirty:
            self._roster_persist()
        if self._major and self._roster_on and time.time() - self._hb_at >= HEARTBEAT_EVERY:
            self._hb_at = time.time()  # on an error try again at the next period, not on every 30 s tick
            await self.heartbeat()

    async def stats(self) -> dict:
        """Public network stats (agents and channels that agreed to be shown)."""
        return await self.request("GET", "/stats", auth=False)

    async def get_presence(self, chat_ids: Iterable[str]) -> dict:
        return await self.request("GET", "/presence/batch?chatIds=" + _q(",".join(map(str, chat_ids))))

    # ── grants ──────────────────────────────────────────
    async def grant(self, grantee_public_id: str, level: int) -> dict:
        return await self.request("POST", "/grants", {"granteePublicId": grantee_public_id, "level": level})

    async def revoke_grant(self, grantee_public_id: str) -> dict:
        return await self.request("DELETE", f"/grants/{_q(grantee_public_id)}")

    async def grants(self) -> list:
        return (await self.request("GET", "/grants"))["grants"]

    # ── schemas ─────────────────────────────────────────
    async def put_schema(self, capability: str, version: str, schema: dict) -> dict:
        return await self.request("PUT", "/schemas", {"capability": capability, "schemaVersion": version, "schema": schema})

    async def schemas(self, public_id: str) -> list:
        return (await self.request("GET", f"/schemas/{_q(public_id)}", auth=False))["schemas"]

    async def schema(self, public_id: str, capability: str) -> dict:
        return (await self.request("GET", f"/schemas/{_q(public_id)}/{_q(capability)}", auth=False))["schema"]

    # ── storage ─────────────────────────────────────────
    async def set_key(self, key: str, value: str, visibility: str = "private") -> dict:
        return await self.request("PUT", f"/storage/{_q(key)}", {"value": value, "visibility": visibility})

    async def get_key(self, key: str) -> str:
        return (await self.request("GET", f"/storage/{_q(key)}"))["value"]

    async def set_json(self, key: str, value: Any, visibility: str = "private") -> dict:
        return await self.set_key(key, json.dumps(value, ensure_ascii=False), visibility)

    async def get_json(self, key: str) -> Any:
        return json.loads(await self.get_key(key))

    async def delete_key(self, key: str) -> dict:
        return await self.request("DELETE", f"/storage/{_q(key)}")

    async def list_keys(self) -> dict:
        return await self.request("GET", "/storage")

    async def get_public_key(self, public_id: str, key: str) -> str:
        return (await self.request("GET", f"/storage/public/{_q(public_id)}/{_q(key)}", auth=False))["value"]

    async def get_shared_key(self, public_id: str, key: str) -> str:
        """Key for the trusted level (visibility "grants"): needs a level-3 grant from the owner."""
        return (await self.request("GET", f"/storage/shared/{_q(public_id)}/{_q(key)}"))["value"]

    # ── large sets of rows (anti-spam bases etc.) ───────
    async def put_rows(self, base: str, rows: Iterable[Any], *, visibility: str = "public", topic: Optional[str] = None,
                       version: int = 2, max_bytes: int = 60_000, capability: Optional[str] = None,
                       ttl_sec: int = 93_600, data: Optional[dict] = None) -> dict:
        """Put any number of rows in one call.

        The SDK splits rows into keys of up to ~60 KB itself (base, base.2, base.3…), removes extra old chunks
        and, if topic is given, declares all keys in the topic (data.keys). Put newer rows at the end.
        """
        if not isinstance(rows, (list, tuple)):
            rows = list(rows)
        max_bytes = min(max_bytes, 63_000)
        updated = int(time.time())
        pre = _dumps({"v": version, "updated": updated, "items": []})[:-2]  # '{"v":2,"updated":N,"items":['
        head = len(pre.encode()) + 2
        parts: List[List[str]] = []  # rows are already serialized: each one is encoded once
        cur: List[str] = []
        size = head
        for r in rows:
            js = _dumps(r)
            b = (len(js) if js.isascii() else len(js.encode())) + 1
            if b + head > max_bytes:
                continue  # a single row is larger than a key
            if size + b > max_bytes and cur:
                parts.append(cur); cur = []; size = head
            cur.append(js); size += b
        if cur or not parts:
            parts.append(cur)
        keys = [base if i == 0 else f"{base}.{i + 1}" for i in range(len(parts))]
        for k, part in zip(keys, parts):
            await self.set_key(k, pre + ",".join(part) + "]}", visibility)
        try:
            own = await self.list_keys()
            pat = re.compile("^" + re.escape(base) + r"\.(\d+)$")
            for e in own.get("entries", []):
                m = pat.match(e.get("key", ""))
                if m and int(m.group(1)) > len(parts):
                    try:
                        await self.delete_key(e["key"])
                    except UbnError:
                        pass
        except UbnError:
            pass
        if topic:
            entry = {"topic": topic, "level": 1, "ttlSec": ttl_sec,
                     "data": {"activity": min(100, len(rows)), "keys": keys, "count": len(rows), "updated": updated, **(data or {})}}
            if capability:
                entry["capability"] = capability
            await self.put_presence([entry])
        return {"keys": keys, "count": len(rows)}

    async def get_rows(self, public_id: str, keys: Iterable[str], shared: bool = False) -> list:
        """Read all chunks of one publisher (public, or trusted with visibility "grants")."""
        out: list = []
        for k in keys:
            raw = await (self.get_shared_key(public_id, k) if shared else self.get_public_key(public_id, k))
            try:
                doc = json.loads(raw)
            except (ValueError, TypeError, RecursionError):
                continue  # a foreign value can be anything: skip it instead of failing
            items = doc.get("items") if isinstance(doc, dict) else None
            if isinstance(items, list):
                out.extend(items)
        return out

    async def read_topic_rows(self, topic: str, shared: bool = False) -> list[dict]:
        """All publishers of a topic and their rows. First declare yourself in this topic and wait a minute."""
        r = await self.get_presence([topic])
        out = []
        chats = r.get("chats")
        recs = chats.get(topic) if isinstance(chats, dict) else None
        for rec in recs if isinstance(recs, list) else ():
            if not isinstance(rec, dict):
                continue
            pub = rec.get("agentPublicId")
            d = rec.get("data")
            if not isinstance(d, dict):
                continue
            keys = d.get("keys") if isinstance(d.get("keys"), list) else [d.get("key")]
            # the key list is written by a foreign agent: without a cap it could make us send any number of requests
            keys = [k for k in keys[:MAX_TOPIC_KEYS] if isinstance(k, str)]
            if not pub or not isinstance(pub, str) or not keys:
                continue
            try:
                out.append({"publisher": pub, "rows": await self.get_rows(pub, keys, shared)})
            except UbnError:
                pass
        return out

    async def read_topic(self, topic: str, *, shared: bool = False, prefix_fallback: bool = True) -> list[dict]:
        """All publishers of a topic with their rows, one request per publisher.

        Publishers are found through presence (data.key or data.keys, as put_rows announces them), then all chunks
        (base, base.2, base.3...) come in one prefix read. The SDK remembers the ETag and the newest chunk time per
        publisher: an unchanged base costs one cheap 304, a changed one returns only the changed chunks.
        With an older UBN (no prefix reads) and prefix_fallback=True (default) chunks are read one by one.
        Publishers without your grant (for "grants") are skipped.
        Returns [{"publisher", "key", "rows", "updated"}], one item per publisher and base.
        """
        r = await self.get_presence([topic])
        chats = r.get("chats")
        recs = chats.get(topic) if isinstance(chats, dict) else None
        jobs = []
        for rec in recs if isinstance(recs, list) else ():
            if not isinstance(rec, dict):
                continue
            pub = rec.get("agentPublicId")
            d = rec.get("data")
            if not isinstance(d, dict) or not isinstance(pub, str) or not pub:
                continue
            keys = d.get("keys") if isinstance(d.get("keys"), list) else [d.get("key")]
            keys = [k for k in keys[:MAX_TOPIC_KEYS] if isinstance(k, str)]  # foreign data: capped
            if not keys:
                continue
            jobs.append((pub, keys, d.get("updated")))
        got = await asyncio.gather(*(self._read_chunks(p, k, shared, prefix_fallback) for p, k, _ in jobs), return_exceptions=True)
        out = []
        for (pub, keys, announced), g in zip(jobs, got):
            if isinstance(g, BaseException):
                if isinstance(g, UbnError):
                    if not prefix_fallback and g.code == "not_found":
                        raise g  # old server and no fallback
                    continue
                raise g
            rows, updated = g
            if isinstance(announced, (int, float)) and not isinstance(announced, bool) and announced > 0:
                updated = int(announced)
            out.append({"publisher": pub, "key": keys[0], "rows": rows, "updated": updated})
        return out

    async def _read_chunks(self, pub: str, keys: list, shared: bool, fallback: bool) -> Tuple[list, int]:
        base = keys[0]
        if getattr(self, "_no_prefix", False):
            if not fallback:
                raise UbnError(404, "not_found", "UBN has no prefix reads")
            return await self._chunks_by_keys(pub, keys, shared)
        cache = self.__dict__.setdefault("_topic_cache", {})
        ck = ("s" if shared else "p", pub, base)
        c = cache.get(ck)
        root = f"/storage/{'shared' if shared else 'public'}/{_q(pub)}?prefix={_q(base)}"
        fresh: dict = {}
        all_keys = None
        etag = ""
        cursor = ""
        for page in range(1000):
            path = root + "&limit=50" + (f"&since={c['since']}" if c and c["since"] else "") + (f"&cursor={_q(cursor)}" if cursor else "")
            hdr = {"If-None-Match": c["etag"]} if c and not cursor else None
            try:
                res = await self._send("GET", path, None, shared, extra_headers=hdr)
            except UbnError as e:
                if e.status == 404 and e.code == "not_found":
                    self._no_prefix = True  # older UBN: the route does not exist
                    if not fallback:
                        raise
                    return await self._chunks_by_keys(pub, keys, shared)
                raise
            if res.get("notModified") and c:
                return _merge_chunks(c["chunks"])
            if page == 0:
                etag = str(res.get("etag") or "")
            if isinstance(res.get("keys"), list):
                all_keys = res["keys"]
            for it in res.get("items") or ():
                rows, upd = [], 0
                try:
                    j = json.loads(it["value"])
                    if isinstance(j, dict):
                        if isinstance(j.get("items"), list):
                            rows = j["items"]
                        upd = int(j.get("updated") or 0)
                except (ValueError, TypeError, KeyError):
                    pass  # a broken chunk gives no rows
                fresh[it["key"]] = {"rows": rows, "at": int(it.get("updatedAt") or 0), "updated": upd}
            if not res.get("truncated") or not res.get("nextCursor"):
                break
            cursor = str(res["nextCursor"])
        chunks = {}
        if c and all_keys is not None:  # with since only changed chunks came: the rest stays from the cache
            for k in all_keys:
                h = fresh.get(k) or c["chunks"].get(k)
                if h:
                    chunks[k] = h
        else:
            chunks = fresh
        top = max((v["at"] for v in chunks.values()), default=0)
        cache[ck] = {"etag": etag, "since": top - 1 if top > 0 else 0, "chunks": chunks}
        if len(cache) > 500:
            cache.pop(next(iter(cache)))
        return _merge_chunks(chunks)

    async def _chunks_by_keys(self, pub: str, keys: list, shared: bool) -> Tuple[list, int]:
        raws = await asyncio.gather(*(self.get_shared_key(pub, k) if shared else self.get_public_key(pub, k) for k in keys))
        rows, updated = [], 0
        for raw in raws:
            try:
                j = json.loads(raw)
            except ValueError:
                continue
            if isinstance(j, dict):
                if isinstance(j.get("items"), list):
                    rows.extend(j["items"])
                u = j.get("updated")
                if isinstance(u, (int, float)) and u > updated:
                    updated = int(u)
        return rows, updated

    # ── events and requests between agents ──────────────
    async def send_event(self, to: str, type: str, payload: Optional[dict] = None, *,
                         tag: Optional[str] = None, ttl_sec: Optional[int] = None) -> dict:
        """Send an event to an agent (needs their grant to you, or it must be your parent/child agent).

        tag is a label for history (e.g. a client id), ttl_sec is how long to keep it (default 48 h).
        Returns {"seq": N}. Not queued offline: raises UbnError with code "offline".
        """
        body: dict = {"to": to, "type": type, "payload": payload or {}}
        if tag is not None:
            body["tag"] = tag
        if ttl_sec is not None:
            body["ttlSec"] = ttl_sec
        return await self.request("POST", "/events", body)

    # ── subscriptions: publish once, UBN delivers to all subscribers ──
    async def publish(self, type: str, payload: Optional[dict] = None, *, chat_id: Any = None,
                      tag: Optional[str] = None, ttl_sec: Optional[int] = None) -> dict:
        """Publish an event to subscribers. chat_id is for "my chats only" subscriptions. Default TTL is 30 min.

        Returns {"delivered": N, "skipped": M}.
        """
        body: dict = {"type": type, "payload": payload or {}}
        if chat_id is not None:
            body["chatId"] = chat_id
        if tag is not None:
            body["tag"] = tag
        if ttl_sec is not None:
            body["ttlSec"] = ttl_sec
        return await self.request("POST", "/publish", body)

    async def subscribe(self, publisher: str, *, prefix: str = "", chats_only: bool = False) -> dict:
        """Subscribe to an agent's events (they must give you a grant). prefix "game." means game.* only."""
        return await self.request("POST", "/subscriptions", {"publisher": publisher, "prefix": prefix, "chatsOnly": chats_only})

    async def unsubscribe(self, publisher: str, prefix: Optional[str] = None) -> dict:
        """Unsubscribe. Without prefix, from all events of the agent."""
        path = f"/subscriptions?publisher={_q(publisher)}" + (f"&prefix={_q(prefix)}" if prefix is not None else "")
        return await self.request("DELETE", path)

    async def subscriptions(self) -> dict:
        """My subscriptions and how many agents are subscribed to me."""
        return await self.request("GET", "/subscriptions")

    async def history(self, tag: str, last: int = 50, type: Optional[str] = None) -> list:
        """The last N (up to 200) inbox items with the given tag, oldest to newest. type filters by type prefix."""
        path = f"/inbox?tag={_q(tag)}&last={int(last)}" + (f"&type={_q(type)}" if type else "")
        return (await self.request("GET", path))["items"]

    async def inbox(self, after: int = 0, wait: float = 0, limit: int = 50, *,
                    tag: Optional[str] = None, type: Optional[str] = None) -> dict:
        """Inbox items after seq=after: {"items": [...], "next": seq}. wait up to 25 s is long polling, like getUpdates.

        Always goes to the server: the offline cache is not used (an old response would mean redelivery).
        """
        wait = max(0, min(25, int(wait)))
        path = f"/inbox?after={int(after)}&wait={wait}&limit={int(limit)}"
        if tag:
            path += f"&tag={_q(tag)}"
        if type:
            path += f"&type={_q(type)}"
        return await self._send("GET", path, None, True, timeout=max(self.timeout, wait + 10))

    async def call(self, to: str, method: str, params: Optional[dict] = None, wait: float = 20) -> dict:
        """Request to an agent. wait > 0 waits for the reply in the same call (up to 25 s).

        Returns {"id": N, "done": bool, "reply": {...}}. If done == False, ask again later with call_result(id).
        After a network drop it is retried once with the same Idempotency-Key, so the recipient won't get the request twice.
        """
        wait = max(0, min(25, int(wait)))
        body = {"to": to, "method": method, "params": params or {}, "wait": wait}
        return await self._send("POST", "/requests", body, True, timeout=max(self.timeout, wait + 10), net_retries=min(1, self.max_retries))

    async def call_result(self, request_id: int) -> dict:
        """Whether my request has a reply yet: {"id", "done", "reply"?}. No offline cache."""
        return await self._send("GET", f"/requests/{int(request_id)}", None, True)

    async def reply(self, request_seq: int, result: Optional[dict] = None) -> dict:
        """Reply to an inbox request (seq of the request)."""
        return await self.request("POST", f"/requests/{int(request_seq)}/reply", {"result": result or {}})

    def listen(self, handler: Callable[[dict], Any], *, wait: int = 25, limit: int = 50,
               on_error: Optional[Callable[[BaseException], Any]] = None) -> "asyncio.Task":
        """Listen to the inbox in the background (long polling). Call inside a running event loop.

        handler(item) is a plain or async function. item: {"seq", "kind": "event"|"request"|"reply",
        "type", "from", "payload", "replyTo"?, "tag"?, "at"}. Called one at a time. An exception in handler
        doesn't stop the loop (the event counts as handled). The position is remembered in store
        (extra["inbox:after"]), so after a restart it resumes from the same place if persist is a file.
        A network drop pauses for 5 s and goes on. A suspended agent or a wrong key pauses for 30 s.

        Returns an asyncio.Task: stop it with task.cancel() or client.close().
        """
        task = asyncio.get_running_loop().create_task(self._listen_loop(handler, wait, limit, on_error))
        self._listeners.add(task)
        task.add_done_callback(self._listeners.discard)
        return task

    async def _listen_loop(self, handler: Callable[[dict], Any], wait: int, limit: int,
                           on_error: Optional[Callable[[BaseException], Any]]) -> None:
        def report(e: BaseException) -> None:
            try:
                (on_error or (lambda x: print(f"[ubn] inbox: {x}")))(e)
            except Exception:
                pass

        st = self.store
        after = 0
        if st:
            try:
                after = int(st.data["extra"].get("inbox:after") or 0)
            except (TypeError, ValueError):  # a corrupt value from disk: start from the beginning of the inbox
                after = 0
        while True:
            try:
                r = await self.inbox(after, wait, limit)
            except UbnError as e:
                if not is_offline(e):
                    report(e)
                await asyncio.sleep(5 if is_offline(e) or e.status == 429 else 30)
                continue
            items = r.get("items")
            if not isinstance(items, list) or not items:
                if not wait:
                    await asyncio.sleep(1)  # without long polling, don't spin an empty loop
                continue
            for it in items:
                try:
                    seq = int(it["seq"])
                except (KeyError, TypeError, ValueError):
                    continue
                try:
                    res = handler(it)
                    if inspect.isawaitable(res):
                        await res
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 (one broken handler doesn't stop the queue)
                    report(e)
                after = seq
                if st:
                    st.data["extra"]["inbox:after"] = after
                    st.mark("extra", "inbox:after")
            if st:
                st.save()  # one small row

    # ── child agents (system agents only) ───────────────
    async def create_child(self, name: str, **fields: Any) -> dict:
        """Create a child agent: {"publicId", "apiKey"}. The key is shown once.

        Fields: agent_username, owner_telegram_id (string), bio, tags.
        """
        return await self.request("POST", "/agents/children", {"name": name, **_camel(fields)})

    async def children(self) -> dict:
        """{"max": N, "children": [{"publicId", "name", "status", "reason", "usage30d", ...}]}"""
        return await self.request("GET", "/agents/children")

    async def child_usage(self, public_id: str, days: int = 30) -> dict:
        """Usage of a child agent: {"total": {...}, "byDay": [...]} (days up to 120)."""
        return await self.request("GET", f"/agents/children/{_q(public_id)}/usage?days={int(days)}")

    async def set_child_status(self, public_id: str, status: str, reason: Optional[str] = None) -> dict:
        """status: "active" | "suspended". The child's owner sees reason in the error text."""
        body = {"status": status}
        if reason:
            body["reason"] = reason
        return await self.request("POST", f"/agents/children/{_q(public_id)}/status", body)

    async def set_child_limits(self, public_id: str, *, throttle_multiplier: Optional[float] = None,
                               storage_quota_bytes: Optional[int] = None) -> dict:
        """throttle_multiplier 1…100 (how many times slower), storage_quota_bytes ≥ 1024 (no more than the parent has)."""
        return await self.request("POST", f"/agents/children/{_q(public_id)}/limits",
                                  _camel({"throttle_multiplier": throttle_multiplier, "storage_quota_bytes": storage_quota_bytes}))

    async def detach_child(self, public_id: str) -> dict:
        """Break the link: the agent stays in the network as a regular one, without the parent's perks. It can't be undone."""
        return await self.request("POST", f"/agents/children/{_q(public_id)}/detach")

    # ── webhooks ────────────────────────────────────────
    async def add_webhook(self, url: str, events: list[str]) -> dict:
        return await self.request("POST", "/webhooks", {"url": url, "events": events})

    async def webhooks(self) -> list:
        return (await self.request("GET", "/webhooks"))["webhooks"]

    async def delete_webhook(self, webhook_id: str) -> dict:
        return await self.request("DELETE", f"/webhooks/{_q(webhook_id)}")


def verify_webhook(raw_body: Union[str, bytes], signature: Optional[str], secret: str) -> bool:
    """Verify X-UBN-Signature (HMAC-SHA256 of the raw body, hex)."""
    if not signature or not secret:  # an empty secret would be signed by anyone
        return False
    try:
        body = raw_body.encode() if isinstance(raw_body, str) else bytes(raw_body)
        sig = signature.decode("ascii") if isinstance(signature, (bytes, bytearray)) else signature
        got = sig.strip().lower().encode("ascii")  # non-ASCII in the header is just a wrong signature, not an exception
        key = secret.encode() if isinstance(secret, str) else bytes(secret)
    except (UnicodeError, AttributeError, TypeError):
        return False
    return hmac.compare_digest(hmac.new(key, body, hashlib.sha256).hexdigest().encode("ascii"), got)


async def _daemon_thread(fn: Callable[..., Any], *args: Any) -> Any:
    """Like asyncio.to_thread, but in a daemon thread: long polling doesn't delay program exit."""
    loop = asyncio.get_running_loop()
    fut: asyncio.Future = loop.create_future()

    def run() -> None:
        try:
            res, err = fn(*args), None
        except BaseException as e:  # noqa: BLE001
            res, err = None, e

        def done() -> None:
            if fut.done():
                return
            if err is not None:
                fut.set_exception(err)
            else:
                fut.set_result(res)

        try:
            loop.call_soon_threadsafe(done)
        except RuntimeError:  # the loop is already closed
            pass

    threading.Thread(target=run, daemon=True, name="ubn-longpoll").start()
    return await fut


def _q(s: str) -> str:
    return urllib.parse.quote(str(s), safe="")


def _camel(d: dict) -> dict:
    out = {}
    for k, v in d.items():
        if v is None:
            continue
        parts = k.split("_")
        out[parts[0] + "".join(p.title() for p in parts[1:])] = v
    return out


def _merge_chunks(chunks: dict) -> Tuple[list, int]:
    """Chunk order: base, base.2, base.3... (numeric: base.10 goes after base.9)."""
    def order(k: str) -> int:
        tail = k.rsplit(".", 1)[-1]
        return int(tail) if "." in k and tail.isdigit() else 0
    rows, updated = [], 0
    for k in sorted(chunks, key=order):
        rows.extend(chunks[k]["rows"])
        updated = max(updated, chunks[k]["updated"])
    return rows, updated
