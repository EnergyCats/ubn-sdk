"""read_topic: one prefix read per publisher, ETag/since cache, fallback. HTTP is mocked at UbnClient._send."""
import asyncio
import json
import re
import unittest

from ubn import UbnClient, UbnError


def chunk(rows, updated):
    return json.dumps({"v": 2, "updated": updated, "items": rows})


class Fake:
    def __init__(self, prefix=True):
        self.prefix = prefix
        self.store = {}  # key -> (value, updatedAt)
        self.calls = []

    def tag(self):
        return '"' + "|".join(f"{k}:{v[1]}" for k, v in self.store.items()) + '"'

    async def send(self, method, path, body, auth, **kw):
        hdr = kw.get("extra_headers") or {}
        self.calls.append((path, hdr))
        if path.startswith("/presence/batch"):
            return {"chats": {"antispam:ids": [
                {"agentPublicId": "agent_x", "data": {"key": "spam.ids", "count": 5, "updated": 1700}},
                {"agentPublicId": "agent_no", "data": {"key": "spam.ids"}},
            ]}}
        m = re.match(r"/storage/(public|shared)/([^/?]+)(?:/([^?]+))?(?:\?(.*))?$", path)
        if not m:
            raise UbnError(404, "not_found", "x")
        if m.group(2) == "agent_no":
            raise UbnError(403, "grant_required", "x")
        if m.group(3):
            k = m.group(3)
            if k not in self.store:
                raise UbnError(404, "storage_key_not_found", "x")
            return {"key": k, "value": self.store[k][0]}
        if not self.prefix:
            raise UbnError(404, "not_found", "no route")
        q = dict(p.split("=", 1) for p in m.group(4).split("&"))
        base, since = q["prefix"], q.get("since")
        keys = sorted((k for k in self.store if k == base or re.fullmatch(re.escape(base) + r"\.\d+", k)),
                      key=lambda k: 0 if k == base else int(k.rsplit(".", 1)[1]))
        et = self.tag()
        if hdr.get("If-None-Match") == et:
            return {"notModified": True}
        pick = [k for k in keys if not since or self.store[k][1] > int(since)]
        r = {"items": [{"key": k, "value": self.store[k][0], "updatedAt": self.store[k][1], "sizeBytes": 1} for k in pick],
             "etag": et, "truncated": False, "nextCursor": None}
        if since:
            r["keys"] = keys
        return r


def mk(fake):
    c = UbnClient(api_key="k", persist=False)
    c._send = fake.send  # type: ignore[assignment]
    return c


class TopicTests(unittest.TestCase):
    def test_prefix_cache_since_removal(self):
        f = Fake()
        for k, rows, t in (("spam.ids", [1, 2], 1000), ("spam.ids.10", [7], 1000), ("spam.ids.2", [3, 4], 1000), ("spam.ids.3", [5, 6], 1000)):
            f.store[k] = (chunk(rows, t), t)
        c = mk(f)

        async def go():
            r = await c.read_topic("antispam:ids")
            self.assertEqual(len(r), 1)  # publisher without a grant is skipped
            self.assertEqual(r[0]["rows"], [1, 2, 3, 4, 5, 6, 7])
            self.assertEqual((r[0]["publisher"], r[0]["key"], r[0]["updated"]), ("agent_x", "spam.ids", 1700))
            r = await c.read_topic("antispam:ids")
            last = [x for x in f.calls if "agent_x?prefix=" in x[0]][-1]
            self.assertTrue(last[1].get("If-None-Match"))
            self.assertIn("since=", last[0])
            self.assertEqual(r[0]["rows"], [1, 2, 3, 4, 5, 6, 7])  # 304 -> cache
            f.store["spam.ids.2"] = (chunk([30, 40, 41], 2000), 2000)
            del f.store["spam.ids.3"]
            r = await c.read_topic("antispam:ids")
            self.assertEqual(r[0]["rows"], [1, 2, 30, 40, 41, 7])
            self.assertFalse([x for x in f.calls if "/agent_x/spam" in x[0]])  # no single-key reads

        asyncio.run(go())

    def test_old_server_fallback(self):
        f = Fake(prefix=False)
        f.store["spam.ids"] = (chunk([1], 1), 1)

        async def go():
            r = await mk(f).read_topic("antispam:ids")
            self.assertEqual(r[0]["rows"], [1])
            with self.assertRaises(UbnError):
                await mk(f).read_topic("antispam:ids", prefix_fallback=False)

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
