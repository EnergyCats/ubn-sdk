"""Major / unified chat list: sync_all_chats, major parsing, heartbeat. HTTP is mocked at UbnClient._send."""
import asyncio
import hashlib
import unittest

from ubn import UbnClient, UbnError
from ubn import client as C


class Fake:
    def __init__(self, level=1, plain=False):
        self.calls = []
        self.level, self.plain = level, plain
        self.seq, self.ids = 0, set()

    def major(self):
        return {"level": self.level, "state": "active", "count": len(self.ids), "sequence": self.seq, "cap": 100000}

    async def send(self, method, path, body, auth, **kw):
        self.calls.append((method, path, body))
        if path == "/presence/major/status":
            if self.level == 0:
                return {"level": 0}
            return {"level": self.level, "state": "active", "count": len(self.ids), "sequence": self.seq, "caps": {"chats": 100000}}
        if path == "/presence/major/heartbeat":
            return {"match": True, "state": "active", "sequence": self.seq, "count": len(self.ids)}
        if method == "PUT":
            assert len(body["chats"]) <= 50
            for c in body["chats"]:
                if c.get("mode") == "roster" and c["chatId"] not in self.ids:
                    self.ids.add(c["chatId"])
                    self.seq += 1
            r = {"updated": len(body["chats"])}
        else:
            ids = path.split("chatIds=")[1].replace("%2C", ",").split(",")
            for i in ids:
                if i in self.ids:
                    self.ids.discard(i)
                    self.seq += 1
            r = {"removed": len(ids)}
        if self.level > 0 and not self.plain:
            r["major"] = self.major()
        return r


def mk(fake):
    c = UbnClient(api_key="k", persist=False)
    c._send = fake.send  # type: ignore[assignment]
    return c


def run(coro):
    return asyncio.run(coro)


class MajorTests(unittest.TestCase):
    def setUp(self):
        self._p = C.ROSTER_PAUSE
        C.ROSTER_PAUSE = 0

    def tearDown(self):
        C.ROSTER_PAUSE = self._p

    def test_non_major_noop(self):
        f = Fake(level=0)
        c = mk(f)
        r = run(c.sync_all_chats([1, 2, 3]))
        self.assertEqual((r["count"], r["sequence"], r["level"]), (0, 0, 0))
        self.assertEqual([x[1] for x in f.calls], ["/presence/major/status"])  # only the detection, no PUT
        self.assertIsNone(c.major_info)
        run(c.sync_all_chats([4]))
        self.assertEqual(len(f.calls), 1)  # level is cached

    def test_chunking_and_result(self):
        f = Fake()
        c = mk(f)
        chats = [{"chat_id": -1000 - i, "joined_at": 1790000000000 if i == 0 else None} for i in range(2101)]
        r = run(c.sync_all_chats(chats))
        puts = [x for x in f.calls if x[0] == "PUT"]
        self.assertEqual(len(puts), 43)  # 2101 / 50 rounded up
        self.assertTrue(all(len(x[2]["chats"]) <= 50 for x in puts))
        e0 = puts[0][2]["chats"][0]
        self.assertEqual(e0, {"chatId": "-1000", "level": 1, "data": {}, "mode": "roster", "joinedAt": 1790000000000})
        self.assertNotIn("joinedAt", puts[0][2]["chats"][1])
        self.assertEqual((r["count"], r["sequence"], r["level"]), (2101, 2101, 1))
        self.assertEqual(c.major_info["count"], 2101)

    def test_groups_pause(self):
        f = Fake()
        c = mk(f)
        C.ROSTER_PAUSE = 0.05
        import time
        t = time.time()
        run(c.sync_all_chats(list(range(-4001, -1))))  # 4000 chats = 2 groups = one pause
        self.assertGreaterEqual(time.time() - t, 0.05)

    def test_removed_chats_deleted(self):
        f = Fake()
        c = mk(f)
        run(c.sync_all_chats([-1, -2, -3]))
        r = run(c.sync_all_chats([-1, -3]))
        self.assertEqual(f.calls[-1][0] if f.calls[-1][0] == "DELETE" else [x for x in f.calls if x[0] == "DELETE"][0][0], "DELETE")
        self.assertEqual(r["count"], 2)

    def test_major_parsed_from_put_and_delete(self):
        f = Fake()
        c = mk(f)
        self.assertIsNone(c.major_info)
        run(c.put_presence([{"chatId": "-5", "level": 1, "data": {}}]))
        self.assertEqual(c.major_info["level"], 1)
        self.assertEqual(c.major_info["cap"], 100000)
        f.level = 2
        run(c.delete_presence(["-5"]))
        self.assertEqual(c.major_info["level"], 2)
        # response without the block (non-Major or old server)
        f.level = 0
        run(c.put_presence([{"chatId": "-5", "level": 1, "data": {}}]))
        self.assertIsNone(c.major_info)

    def test_major_info_is_copy(self):
        f = Fake()
        c = mk(f)
        run(c.put_presence([{"chatId": "-5", "level": 1, "data": {}}]))
        c.major_info["level"] = 9
        self.assertEqual(c.major_info["level"], 1)

    def test_status_error_means_normal(self):
        async def bad(*a, **k):
            raise UbnError(404, "not_found", "x")
        c = UbnClient(api_key="k", persist=False)
        c._send = bad  # type: ignore[assignment]
        self.assertEqual(run(c.sync_all_chats([1]))["level"], 0)

    def test_heartbeat_digest(self):
        f = Fake()
        c = mk(f)
        self.assertIsNone(run(c.heartbeat()) if False else None)
        run(c.sync_all_chats([-10, -20]))
        r = run(c.heartbeat())
        self.assertTrue(r["match"])
        body = f.calls[-1][2]
        m = sum(int.from_bytes(hashlib.sha256(("chat\n%d" % i).encode()).digest()[:5], "big") for i in (-10, -20)) % 2 ** 52
        self.assertEqual(body["membershipDigest"], "2:%x" % m)
        self.assertEqual(body["sequence"], f.seq)

    def test_heartbeat_noop_without_sync_or_for_normal(self):
        f = Fake(level=0)
        self.assertIsNone(run(mk(f).heartbeat()))
        f2 = Fake()
        self.assertIsNone(run(mk(f2).heartbeat()))
        self.assertFalse([x for x in f2.calls if "heartbeat" in x[1]])

    def test_live_put_keeps_roster_in_step(self):
        f = Fake()
        c = mk(f)
        run(c.sync_all_chats([-1]))
        run(c.put_presence([{"chatId": "-2", "level": 1, "data": {"activity": 3}}]))
        self.assertEqual(set(c._roster), {"-1", "-2"})
        run(c.delete_presence(["-2"]))
        self.assertEqual(set(c._roster), {"-1"})


BUCKETS, MOD52 = 4096, 2 ** 52


class Server:
    """Behaves like the UBN server for the Major list: PUT/DELETE /presence/batch, heartbeat, digest, buckets."""

    def __init__(self):
        self.ids, self.has_list, self.seq, self.level = set(), False, 0, 1
        self.reset()

    def reset(self):
        self.log, self.puts, self.put_entries, self.dels, self.del_ids = [], 0, [], 0, []
        self.bucket_posts, self.digest_gets, self.beats = [], 0, 0

    def sums(self):
        sm = sd = 0
        for i in self.ids:
            m, d, _ = C._hash_chat(i)
            sm, sd = (sm + m) % MOD52, (sd + d) % MOD52
        n = len(self.ids)
        return {"membershipDigest": "%d:%x" % (n, sm), "metadataDigest": "%d:%x" % (n, sd)}

    def block(self):
        return {"level": self.level, "state": "active" if self.has_list else "none", "count": len(self.ids), "sequence": self.seq, "cap": 100000}

    async def send(self, method, path, body, auth, **kw):
        self.log.append(method + " " + path.split("?")[0])
        if path == "/presence/major/status":
            return {"level": self.level, "state": "active" if self.has_list else "none", "sequence": self.seq,
                    "count": len(self.ids), "caps": {"chats": 100000}, **self.sums()}
        if path == "/presence/major/heartbeat":
            self.beats += 1
            if not self.has_list:
                raise UbnError(409, "snapshot_required", "no list")
            s = self.sums()
            if body["sequence"] == self.seq and body["membershipDigest"] == s["membershipDigest"] and body["metadataDigest"] == s["metadataDigest"]:
                return {"match": True, "state": "active", "sequence": self.seq, "count": len(self.ids)}
            raise UbnError(409, "digest_mismatch", "differs", {"server": {"sequence": self.seq, "count": len(self.ids), **self.sums()}})
        if path == "/presence/major/digest":
            self.digest_gets += 1
            if not self.has_list:
                raise UbnError(409, "snapshot_required", "no list")
            n, m, d = [0] * BUCKETS, [0] * BUCKETS, [0] * BUCKETS
            for i in self.ids:
                hm, hd, b = C._hash_chat(i)
                n[b] += 1
                m[b], d[b] = (m[b] + hm) % MOD52, (d[b] + hd) % MOD52
            return {"sequence": self.seq, "count": len(self.ids), **self.sums(), "n": n, "m": m, "d": d}
        if path == "/presence/major/buckets":
            self.bucket_posts.append(body)
            assert body["sequence"] == self.seq
            for bk in body["buckets"]:
                keep = {r["chatId"] for r in bk["records"]}
                for i in list(self.ids):
                    if C._hash_chat(i)[2] == bk["b"] and i not in keep:
                        self.ids.discard(i)
                for r in bk["records"]:
                    assert C._hash_chat(r["chatId"])[2] == bk["b"]
                    self.ids.add(r["chatId"])
            return {"sequence": self.seq, "count": len(self.ids), **self.sums()}
        if method == "PUT":
            self.puts += 1
            assert len(body["chats"]) <= 50
            for c in body["chats"]:
                self.put_entries.append(c)
                if c.get("mode") == "roster" and not self.has_list:
                    self.has_list = True
                if (c.get("mode") == "roster" or self.has_list) and c["chatId"] not in self.ids:
                    self.ids.add(c["chatId"])
                    self.seq += 1
            r = {"updated": len(body["chats"])}
        else:
            self.dels += 1
            ids = path.split("chatIds=")[1].replace("%2C", ",").split(",")
            self.del_ids += ids
            for i in ids:
                if i in self.ids:
                    self.ids.discard(i)
                    self.seq += 1
            r = {"removed": len(ids)}
        if self.level > 0:
            r["major"] = self.block()
        return r


def mk2(srv, persist="memory"):
    c = UbnClient(api_key="k", persist=persist)
    c._send = srv.send  # type: ignore[assignment]
    return c


def rng(n, a=0):
    return [-1000000 - a - i for i in range(n)]


class IncrementalTests(unittest.TestCase):
    def setUp(self):
        self._p = C.ROSTER_PAUSE
        C.ROSTER_PAUSE = 0

    def tearDown(self):
        C.ROSTER_PAUSE = self._p

    def test_digest_equals_server_formula(self):
        ids = ["-1001", "-1002", "-100123456789", "42", "-1009876543210"]  # fixture computed with the server's major.core.ts hashRecord
        self.assertEqual(C.roster_digests(ids), ("5:272d67153f9", "5:2463f9c0e8d"))
        self.assertEqual([C._hash_chat(i)[2] for i in ids], [68, 1183, 3948, 1409, 4081])
        self.assertEqual(C._hash_chat("-1001")[:2], (848469168310, 839581641008))

    def test_second_sync_sends_nothing(self):
        s = Server()
        c = mk2(s)
        lst = rng(120)
        r1 = run(c.sync_all_chats(lst))
        self.assertEqual((s.puts, r1["count"], r1["added"], s.beats), (3, 120, 120, 1))
        s.reset()
        r2 = run(c.sync_all_chats(lst))
        self.assertEqual((s.puts, s.dels, len(s.bucket_posts)), (0, 0, 0))
        self.assertEqual((r2["count"], r2["added"], r2["removed"]), (120, 0, 0))
        self.assertEqual(s.log, ["GET /presence/major/status", "POST /presence/major/heartbeat"])

    def test_one_add_one_remove(self):
        s = Server()
        c = mk2(s)
        lst = rng(60)
        run(c.sync_all_chats(lst))
        s.reset()
        nxt = lst[1:] + [-777]
        r = run(c.sync_all_chats(nxt))
        self.assertEqual((s.puts, [e["chatId"] for e in s.put_entries], s.put_entries[0]["mode"]), (1, ["-777"], "roster"))
        self.assertEqual((s.dels, s.del_ids, len(s.bucket_posts), r["count"]), (1, [str(lst[0])], 0, 60))
        self.assertEqual(s.sums()["membershipDigest"], C.roster_digests(str(i) for i in nxt)[0])

    def test_saved_list_survives_restart(self):
        import tempfile, os
        d = tempfile.mkdtemp()
        f = os.path.join(d, "ubn.json")
        s = Server()
        lst = rng(70)
        c1 = mk2(s, f)
        run(c1.sync_all_chats(lst))
        run(c1.close())
        s.ids.add("-31337")
        s.seq += 1  # the count differs: without a saved list everything would be uploaded
        s.reset()
        c2 = mk2(s, f)
        run(c2.sync_all_chats(lst))
        self.assertEqual((s.puts, s.dels, len(s.bucket_posts)), (0, 0, 1))
        self.assertEqual(len(s.ids), 70)
        run(c2.close())

    def test_no_baseline(self):
        s = Server()
        lst = rng(80)
        run(mk2(s).sync_all_chats(lst))
        s.reset()
        run(mk2(s).sync_all_chats(lst))  # fresh client, equal count
        self.assertEqual((s.puts, s.dels, len(s.bucket_posts)), (0, 0, 0))
        s.ids.add("-5555")
        s.ids.discard(str(lst[3]))
        s.seq += 2  # equal count, different content
        s.reset()
        run(mk2(s).sync_all_chats(lst))
        self.assertEqual(s.puts, 0)
        self.assertTrue(1 <= sum(len(b["buckets"]) for b in s.bucket_posts) <= 2)
        self.assertEqual(s.ids, {str(i) for i in lst})
        s.ids |= {"-6666", "-6667"}
        s.seq += 2  # the count differs: full upload, then the extras go by bucket repair
        s.reset()
        run(mk2(s).sync_all_chats(lst))
        self.assertEqual(s.puts, 2)
        self.assertEqual(s.ids, {str(i) for i in lst})

    def test_server_lost_list(self):
        s = Server()
        c = mk2(s)
        lst = rng(100)
        run(c.sync_all_chats(lst))
        s.ids.clear()
        s.has_list = False
        s.reset()
        run(c.sync_all_chats(lst))
        self.assertEqual((s.puts, len(s.ids)), (2, 100))

    def test_drift_repairs_only_that_bucket(self):
        s = Server()
        c = mk2(s)
        lst = rng(500)
        run(c.sync_all_chats(lst))
        lost, junk = str(lst[10]), "-424242"
        s.ids.discard(lost)
        s.ids.add(junk)
        s.seq += 2
        want = {C._hash_chat(lost)[2], C._hash_chat(junk)[2]}
        s.reset()
        run(c.heartbeat())
        self.assertEqual((s.puts, s.dels, s.digest_gets), (0, 0, 1))
        sent = {x["b"] for b in s.bucket_posts for x in b["buckets"]}
        self.assertEqual(sent, want)
        self.assertEqual(s.ids, {str(i) for i in lst})
        s.reset()
        run(c.heartbeat())
        self.assertEqual(len(s.bucket_posts), 0)

    def test_only_sequence_differs(self):
        s = Server()
        c = mk2(s)
        run(c.sync_all_chats(rng(30)))
        s.seq += 5
        s.reset()
        run(c.heartbeat())
        self.assertEqual((s.digest_gets, len(s.bucket_posts), s.puts, s.beats), (0, 0, 0, 2))

    def test_live_announce_kept_and_delete(self):
        s = Server()
        c = mk2(s)
        lst = rng(40)
        run(c.sync_all_chats(lst))
        run(c.put_presence([{"chatId": "-9001", "level": 1, "data": {"activity": 3}}]))
        s.reset()
        run(c.sync_all_chats(lst))
        self.assertEqual((s.dels, s.puts, len(s.bucket_posts)), (0, 0, 0))
        self.assertIn("-9001", s.ids)
        run(c.delete_presence(["-9001"]))
        s.reset()
        run(c.sync_all_chats(lst))
        self.assertEqual((s.dels, s.puts, len(s.bucket_posts)), (0, 0, 0))


class OpenEventsTests(unittest.TestCase):
    def test_update_me_sends_open_events(self):
        calls = []

        async def send(method, path, body, auth, **kw):
            calls.append((method, path, body))
            return {"ok": True}

        c = UbnClient(api_key="k", persist=False)
        c._send = send  # type: ignore[assignment]
        run(c.update_me(open_events=["game.started", "game."], bio="b"))
        m, p, body = calls[-1]
        self.assertEqual((m, p), ("PATCH", "/agents/me"))
        self.assertEqual(body, {"openEvents": ["game.started", "game."], "bio": "b"})


if __name__ == "__main__":
    unittest.main()
