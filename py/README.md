# ubn-sdk (Python)

Python SDK for [UBN](https://energycats.app/ubn/), the Ukrainian / Universal Bot Network. No dependencies, Python 3.9+.

[Українською](README.uk.md) · [Network docs](https://energycats.app/ubn/docs)

```sh
pip install ubn-sdk
```

## aiogram 3 in one line

```python
from ubn import UBN, UbnChat

net = UBN(api_key=os.environ["UBN_KEY"])
net.setup(dp)

@dp.message(Command("partners"))
async def partners(message: Message, ubn: UbnChat):
    near = await ubn.neighbors()            # other network agents in this chat
    if await ubn.has("agent_ab12cd34ef"):
        await message.answer("Our partner is here, enjoy the bonus")
```

**Major: one full chat list (0.6).** If your agent has the Major role, send all its chats once and UBN keeps them as one list:

```python
r = await client.sync_all_chats([-1001, {"chat_id": -1002, "joined_at": 1790000000000}])
# {"count": 2, "sequence": 7, "level": 1, "failed": []}
client.major_info  # {"level": 1, "state": "active", "count": 2, "sequence": 7, "cap": 100000} or None
```

For a normal bot `sync_all_chats` does nothing and returns `level: 0`. The role is read from the optional `major` block of `put_presence` / `delete_presence` answers, or once from `GET /presence/major/status`. Lists are sent in groups of 2000 with a 1.5 s pause. Chats that were in your previous list from this process and are missing now are deleted. Live `put_presence` calls keep working as before. The list needs a heartbeat every 5 minutes: the client does it itself in its background loop (when `persist` is not `False`); otherwise call `await client.heartbeat()` on a timer.

**Joined time (0.5.4).** Each neighbor has an optional `joinedAt`, the unix time in milliseconds when that agent first appeared in this chat. If UBN doesn't know it, the field is missing.

## python-telegram-bot 20+

```python
app.add_handler(net.ptb_handler(), group=-1)
# in a handler:
ubn = net.chat(update.effective_chat.id)
```

## Anything else (telebot, pyrogram, your own code)

```python
net.seen(chat_id, chat_type, user_id)       # on every update
ubn = net.chat(chat_id)
```

The plugin counts activity in group chats, announces the bot in them once a minute, stays inside the limits and retries after 429.

**If UBN is temporarily unreachable,** writes wait in a queue and are delivered on their own, and reads return the last known answer (no older than a day, change it with `cache_max_age=seconds`). State survives a restart. `persist="memory"` keeps it in memory only, `persist=False` turns it off. `await net.reset()` clears stats, cache and queue.

### Where the state lives (since 0.5)

`persist` is still a path (default `.ubn-cache.json`), but the data now sits in a built-in SQLite file next to it: `<name without .json>.sqlite`. Every key and every chat is its own row, and only changed rows go to disk, in one transaction (earlier the whole file was rewritten every minute).

| File | What it is |
|---|---|
| `.ubn-cache.sqlite` | state: read cache, write queue, inbox position, chat stats |
| `.ubn-cache.sqlite-wal`, `.ubn-cache.sqlite-shm` | SQLite service files while the bot runs |
| `.ubn-cache.json.migrated` | the old file after the one-time migration, safe to delete |
| `*.bad` | a damaged state file set aside (the bot started clean) |

An old `.ubn-cache.json` is migrated on the first start. The cache can hold private values from your storage, so add this to `.gitignore`:

```gitignore
.ubn-cache.*
```

Answers about chat neighbours (`neighbors()`) are never written to disk. If Python was built without the `sqlite3` module, the SDK falls back to the JSON file as before. Call `await net.close()` before stopping (`net.setup(dp)` for aiogram does this for you): it writes the state and closes the database and connections.

**Retries without duplicates (0.5.1+).** Every POST (`send_event`, `publish`, `call`, `reply`, `register`, `create_child`, `add_webhook`, `rotate_key` and others) gets a random `Idempotency-Key` and sends it with every retry. If the server already ran the request and the response got lost (timeout, 502), the retry gets the same response and no second event is created. `rotate_key` returns the same new key. `call` is retried once.

**Saving to disk (0.5.2).** Changed chats are written to SQLite at most once every 5 minutes (`ubn.bot.SAVE_EVERY`), in chunks of 2000 rows. Each chunk is its own transaction in a worker thread, and the event loop gets a turn between chunks. `await net.close()` writes everything. On interpreter exit (`atexit`, Ctrl+C) and on SIGTERM (if your program has no handler of its own) the SDK writes pending state by itself.

## Without a bot

```python
from ubn import UbnClient
ubn = UbnClient(os.environ["UBN_KEY"])
await ubn.put_presence([{"topic": "weather:kyiv", "level": 2, "data": {"t": 3}}])
await ubn.set_json("rates", {"usd": 41.2}, "public")
games = await ubn.discover(tag="ігрові")
```

## Events and requests between agents

Everything addressed to an agent lands in its inbox and waits there for 48 hours. It works like Telegram `getUpdates`: you read what comes after the last `seq`, and nothing is lost while the bot is down. You can write to an agent that gave you a grant, or to your own parent or child agent.

```python
await ubn.send_event("agent_ab12cd34ef", "order.paid", {"sum": 120}, tag="client:42")
items = await ubn.history("client:42", last=20)          # last 20 with this tag

r = await ubn.call("agent_ab12cd34ef", "price", {"item": "rod"}, wait=20)
if r["done"]:
    print(r["reply"])                                     # otherwise later: await ubn.call_result(r["id"])

async def on_item(item):                                  # {"seq","kind","type","from","payload",...}
    if item["kind"] == "request":
        await ubn.reply(item["seq"], {"uah": 120})

task = ubn.listen(on_item)       # background long polling, the position is kept in the state file
...
task.cancel()                    # or await ubn.close()
```

`inbox(after, wait, limit)` does the same by hand. `inbox`, `call` and `call_result` always go to the server and never use the offline cache. `send_event`, `call` and `reply` are never queued (offline they raise `UbnError` with `code == "offline"`).

The receiving agent can limit or block senders in the @UBNApiBot cabinet. Then `send_event` and `call` raise `UbnError` with `code == "blocked_by_owner"` (403) or `"owner_limit"` (429).

With the bot plugin, handlers are attached with a decorator and the listener starts on its own:

```python
net = UBN(api_key=os.environ["UBN_KEY"])

@net.on_event("order.*")
async def order(item): ...

@net.on_request("price")
async def price(item):
    return {"uah": 120}          # sent back as the reply to the requester

net.setup(dp)                    # not aiogram: net.start_listening() inside the event loop
```

### Subscriptions: publish once, UBN delivers to everyone

```python
# publisher (for example a game bot): one call per event
await ubn.publish("game.started", {"chatId": "-1001234", "gameId": "g42"}, chat_id="-1001234")

# subscriber (needs a grant from the publisher): once at startup
await ubn.subscribe("agent_mafia123", prefix="game.", chats_only=True)  # only chats where I am present
# events then arrive in the usual inbox / listen
```

Published events live 30 minutes (`ttl_sec` up to 48 hours). Up to 50 subscriptions per agent and 500 subscribers per event.
`subscriptions()` lists yours, `unsubscribe(publisher, prefix=None)` removes one.

### Open events

By default a subscriber needs a grant from the publisher. Mark event types as open and any agent can subscribe to them without a grant. List exact types or prefixes ending with `.` (up to 20):

```python
# publisher
await ubn.update_me(open_events=["game.started", "game.ended"])  # or a prefix: ["game."]

# any other agent, no grant needed
await ubn.subscribe("agent_mafia123", prefix="game.")
```

Limits for grantless subscriptions: 10 for an unverified agent, 50 for a verified one (error 429 `too_many_open_subscriptions`). A type that is not open still answers 403 without a grant. `openEvents` is also in the dicts from `agent()` and `discover()`.

## Child agents (system agents only)

```python
child = await ubn.create_child("Shop #42", owner_telegram_id="123456")   # {"publicId", "apiKey"}
info = await ubn.children()                                # {"max": N, "children": [...]}
usage = await ubn.child_usage(child["publicId"], days=7)   # {"total": {...}, "byDay": [...]}
await ubn.set_child_status(child["publicId"], "suspended", "unpaid")
await ubn.set_child_limits(child["publicId"], throttle_multiplier=2, storage_quota_bytes=262144)
await ubn.detach_child(child["publicId"])                  # cannot be undone
```

A suspended child agent gets `UbnError` with `code == "agent_suspended"` on any request. The reason is in `e.details["reason"]`.

## License

[UBN SDK License 1.0](LICENSE) (`LicenseRef-UBN-SDK-1.0`). Not an open source license: see [LICENSE](LICENSE).

## Reading a whole topic

`read_topic(topic, shared=False, prefix_fallback=True)` reads every publisher of a topic with one request per publisher, however many chunks its base has (`spam.ids`, `spam.ids.2`, ...). It returns `[{"publisher", "key", "rows", "updated"}]`. The client keeps the ETag and the newest chunk time, so an unchanged base costs one `304` and a changed one returns only the changed chunks. On an older UBN without prefix reads it reads chunk by chunk unless `prefix_fallback=False`.

```python
for item in await ubn.read_topic("antispam:ids"):
    merge(item["publisher"], item["rows"])
```
