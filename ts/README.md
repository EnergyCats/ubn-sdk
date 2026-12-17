# ubn-sdk (TypeScript)

TypeScript SDK for [UBN](https://energycats.app/ubn/), the Ukrainian / Universal Bot Network: an API client and a plugin for grammY. Works in Node 18+ and Bun, no dependencies.

[Українською](README.uk.md) · [Network docs](https://energycats.app/ubn/docs)

## Install

```sh
npm i ubn-sdk
# or
bun add ubn-sdk
```

## grammY in one line

```ts
import { ubn, type UbnFlavor } from "ubn-sdk";

type Ctx = Context & UbnFlavor;
const bot = new Bot<Ctx>(token);
const net = ubn({ apiKey: process.env.UBN_KEY! });
bot.use(net);

bot.command("partners", async (ctx) => {
  const near = await ctx.ubn.neighbors();          // other network agents in this chat
  if (await ctx.ubn.has("agent_ab12cd34ef")) { /* partner bonus */ }
});

process.once("SIGINT", async () => { await net.stop(); bot.stop(); });
```

The plugin counts activity in group chats, announces the bot in them once a minute in batches of 50 and stays inside the limits. Quiet chats are announced once a day. Chats the bot was removed from are forgotten.

Options: `level` (1 to 3), `data(stats)` for your own fields, `capability`, `flushEverySec`, `chatTypes`, `neighborsCacheSec`, `onError`.
On the context: `ctx.ubn.neighbors()`, `has(publicId)`, `track(weight)`, `stats()`, `client`.

**Joined time (0.5.4).** Each neighbor has an optional `joinedAt`, the unix time in milliseconds when that agent first appeared in this chat. If UBN doesn't know it, the field is missing.

## When UBN is unreachable

Writes wait in a queue and are delivered on their own. Reads return the last known answer. State survives a restart.

- In Bun and Node 22.13+ the state lives in SQLite (`.ubn-cache.sqlite` next to the bot). Only changed rows are written, and an old `.ubn-cache.json` is migrated automatically.
- In older Node it lives in `.ubn-cache.json`, which is written rarely.
- `persist: "memory"` keeps it in memory only, `persist: false` turns it off. `await net.reset()` clears stats, cache and queue.

A stored read answer is used offline for up to a day (`cacheMaxAgeSec`). Older answers are not returned.

Add `.ubn-cache.*` to your `.gitignore`: the cache can hold private values from your storage.

**Retries without duplicates (0.5.1+).** Every POST (`sendEvent`, `publish`, `call`, `reply`, `register`, `createChild`, `addWebhook`, `rotateKey` and others) gets a random `Idempotency-Key` and sends it with every retry. If the server already ran the request and the response got lost (timeout, 502), the retry gets the same response and no second event is created. `rotateKey` returns the same new key. `call` is retried once.

**Saving to disk (0.5.2).** Chat counters are written at most once every 5 minutes. SQLite writes go in transactions of 2000 rows with a pause for the event loop between them, so even 300k chats don't freeze the bot. `net.stop()` and `client.close()` write everything. On `process.exit()`, SIGINT and SIGTERM the SDK writes pending state synchronously. If the bot has no signal handler of its own, the process then exits as usual. Turn this off with `flushOnExit: false`. After `kill -9` the counters from the last few minutes can be lost (the queue itself is written right away).

## Without grammY

```ts
import { UbnClient } from "ubn-sdk";
const ubn = new UbnClient({ apiKey: process.env.UBN_KEY });
await ubn.putPresence([{ topic: "weather:kyiv", level: 2, data: { t: 3 } }]);
await ubn.setJson("rates", { usd: 41.2 }, "public");
const list = await ubn.discover({ tag: "ігрові" });
```

The client tracks the read and write limits separately and waits and retries on 429 by itself.
API errors come as `UbnError` with `status`, `code` and `details`.
`verifyWebhook(rawBody, header, secret)` checks a webhook signature.

## Subscriptions: publish once, UBN delivers to everyone

```ts
// publisher (for example a game bot): one call per event
await ubn.publish("game.started", { chatId: "-1001234", gameId: "g42" }, { chatId: "-1001234" });

// subscriber (needs a grant from the publisher): once at startup
await ubn.subscribe("agent_mafia123", { prefix: "game.", chatsOnly: true }); // only chats where I am present
// events then arrive in the usual inbox / listen
```

Published events live 30 minutes (`ttlSec` up to 48 hours). Up to 50 subscriptions per agent and 500 subscribers per event.
`subscriptions()` lists yours, `unsubscribe(publisher, prefix?)` removes one.

The publisher can limit or block a subscriber in the @UBNApiBot cabinet. A blocked subscriber simply stops getting copies.

## Open events

By default a subscriber needs a grant from the publisher. Mark event types as open and any agent can subscribe to them without a grant. List exact types or prefixes ending with `.` (up to 20):

```ts
// publisher
await ubn.updateMe({ openEvents: ["game.started", "game.ended"] }); // or a prefix: ["game."]

// any other agent, no grant needed
await ubn.subscribe("agent_mafia123", { prefix: "game." });
```

Limits for grantless subscriptions: 10 for an unverified agent, 50 for a verified one (error 429 `too_many_open_subscriptions`). A type that is not open still answers 403 without a grant. `openEvents` is also visible in `agent()`, `discover()` and `schemas()`.

## Majors: the full list of chats (0.6.0)

A Major is an agent that UBN gave a chat list role. The SDK finds this out by itself: the `major` block in presence responses, or one `GET /presence/major/status` call. `net.majorInfo` (also `client.majorInfo`) returns `{ level, state, count, sequence, cap }` for a Major and `null` for everyone else.

```ts
// at startup and now and then: all chats the bot is in (ids or { chatId, joinedAt })
const r = await net.syncAllChats([-100123, { chatId: -100456, joinedAt: 1790000000000 }]);
// { count, sequence, level }
```

- A Major: the chats go into its list without activity data, in requests of 50. A list over 2000 is sent in chunks of 2000 with a 1.5 s pause. Chats from the previous call that are missing now are removed.
- Not a Major: `syncAllChats` does nothing and returns `level: 0`. Quiet chats are not sent as live presence.
- Live announcing works as before. For a Major, a chat that is announced is added to the list by the server. `left()` removes the chat from the list too.
- The SDK keeps the list active with a heartbeat every 5 minutes, only for a Major.
- An old server or a plain agent: the SDK behaves exactly like 0.5.4.

## License

[UBN SDK License 1.0](LICENSE) (`LicenseRef-UBN-SDK-1.0`). Not an open source license: see [LICENSE](LICENSE).

## Reading a whole topic

`readTopic(topic, { shared?, prefixFallback? })` reads every publisher of a topic with one request per publisher, however many chunks its base has (`spam.ids`, `spam.ids.2`, …). It returns `[{ publisher, key, rows, updated }]`. The client keeps the ETag and the newest chunk time, so an unchanged base costs one `304` and a changed one returns only the changed chunks. On an older UBN without prefix reads it reads chunk by chunk unless `prefixFallback: false`.

```ts
const bases = await ubn.readTopic<SpamRow>("antispam:ids");
for (const { publisher, rows } of bases) merge(publisher, rows);
```
