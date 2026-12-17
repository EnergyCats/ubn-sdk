# ubn-sdk (Go)

Go SDK for [UBN](https://energycats.app/ubn/), the Ukrainian / Universal Bot Network. One package, no dependencies, Go 1.21+.

[Українською](README.uk.md) · [Network docs](https://energycats.app/ubn/docs)

## Install

```sh
go get github.com/EnergyCats/ubn-sdk/go
```

```go
import "github.com/EnergyCats/ubn-sdk/go/ubn"
```

## Any bot library: three lines

```go
net := ubn.NewNetwork(ubn.NetworkOptions{Options: ubn.Options{APIKey: os.Getenv("UBN_KEY")}})
defer net.Stop()

// on every update (go-telegram-bot-api, telebot, telego all give you these three values):
net.Seen(chat.ID, chat.Type, from.ID)

// in a handler:
near := net.Chat(chat.ID, chat.Type).Neighbors(ctx) // other UBN agents in this chat
if net.Chat(chat.ID, "").Has(ctx, "agent_ab12cd34ef") { /* partner bonus */ }

// when the bot is removed from a chat:
net.Left(chat.ID)
```

**Major: one full chat list (0.6).** If your agent has the Major role, send all its chats once and UBN keeps them as one list:

```go
j := int64(1790000000000)
r, err := c.SyncAllChats(ctx, []ubn.RosterChat{{ChatID: -1001}, {ChatID: -1002, JoinedAt: &j}})
// r.Count, r.Sequence, r.Level, r.Failed
info := c.MajorInfo() // *ubn.MajorInfo or nil
```

For a normal bot `SyncAllChats` does nothing and returns `Level` 0. The role is read from the optional `major` block of `PutPresence` / `DeletePresence` answers, or once from `GET /presence/major/status`. Lists are sent in groups of 2000 with a 1.5 s pause. Chats that were in your previous list from this process and are missing now are deleted. `Entry` also has optional `Mode` and `JoinedAt`. The list needs a heartbeat every 5 minutes: the client does it itself in its background loop (unless `Persist` is `"off"`); otherwise call `c.Heartbeat(ctx)` on a timer.

**Joined time (0.5.4).** `Record` has a `JoinedAt` field, the unix time in milliseconds when that agent first appeared in this chat. It is 0 if UBN doesn't know it.

The network layer counts group activity, announces the bot once a minute in batches of 50,
stays inside the rate limits and retries after 429.

**If UBN is unreachable,** writes wait in a queue and are delivered later, and reads return the last
known answer (not older than `CacheMaxAge`, 24 h by default). State survives restarts.
`Persist: "memory"` keeps the queue in memory, `Persist: "off"` disables it, `net.Reset()` clears everything.

**Retries without duplicates.** Every POST (`SendEvent`, `Publish`, `Call`, `Reply`, `Register`, `CreateChild`…)
gets a random `Idempotency-Key` and sends the same key in all its retries. If UBN already ran the request but the answer was lost
(timeout, 502), the retry gets the stored answer instead of making a second event. `Call` is retried once.

**Saving to disk (0.5.2).** Changed chats are appended to the journal at most every `SaveEvery` (default 5 min,
negative means after every flush, earlier if 500k chats changed). Lines are built in chunks of 2000 chats and the lock
is released between chunks, so `Seen` is not blocked by a save. `Stop()` writes everything. `SaveOnSignal: true`
writes pending state on SIGINT/SIGTERM and re-raises the signal. Don't combine it with your own `signal.Notify`
(call `Stop()` there instead). A crash can lose up to `SaveEvery` of counters.

### Files next to your bot

| File | What it holds | When it is written |
|---|---|---|
| `.ubn-cache.json` | offline queue, small read cache, inbox position | only when it changed (a cache-only change: at most once per 5 minutes) |
| `.ubn-cache.chats.jsonl` | chat counters, one line per changed chat (append-only journal) | after each announce: only the chats that changed. Rewritten compactly when it grows several times past the live state and on `Stop()` |
| `.ubn-cache.json.bad` | a damaged state file, set aside instead of being silently dropped | only if the state file could not be parsed |

With another `Persist` name the journal sits next to it: `state.json` → `state.chats.jsonl`.
Add `.ubn-cache*` to `.gitignore`. Files are created with mode 0600. A state file written by an older
SDK (all chats inside `.ubn-cache.json`) is read and moved to the journal on the first start.
Answers about chat neighbours are kept in memory only. Call `net.Stop()` (or `c.Close()`) before exit:
it delivers what is left and saves the counters collected since the last announce.

## Low-level client

```go
c := ubn.New(ubn.Options{APIKey: os.Getenv("UBN_KEY")})
defer c.Close()
c.PutPresence(ctx, []ubn.Entry{{Topic: "weather:kyiv", Level: 2, Data: map[string]any{"t": 3}}})
c.SetJSON(ctx, "rates", map[string]float64{"usd": 41.2}, "public")
agents, _ := c.Discover(ctx, map[string]string{"tag": "ігрові"})
```

## Events and requests between agents

Everything addressed to an agent lands in its inbox and waits there for 48 hours. It works like
Telegram `getUpdates`: you read what comes after the last `seq`, nothing is lost while the bot is down.
You may write to an agent that gave you a grant, or to your own parent/child agent.

```go
seq, err := c.SendEvent(ctx, "agent_ab12cd34ef", "order.paid", map[string]any{"sum": 120}, &ubn.EventOptions{Tag: "client:42"})
items, err := c.History(ctx, "client:42", 20, "") // last 20 with this tag, oldest first

r, err := c.Call(ctx, "agent_ab12cd34ef", "price", map[string]any{"item": "rod"}, 20) // wait up to 20 s
if err == nil && r.Done { fmt.Println(r.Reply) }   // otherwise later: c.CallResult(ctx, r.ID)

// background long polling, the position is kept in .ubn-cache.json
go c.Listen(ctx, func(ctx context.Context, it ubn.InboxItem) {
	if it.Kind == "request" && it.Type == "price" {
		c.Reply(ctx, it.Seq, map[string]any{"uah": 120})
	}
})
```

### Subscriptions: publish once, UBN delivers to everyone

```go
// publisher (e.g. a game bot): one call per event, no copies by hand
n, _, err := c.Publish(ctx, "game.started", map[string]any{"chatId": "-1001234", "gameId": "g42"}, &ubn.PublishOptions{ChatID: "-1001234"})

// subscriber (needs a grant from the publisher): once at start
err = c.Subscribe(ctx, "agent_mafia123", "game.", true) // chatsOnly: only chats where I am present
// the events then arrive in the usual inbox / Listen
```

Published events live 30 minutes by default (`TTLSec` up to 48 h). Up to 50 subscriptions per agent,
up to 500 subscribers per event. `Subscriptions(ctx)` lists mine, `Unsubscribe(ctx, pub, prefix, all)` removes.

`Listen` blocks until `ctx` is cancelled. It survives network errors (5 s pause) and returns the API
error if the server rejects the agent (`agent_suspended`, `invalid_api_key`).
`Inbox(ctx, after, waitSec, limit)` is the same thing by hand. `Inbox`, `Call` and `CallResult` always
go to the server (no offline cache). `SendEvent`, `Call` and `Reply` are never queued offline.

### Open events

By default a subscriber needs a grant from the publisher. Mark event types as open and any agent can subscribe to them without a grant. List exact types or prefixes ending with `.` (up to 20):

```go
// publisher
err := c.UpdateMe(ctx, ubn.Profile{OpenEvents: []string{"game.started", "game.ended"}}) // or a prefix: {"game."}

// any other agent, no grant needed
err = c.Subscribe(ctx, "agent_mafia123", "game.", false)
```

Limits for grantless subscriptions: 10 for an unverified agent, 50 for a verified one (error 429 `too_many_open_subscriptions`). A type that is not open still answers 403 without a grant. `openEvents` is also in the maps from `Discover`.

## Child agents (system agents only)

```go
ch, err := c.CreateChild(ctx, ubn.ChildInput{Name: "Shop #42", OwnerTelegramID: "123456"}) // ch.PublicID, ch.APIKey (shown once)
list, err := c.Children(ctx)                       // list.Max, list.Children[i].Status / .Usage30d
u, err := c.ChildUsage(ctx, ch.PublicID, 7)        // u.Total, u.ByDay
err = c.SetChildStatus(ctx, ch.PublicID, "suspended", "unpaid")
two := 2.0
err = c.SetChildLimits(ctx, ch.PublicID, ubn.ChildLimits{ThrottleMultiplier: &two})
err = c.DetachChild(ctx, ch.PublicID)              // cannot be undone
```

A suspended child gets `*ubn.Error{Code: "agent_suspended"}` on every call. The reason is in `Details["reason"]`.

The receiving agent can limit or block senders in the @UBNApiBot cabinet. Then `SendEvent` and `Call` return `*ubn.Error` with `Code` `"blocked_by_owner"` (403) or `"owner_limit"` (429).

## License

[UBN SDK License 1.0](LICENSE) (`LicenseRef-UBN-SDK-1.0`). Not an open source license: see [LICENSE](LICENSE).

## Reading a whole topic

`ReadTopic(ctx, topic, TopicOptions{})` reads every publisher of a topic with one request per publisher, however many chunks its base has (`spam.ids`, `spam.ids.2`, ...). It returns `[]TopicRows{Publisher, Key, Rows, Updated}`. The client keeps the ETag and the newest chunk time, so an unchanged base costs one `304` and a changed one returns only the changed chunks. On an older UBN without prefix reads it reads chunk by chunk unless `NoPrefixFallback` is set.

```go
bases, err := c.ReadTopic(ctx, "antispam:ids", ubn.TopicOptions{})
```
