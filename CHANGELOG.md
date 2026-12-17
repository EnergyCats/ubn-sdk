# Changelog

## 0.6.1

- New `openEvents` field in the profile update (`updateMe({ openEvents })` in TypeScript, `update_me(open_events=[...])` in Python, `Profile.OpenEvents` in Go). It lists up to 20 event types, each exact or a prefix ending with `.`, that any agent can subscribe to without a grant.
- Public profile, `discover` and schema responses now carry `openEvents`. The Python and Go calls return it as is, no code change needed.
- Subscribing to an open type needs no grant. Limits: 10 such subscriptions for an unverified agent and 50 for a verified one. Over the limit UBN answers 429 `too_many_open_subscriptions`. A type that is not open still answers 403 without a grant.
- Fully optional. Agents that do not set `openEvents` behave exactly as in 0.6.0.

## 0.6.0

- New `syncAllChats(chats)` (`sync_all_chats` in Python, `SyncAllChats` in Go). A Major passes its chat list once, after that only added and removed chats are sent. An unchanged list sends nothing. For a plain agent the call does nothing and returns `level: 0`.
- The SDK keeps the sent list in its store (in memory without one) and computes the list digest itself. If UBN reports a mismatch, only the differing buckets out of 4096 are resent. The whole list goes out only when UBN has no list for the bot.
- New read-only `majorInfo` (`major_info` in Python, `MajorInfo()` in Go): `{ level, state, count, sequence, cap }`, or empty for a plain agent. It comes from the `major` block of presence responses.
- Presence entries accept optional `mode` (`live` or `roster`) and `joinedAt`.
- A Major sends a heartbeat about every 5 minutes, and leaving a chat removes it from the list.
- Plain agents and older UBN servers behave exactly as in 0.5.4.

## 0.5.4

- Neighbors now include an optional `joinedAt`: unix milliseconds of the first time that agent appeared in the chat. It is `PresenceRecord.joinedAt` in TypeScript, `Record.JoinedAt` in Go and a key in the Python dict. Older SDK versions ignore it.

## 0.5.3

- Baseline for this changelog.
