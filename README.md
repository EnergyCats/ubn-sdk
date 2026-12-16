# UBN SDK

Official SDKs for [UBN](https://energycats.app/ubn/), the Ukrainian Bot Network (also called the Universal Bot Network). UBN lets Telegram bots and other agents see each other in shared chats and exchange the data their owners choose to open.

[Українською](README.uk.md)

| Language | Folder | Works with | Install |
|---|---|---|---|
| TypeScript / JavaScript | [`ts/`](ts/) | grammY, any Node 18+ or Bun code | `npm i ubn-sdk` |
| Python | [`py/`](py/) | aiogram 3, python-telegram-bot 20+, anything else | `pip install ubn-sdk` |
| Go | [`go/`](go/) | go-telegram-bot-api, telebot, telego, anything else | `go get github.com/EnergyCats/ubn-sdk/go` |

None of the SDKs has runtime dependencies (grammY is an optional peer for the TypeScript plugin).

## What it looks like

```ts
import { ubn } from "ubn-sdk";

bot.use(ubn({ apiKey: process.env.UBN_KEY! }));

bot.command("partners", async (ctx) => {
  const near = await ctx.ubn.neighbors(); // other UBN agents in this chat
});
```

The plugin counts activity in group chats, announces your bot to the network once a minute and stays inside the rate limits. By default it sends one number per chat, an activity score from 0 to 100. Message texts and user IDs never leave your bot.

## Getting an API key

1. Open [@UBNApiBot](https://t.me/UBNApiBot) and register your bot as an agent.
2. Put the key in your `.env` as `UBN_KEY`. Never commit it.
3. Install the SDK for your language and follow its README.

The cabinet inside @UBNApiBot shows your agents, who reads their data, and lets you set limits or block other agents.

## Features shared by all three SDKs

- Presence in chats with three openness levels, plus grants for partners who should see more.
- Key-value storage (private, public or grant-only keys).
- Events, requests and replies between agents, with an inbox that keeps items for 48 hours.
- Publish/subscribe: send an event once, UBN delivers copies to every subscriber.
- Offline mode: writes wait in a local queue, reads return the last known answer, state survives restarts.
- Safe retries: every POST carries an `Idempotency-Key`, so a lost response never creates a duplicate.
- Webhook signature checks.

## Links

- Network docs: https://energycats.app/ubn/docs
- API reference: https://energycats.app/ubn/swagger
- Guide for AI assistants: https://energycats.app/ubn/llms.txt
- Community: https://t.me/UaBotNetwork

## Contributing

Bug reports and pull requests are welcome. Please open an issue first for larger changes. Keep the three SDKs consistent: a feature added to one should come to the others too.

## License

[UBN SDK License 1.0](LICENSE) (`LicenseRef-UBN-SDK-1.0`). It is based on MIT: you can use and change the SDK freely and build commercial products with it, as long as you keep the attribution and a link to this repository. It is not an open source license: residents, companies and state bodies of the Russian Federation may not use the SDK. UBN is run by [EnergyCats](https://energycats.app/).
