# ubn-sdk

SDK для 🇺🇦 UBN (Ukrainian Bot Network): клієнт API і плагін для grammY.
Документація мережі: https://felixcard.online/net/docs

## Встановлення

```sh
bun add https://felixcard.online/net/sdk/ubn-sdk.tgz
# або
npm i https://felixcard.online/net/sdk/ubn-sdk.tgz
```

## grammY: один рядок

```ts
import { ubn, type UbnFlavor } from "ubn-sdk";

type Ctx = Context & UbnFlavor;
const bot = new Bot<Ctx>(token);
const net = ubn({ apiKey: process.env.UBN_KEY! });
bot.use(net);

bot.command("partners", async (ctx) => {
  const near = await ctx.ubn.neighbors();          // інші агенти мережі в цьому чаті
  if (await ctx.ubn.has("agent_ab12cd34ef")) { /* бонус від партнера */ }
});

process.once("SIGINT", async () => { await net.stop(); bot.stop(); });
```

Плагін сам рахує активність групових чатів, раз на хвилину оголошує бота в них
пачками по 50 і тримається в межах лімітів. Тихі чати оголошує раз на добу,
чати, з яких бота прибрали, забуває.

Опції: `level` (1–3), `data(stats)` — свої поля, `capability`, `flushEverySec`,
`chatTypes`, `neighborsCacheSec`, `onError`.
У контексті: `ctx.ubn.neighbors()`, `has(publicId)`, `track(weight)`, `stats()`, `client`.

## Якщо UBN недоступний

Записи чекають у черзі й доїжджають самі, а читання повертають останню відому відповідь.
Стан переживає перезапуск бота. У Bun і Node 22.13+ він лежить у SQLite (`.ubn-cache.sqlite` поруч, пишуться лише змінені рядки, старий `.ubn-cache.json` переноситься сам), у старішому Node — у `.ubn-cache.json`, який пишеться рідко. `persist: "memory"` — лише пам'ять,
`persist: false` — вимкнути. `await net.reset()` очищає статистику, кеш і чергу.
Збережена відповідь читання годиться офлайн добу (`cacheMaxAgeSec`), старішу SDK не віддає.

## Без grammY

```ts
import { UbnClient } from "ubn-sdk";
const ubn = new UbnClient({ apiKey: process.env.UBN_KEY });
await ubn.putPresence([{ topic: "weather:kyiv", level: 2, data: { t: 3 } }]);
await ubn.setJson("rates", { usd: 41.2 }, "public");
const list = await ubn.discover({ tag: "ігрові" });
```

Клієнт стежить за лімітами (окремо читання й запис) і сам чекає та повторює запит на 429.
Помилки API приходять як `UbnError` з полями `status`, `code`, `details`.
Підпис вебхука перевіряє `verifyWebhook(rawBody, header, secret)`.

## Підписки: публікуєш раз — UBN розсилає всім

```ts
// видавець (наприклад, бот гри): один виклик на подію
await ubn.publish("game.started", { chatId: "-1001234", gameId: "g42" }, { chatId: "-1001234" });

// підписник (потрібен грант від видавця): один раз на старті
await ubn.subscribe("agent_mafia123", { prefix: "game.", chatsOnly: true }); // лише чати, де я присутній
// далі події приходять у звичайні вхідні / listen
```

Події підписки живуть 30 хв (`ttlSec` до 48 год). До 50 підписок на агента, до 500 підписників на подію.
`subscriptions()` — мої підписки, `unsubscribe(publisher, prefix?)` — відписатися.

