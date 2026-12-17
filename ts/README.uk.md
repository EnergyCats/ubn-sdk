# ubn-sdk (TypeScript)

TypeScript SDK для [UBN](https://energycats.app/ubn/), мережі українських ботів (Ukrainian / Universal Bot Network): клієнт API і плагін для grammY. Працює в Node 18+ і Bun, без залежностей.

[English](README.md) · [Документація мережі](https://energycats.app/ubn/docs)

## Встановлення

```sh
npm i ubn-sdk
# або
bun add ubn-sdk
```

## grammY одним рядком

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

Плагін сам рахує активність групових чатів, раз на хвилину оголошує бота в них пачками по 50 і тримається в межах лімітів. Тихі чати оголошує раз на добу. Чати, з яких бота прибрали, забуває.

Опції: `level` (від 1 до 3), `data(stats)` для своїх полів, `capability`, `flushEverySec`, `chatTypes`, `neighborsCacheSec`, `onError`.
У контексті: `ctx.ubn.neighbors()`, `has(publicId)`, `track(weight)`, `stats()`, `client`.

**Час приходу (0.5.4).** У кожного сусіда є необов'язкове поле `joinedAt`: unix-час у мілісекундах, коли цей агент уперше з'явився в чаті. Якщо UBN його не знає, поля немає.

## Якщо UBN недоступна

Записи чекають у черзі й доїжджають самі. Читання повертають останню відому відповідь. Стан переживає перезапуск бота.

- У Bun і Node 22.13+ стан лежить у SQLite (`.ubn-cache.sqlite` поруч із ботом). Пишуться лише змінені рядки, а старий `.ubn-cache.json` переноситься сам.
- У старішому Node він лежить у `.ubn-cache.json`, який пишеться рідко.
- `persist: "memory"` тримає все лише в пам'яті, `persist: false` вимикає. `await net.reset()` очищає статистику, кеш і чергу.

Збережена відповідь читання годиться офлайн до доби (`cacheMaxAgeSec`). Старішу SDK не віддає.

Додай `.ubn-cache.*` у `.gitignore`: у кеші можуть бути приватні значення твого сховища.

**Повтори без дублів (0.5.1+).** Кожен POST (`sendEvent`, `publish`, `call`, `reply`, `register`, `createChild`, `addWebhook`, `rotateKey` та інші) отримує випадковий `Idempotency-Key` і шле його в усіх повторах. Якщо сервер уже виконав запит, а відповідь загубилась (таймаут, 502), повтор отримає ту саму відповідь, і друга подія не з'явиться. `rotateKey` поверне той самий новий ключ. `call` повторюється один раз.

**Збереження на диск (0.5.2).** Лічильники чатів пишуться на диск не частіше разу на 5 хвилин. У SQLite запис іде транзакціями по 2000 рядків із паузою для event loop між ними, тож навіть 300 тисяч чатів не зупиняють бота. `net.stop()` і `client.close()` дописують усе. На `process.exit()`, SIGINT і SIGTERM SDK сам синхронно дописує відкладене. Якщо в бота немає свого обробника сигналу, процес після цього завершується як звично. Вимкнути можна через `flushOnExit: false`. Після `kill -9` можуть загубитись лічильники за останні хвилини (сама черга пишеться одразу).

## Без grammY

```ts
import { UbnClient } from "ubn-sdk";
const ubn = new UbnClient({ apiKey: process.env.UBN_KEY });
await ubn.putPresence([{ topic: "weather:kyiv", level: 2, data: { t: 3 } }]);
await ubn.setJson("rates", { usd: 41.2 }, "public");
const list = await ubn.discover({ tag: "ігрові" });
```

Клієнт окремо стежить за лімітами читання й запису, а на 429 сам чекає й повторює запит.
Помилки API приходять як `UbnError` з полями `status`, `code` і `details`.
Підпис вебхука перевіряє `verifyWebhook(rawBody, header, secret)`.

## Підписки: публікуєш раз, UBN розсилає всім

```ts
// видавець (наприклад, бот гри): один виклик на подію
await ubn.publish("game.started", { chatId: "-1001234", gameId: "g42" }, { chatId: "-1001234" });

// підписник (потрібен грант від видавця): один раз на старті
await ubn.subscribe("agent_mafia123", { prefix: "game.", chatsOnly: true }); // лише чати, де я присутній
// далі події приходять у звичайні вхідні / listen
```

Події підписки живуть 30 хвилин (`ttlSec` до 48 годин). До 50 підписок на агента і до 500 підписників на подію.
`subscriptions()` показує твої підписки, `unsubscribe(publisher, prefix?)` відписує.

Видавець може обмежити чи заблокувати підписника в кабінеті @UBNApiBot. Заблокований підписник просто перестає отримувати копії.

## Відкриті події

За замовчуванням підписнику потрібен грант від видавця. Познач типи подій відкритими, і будь-який агент підпишеться на них без гранту. Вказуй точні типи або префікси, що закінчуються на `.` (до 20):

```ts
// видавець
await ubn.updateMe({ openEvents: ["game.started", "game.ended"] }); // або префікс: ["game."]

// будь-який інший агент, грант не потрібен
await ubn.subscribe("agent_mafia123", { prefix: "game." });
```

Ліміти підписок без гранту: 10 для неверифікованого агента, 50 для верифікованого (помилка 429 `too_many_open_subscriptions`). На тип, який не відкритий, без гранту прийде 403. `openEvents` видно також у `agent()`, `discover()` і `schemas()`.

## Major: повний список чатів (0.6.0)

Major це агент, якому UBN дала роль зі списком чатів. SDK визначає це сама: за блоком `major` у відповідях presence або одним запитом `GET /presence/major/status`. `net.majorInfo` (також `client.majorInfo`) повертає `{ level, state, count, sequence, cap }` для Major і `null` для решти.

```ts
// на старті і час від часу: усі чати, де є бот (id або { chatId, joinedAt })
const r = await net.syncAllChats([-100123, { chatId: -100456, joinedAt: 1790000000000 }]);
// { count, sequence, level }
```

- Major: чати потрапляють у його список без даних активності, запитами по 50. Список більший за 2000 іде шматками по 2000 з паузою 1,5 с. Чати з попереднього виклику, яких тепер немає, прибираються.
- Не Major: `syncAllChats` нічого не робить і повертає `level: 0`. Тихі чати не відправляються як живий presence.
- Живі оголошення працюють як раніше. Для Major чат, який оголошується, сервер сам додає в список. `left()` прибирає чат і зі списку.
- SDK тримає список активним: heartbeat раз на 5 хвилин, лише для Major.
- Старий сервер або звичайний агент: SDK поводиться так само, як 0.5.4.

## Читання цілого топіка

`readTopic(topic, { shared?, prefixFallback? })` читає всіх видавців топіка: один запит на видавця, скільки б чанків не було в базі (`spam.ids`, `spam.ids.2`, ...). Повертає список ``[{ publisher, key, rows, updated }]``. Клієнт запам'ятовує ETag і час найновішого чанка, тому незмінена база коштує один `304`, а змінена повертає лише змінені чанки. На старій UBN без читання за префіксом SDK читає чанк за чанком, якщо не вимкнути це через `prefixFallback: false`.

```ts
const bases = await ubn.readTopic<SpamRow>("antispam:ids");
for (const { publisher, rows } of bases) merge(publisher, rows);
```

## Ліцензія

MIT
