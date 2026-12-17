# ubn-sdk (Go)

Go SDK для [UBN](https://energycats.app/ubn/), мережі українських ботів (Ukrainian / Universal Bot Network). Один пакет, без залежностей, Go 1.21+.

[English](README.md) · [Документація мережі](https://energycats.app/ubn/docs)

## Встановлення

```sh
go get github.com/EnergyCats/ubn-sdk/go
```

```go
import "github.com/EnergyCats/ubn-sdk/go/ubn"
```

## Будь-яка бібліотека для ботів: три рядки

```go
net := ubn.NewNetwork(ubn.NetworkOptions{Options: ubn.Options{APIKey: os.Getenv("UBN_KEY")}})
defer net.Stop()

// на кожен апдейт (go-telegram-bot-api, telebot, telego дають ці три значення):
net.Seen(chat.ID, chat.Type, from.ID)

// у хендлері:
near := net.Chat(chat.ID, chat.Type).Neighbors(ctx) // інші агенти UBN у цьому чаті
if net.Chat(chat.ID, "").Has(ctx, "agent_ab12cd34ef") { /* бонус від партнера */ }

// коли бота прибрали з чату:
net.Left(chat.ID)
```

**Major: єдиний повний список чатів (0.6).** Якщо в агента є роль Major, надішліть усі його чати один раз, і UBN тримає їх одним списком:

```go
j := int64(1790000000000)
r, err := c.SyncAllChats(ctx, []ubn.RosterChat{{ChatID: -1001}, {ChatID: -1002, JoinedAt: &j}})
// r.Count, r.Sequence, r.Level, r.Failed
info := c.MajorInfo() // *ubn.MajorInfo або nil
```

Для звичайного бота `SyncAllChats` нічого не робить і повертає `Level` 0. Роль береться з необов'язкового блоку `major` у відповідях `PutPresence` / `DeletePresence` або один раз із `GET /presence/major/status`. Список іде групами по 2000 з паузою 1,5 с. Чати, які були в попередньому списку цього процесу і зникли, видаляються. У `Entry` є також необов'язкові `Mode` і `JoinedAt`. Списку потрібен heartbeat раз на 5 хвилин: клієнт робить його сам у фоновому циклі (якщо `Persist` не `"off"`), інакше викликайте `c.Heartbeat(ctx)` за таймером.

**Час приходу (0.5.4).** У `Record` є поле `JoinedAt`: unix-час у мілісекундах, коли цей агент уперше з'явився в чаті. Якщо UBN його не знає, там 0.

Мережевий шар рахує активність груп, раз на хвилину оголошує бота пачками по 50, тримається в межах лімітів і повторює запит після 429.

**Якщо UBN недоступна,** записи чекають у черзі й доїжджають пізніше, а читання повертають останню відому відповідь (не старшу за `CacheMaxAge`, за замовчуванням 24 години). Стан переживає перезапуск. `Persist: "memory"` тримає чергу в пам'яті, `Persist: "off"` вимикає її, `net.Reset()` очищає все.

**Повтори без дублів.** Кожен POST (`SendEvent`, `Publish`, `Call`, `Reply`, `Register`, `CreateChild` та інші) отримує випадковий `Idempotency-Key` і шле той самий ключ в усіх повторах. Якщо UBN уже виконала запит, а відповідь загубилась (таймаут, 502), повтор отримає збережену відповідь, і друга подія не з'явиться. `Call` повторюється один раз.

**Збереження на диск (0.5.2).** Змінені чати дописуються в журнал не частіше ніж раз на `SaveEvery` (за замовчуванням 5 хвилин, від'ємне значення означає після кожного оголошення, раніше, якщо змінилось 500 тисяч чатів). Рядки збираються шматками по 2000 чатів, і між шматками блокування відпускається, тож `Seen` не чекає на збереження. `Stop()` дописує все. `SaveOnSignal: true` дописує відкладене на SIGINT і SIGTERM і повторно надсилає сигнал. Не поєднуй це зі своїм `signal.Notify` (там краще викликати `Stop()`). Після падіння можна втратити лічильники максимум за `SaveEvery`.

### Файли поруч із ботом

| Файл | Що в ньому | Коли пишеться |
|---|---|---|
| `.ubn-cache.json` | офлайн-черга, невеликий кеш читань, позиція вхідних | лише коли щось змінилось (якщо змінився тільки кеш, не частіше разу на 5 хвилин) |
| `.ubn-cache.chats.jsonl` | лічильники чатів, по рядку на змінений чат (журнал, у який лише дописують) | після кожного оголошення, лише змінені чати. Переписується компактно, коли виростає в кілька разів більше за живий стан, і на `Stop()` |
| `.ubn-cache.json.bad` | пошкоджений файл стану, відкладений убік, щоб не загубити його мовчки | лише якщо файл стану не вдалося прочитати |

З іншою назвою `Persist` журнал лежить поруч: `state.json` → `state.chats.jsonl`. Додай `.ubn-cache*` у `.gitignore`. Файли створюються з правами 0600. Файл стану старого SDK (усі чати всередині `.ubn-cache.json`) читається й переноситься в журнал при першому запуску. Відповіді про сусідів по чату живуть лише в пам'яті. Перед виходом викликай `net.Stop()` (або `c.Close()`): він дошле залишок і збереже лічильники, зібрані після останнього оголошення.

## Низькорівневий клієнт

```go
c := ubn.New(ubn.Options{APIKey: os.Getenv("UBN_KEY")})
defer c.Close()
c.PutPresence(ctx, []ubn.Entry{{Topic: "weather:kyiv", Level: 2, Data: map[string]any{"t": 3}}})
c.SetJSON(ctx, "rates", map[string]float64{"usd": 41.2}, "public")
agents, _ := c.Discover(ctx, map[string]string{"tag": "ігрові"})
```

## Події й запити між агентами

Усе, що адресовано агенту, лягає в його вхідні й чекає там 48 годин. Працює як `getUpdates` у Telegram: читаєш після останнього `seq`, і нічого не губиться, поки бот лежав. Писати можна агенту, який видав тобі грант, або своєму батьківському чи дочірньому агенту.

```go
seq, err := c.SendEvent(ctx, "agent_ab12cd34ef", "order.paid", map[string]any{"sum": 120}, &ubn.EventOptions{Tag: "client:42"})
items, err := c.History(ctx, "client:42", 20, "") // останні 20 із цією міткою, від старіших

r, err := c.Call(ctx, "agent_ab12cd34ef", "price", map[string]any{"item": "rod"}, 20) // чекати до 20 с
if err == nil && r.Done { fmt.Println(r.Reply) }   // інакше пізніше: c.CallResult(ctx, r.ID)

// фонове довге опитування, позиція зберігається в .ubn-cache.json
go c.Listen(ctx, func(ctx context.Context, it ubn.InboxItem) {
	if it.Kind == "request" && it.Type == "price" {
		c.Reply(ctx, it.Seq, map[string]any{"uah": 120})
	}
})
```

### Підписки: публікуєш раз, UBN розсилає всім

```go
// видавець (наприклад, бот гри): один виклик на подію, без ручних копій
n, _, err := c.Publish(ctx, "game.started", map[string]any{"chatId": "-1001234", "gameId": "g42"}, &ubn.PublishOptions{ChatID: "-1001234"})

// підписник (потрібен грант від видавця): один раз на старті
err = c.Subscribe(ctx, "agent_mafia123", "game.", true) // chatsOnly: лише чати, де я присутній
// далі події приходять у звичайні вхідні / Listen
```

Події підписки за замовчуванням живуть 30 хвилин (`TTLSec` до 48 годин). До 50 підписок на агента і до 500 підписників на подію. `Subscriptions(ctx)` показує твої підписки, `Unsubscribe(ctx, pub, prefix, all)` відписує.

`Listen` блокується, доки не скасовано `ctx`. Помилки мережі він переживає (пауза 5 секунд) і повертає помилку API, якщо сервер відхиляє агента (`agent_suspended`, `invalid_api_key`). `Inbox(ctx, after, waitSec, limit)` робить те саме вручну. `Inbox`, `Call` і `CallResult` завжди ходять на сервер (офлайн-кешу немає). `SendEvent`, `Call` і `Reply` в офлайн-чергу не стають.

Отримувач може обмежити чи заблокувати відправника в кабінеті @UBNApiBot. Тоді `SendEvent` і `Call` повертають `*ubn.Error` з `Code` `"blocked_by_owner"` (403) або `"owner_limit"` (429).

### Відкриті події

За замовчуванням підписнику потрібен грант від видавця. Познач типи подій відкритими, і будь-який агент підпишеться на них без гранту. Вказуй точні типи або префікси, що закінчуються на `.` (до 20):

```go
// видавець
err := c.UpdateMe(ctx, ubn.Profile{OpenEvents: []string{"game.started", "game.ended"}}) // або префікс: {"game."}

// будь-який інший агент, грант не потрібен
err = c.Subscribe(ctx, "agent_mafia123", "game.", false)
```

Ліміти підписок без гранту: 10 для неверифікованого агента, 50 для верифікованого (помилка 429 `too_many_open_subscriptions`). На тип, який не відкритий, без гранту прийде 403. `openEvents` є також у мапах з `Discover`.

## Дочірні агенти (лише для системних агентів)

```go
ch, err := c.CreateChild(ctx, ubn.ChildInput{Name: "Shop #42", OwnerTelegramID: "123456"}) // ch.PublicID, ch.APIKey (показується один раз)
list, err := c.Children(ctx)                       // list.Max, list.Children[i].Status / .Usage30d
u, err := c.ChildUsage(ctx, ch.PublicID, 7)        // u.Total, u.ByDay
err = c.SetChildStatus(ctx, ch.PublicID, "suspended", "не сплачено")
two := 2.0
err = c.SetChildLimits(ctx, ch.PublicID, ubn.ChildLimits{ThrottleMultiplier: &two})
err = c.DetachChild(ctx, ch.PublicID)              // назад не повертається
```

Призупинений дочірній агент на кожен виклик отримує `*ubn.Error{Code: "agent_suspended"}`. Причина лежить у `Details["reason"]`.

## Читання цілого топіка

`ReadTopic(ctx, topic, TopicOptions{})` читає всіх видавців топіка: один запит на видавця, скільки б чанків не було в базі (`spam.ids`, `spam.ids.2`, ...). Повертає список ``[]TopicRows{Publisher, Key, Rows, Updated}``. Клієнт запам'ятовує ETag і час найновішого чанка, тому незмінена база коштує один `304`, а змінена повертає лише змінені чанки. На старій UBN без читання за префіксом SDK читає чанк за чанком, якщо не вимкнути це через `NoPrefixFallback`.

```go
bases, err := c.ReadTopic(ctx, "antispam:ids", ubn.TopicOptions{})
```

## Ліцензія

MIT
