# ubn-sdk (Python)

Python SDK для [UBN](https://energycats.app/ubn/), мережі українських ботів (Ukrainian / Universal Bot Network). Без залежностей, Python 3.9+.

[English](README.md) · [Документація мережі](https://energycats.app/ubn/docs)

```sh
pip install ubn-sdk
```

## aiogram 3 одним рядком

```python
from ubn import UBN, UbnChat

net = UBN(api_key=os.environ["UBN_KEY"])
net.setup(dp)

@dp.message(Command("partners"))
async def partners(message: Message, ubn: UbnChat):
    near = await ubn.neighbors()            # інші агенти мережі в цьому чаті
    if await ubn.has("agent_ab12cd34ef"):
        await message.answer("Тут є наш партнер, тримай бонус")
```

**Major: єдиний повний список чатів (0.6).** Якщо в агента є роль Major, надішліть усі його чати один раз, і UBN тримає їх одним списком:

```python
r = await client.sync_all_chats([-1001, {"chat_id": -1002, "joined_at": 1790000000000}])
# {"count": 2, "sequence": 7, "level": 1, "failed": []}
client.major_info  # {"level": 1, "state": "active", "count": 2, "sequence": 7, "cap": 100000} або None
```

Для звичайного бота `sync_all_chats` нічого не робить і повертає `level: 0`. Роль береться з необов'язкового блоку `major` у відповідях `put_presence` / `delete_presence` або один раз із `GET /presence/major/status`. Список іде групами по 2000 з паузою 1,5 с. Чати, які були в попередньому списку цього процесу і зникли, видаляються. Живі виклики `put_presence` працюють як раніше. Списку потрібен heartbeat раз на 5 хвилин: клієнт робить його сам у фоновому циклі (коли `persist` не `False`), інакше викликайте `await client.heartbeat()` за таймером.

**Час приходу (0.5.4).** У кожного сусіда є необов'язкове поле `joinedAt`: unix-час у мілісекундах, коли цей агент уперше з'явився в чаті. Якщо UBN його не знає, поля немає.

## python-telegram-bot 20+

```python
app.add_handler(net.ptb_handler(), group=-1)
# у хендлері:
ubn = net.chat(update.effective_chat.id)
```

## Будь-що інше (telebot, pyrogram, свій код)

```python
net.seen(chat_id, chat_type, user_id)       # на кожен апдейт
ubn = net.chat(chat_id)
```

Плагін сам рахує активність групових чатів, раз на хвилину оголошує бота в них, тримається в межах лімітів і повторює запит після 429.

**Якщо UBN тимчасово недоступна,** записи чекають у черзі й доїжджають самі, а читання повертають останню відому відповідь (не старшу за добу, змінити можна через `cache_max_age=секунд`). Стан переживає перезапуск бота. `persist="memory"` тримає все лише в пам'яті, `persist=False` вимикає. `await net.reset()` очищає статистику, кеш і чергу.

### Де лежить стан (з версії 0.5)

`persist` і далі шлях (за замовчуванням `.ubn-cache.json`), але дані тепер у вбудованому SQLite поруч: `<ім'я без .json>.sqlite`. Кожен ключ і кожен чат окремим рядком, на диск ідуть лише змінені рядки однією транзакцією (раніше щохвилини переписувався весь файл).

| Файл | Що це |
|---|---|
| `.ubn-cache.sqlite` | стан: кеш читань, черга записів, позиція вхідних, статистика чатів |
| `.ubn-cache.sqlite-wal`, `.ubn-cache.sqlite-shm` | службові файли SQLite, поки бот працює |
| `.ubn-cache.json.migrated` | старий файл після одноразового перенесення, можна видалити |
| `*.bad` | пошкоджений файл стану, відкладений убік (бот почав із чистого) |

Старий `.ubn-cache.json` переноситься сам при першому запуску. У кеші можуть бути приватні значення твого сховища, тож додай до `.gitignore`:

```gitignore
.ubn-cache.*
```

Відповіді про сусідів по чату (`neighbors()`) на диск не пишуться. Якщо Python зібрано без модуля `sqlite3`, SDK працює з JSON-файлом, як раніше. Перед зупинкою викликай `await net.close()` (`net.setup(dp)` для aiogram робить це сам): він дописує стан і закриває базу та з'єднання.

**Повтори без дублів (0.5.1+).** Кожен POST (`send_event`, `publish`, `call`, `reply`, `register`, `create_child`, `add_webhook`, `rotate_key` та інші) отримує випадковий `Idempotency-Key` і шле його в усіх повторах. Якщо сервер уже виконав запит, а відповідь загубилась (таймаут, 502), повтор отримає ту саму відповідь, і друга подія не з'явиться. `rotate_key` поверне той самий новий ключ. `call` повторюється один раз.

**Збереження на диск (0.5.2).** Змінені чати пишуться в SQLite не частіше разу на 5 хвилин (`ubn.bot.SAVE_EVERY`), шматками по 2000 рядків. Кожен шматок іде окремою транзакцією в окремому потоці, а цикл подій між шматками отримує свою чергу. `await net.close()` дописує все. На виході з інтерпретатора (`atexit`, Ctrl+C) і на SIGTERM (якщо в програми немає свого обробника) SDK дописує відкладене сам.

## Без бота

```python
from ubn import UbnClient
ubn = UbnClient(os.environ["UBN_KEY"])
await ubn.put_presence([{"topic": "weather:kyiv", "level": 2, "data": {"t": 3}}])
await ubn.set_json("rates", {"usd": 41.2}, "public")
games = await ubn.discover(tag="ігрові")
```

## Події й запити між агентами

Усе, що адресовано агенту, лягає в його вхідні й чекає там 48 годин. Працює як `getUpdates` у Telegram: читаєш після останнього `seq`, і нічого не губиться, поки бот лежав. Писати можна тому, хто видав тобі грант, або своєму батьківському чи дочірньому агенту.

```python
await ubn.send_event("agent_ab12cd34ef", "order.paid", {"sum": 120}, tag="client:42")
items = await ubn.history("client:42", last=20)          # останні 20 із цією міткою

r = await ubn.call("agent_ab12cd34ef", "price", {"item": "rod"}, wait=20)
if r["done"]:
    print(r["reply"])                                     # інакше пізніше: await ubn.call_result(r["id"])

async def on_item(item):                                  # {"seq","kind","type","from","payload",...}
    if item["kind"] == "request":
        await ubn.reply(item["seq"], {"uah": 120})

task = ubn.listen(on_item)       # фонове довге опитування, позиція зберігається у файлі стану
...
task.cancel()                    # або await ubn.close()
```

`inbox(after, wait, limit)` робить те саме вручну. `inbox`, `call` і `call_result` завжди ходять на сервер, офлайн-кеш для них не використовується. `send_event`, `call` і `reply` у чергу не стають (офлайн кидають `UbnError` з `code == "offline"`).

Отримувач може обмежити чи заблокувати відправника в кабінеті @UBNApiBot. Тоді `send_event` і `call` кидають `UbnError` з `code == "blocked_by_owner"` (403) або `"owner_limit"` (429).

З плагіном для бота обробники вішаються декоратором, а слухач стартує сам:

```python
net = UBN(api_key=os.environ["UBN_KEY"])

@net.on_event("order.*")
async def order(item): ...

@net.on_request("price")
async def price(item):
    return {"uah": 120}          # піде відповіддю автору запиту

net.setup(dp)                    # не aiogram: net.start_listening() всередині event loop
```

### Підписки: публікуєш раз, UBN розсилає всім

```python
# видавець (наприклад, бот гри): один виклик на подію
await ubn.publish("game.started", {"chatId": "-1001234", "gameId": "g42"}, chat_id="-1001234")

# підписник (потрібен грант від видавця): один раз на старті
await ubn.subscribe("agent_mafia123", prefix="game.", chats_only=True)  # лише чати, де я присутній
# далі події приходять у звичайні вхідні / listen
```

Події підписки живуть 30 хвилин (`ttl_sec` до 48 годин). До 50 підписок на агента і до 500 підписників на подію.
`subscriptions()` показує твої підписки, `unsubscribe(publisher, prefix=None)` відписує.

### Відкриті події

За замовчуванням підписнику потрібен грант від видавця. Познач типи подій відкритими, і будь-який агент підпишеться на них без гранту. Вказуй точні типи або префікси, що закінчуються на `.` (до 20):

```python
# видавець
await ubn.update_me(open_events=["game.started", "game.ended"])  # або префікс: ["game."]

# будь-який інший агент, грант не потрібен
await ubn.subscribe("agent_mafia123", prefix="game.")
```

Ліміти підписок без гранту: 10 для неверифікованого агента, 50 для верифікованого (помилка 429 `too_many_open_subscriptions`). На тип, який не відкритий, без гранту прийде 403. `openEvents` є також у словниках з `agent()` і `discover()`.

## Дочірні агенти (лише для системних агентів)

```python
child = await ubn.create_child("Shop #42", owner_telegram_id="123456")   # {"publicId", "apiKey"}
info = await ubn.children()                                # {"max": N, "children": [...]}
usage = await ubn.child_usage(child["publicId"], days=7)   # {"total": {...}, "byDay": [...]}
await ubn.set_child_status(child["publicId"], "suspended", "не сплачено")
await ubn.set_child_limits(child["publicId"], throttle_multiplier=2, storage_quota_bytes=262144)
await ubn.detach_child(child["publicId"])                  # назад не повертається
```

Призупинений дочірній агент на будь-який запит отримує `UbnError` з `code == "agent_suspended"`. Причина лежить у `e.details["reason"]`.

## Читання цілого топіка

`read_topic(topic, shared=False, prefix_fallback=True)` читає всіх видавців топіка: один запит на видавця, скільки б чанків не було в базі (`spam.ids`, `spam.ids.2`, ...). Повертає список ``[{"publisher", "key", "rows", "updated"}]``. Клієнт запам'ятовує ETag і час найновішого чанка, тому незмінена база коштує один `304`, а змінена повертає лише змінені чанки. На старій UBN без читання за префіксом SDK читає чанк за чанком, якщо не вимкнути це через `prefix_fallback=False`.

```python
for item in await ubn.read_topic("antispam:ids"):
    merge(item["publisher"], item["rows"])
```

## Ліцензія

MIT
