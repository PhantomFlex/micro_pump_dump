# Установка CCXT.Pro (для Codex / нового окружения)

Этот проект использует **CCXT.Pro** — WebSocket-часть библиотеки CCXT для
real-time стримов (trades, order book, liquidations). Раньше Pro был отдельным
проприетарным пакетом, который ставили из приватного git. **Сейчас так делать не
нужно.**

## TL;DR

CCXT.Pro с версии `ccxt` 2.x входит в обычный бесплатный пакет с PyPI.
Отдельный пакет `ccxtpro` и установка `git+https://github.com/kroitor/ccxt.pro.git`
устарели и могут не собираться.

```bash
pip install -r requirements.txt
```

`requirements.txt` содержит:

```
ccxt>=4.0.0
```

Этого достаточно — REST **и** WebSocket (`ccxt.pro`) приходят в одном пакете.

## Проверка установки

```bash
python -c "import ccxt; print('ccxt', ccxt.__version__)"
python -c "import ccxt.pro as ccxtpro; print('ccxt.pro OK, exchanges:', len(ccxtpro.exchanges))"
```

Ожидаемый вывод (версия может отличаться):

```
ccxt 4.5.30
ccxt.pro OK, exchanges: 77
```

Если оба импорта прошли без ошибок — Pro доступен.

## Как бот находит Pro

Логика импорта в `micro_pump_dump_bot.py` (`build_ccxt_pro_exchange`):

1. Сначала пробует современный путь: `import ccxt.pro as ccxtpro` (внутри пакета `ccxt`).
2. Если не вышло — fallback на старый отдельный пакет: `import ccxtpro`.
3. Если ни то, ни другое не доступно — кидает `RuntimeError` с подсказкой про установку.

То есть достаточно, чтобы был доступен **либо** `ccxt.pro`, **либо** `ccxtpro`.
Рекомендуемый и проверенный вариант — `ccxt.pro` из пакета `ccxt`.

## Чего НЕ делать

- ❌ `pip install ccxtpro`
- ❌ `pip install git+https://github.com/kroitor/ccxt.pro.git#subdirectory=python`

Эти варианты тянут устаревший/недоступный исходник и часто падают на сборке.

## Если нужна конкретная биржа

CCXT.Pro поддерживает биржу, если у её класса есть `watch_*` методы
(например `watch_trades`, `watch_order_book`). По умолчанию бот использует
`bybit` (`--exchange bybit`). Проверить поддержку:

```bash
python -c "import ccxt.pro as p; ex = p.bybit(); print('has watch_trades:', ex.has.get('watchTrades'))"
```
