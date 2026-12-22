"""
Цена бирж в масштабе Chainlink — когда самой цены Chainlink нет (v3.3.13).

Зачем. 21.12.2026 в 16:58:50 UTC Polymarket выключил старую открытую ленту цен (RTDS), а новая (PolyBolt) отдаёт цену
Chainlink только с личным ключом Chainlink. Без ключа бот остался без страйков и текущей цены — ⚡ 🏃 🔒 🛡 встали.

Что делаем. На каждую целую секунду берём цену Binance (закрытие свечи 1 с, `kline_1s`) и Coinbase (середина
спроса/предложения) и переводим каждую в масштаб Chainlink: множитель = официальный страйк окна (Gamma, eventMetadata.priceToBeat — это и есть
средняя Chainlink за 60 с до старта) ÷ средняя этой биржи за те же 60 с. Масштаб обновляется с каждым окном 5m, история
при этом пересчитывается целиком, поэтому отрыв от страйка всегда считается в одних единицах.

Насколько точно (официальные страйк и итог Gamma, окна 5m 10–21.12; ошибка — на сколько % расходится отрыв итога от
страйка):
  BTC — смесь Binance + Coinbase: 0.002%, худшая за 538 окон 0.011%; сторона при отрыве ≥0.005% верна во всех 519 окнах.
        Одна Binance — 0.003%. Для сравнения: прежняя формула бота по самому Chainlink ошибалась на 0.005% (среднюю
        считала до самой границы окна, а Polymarket — до «граница − 2.5 с», см. chainlink_feed.TWAP_SHIFT_SEC).
  ETH — 0.003%, SOL — 0.004%, XRP — 0.006%; BNB — 0.005%, DOGE — 0.007%, HYPE — 0.010% (эти три — только Binance).
  Смесь лучше одной биржи у BTC, ETH, SOL, XRP; у BNB, DOGE и HYPE на Coinbase мало сделок — с ней хуже.
Стратегии на этой цене (архив 20.10–12.12, те же правила, цена Binance с той же задержкой; в скобках — на Chainlink):
🏃 BTC 62% выигрышей (62%), ETH 71% (60%); 🏃-2 BTC 66% (63%), ETH 66% (64%); ⚡ BTC 71% (75%), ETH 70% (74%).

Задержка. Свежая точка Chainlink приходила боту с опозданием к рынку ~1.6 с (по посекундной записи BTC 21.12), и правила
подбирались на такой цене. Поэтому точка бирж попадает в историю тоже через EXCH_DELAY_SEC (1.6 с) — стратегии видят ту
же картину в то же время. Время точки — то, которое ей поставил бы Chainlink (биржа + ORACLE_LAG): иначе средняя за 60 с
сдвинулась бы.

Сверка. С каждым новым официальным страйком бот сравнивает: на сколько % изменился страйк от окна к окну у Polymarket и у
нас. Разошлись больше MAX_ERR — по монете не входим, пока следующая сверка не сойдётся. 🔒 и 🛡 на цене бирж входят
только при отрыве не меньше SAFE_GAP: ближе к страйку ошибка цены может поменять сторону.

Запуск. Сразу после старта бот догружает последние ~16 минут посекундных цен Binance (REST) и страйки двух последних окон —
так он знает страйк уже идущего окна и делает первую сверку, а не ждёт 5–10 минут.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import deque
from dataclasses import dataclass, field

import websockets

from config import settings
from src import chainlink_feed, gamma

log = logging.getLogger("exch_feed")

BINANCE_WS = ("wss://stream.binance.com:9443", "wss://data-stream.binance.vision")   # второй — если первый недоступен
BINANCE_REST = ("https://api.binance.com", "https://data-api.binance.vision")
COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
BIN, CB = "Binance", "Coinbase"
COINBASE_ASSETS = ("btc", "eth", "sol", "xrp")
# Насколько метка времени Chainlink позже рынка, с (по официальным страйкам 10–21.12, 3451 окно на монету)
ORACLE_LAG = {"btc": 1.0, "eth": 0.75, "sol": 1.0, "xrp": 0.7, "bnb": 0.7, "doge": 0.5, "hype": 2.25}
# Минимальный отрыв от страйка, %, при котором сторона по этой цене была верна во всех проверенных окнах (≈ 4–5 σ ошибки)
SAFE_GAP = {"btc": 0.01, "eth": 0.01, "sol": 0.015, "xrp": 0.02, "bnb": 0.025, "doge": 0.02, "hype": 0.03}
# Сверка разошлась больше, % — цене по монете не верим (99.9% окон 10–21.12 ошибались меньше: BTC 0.019, HYPE 0.038)
MAX_ERR = {"btc": 0.025, "eth": 0.03, "sol": 0.03, "xrp": 0.04, "bnb": 0.04, "doge": 0.04, "hype": 0.05}
DEFAULT_LAG, DEFAULT_GAP, DEFAULT_ERR = 1.0, 0.03, 0.06
QUOTE_ALIVE_SEC = 3.0        # от Coinbase нет ничего дольше — она «молчит», цену не снимаем
QUOTE_MAX_AGE = 15.0         # цена монеты на Coinbase старше (сделок не было) — не берём
STALL_SEC = 10.0             # поток молчит — переподключаемся
SPAN = 60.0                  # окно средней Polymarket
MIN_SAMPLES = 50             # секунд из 60, без которых масштаб по страйку не считаем
ALIGN_MIN, ALIGN_LOOK = 10, 60   # вторую биржу подключаем по стольким общим секундам (дальше — по страйку)
MAX_BACKOFF_SEC = 10.0       # после обрыва пробуем снова не реже
WINDOW = 300
# Официальный страйк окна появляется в Gamma через 25–110 с после старта — сначала как итог (finalPrice) прошлого окна,
# потом (через 30–240 с) как priceToBeat самого окна: спрашиваем оба, одним запросом по всем монетам
OFFICIAL_FIRST_SEC = 20.0
OFFICIAL_RETRY_SEC = 7.0
OFFICIAL_UNTIL_SEC = 290.0
GAMMA_SLUGS = 20             # слагов в одном запросе
KEEP_SEC = 25 * 60
DISTRUST_SEC = 20 * 60       # нет новых сверок столько — старый отказ снимаем
FIRST_CHECK_SEC = 10 * 60    # после запуска столько ждём первую сверку, прежде чем верить цене без неё
WAIT_CHECK = "жду первую сверку цены бирж со страйком Polymarket"
SAMPLE_PHASE = 0.1           # цену Coinbase на секунду t снимаем в t+0.1 (столько она до нас идёт)
ERRS_KEEP = 36               # 3 часа сверок


def _now() -> float:
    return time.time()


@dataclass
class Src:
    name: str
    connected: bool = False
    last_rx: float = 0.0
    reconnects: int = 0
    last_error: str = ""
    px: dict = field(default_factory=dict)       # монета -> (цена, наше время)


_src: dict[str, Src] = {BIN: Src(BIN), CB: Src(CB)}
_raw: dict[tuple, dict] = {}         # (биржа, монета) -> {секунда t: цена на момент t}
_g: dict[str, dict] = {}             # монета -> {биржа: множитель к масштабу Chainlink}
_shown: dict[str, int] = {}          # монета -> последняя секунда, которую бот уже видел (через EXCH_DELAY_SEC)
_off: dict[tuple, float] = {}        # (монета, старт окна) -> официальный страйк
_off_try: dict[tuple, float] = {}    # (монета, старт) -> когда спросить снова
_off_delay: deque = deque(maxlen=50)   # через сколько секунд после старта страйк появлялся
_avg: dict[tuple, float] = {}        # (биржа, монета, старт) -> её средняя за 60 с до старта (в своих единицах)
_errs: dict[str, deque] = {}         # монета -> [(старт, ошибка %)]
_anchored: dict[str, int] = {}       # монета -> старт окна, по страйку которого взят масштаб
_prev_anchor: dict[str, int] = {}    # монета -> то же до последнего пересчёта (0 — масштаба ещё не было)
_listeners: list = []                # fn(монета, старт, официальный страйк)
_last_sec = {"t": 0, "since": 0.0}


def reset() -> None:
    """Сброс состояния (для тестов)."""
    for k in list(_src):
        _src[k] = Src(k)
    for d in (_raw, _g, _shown, _off, _off_try, _avg, _errs, _anchored, _prev_anchor):
        d.clear()
    _off_delay.clear()
    _last_sec.update(t=0, since=0.0)


def add_official_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def assets() -> list[str]:
    return [a.lower() for a in settings.ASSETS]


def lag(asset: str) -> float:
    return ORACLE_LAG.get(asset, DEFAULT_LAG)


def official(asset: str, start: int) -> float | None:
    """Официальный страйк окна 5m, если уже получен."""
    return _off.get((asset.lower(), int(start)))


def anchored(asset: str) -> bool:
    """Масштаб бирж уже подогнан под официальный страйк — цена в настоящих единицах Chainlink."""
    return _anchored.get(asset.lower(), 0) > 0


def trusted_strike(asset: str, start: int) -> float | None:
    """Официальный страйк, который можно сравнивать с нынешней ценой: её даёт сам Chainlink или биржи в его масштабе."""
    a = asset.lower()
    return official(a, start) if not chainlink_feed.on_exch(a) or anchored(a) else None


def keeps_strike(asset: str, start: int) -> bool:
    """История пересчитана под страйк более позднего окна, а прежний масштаб уже был официальным: страйк окна, начавшегося
    раньше (15m, 4h), и так в единицах Chainlink — не трогаем."""
    a = asset.lower()
    return chainlink_feed.on_exch(a) and _prev_anchor.get(a, 0) > 0 and _anchored.get(a, 0) > int(start)


def delay() -> float:
    return max(0.0, float(getattr(settings, "EXCH_DELAY_SEC", 1.6)))


# ------------------------------------------------------------ потоки ----

def _put(name: str, asset: str, t: int, price: float) -> None:
    """Цена биржи на целую секунду t."""
    d = _raw.setdefault((name, asset), {})
    d[int(t)] = float(price)
    if len(d) > KEEP_SEC + 300:
        for k in sorted(d)[:300]:
            d.pop(k, None)
    if asset not in _shown:
        _shown[asset] = int(t) - 1
        _first_seen(asset)
    if name not in _g.get(asset, {}):
        _align(asset, name)


def on_candle(asset: str, t: int, price: float, rx: float | None = None) -> None:
    """Закрытие секундной свечи Binance: цена на момент t."""
    _src[BIN].last_rx = _now() if rx is None else rx
    if price > 0:
        _put(BIN, asset, t, price)


def on_quote(asset: str, mid: float, rx: float | None = None) -> None:
    """Середина спроса/предложения Coinbase (сама по себе — без привязки к секунде, её снимает sample)."""
    rx = _now() if rx is None else rx
    s = _src[CB]
    s.last_rx = rx
    if mid > 0:
        s.px[asset] = (float(mid), rx)


def parse_binance(raw) -> tuple[str, int, float] | None:
    """{"stream": …, "data": {"e": "kline", "s": "BTCUSDT", "k": {"t": мс открытия, "c": "44754.00", "x": true}}} →
    (монета, секунда закрытия, цена). Незакрытая свеча — None."""
    try:
        d = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
        d = d.get("data") or d
        k = d["k"]
        if d.get("e") != "kline" or not k.get("x"):
            return None
        sym = str(d["s"]).lower()
        return (sym[:-4] if sym.endswith("usdt") else sym), int(k["t"]) // 1000 + 1, float(k["c"])
    except (AttributeError, KeyError, TypeError, ValueError):
        return None


def parse_coinbase(raw) -> tuple[str, float] | None:
    """{"type": "ticker", "product_id": "BTC-USD", "best_bid": …, "best_ask": …} → (монета, середина)."""
    try:
        d = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
        if d.get("type") != "ticker":
            return None
        return str(d["product_id"]).split("-", 1)[0].lower(), (float(d["best_bid"]) + float(d["best_ask"])) / 2
    except (AttributeError, KeyError, TypeError, ValueError):
        return None


async def _watch(ws, s: Src) -> None:
    while True:
        await asyncio.sleep(2)
        if _now() - s.last_rx > STALL_SEC:
            s.last_error = f"молчит {STALL_SEC:g} с"
            await ws.close()
            return


async def _run_ws(name: str, urls: tuple, sub: dict | None, handle, opened=None) -> None:
    s, backoff, n = _src[name], 1.0, 0
    while True:
        started = _now()
        try:
            async with websockets.connect(urls[n % len(urls)], ping_interval=20, ping_timeout=20, open_timeout=10,
                                          close_timeout=2, max_size=2 ** 20) as ws:
                if sub:
                    await ws.send(json.dumps(sub))
                s.connected, s.last_rx, s.last_error = True, _now(), ""
                tasks = [asyncio.create_task(_watch(ws, s))]
                if opened is not None:
                    tasks.append(asyncio.create_task(opened()))
                try:
                    async for raw in ws:
                        handle(raw)
                finally:
                    for task in tasks:
                        task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — обрыв потока не должен ронять бота
            s.last_error = chainlink_feed._err(exc)
            log.debug("%s: %s", name, s.last_error)
        finally:
            s.connected = False
        s.reconnects += 1
        if _now() - started > 60:
            backoff = 1.0
        else:
            n += 1                                   # этот адрес не держится — следующий
        await asyncio.sleep(backoff)
        backoff = min(MAX_BACKOFF_SEC, backoff * 2)


def _handle_binance(raw) -> None:
    got = parse_binance(raw)
    if got:
        on_candle(*got)


def _handle_coinbase(raw) -> None:
    got = parse_coinbase(raw)
    if got:
        on_quote(*got)


async def run_binance() -> None:
    q = "/stream?streams=" + "/".join(f"{a}usdt@kline_1s" for a in assets())
    await _run_ws(BIN, tuple(u + q for u in BINANCE_WS), None, _handle_binance, opened=_fill_hole)


async def run_coinbase() -> None:
    coins = [a for a in assets() if a in COINBASE_ASSETS]
    if not coins:
        return
    await _run_ws(CB, (COINBASE_WS,), {"type": "subscribe", "product_ids": [f"{a.upper()}-USD" for a in coins],
                                       "channels": ["ticker"]}, _handle_coinbase)


# ---------------------------------------------------------- точки ----

def _sources(asset: str) -> tuple:
    return (BIN, CB) if asset in COINBASE_ASSETS else (BIN,)


def _at(asset: str, t: int) -> dict:
    """Цены бирж на секунду t: {биржа: цена}."""
    out = {}
    for name in _sources(asset):
        p = (_raw.get((name, asset)) or {}).get(t)
        if p is not None:
            out[name] = p
    return out


def _align(asset: str, name: str) -> bool:
    """Множитель новой биржи по той, что уже в масштабе: средние за последние общие секунды."""
    g = _g.setdefault(asset, {})
    if not g:
        g[name] = 1.0
        return True
    mine = _raw.get((name, asset)) or {}
    if not mine:
        return False
    last = max(mine)
    for other, k in g.items():
        ref = _raw.get((other, asset)) or {}
        both = [t for t in range(last - ALIGN_LOOK, last + 1) if t in mine and t in ref]
        if len(both) >= ALIGN_MIN:
            g[name] = k * sum(ref[t] for t in both) / sum(mine[t] for t in both)
            return True
    return False


def _combine(asset: str, prices: dict) -> float | None:
    """Средняя по биржам, у которых есть масштаб."""
    g = _g.get(asset) or {}
    xs = [p * g[name] for name, p in prices.items() if name in g]
    return sum(xs) / len(xs) if xs else None


def names_text(asset: str, prices: dict | None = None) -> str:
    """Какие биржи дают цену: «Binance + Coinbase»."""
    g = _g.get(asset) or {}
    return " + ".join(n for n in _sources(asset) if n in g and (prices is None or n in prices)) or BIN


def _first_seen(asset: str) -> None:
    """Монета впервые получила цену бирж: порог отрыва для 🔒/🛡 и «жду первую сверку»."""
    chainlink_feed.set_exch_gap(asset, SAFE_GAP.get(asset, DEFAULT_GAP))
    if not _errs.get(asset):
        chainlink_feed.set_distrust(asset, WAIT_CHECK)


def sample(now: float | None = None) -> int:
    """Раз в секунду: снять цены Coinbase на целую секунду (у Binance время — в самой свече). → сколько монет."""
    now = _now() if now is None else now
    t = int(now - SAMPLE_PHASE)
    if t <= _last_sec["t"]:
        return 0
    _last_sec["t"] = t
    if not _last_sec["since"]:
        _last_sec["since"] = now
    s, n = _src[CB], 0
    if now - s.last_rx > QUOTE_ALIVE_SEC:
        return 0
    for a in assets():
        v = s.px.get(a) if a in COINBASE_ASSETS else None
        if v and now - v[1] <= QUOTE_MAX_AGE:
            _put(CB, a, t, v[0])
            n += 1
    return n


def release(now: float | None = None) -> int:
    """Показать боту секунды, срок которых пришёл (через EXCH_DELAY_SEC после биржи). Нет цены ни одной биржи на секунду
    — точки нет: не выдумываем, цена просто стареет."""
    now = _now() if now is None else now
    d, n = delay(), 0
    for a, last in list(_shown.items()):
        for t in range(last + 1, int(now - d + 1e-6) + 1):
            _shown[a] = t
            px = _at(a, t)
            v = _combine(a, px)
            if v is None:
                continue
            # возраст цены — от срока показа: если цикл бота вставал, старая цена не «свежая»
            chainlink_feed.feed_exch(a, t + lag(a), v, names_text(a, px), t + d)
            n += 1
    return n


def _rebuild(asset: str) -> None:
    """Масштаб изменился — пересчитать историю монеты (только уже показанные секунды)."""
    shown, shift = _shown.get(asset, 0), lag(asset)
    secs = sorted({t for name in _sources(asset) for t in _raw.get((name, asset)) or {} if t <= shown})
    pts, px = [], {}
    for t in secs:
        px = _at(asset, t)
        v = _combine(asset, px)
        if v is not None:
            pts.append((t + shift, v))
    chainlink_feed.replace_exch(asset, pts, names_text(asset, px))


# ---------------------------------------------- официальный страйк ----

def src_avg(name: str, asset: str, start: int) -> float | None:
    """Средняя биржи за ту минуту, по которой Polymarket считает страйк окна (сдвиг — как у Chainlink), в её единицах."""
    d = _raw.get((name, asset)) or {}
    b = start - chainlink_feed.TWAP_SHIFT_SEC - lag(asset)
    a = b - SPAN
    ts = [t for t in range(int(a) - 11, int(b) + 12) if t in d]
    if sum(1 for t in ts if a <= t <= b) < MIN_SAMPLES:
        return None
    return chainlink_feed.twap_points([float(t) for t in ts], [d[t] for t in ts], a, b)


def on_official(asset: str, start: int, strike: float, now: float | None = None) -> float | None:
    """Официальный страйк окна: сверка с нашим изменением за окно и новый масштаб. → ошибка сверки, % (None — рано)."""
    now = _now() if now is None else now
    asset, start, strike = asset.lower(), int(start), float(strike)
    _off[(asset, start)] = strike
    if len(_off) > 2000:
        for k in sorted(_off, key=lambda k: k[1])[:1000]:
            _off.pop(k, None)
            _off_try.pop(k, None)
    g = {}
    for name in _sources(asset):
        v = src_avg(name, asset, start)
        if v:
            _avg[(name, asset, start)] = v
            g[name] = strike / v
    err = _check(asset, start, strike, now)
    if g and start >= _anchored.get(asset, 0):
        _g[asset] = g
        _prev_anchor[asset], _anchored[asset] = _anchored.get(asset, 0), start
        for name in _sources(asset):                 # биржа, у которой нет цен за ту минуту, — по остальным
            if name not in g and _raw.get((name, asset)):
                _align(asset, name)
        _rebuild(asset)
    for k in [k for k in _avg if k[1] == asset and k[2] < start - 4 * WINDOW]:
        _avg.pop(k, None)
    for fn in _listeners:
        try:
            fn(asset, start, strike)
        except Exception as exc:  # noqa: BLE001 — запись не должна мешать цене
            log.warning("Официальный страйк %s: %s", asset, exc)
    return err


def _check(asset: str, start: int, strike: float, now: float) -> float | None:
    prev = start - WINDOW
    k0 = _off.get((asset, prev))
    rr = [_avg[(n, asset, start)] / _avg[(n, asset, prev)] for n in _sources(asset)
          if (n, asset, start) in _avg and (n, asset, prev) in _avg]
    if not k0 or not rr:
        return None
    err = (sum(rr) / len(rr) - strike / k0) * 100
    _errs.setdefault(asset, deque(maxlen=ERRS_KEEP)).append((start, err))
    lim = MAX_ERR.get(asset, DEFAULT_ERR)
    if abs(err) > lim:
        chainlink_feed.set_distrust(asset, f"цена бирж разошлась с Chainlink на {abs(err):.3f}% (допуск {lim:g}%) — "
                                           "жду следующую сверку")
        log.warning("%s: цена бирж разошлась с Chainlink на %.4f%%", asset.upper(), err)
    else:
        chainlink_feed.set_distrust(asset, "")
    return err


def expire_distrust(now: float | None = None) -> None:
    """Сверок давно нет (Gamma не отдаёт страйки): старый отказ и ожидание первой сверки снимаем — на экране останется,
    что сверки нет."""
    now = _now() if now is None else now
    for a in list(_shown):
        dq = _errs.get(a)
        if dq:
            if now - dq[-1][0] > DISTRUST_SEC:
                chainlink_feed.set_distrust(a, "")
        elif _last_sec["since"] and now - _last_sec["since"] > FIRST_CHECK_SEC:
            chainlink_feed.set_distrust(a, "")


def parse_strikes(events, jobs) -> dict[tuple, float]:
    """События Gamma → {(монета, старт окна): официальный страйк}: priceToBeat самого окна или finalPrice прошлого (это
    одно и то же число — на 24 тыс. окон 10–21.12 совпало везде)."""
    want, out = set(jobs), {}
    for ev in events if isinstance(events, list) else []:
        try:
            asset, _ud, _tf, st = str(ev.get("slug") or "").split("-")
            st = int(st)
        except (AttributeError, ValueError):
            continue
        meta = ev.get("eventMetadata") or {}
        for key, start in (("priceToBeat", st), ("finalPrice", st + WINDOW)):
            try:
                v = float(meta.get(key))
            except (TypeError, ValueError):
                continue
            if v > 0 and (asset, start) in want:
                out.setdefault((asset, start), v)
    return out


async def fetch_strikes(jobs: list[tuple[str, int]], client) -> dict[tuple, float]:
    """Официальные страйки окон 5m из Gamma: {(монета, старт): страйк} — только те, что уже опубликованы."""
    slugs = sorted({f"{a}-updown-5m-{int(x)}" for a, s in jobs for x in (s - WINDOW, s)})
    out: dict[tuple, float] = {}
    for i in range(0, len(slugs), GAMMA_SLUGS):
        out.update(parse_strikes(await gamma.events(slugs[i:i + GAMMA_SLUGS], client), jobs))
    return out


def due_official(now: float) -> list[tuple[str, int]]:
    """Какие страйки пора спросить: текущее окно каждой монеты и прошлое, если его страйк не получили (нужен для сверки);
    пока сверок ещё не было — два прошлых."""
    start = int(now // WINDOW * WINDOW)
    into = now - start
    out = []
    for a in assets():
        d = _raw.get((BIN, a)) or _raw.get((CB, a))
        if not d:
            continue
        first = next(iter(d))                            # секунды лежат по возрастанию
        for s in range(start - (1 if _errs.get(a) else 2) * WINDOW, start + 1, WINDOW):
            if (a, s) in _off or _off_try.get((a, s), 0.0) > now or first > s - SPAN - 5:
                continue
            if s == start and not OFFICIAL_FIRST_SEC <= into <= OFFICIAL_UNTIL_SEC:
                continue
            out.append((a, s))
    return sorted(out, key=lambda x: (x[1], x[0]))


async def run_official() -> None:
    import httpx
    async with httpx.AsyncClient(timeout=10) as client:
        while True:
            try:
                now = _now()
                expire_distrust(now)
                jobs = due_official(now)
                for j in jobs:
                    _off_try[j] = now + OFFICIAL_RETRY_SEC
                if jobs:
                    got = await fetch_strikes(jobs, client)
                    for a, st in jobs:                       # по порядку окон: сначала прошлые, потом текущее
                        if (a, st) in got:
                            if st == int(now // WINDOW * WINDOW):
                                _off_delay.append(_now() - st)
                            on_official(a, st, got[(a, st)])
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — Gamma недоступна: масштаб прежний, спросим ещё раз
                log.debug("Официальные страйки: %s", exc)
            await asyncio.sleep(1.0)


# ------------------------------------------------------------- цикл ----

async def run_sampler() -> None:
    while True:
        try:
            now = _now()
            sample(now)
            release(now)
        except Exception as exc:  # noqa: BLE001 — сбой одной секунды не должен останавливать цену
            log.warning("Цена бирж: %s", exc)
        await asyncio.sleep(0.1)


def load_history(asset: str, klines: list, now: float | None = None) -> int:
    """Посекундные свечи Binance (REST) — в историю биржи: свеча, открывшаяся в s, — цена на момент s+1. → сколько секунд.
    Живые секунды не трогаем, дыры между ними заполняем."""
    now = _now() if now is None else now
    pts = {}
    for k in klines:
        try:
            t, c = int(k[0]) // 1000 + 1, float(k[4])
        except (IndexError, TypeError, ValueError):
            continue
        if c > 0 and t <= now - 1:                       # последняя свеча может быть ещё не закрыта
            pts[t] = c
    if not pts:
        return 0
    key = (BIN, asset)
    _raw[key] = dict(sorted({**pts, **(_raw.get(key) or {})}.items()))
    if asset not in _shown:
        _shown[asset] = min(max(pts), int(now - delay()))
        _first_seen(asset)
    if BIN not in _g.get(asset, {}):
        _align(asset, BIN)
    _rebuild(asset)
    if chainlink_feed.active(asset) is None:             # первая точка — чтобы историю стали вести биржи
        t = max((x for x in pts if x <= _shown[asset]), default=None)
        if t is not None:
            chainlink_feed.feed_exch(asset, t + lag(asset), pts[t] * _g[asset][BIN], BIN, t + delay())
    return len(pts)


async def backfill() -> int:
    """Последние ~16 минут посекундных цен Binance по всем монетам. → по скольким монетам получилось."""
    import httpx

    async def one(client, a: str) -> bool:
        for base in (settings.BINANCE_BASE_URL.rstrip("/"),) + BINANCE_REST:
            try:
                r = await client.get(f"{base}/api/v3/klines",
                                     params={"symbol": f"{a.upper()}USDT", "interval": "1s", "limit": 1000})
                r.raise_for_status()
                if load_history(a, r.json()):
                    return True
            except Exception as exc:  # noqa: BLE001 — без догрузки просто подождём живых цен
                log.debug("Догрузка %s с %s: %s", a, base, exc)
        return False
    async with httpx.AsyncClient(timeout=10) as client:
        got = await asyncio.gather(*(one(client, a) for a in assets()))
    log.info("Цена бирж: догружена история по %d монетам из %d", sum(got), len(got))
    return sum(got)


async def _fill_hole() -> None:
    """Поток Binance открылся (снова): секунды, которых не было, пока его не было, — из REST."""
    await asyncio.sleep(3)
    try:
        await backfill()
    except Exception as exc:  # noqa: BLE001
        log.debug("Дыру в ценах Binance не заполнил: %s", exc)


async def run_forever() -> None:
    if chainlink_feed.mode() == chainlink_feed.CL:
        return
    try:
        await backfill()
    except Exception as exc:  # noqa: BLE001
        log.warning("Догрузка цен Binance не вышла: %s", exc)
    await asyncio.gather(run_binance(), run_coinbase(), run_sampler(), run_official())


# ---------------------------------------------------------- экраны ----

def state_text(now: float | None = None) -> str:
    """«Binance ✅, Coinbase ❌ (молчит 10 с)»."""
    now = _now() if now is None else now
    parts = []
    for name, s in _src.items():
        ok = s.connected and now - s.last_rx <= STALL_SEC
        parts.append(name + (" ✅" if ok else " ❌" + (f" ({s.last_error[:80]})" if s.last_error else "")))
    return ", ".join(parts)


def accuracy(asset: str) -> tuple[float, float, int] | None:
    """(обычная ошибка — 68-й процентиль, худшая, число сверок) за последние 3 ч или None."""
    xs = sorted(abs(e) for _s, e in _errs.get(asset) or ())
    if not xs:
        return None
    return xs[min(len(xs) - 1, int(len(xs) * 0.68))], xs[-1], len(xs)


def accuracy_text(coins: list[str], names: bool = True) -> str:
    out = []
    for a in coins:
        v = accuracy(a)
        if v:
            out.append((f"{a.upper()} " if names else "") + f"±{v[0]:.3f}%")
    return ", ".join(out)


def health_text() -> str:
    """Для выгрузки здоровья: «btc exch 0.0018/0.0060/12» по монетам — кто даёт цену, обычная / худшая ошибка / сверок."""
    out = []
    for a in assets():
        v = accuracy(a)
        who = chainlink_feed.active(a) or "-"
        out.append(f"{a} {who}" + (f" {v[0]:.4f}/{v[1]:.4f}/{v[2]}" if v and who == chainlink_feed.EX else ""))
    return "; ".join(out)
