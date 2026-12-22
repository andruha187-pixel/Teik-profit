"""
Цена Chainlink — та, по которой Polymarket закрывает Up/Down-рынки.

Зачем боту. Исход окна 5m — «Up», если цена Chainlink в конце не ниже, чем в
начале (страйк). Боты берут отсюда страйк, текущую цену (насколько она ушла от
страйка — главное условие входа) и цену на конце окна (ранний исход, если стакан
в последние секунды его не показал). Официальный исход приходит позже из Gamma
API. Файл общий у бота стратегий и бота позднего входа.

Источники (v3.3.13):
1. PolyBolt — поток цен Polymarket: wss://ws-live-v2.polymarket.com/ws, канал price.crypto. С 30.11.2026 00:00 UTC в
   фильтре подписки обязателен provider (без него — ошибка provider_required, 4011), а цену Chainlink отдают только с
   личным ключом Chainlink — поле chainlink_api_key в первом кадре auth (без него — chainlink_key_required, 4010; ключ
   без доступа к монете — chainlink_not_entitled, 4012). Ключ — переменная CHAINLINK_API_KEY (в приложении Chainlink,
   раздел Data Streams, это поле «Username»). Плюс, как и раньше, ключи CLOB (POLY_API_KEY/… или из приватного ключа).
2. Биржи (src/exch_feed.py) — Binance и Coinbase в масштабе Chainlink, без ключей: когда ключа Chainlink нет или
   PolyBolt молчит. Масштаб и точность — по официальным страйкам Polymarket (Gamma, priceToBeat) каждые 5 минут.
3. Старый RTDS (wss://ws-live-data.polymarket.com) Polymarket выключил 21.12.2026 в 16:58:50 UTC: на подписку отвечает
   «Price topics moved to PolyBolt». По умолчанию бот к нему больше не ходит (CHAINLINK_USE_RTDS=false).
Историю по монете в каждый момент ведёт один источник (Chainlink, если он свежий, иначе биржи): цены разных
источников не смешиваются, при смене история переписывается целиком, а запомненные страйки забываются.
"""
from __future__ import annotations
import asyncio
import bisect
import json
import logging
import random
import time
from collections import deque
from dataclasses import dataclass, field

import websockets

from config import settings

log = logging.getLogger("chainlink_feed")

HISTORY_SEC = 20 * 60          # сколько истории держим по монете
STRIKE_TOLERANCE_SEC = 5.0     # страйк: точка не дальше 5 с от начала окна
RTDS_TOPIC = "crypto_prices_chainlink"
RTDS_PING_SEC = 5              # старый RTDS требует текстовый PING каждые ~5 с
RTDS_STALL_SEC = 15            # 04.10 старый поток молчал по 30–100 минут, не закрывая сокет
POLYBOLT_PING_SEC = 20
POLYBOLT_STALL_SEC = 30
AUTH_TIMEOUT_SEC = 10
AUTH_FAIL_RETRY_SEC = 600      # ключи не подошли — не долбим сервер, пробуем раз в 10 мин
MAX_BACKOFF_SEC = 60
MAX_BACKOFF_DEAD_SEC = 300     # старый RTDS после отключения — раз в 5 мин
CL, EX = "chainlink", "exch"   # кто сейчас ведёт историю монеты: Chainlink или биржи (src/exch_feed.py)
CL_SILENT_SEC = 10.0           # Chainlink молчит дольше — историю ведут биржи
CL_READY_SEC = 100.0           # возврат на Chainlink — когда его точки идут без дыр хотя бы столько (снапшот PolyBolt —
                               # 2 минуты, поэтому при подключении — сразу)


def _now() -> float:
    return time.time()


@dataclass
class Transport:
    name: str
    connected: bool = False
    last_data: float = 0.0
    reconnects: int = 0
    last_error: str = ""
    disabled: str = ""            # почему не запускается (нет ключей, выключен)
    symbols: set = field(default_factory=set)
    points: int = 0               # сколько точек цены получено всего


_hist_ts: dict[str, list[float]] = {}
_hist_val: dict[str, list[float]] = {}
_last_rx: dict[str, float] = {}      # монета -> наше время последней точки
_source: dict[str, str] = {}         # монета -> поставщик цены (chainlink, …)
_strikes: dict[str, float] = {}      # слаг рынка -> страйк Chainlink
_transports: dict[str, Transport] = {"polybolt": Transport("polybolt"), "rtds": Transport("rtds")}
_active: dict[str, str] = {}         # монета -> CL | EX: кто ведёт историю
_buf: dict[tuple, deque] = {}        # (CL | EX, монета) -> его точки (время, цена) — чтобы переключиться без дыры
_buf_rx: dict[tuple, float] = {}     # (CL | EX, монета) -> наше время последней точки
_ex_name: dict[str, str] = {}        # монета -> какие биржи дают цену («Binance + Coinbase»)
_distrust: dict[str, str] = {}       # монета -> почему ценам бирж сейчас не верим ("" — верим)
_ex_gap: dict[str, float] = {}       # монета -> минимальный отрыв от страйка, %, который цена бирж различает надёжно
_rebuild_listeners: list = []        # fn(монета): история переписана (другой источник или масштаб) — забыть страйки
# Кому ещё отдавать точки цены: fn(монета, время оракула с, цена, наше время с).
# Сейчас слушателей нет — крючок оставлен для исследований.
_listeners: list = []


def add_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def remove_listener(fn) -> None:
    if fn in _listeners:
        _listeners.remove(fn)


def reset() -> None:
    """Сброс состояния (для тестов)."""
    _hist_ts.clear()
    _hist_val.clear()
    _last_rx.clear()
    _source.clear()
    _strikes.clear()
    for d in (_active, _buf, _buf_rx, _ex_name, _distrust, _ex_gap):
        d.clear()
    for k in list(_transports):
        _transports[k] = Transport(k)


# --- разбор сообщений ---

def asset_from_symbol(symbol) -> str | None:
    """"btc/usd", "btcusd", "BTCUSD", "btc-usd", "btcusdt" -> "btc"."""
    s = str(symbol or "").lower().strip()
    if not s:
        return None
    for sep in ("/", "-", "_"):
        if sep in s:
            return s.split(sep, 1)[0] or None
    for suffix in ("usdt", "usd"):
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    return s


def _to_sec(ts) -> float | None:
    try:
        v = float(ts)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    return v / 1000.0 if v > 1e11 else v


# PolyBolt отдаёт цену Chainlink Data Streams целым числом с 18 знаками
# (84019.04 приходит как 8.4019e22). 12.10 бот смешивал такие точки с
# обычными из старого RTDS: страйк и цена оказывались в разных единицах,
# расстояние до страйка — «бесконечным», фильтр по ATR не работал, и бот
# входил почти в каждый рынок, где одна из сторон стоила 0.90–0.94.
SCALED_ABOVE = 1e15          # ни одна наша монета не стоит дороже $1e15
SCALE = 1e18


def normalize_price(v: float) -> float:
    return v / SCALE if v > SCALED_ABOVE else v


def _to_price(p: dict):
    # value — обычные единицы; full_accuracy_value — запасной (может быть ×10^18)
    for key in ("value", "price", "full_accuracy_value", "fullAccuracyValue"):
        if p.get(key) is not None:
            try:
                v = float(p[key])
            except (TypeError, ValueError):
                continue
            if v > 0:
                return normalize_price(v)
    return None


def _point(p, symbol_default=None, source_default=None):
    """(монета, время с, цена, поставщик) из словаря точки или None."""
    if not isinstance(p, dict):
        return None
    asset = asset_from_symbol(p.get("symbol") or p.get("feed") or symbol_default)
    ts = _to_sec(p.get("timestamp") or p.get("ts") or p.get("t"))
    val = _to_price(p)
    if not asset or ts is None or val is None:
        return None
    src = str(p.get("source") or p.get("provider") or source_default or "").lower() or None
    return asset, ts, val, src


def _points_from_payload(payload, symbol_default=None, source_default=None) -> list:
    out = []
    if isinstance(payload, list):
        for p in payload:
            out += _points_from_payload(p, symbol_default, source_default)
        return out
    if not isinstance(payload, dict):
        return out
    sym = payload.get("symbol") or symbol_default
    src = payload.get("source") or payload.get("provider") or source_default
    for key in ("data", "points", "history", "prices"):
        if isinstance(payload.get(key), list):
            for p in payload[key]:
                pt = _point(p, sym, src)
                if pt:
                    out.append(pt)
            return out
    pt = _point(payload, sym, src)
    if pt:
        out.append(pt)
    return out


def parse_rtds(msg) -> list:
    """Старый RTDS: {"topic": "crypto_prices_chainlink", "type": "update",
    "payload": {"symbol": "btc/usd", "timestamp": ms, "value": float}};
    снапшот при подписке — payload с "data": [{timestamp, value}, …]."""
    if isinstance(msg, list):
        out = []
        for m in msg:
            out += parse_rtds(m)
        return out
    if not isinstance(msg, dict):
        return []
    topic = msg.get("topic")
    if topic and topic != RTDS_TOPIC:
        return []
    if "payload" in msg:
        return _points_from_payload(msg["payload"], source_default="chainlink")
    if "symbol" in msg:
        return _points_from_payload(msg, source_default="chainlink")
    return []


def parse_polybolt(msg) -> list:
    """PolyBolt: конверт {"v":1,"channel":"price.crypto","seq","ts","snapshot"?,
    "payload":{"symbol":"btcusd","value":…,"full_accuracy_value":"…","timestamp":ms,
    "source":"chainlink"}}; снапшот может прийти списком точек. TWAP и прочие
    каналы пропускаем."""
    if isinstance(msg, list):
        out = []
        for m in msg:
            out += parse_polybolt(m)
        return out
    if not isinstance(msg, dict) or "payload" not in msg:
        return []
    ch = str(msg.get("channel") or msg.get("topic") or "")
    if ch and ("twap" in ch or "crypto" not in ch):
        return []
    sym = msg.get("symbol")
    flt = msg.get("filter")
    if not sym and isinstance(flt, dict):
        sym = flt.get("symbol")
    return _points_from_payload(msg["payload"], sym)


def add_point(asset: str, ts_sec: float, value: float, source: str | None = None, rx: float | None = None) -> None:
    asset = asset.lower()
    tss = _hist_ts.setdefault(asset, [])
    vals = _hist_val.setdefault(asset, [])
    if not tss or ts_sec > tss[-1]:
        tss.append(ts_sec)
        vals.append(value)
    else:
        i = bisect.bisect_left(tss, ts_sec)
        if i < len(tss) and tss[i] == ts_sec:
            vals[i] = value
        else:
            tss.insert(i, ts_sec)
            vals.insert(i, value)
    _last_rx[asset] = _now() if rx is None else rx
    if source:
        _source[asset] = source
    cutoff = tss[-1] - HISTORY_SEC
    drop = bisect.bisect_left(tss, cutoff)
    if drop > 0:
        del tss[:drop]
        del vals[:drop]


# --- кто ведёт историю: Chainlink или биржи (v3.3.13) ---

def add_rebuild_listener(fn) -> None:
    if fn not in _rebuild_listeners:
        _rebuild_listeners.append(fn)


def mode() -> str:
    """auto — Chainlink, если есть, иначе биржи; chainlink / exch — только этот источник."""
    m = str(getattr(settings, "PRICE_SOURCE", "auto") or "auto").strip().lower()
    return m if m in (CL, EX) else "auto"


def active(asset: str) -> str | None:
    """Кто сейчас ведёт цену монеты: "chainlink", "exch" или None (цены ещё не было)."""
    return _active.get(asset.lower())


def on_exch(asset: str) -> bool:
    return _active.get(asset.lower()) == EX


def _span(points: deque) -> float:
    """Сколько секунд до последней точки история идёт без дыр длиннее TWAP_MAX_GAP_SEC."""
    if not points:
        return 0.0
    prev = last = points[-1][0]
    for t, _v in reversed(points):
        if prev - t > TWAP_MAX_GAP_SEC:
            break
        prev = t
    return last - prev


def _rebuild(asset: str, who: str) -> None:
    """Переписать историю монеты точками источника who и сказать всем, что запомненные страйки больше не годятся."""
    pts = _buf.get((who, asset)) or ()
    _hist_ts[asset] = [t for t, _v in pts]
    _hist_val[asset] = [v for _t, v in pts]
    _last_rx[asset] = _buf_rx.get((who, asset), 0.0)
    _source[asset] = CL if who == CL else (_ex_name.get(asset) or EX)
    for slug in [k for k in _strikes if k.startswith(asset + "-")]:
        _strikes.pop(slug, None)
    for fn in _rebuild_listeners:
        try:
            fn(asset)
        except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
            log.warning("Пересчёт страйков %s: %s", asset, exc)


def _switch(asset: str, who: str) -> None:
    was = _active.get(asset)
    _active[asset] = who
    _rebuild(asset, who)
    if was is not None and was != who:
        log.warning("Цена %s: %s → %s", asset.upper(), was, who)


def _feed(who: str, asset: str, ts: float, val: float, rx: float) -> None:
    """Точка источника who: в его буфер и, если историю монеты ведёт он, — в историю."""
    asset = asset.lower()
    key = (who, asset)
    buf = _buf.setdefault(key, deque(maxlen=HISTORY_SEC + 120))
    if buf and ts <= buf[-1][0]:                     # снапшот поверх живых точек, повтор — вставляем по времени
        have = dict(buf)
        have[ts] = val
        buf.clear()
        buf.extend(sorted(have.items()))
    else:
        buf.append((ts, val))
    _buf_rx[key] = rx
    m = mode()
    if m != "auto" and m != who:
        return
    cur = _active.get(asset)
    if cur == who:
        add_point(asset, ts, val, CL if who == CL else (_ex_name.get(asset) or EX), rx)
    elif cur is None or m == who:
        _switch(asset, who)
    elif who == EX:                                  # ведёт Chainlink — биржи только если он замолчал
        if rx - _buf_rx.get((CL, asset), 0.0) > CL_SILENT_SEC:
            _switch(asset, EX)
    elif _span(buf) >= CL_READY_SEC:                 # ведут биржи, Chainlink вернулся и накопил историю
        _switch(asset, CL)


def feed_exch(asset: str, ts: float, val: float, name: str, rx: float) -> None:
    """Точка цены бирж (уже в масштабе Chainlink) — от src/exch_feed.py."""
    _ex_name[asset.lower()] = name
    _feed(EX, asset, ts, val, rx)


def replace_exch(asset: str, points: list, name: str) -> None:
    """Биржи пересчитали масштаб: их история целиком — новая."""
    asset = asset.lower()
    _ex_name[asset] = name
    _buf[(EX, asset)] = deque(points, maxlen=HISTORY_SEC + 120)
    if _active.get(asset) == EX:
        _rebuild(asset, EX)


def set_distrust(asset: str, why: str) -> None:
    _distrust[asset.lower()] = why or ""


def distrust(asset: str) -> str:
    """Почему по цене монеты сейчас нельзя входить ("" — можно). Только когда её дают биржи."""
    a = asset.lower()
    return _distrust.get(a, "") if _active.get(a) == EX else ""


def set_exch_gap(asset: str, pct: float) -> None:
    _ex_gap[asset.lower()] = float(pct)


def min_gap(asset: str) -> float:
    """Минимальный отрыв прогноза от страйка (%), при котором сторона по цене бирж надёжна. Chainlink — 0."""
    a = asset.lower()
    return _ex_gap.get(a, 0.03) if _active.get(a) == EX else 0.0


def _store(points, transport: Transport) -> int:
    rx = _now()
    n = 0
    for asset, ts, val, src in points:
        if transport.name == "polybolt" and src and src != CL:
            continue                                 # сервер подставил другого поставщика — не выдаём за Chainlink
        _feed(CL, asset, ts, val, rx)
        transport.symbols.add(asset)
        n += 1
        for fn in _listeners:
            try:
                fn(asset, ts, val, rx)
            except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
                log.debug("Слушатель Chainlink упал: %s", exc)
    if n:
        transport.last_data = rx
        transport.points += n
    return n


# --- чтение ---

def latest(asset: str, now: float | None = None) -> tuple[float | None, float | None]:
    """(последняя цена, сколько секунд назад она пришла) или (None, None)."""
    a = asset.lower()
    vals = _hist_val.get(a)
    if not vals:
        return None, None
    now = _now() if now is None else now
    return vals[-1], max(0.0, now - _last_rx.get(a, 0.0))


def price_at(asset: str, ts_sec: float, tolerance_sec: float = STRIKE_TOLERANCE_SEC) -> float | None:
    """Цена на момент ts_sec: первая точка не раньше ts_sec (не дальше
    tolerance), иначе последняя точка чуть раньше (тоже в пределах). Нет —
    None: не гадаем."""
    a = asset.lower()
    tss = _hist_ts.get(a)
    if not tss:
        return None
    vals = _hist_val[a]
    i = bisect.bisect_left(tss, ts_sec)
    if i < len(tss) and tss[i] - ts_sec <= tolerance_sec:
        return vals[i]
    if i > 0 and ts_sec - tss[i - 1] <= tolerance_sec:
        return vals[i - 1]
    return None


def price_after(asset: str, ts_sec: float, tolerance_sec: float = STRIKE_TOLERANCE_SEC) -> float | None:
    """Первая точка не раньше ts_sec (не дальше tolerance). В отличие от
    price_at не берёт точку ДО ts_sec: цена на конце окна известна только
    когда пришла точка после его конца (иначе это ещё не цена закрытия)."""
    a = asset.lower()
    tss = _hist_ts.get(a)
    if not tss:
        return None
    i = bisect.bisect_left(tss, ts_sec)
    if i < len(tss) and tss[i] - ts_sec <= tolerance_sec:
        return _hist_val[a][i]
    return None


def strike_for(slug: str, asset: str, start_ts: float) -> float | None:
    """Страйк рынка по Chainlink: цена на момент начала окна. Найденный
    запоминаем — дальше рынок его не меняет."""
    v = _strikes.get(slug)
    if v is not None:
        return v
    v = price_at(asset, start_ts)
    if v is not None:
        if len(_strikes) > 2000:
            _strikes.clear()
        _strikes[slug] = v
    return v


TWAP_SEC = 60.0             # Polymarket: страйк = средняя за 60 с до старта, итог = средняя за последние 60 с окна
TWAP_MAX_GAP_SEC = 10.0     # дыра в точках дольше — среднюю не считаем (не гадаем)
# v3.3.13: на деле в среднюю входят 60 посекундных точек Chainlink с отметками от −62 до −3 с до границы окна, то есть
# она кончается на ~2.5 с раньше самой границы. Сверка с официальными страйками Gamma, 10–21.12, 3266 окон × 7 монет:
# сдвиг 2.3 с у всех монет, без него ошибка страйка 0.003–0.004%, с ним 0.0008%; по записи BTC простая средняя 60 точек
# совпала с официальной до 0.000001% в 24 окнах из 33. До v3.3.12 бот считал среднюю ровно до границы.
TWAP_SHIFT_SEC = 2.5


def points(asset: str, a: float, b: float) -> tuple[list, list]:
    """Точки оракула (время, цена) на [a, b] — копии."""
    key = asset.lower()
    tss = _hist_ts.get(key)
    if not tss:
        return [], []
    i, j = bisect.bisect_left(tss, a), bisect.bisect_right(tss, b)
    return list(tss[i:j]), list(_hist_val[key][i:j])


def twap(asset: str, a: float, b: float, max_gap: float = TWAP_MAX_GAP_SEC) -> float | None:
    """Средняя по времени цена на [a, b]: между точками оракула — линейно; если первая точка позже a (последняя раньше
    b) не больше чем на max_gap — её цена продлевается до края. Так (boundary_avg) Polymarket считает страйк и итог окон
    5m/15m. Нет точек, дыра дольше max_gap или b ≤ a — None."""
    key = asset.lower()
    return twap_points(_hist_ts.get(key) or [], _hist_val.get(key) or [], a, b, max_gap)


def boundary_avg(asset: str, boundary: float) -> float | None:
    """Официальная средняя Polymarket к границе окна: страйк окна, которое там начинается, и итог того, что там
    кончается."""
    b = boundary - TWAP_SHIFT_SEC
    return twap(asset, b - TWAP_SEC, b)


def projection(asset: str, end: float, now: float, price: float) -> tuple[float, float, float | None] | None:
    """Прогноз официальной итоговой средней окна с концом end: (прогноз, набранная доля средней, набранная часть или
    None). Недобранный остаток — по цене price. None — в набранной части дыра."""
    b = end - TWAP_SHIFT_SEC
    a = b - TWAP_SEC
    if now <= a:
        return price, 0.0, None
    part = twap(asset, a, min(now, b))
    if part is None:
        return None
    frac = min(1.0, (now - a) / TWAP_SEC)
    return frac * part + (1 - frac) * price, frac, part


def twap_points(tss: list, vals: list, a: float, b: float, max_gap: float = TWAP_MAX_GAP_SEC) -> float | None:
    """То же по спискам точек (время по возрастанию, цена)."""
    if b <= a or not tss:
        return None
    lo = max(bisect.bisect_left(tss, a) - 1, 0)
    hi = min(bisect.bisect_right(tss, b) + 1, len(tss))
    T, V = tss[lo:hi], vals[lo:hi]
    if not T or T[0] > a + max_gap or T[-1] < b - max_gap:
        return None
    for k in range(1, len(T)):
        if T[k] > a and T[k - 1] < b and T[k] - T[k - 1] > max_gap:
            return None

    def val(t: float) -> float:
        if t <= T[0]:
            return V[0]
        if t >= T[-1]:
            return V[-1]
        i = bisect.bisect_right(T, t)
        t0, t1 = T[i - 1], T[i]
        return V[i - 1] + (V[i] - V[i - 1]) * (t - t0) / (t1 - t0) if t1 > t0 else V[i]

    knots = [a] + [t for t in T if a < t < b] + [b]
    area = 0.0
    prev_t, prev_v = knots[0], val(knots[0])
    for t in knots[1:]:
        v = val(t)
        area += (prev_v + v) / 2.0 * (t - prev_t)
        prev_t, prev_v = t, v
    return area / (b - a)


def source_of(asset: str) -> str | None:
    return _source.get(asset.lower())


def transports() -> dict:
    return dict(_transports)


# --- ключи CLOB для PolyBolt ---

_KEY_NAMES = ("api_key", "apikey", "apiKey")
_SECRET_NAMES = ("api_secret", "secret", "apiSecret", "secret_key")
_PASS_NAMES = ("api_passphrase", "passphrase", "apiPassphrase")


def _pick(obj, names):
    for n in names:
        v = obj.get(n) if isinstance(obj, dict) else getattr(obj, n, None)
        if isinstance(v, str) and v:
            return v
    return None


def _creds_from_obj(obj, depth: int = 0):
    """Ищем в объекте SDK-клиента (или вложенных) тройку ключ/секрет/пароль."""
    if obj is None or depth > 2:
        return None
    k, s, p = _pick(obj, _KEY_NAMES), _pick(obj, _SECRET_NAMES), _pick(obj, _PASS_NAMES)
    if k and s and p:
        return {"apiKey": k, "secret": s, "passphrase": p}
    try:
        items = obj.items() if isinstance(obj, dict) else vars(obj).items()
    except TypeError:
        return None
    for name, val in items:
        n = str(name).lower()
        if any(w in n for w in ("cred", "auth", "api", "l2", "key")) and not isinstance(val, (str, bytes, int, float)):
            found = _creds_from_obj(val, depth + 1)
            if found:
                return found
    return None


async def _derive_creds():
    """GET /auth/derive-api-key с подписью L1 (EIP-712 ClobAuth) — читает уже
    существующие ключи этого кошелька, ничего не создаёт. Нужен eth_account
    (обычно стоит вместе с SDK Polymarket); нет — пропускаем."""
    try:
        from eth_account import Account
        from eth_account.messages import encode_typed_data
        import httpx
    except Exception:  # noqa: BLE001
        return None
    acct = Account.from_key(settings.POLY_PRIVATE_KEY)
    ts = str(int(_now()))
    typed = {
        "types": {
            "EIP712Domain": [{"name": "name", "type": "string"}, {"name": "version", "type": "string"},
                             {"name": "chainId", "type": "uint256"}],
            "ClobAuth": [{"name": "address", "type": "address"}, {"name": "timestamp", "type": "string"},
                         {"name": "nonce", "type": "uint256"}, {"name": "message", "type": "string"}],
        },
        "primaryType": "ClobAuth",
        "domain": {"name": "ClobAuthDomain", "version": "1", "chainId": int(settings.POLY_CHAIN_ID)},
        "message": {"address": acct.address, "timestamp": ts, "nonce": 0,
                    "message": "This message attests that I control the given wallet"},
    }
    sig = Account.sign_message(encode_typed_data(full_message=typed), private_key=settings.POLY_PRIVATE_KEY).signature
    sig_hex = sig.hex() if hasattr(sig, "hex") else str(sig)
    if not sig_hex.startswith("0x"):
        sig_hex = "0x" + sig_hex
    headers = {"POLY_ADDRESS": acct.address, "POLY_SIGNATURE": sig_hex, "POLY_TIMESTAMP": ts, "POLY_NONCE": "0"}
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(f"{settings.POLY_HOST.rstrip('/')}/auth/derive-api-key", headers=headers)
        if resp.status_code != 200:
            return None
        data = resp.json()
    return _creds_from_obj(data)


async def find_creds():
    """Ключи CLOB для PolyBolt: переменные окружения, SDK-клиент, вывод из
    приватного ключа. Нет — None (тогда только старый RTDS)."""
    env = {"apiKey": settings.POLY_API_KEY, "secret": settings.POLY_API_SECRET,
           "passphrase": settings.POLY_API_PASSPHRASE}
    if all(env.values()):
        return env, "переменные окружения"
    if not settings.POLY_PRIVATE_KEY:
        return None, "нет POLY_PRIVATE_KEY и POLY_API_KEY"
    try:
        from src import polymarket_client
        client = await polymarket_client._get_client()
        found = _creds_from_obj(client)
        if found:
            return found, "SDK"
    except Exception as exc:  # noqa: BLE001
        log.info("PolyBolt: ключи из SDK не достали (%s)", type(exc).__name__)
    try:
        found = await _derive_creds()
        if found:
            return found, "выведены из приватного ключа"
    except Exception as exc:  # noqa: BLE001
        log.info("PolyBolt: вывести ключи не вышло (%s)", type(exc).__name__)
    return None, "нет API-ключей CLOB (задай POLY_API_KEY, POLY_API_SECRET, POLY_API_PASSPHRASE)"


# --- соединения ---

def _err(exc: BaseException) -> str:
    return (f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__)[:200]


async def _stall_watchdog(ws, t: Transport, stall_sec: float) -> None:
    while True:
        await asyncio.sleep(2)
        if _now() - t.last_data > stall_sec:
            t.last_error = f"нет цен {stall_sec:g} с"
            log.warning("Chainlink %s: %s — переподключаю", t.name, t.last_error)
            try:
                await ws.close()
            except Exception:  # noqa: BLE001
                pass
            return


def rtds_closed(msg) -> bool:
    """Ответ старого RTDS с 21.12.2026: {"body": {"message": "Price topics moved to PolyBolt …"}, "statusCode": 400}."""
    if not isinstance(msg, dict) or not msg.get("statusCode"):
        return False
    body = msg.get("body")
    text = str(body.get("message") if isinstance(body, dict) else body or "")
    return "moved to polybolt" in text.lower()


async def _rtds_pinger(ws) -> None:
    while True:
        await asyncio.sleep(RTDS_PING_SEC)
        await ws.send("PING")


async def run_rtds() -> None:
    t = _transports["rtds"]
    if not settings.CHAINLINK_USE_RTDS:
        t.disabled = "выкл"
        return
    backoff = 1.0
    sub = {"action": "subscribe", "subscriptions": [{"topic": RTDS_TOPIC, "type": "*"}]}
    while True:
        started = _now()
        try:
            async with websockets.connect(settings.CHAINLINK_RTDS_URL, ping_interval=None, max_size=2 ** 22,
                                          open_timeout=10, close_timeout=2) as ws:
                await ws.send(json.dumps(sub))
                t.connected = True
                t.last_data = _now()          # даём серверу время на первые цены
                log.info("Chainlink: старый RTDS подключён")
                tasks = [asyncio.create_task(_rtds_pinger(ws)),
                         asyncio.create_task(_stall_watchdog(ws, t, RTDS_STALL_SEC))]
                try:
                    async for raw in ws:
                        if not raw or raw in ("PONG", "pong"):
                            continue
                        try:
                            msg = json.loads(raw)
                        except (TypeError, ValueError):
                            continue
                        if rtds_closed(msg):
                            t.disabled = "Polymarket отключил эту ленту"
                            log.warning("Chainlink: старый RTDS больше не отдаёт цены — %s", str(raw)[:200])
                            return
                        _store(parse_rtds(msg), t)
                finally:
                    for task in tasks:
                        task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — обрыв потока не должен ронять бота
            t.last_error = _err(exc)
            log.warning("Chainlink: старый RTDS оборвался (%s)", t.last_error)
        finally:
            t.connected = False
        t.reconnects += 1
        if _now() - started > 60:
            backoff = 1.0
        # Долго не подключается (отключили) — пробуем реже
        limit = MAX_BACKOFF_DEAD_SEC if t.reconnects > 10 and _now() - t.last_data > 600 else MAX_BACKOFF_SEC
        await asyncio.sleep(backoff)
        backoff = min(limit, backoff * 2)


async def _polybolt_pinger(ws) -> None:
    while True:
        await asyncio.sleep(POLYBOLT_PING_SEC)
        await ws.send(json.dumps({"op": "ping"}))


def chainlink_key() -> str:
    """Личный ключ Chainlink (поле «Username» в Data Streams) из CHAINLINK_API_KEY или ""."""
    return str(getattr(settings, "CHAINLINK_API_KEY", "") or "").strip()


# Отказы PolyBolt по цене Chainlink: соединение остаётся открытым, цен по этой подписке не будет
KEY_ERRORS = {
    "chainlink_key_required": "ключ Chainlink не принят (4010) — проверь CHAINLINK_API_KEY",
    "chainlink_not_entitled": "у ключа Chainlink нет доступа к этим ценам (4012) — нужна подписка в Chainlink",
    "provider_required": "PolyBolt требует указать поставщика цены (4011)",
}


class KeyRefused(Exception):
    """PolyBolt не отдаёт цену Chainlink по этому ключу ни по одной монете."""


def auth_frame(creds: dict) -> dict:
    return {"op": "auth", "rid": "auth-1", "auth": creds, "chainlink_api_key": chainlink_key()}


def sub_frame(i: int, asset: str) -> dict:
    return {"op": "subscribe", "rid": f"sub-{i}",
            "subscriptions": [{"channel": "price.crypto", "filter": {"symbol": f"{asset}usd", "provider": CL}}]}


async def _polybolt_session(ws, t: Transport, creds: dict, assets) -> None:
    """Авторизация, подписка, чтение. Исключение AuthError — ключи CLOB не подошли, KeyRefused — ключ Chainlink."""
    await ws.send(json.dumps(auth_frame(creds)))
    deadline = _now() + AUTH_TIMEOUT_SEC
    authed = False
    while _now() < deadline and not authed:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(0.1, deadline - _now()))
        except asyncio.TimeoutError:
            break
        try:
            msg = json.loads(raw)
        except (TypeError, ValueError):
            continue
        op = str(msg.get("op") or msg.get("type") or "").lower() if isinstance(msg, dict) else ""
        if op in ("authed", "auth_ok", "authenticated") or (op == "auth" and msg.get("ok")):
            authed = True
        elif op == "error" or (isinstance(msg, dict) and msg.get("error")):
            raise AuthError(str(msg.get("code") or msg.get("error") or msg.get("message") or msg)[:200])
    if not authed:
        log.warning("PolyBolt: нет ответа на авторизацию за %d с — подписываюсь всё равно", AUTH_TIMEOUT_SEC)
    # По одной подписке на кадр: неизвестный серверу символ (например, у монеты
    # нет цены Chainlink) не сломает подписку на остальные
    for i, a in enumerate(assets, 1):
        await ws.send(json.dumps(sub_frame(i, a)))
    refused: set = set()
    t.connected = True
    t.last_data = _now()
    log.info("Chainlink: PolyBolt подключён (%s)", ", ".join(a.upper() for a in assets))
    tasks = [asyncio.create_task(_polybolt_pinger(ws)),
             asyncio.create_task(_stall_watchdog(ws, t, POLYBOLT_STALL_SEC))]
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except (TypeError, ValueError):
                continue
            if isinstance(msg, dict) and str(msg.get("op") or "").lower() == "error":
                code = str(msg.get("code") or msg.get("error") or msg.get("message") or msg)[:200]
                t.last_error = KEY_ERRORS.get(code, code)
                log.warning("PolyBolt: ошибка %s (%s)", code, msg.get("rid"))
                if code in KEY_ERRORS:
                    refused.add(str(msg.get("rid")))
                    if len(refused) >= len(assets) and not t.symbols:
                        raise KeyRefused(t.last_error)
                continue
            _store(parse_polybolt(msg), t)
    finally:
        for task in tasks:
            task.cancel()


class AuthError(Exception):
    pass


def _close_code(obj):
    """Код закрытия соединения из сокета или исключения websockets (разные версии)."""
    for attr in ("rcvd", "sent"):
        frame = getattr(obj, attr, None)
        code = getattr(frame, "code", None) if frame is not None else None
        if code:
            return code
    code = getattr(obj, "close_code", None) or getattr(obj, "code", None)
    return code if isinstance(code, int) else None


def _wait_for_close(code, t: Transport):
    """Пауза перед переподключением по коду закрытия PolyBolt (None — обычная)."""
    if code == 4001:
        t.last_error = "авторизация: сервер отклонил ключи (4001)"
        return AUTH_FAIL_RETRY_SEC
    if code == 4003:
        return random.uniform(1, 5)      # сервер перезапускается — переподключиться один раз
    if code == 4008:
        return 60                         # превышены лимиты
    return None


async def run_polybolt() -> None:
    t = _transports["polybolt"]
    if not settings.CHAINLINK_USE_POLYBOLT or mode() == EX:
        t.disabled = "выкл"
        return
    if not chainlink_key():
        t.disabled = "нет ключа Chainlink (CHAINLINK_API_KEY)"
        log.info("Chainlink: PolyBolt не запущен — с 30.11 цену Chainlink отдают только с личным ключом "
                 "(CHAINLINK_API_KEY); цену дают биржи")
        return
    creds, how = await find_creds()
    while creds is None:
        t.disabled = how
        log.warning("Chainlink: PolyBolt не запущен — %s", how)
        await asyncio.sleep(AUTH_FAIL_RETRY_SEC)
        creds, how = await find_creds()
    t.disabled = ""
    log.info("Chainlink: ключи для PolyBolt — %s (%s)", how, creds_masked(creds))
    backoff = 1.0
    empty_sessions = 0
    while True:
        started = _now()
        wait = None
        points_before = t.points
        assets = [a.lower() for a in settings.ASSETS]
        try:
            async with websockets.connect(settings.CHAINLINK_POLYBOLT_URL, ping_interval=20, ping_timeout=20,
                                          max_size=2 ** 22, open_timeout=10, close_timeout=2) as ws:
                await _polybolt_session(ws, t, creds, assets)
                wait = _wait_for_close(_close_code(ws), t)
        except asyncio.CancelledError:
            raise
        except AuthError as exc:
            t.last_error = f"авторизация: {exc}"
            log.warning("Chainlink: PolyBolt — %s", t.last_error)
            wait = AUTH_FAIL_RETRY_SEC
        except KeyRefused as exc:
            t.last_error = str(exc)
            log.warning("Chainlink: PolyBolt — %s; повтор через %d мин", t.last_error, AUTH_FAIL_RETRY_SEC // 60)
            wait = AUTH_FAIL_RETRY_SEC
        except Exception as exc:  # noqa: BLE001
            t.last_error = _err(exc)
            log.warning("Chainlink: PolyBolt оборвался (%s)", t.last_error)
            wait = _wait_for_close(_close_code(exc), t)
        finally:
            t.connected = False
        t.reconnects += 1
        if _now() - started > 60:
            backoff = 1.0
        # Подключились, но цен не пришло ни одной (формат подписки поменялся,
        # символов нет) — не переподключаемся каждые 30 с, а всё реже, до 10 мин
        if t.points == points_before:
            empty_sessions += 1
            wait = max(wait or 0, min(AUTH_FAIL_RETRY_SEC, 30 * 2 ** (empty_sessions - 1)))
        else:
            empty_sessions = 0
        await asyncio.sleep(wait if wait is not None else backoff)
        backoff = min(MAX_BACKOFF_SEC, backoff * 2)


async def run_forever() -> None:
    from src import exch_feed
    await asyncio.gather(run_polybolt(), run_rtds(), exch_feed.run_forever())


# --- для экранов ---

_started = time.time()
LOADING_SEC = 90.0             # столько после запуска «цены ещё нет» — это загрузка, а не поломка
NO_PRICE_EFFECT = "ставок не будет"     # что значит «нет цены» для этого бота (бот может задать своё)


def _transport_state(t: Transport, now: float, stale: float = 30.0) -> str:
    if t.disabled:
        return f"⏸ {t.disabled}"
    if t.connected and now - t.last_data < stale and (t.symbols or not t.last_error):
        return "✅"
    return "❌" + (f" {t.last_error[:120]}" if t.last_error else " нет связи")


def fresh_assets(now: float | None = None) -> list[str]:
    now = _now() if now is None else now
    out = []
    for a in settings.ASSETS:
        price, age = latest(a, now)
        if price is not None and age is not None and age <= settings.CHAINLINK_MAX_AGE_SEC:
            out.append(a)
    return out


def price_ok(now: float | None = None) -> bool:
    return bool(fresh_assets(now))


def price_line(now: float | None = None) -> str:
    """Одна строка для главного экрана: откуда цена и насколько она точна."""
    from src import exch_feed
    now = _now() if now is None else now
    fresh = fresh_assets(now)
    if not fresh:
        if not _hist_val and now - _started < LOADING_SEC:
            return "💲 Цена: загружается (до минуты после запуска)…"
        return (f"⚠️ Нет свежей цены — {NO_PRICE_EFFECT}. Chainlink: {_transport_state(_transports['polybolt'], now)}; "
                f"биржи: {exch_feed.state_text(now)}")
    ex = [a for a in fresh if on_exch(a)]
    if not ex:
        return "💲 Цена: Chainlink ✅"
    main = [a for a in ex if a in ("btc", "eth")] or ex[:2]
    names = _ex_name.get(main[0]) or EX
    bad = [a.upper() for a in ex if distrust(a)]
    acc = exch_feed.accuracy_text(main)
    if len(ex) < len(fresh):                             # ключ Chainlink есть, но не на все монеты
        return (f"💲 Цена: Chainlink ✅, а {', '.join(a.upper() for a in ex)} — {names}"
                + (f" (сверка: {acc})" if acc else "") + (f"; не верю пока {', '.join(bad)} ⚠️" if bad else ""))
    head = f"💲 Цена: {names} в шкале Chainlink "
    if len(bad) == len(ex):
        return head + "⏳ " + distrust(ex[0])
    return (head + "✅" + (f", кроме {', '.join(bad)} ⚠️" if bad else "")
            + (f" · сверка со страйком Polymarket: {acc}" if acc else " · сверки со страйком Polymarket ещё не было"))


def price_lines(now: float | None = None) -> list[str]:
    """Подробно — для ⚙️ Общие / 📊: источник, состояние потоков, цена и точность по каждой монете."""
    from src import exch_feed
    now = _now() if now is None else now
    cl = _transport_state(_transports["polybolt"], now)
    if not chainlink_key() and fresh_assets(now):
        cl += " — не обязателен, цену дают биржи"
    out = [price_line(now), f"  Chainlink: {cl}"]
    if mode() != CL:
        out.append(f"  Биржи: {exch_feed.state_text(now)}")
    parts = []
    for a in settings.ASSETS:
        price, age = latest(a, now)
        if price is None:
            parts.append(f"{a.upper()} —")
            continue
        old = "" if age is not None and age <= settings.CHAINLINK_MAX_AGE_SEC else f" ⚠️ {age:.0f} с назад"
        acc = exch_feed.accuracy_text([a], names=False) if on_exch(a) else ""
        parts.append(f"{a.upper()} {price:.6g}{old}" + (f" ({acc})" if acc else ""))
    out.append("  " + " · ".join(parts))
    for a in settings.ASSETS:
        why = distrust(a)
        if why:
            out.append(f"  ⚠️ {a.upper()}: {why}")
    return out


def gap_note(coins) -> str:
    """Для экранов 🔒/🛡: цену дают биржи — какой зазор нужен ("" — цена Chainlink)."""
    parts = [f"{a.upper()} {min_gap(a):g}%" for a in coins if min_gap(a) > 0]
    return ("💲 Цена бирж вместо Chainlink — вхожу только при зазоре от " + ", ".join(parts)
            + " (ближе к страйку сторону по биржам не различить)") if parts else ""


def creds_masked(creds: dict | None) -> str:
    """Для логов: ключ без секретов."""
    if not creds:
        return "нет"
    k = creds.get("apiKey", "")
    return (k[:4] + "…" + k[-2:]) if len(k) > 8 else "есть"

