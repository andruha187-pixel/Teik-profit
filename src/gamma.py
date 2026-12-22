"""
Gamma API Polymarket: события (рынки) по точным слагам — одним запросом и всегда свежие.

Две вещи, о которых легко споткнуться (22.12.2026):
  - ответ лежит в кэше CloudFront 5 минут (cache-control: max-age=300) на каждый адрес: спросил страйк окна, пока его ещё не
    было, — и до конца окна получаешь тот же пустой ответ. Поэтому к запросу добавляем метку времени — адрес каждый раз новый;
  - /events Polymarket объявил устаревшим (заголовок sunset: 1 мая 2026, «use /events/keyset»), но он ещё отвечает. Перестанет
    — бот сам перейдёт на /events/keyset (поля те же, список лежит в «events») и дальше ходит туда.
"""
from __future__ import annotations
import logging
import time

import httpx

from config import settings

log = logging.getLogger("gamma")

PATHS = ("/events", "/events/keyset")
_use = {"i": 0}                 # какой адрес сейчас работает


def unwrap(data) -> list[dict]:
    """Список событий из ответа: [..], {"events": [..]} или одно событие."""
    if isinstance(data, dict):
        data = data["events"] if "events" in data else [data]
    return [e for e in data or [] if isinstance(e, dict)]


async def _get(client, params: list) -> list[dict]:
    host = settings.GAMMA_HOST.rstrip("/")
    for k in range(len(PATHS)):
        resp = await client.get(host + PATHS[_use["i"]], params=params)
        code = int(getattr(resp, "status_code", 200) or 200)
        if code in (400, 404, 405, 410, 501) and k + 1 < len(PATHS):
            log.warning("Gamma: %s ответил %d — пробую %s", PATHS[_use["i"]], code, PATHS[1 - _use["i"]])
            _use["i"] = 1 - _use["i"]
            continue
        resp.raise_for_status()
        return unwrap(resp.json())
    return []


async def events(slugs: list[str], client=None) -> list[dict]:
    """События по слагам (не больше ~20 за раз) — мимо кэша."""
    params = [("slug", s) for s in slugs] + [("limit", str(len(slugs) + 5)), ("_", str(time.time_ns() // 1_000_000))]
    if client is not None:
        return await _get(client, params)
    async with httpx.AsyncClient(timeout=10) as c:
        return await _get(c, params)
