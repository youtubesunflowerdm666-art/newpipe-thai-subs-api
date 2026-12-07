#!/usr/bin/env python3
"""Thai subtitle translation API.

Serves one endpoint, POST /translate, that turns English caption sentences into Thai.
It exists so the NewPipe build does not have to talk to Google from the phone: the
phone hits this service, the service keeps a translation cache and rotates between
several public engines when one of them throttles.

Standard library only. Start with:  python main.py
"""

from __future__ import annotations

import hashlib
import html
import json
import os
import re
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
)

PORT = int(os.environ.get("PORT", "8080"))
API_TOKEN = os.environ.get("API_TOKEN", "").strip()
DEFAULT_TARGET = os.environ.get("DEFAULT_TARGET", "th")


def resolve_port() -> tuple[int, str]:
    """Panels hand out the port through their own variable, not always through PORT.

    Pterodactyl style hosts use SERVER_PORT, most other hosts use PORT. Reading the panel
    variable first means the service binds the port the proxy actually forwards to.
    """
    for name in ("SERVER_PORT", "PORT", "SERVER_PORT_OVERRIDE"):
        value = os.environ.get(name, "").strip()
        if value.isdigit():
            return int(value), name
    return 8080, "default"

MAX_SEGMENTS = 120
MAX_SEGMENT_CHARS = 400
MAX_TOTAL_CHARS = 20000
MAX_BODY_BYTES = 1_048_576

GOOGLE_BATCH_CHARS = 4500
BING_BATCH_CHARS = 850
MYMEMORY_BATCH_CHARS = 450

CONNECT_TIMEOUT = 12
READ_TIMEOUT = 40
PARALLEL_REQUESTS = 4

CACHE_PATH = Path(os.environ.get("CACHE_PATH", "thai_cache.sqlite3"))
STATUS_PATH = Path(os.environ.get("STATUS_PATH", "thai_status.sqlite3"))
ENGINE_COOLDOWN_SECONDS = 300

MON: "Monitor" = None  # set in main()

MARKER_RE = re.compile(r"^#{2,}\s*(\d+)\s*#{2,}$")
ABUSE_RE = re.compile(r'params_AbusePreventionHelper\s*=\s*\[(\d+),"([^"]+)"')
IG_RE = re.compile(r'IG:"([0-9A-Fa-f]{32})"')
IID_RE = re.compile(r'data-iid="(translator\.[0-9.]+)"')

CLIENT_REQUESTS_PER_MINUTE = 90
_client_hits: dict[str, list[float]] = {}

_log_lock = threading.Lock()
_cache_lock = threading.Lock()
_engine_lock = threading.Lock()
_cooldown: dict[str, float] = {}
_bing_lock = threading.Lock()
_bing_session: dict[str, str] = {}


def log(message: str) -> None:
    with _log_lock:
        print(time.strftime("%H:%M:%S"), message, flush=True)


def client_allowed(address: str) -> bool:
    """Sliding one minute window per client, so one phone cannot starve the host."""
    now = time.time()
    with _log_lock:
        hits = [stamp for stamp in _client_hits.get(address, []) if now - stamp < 60]
        if len(hits) >= CLIENT_REQUESTS_PER_MINUTE:
            _client_hits[address] = hits
            return False
        hits.append(now)
        _client_hits[address] = hits
        if len(_client_hits) > 2000:
            for key in [k for k, v in _client_hits.items() if not v or now - v[-1] > 120]:
                _client_hits.pop(key, None)
        return True


# --------------------------------------------------------------------------- cache

class Cache:
    """Disk cache keyed by target language and source text."""

    def __init__(self, path: Path) -> None:
        self._connection = sqlite3.connect(path, check_same_thread=False)
        self._connection.execute(
            "CREATE TABLE IF NOT EXISTS translations ("
            "key TEXT PRIMARY KEY, value TEXT NOT NULL, made INTEGER NOT NULL)"
        )
        self._connection.commit()

    @staticmethod
    def _key(target: str, text: str) -> str:
        raw = target + "\u0000" + text
        return hashlib.sha1(raw.encode("utf-8")).hexdigest()

    def get_many(self, target: str, texts: list[str]) -> dict[int, str]:
        found: dict[int, str] = {}
        if not texts:
            return found
        keys = [self._key(target, text) for text in texts]
        with _cache_lock:
            cursor = self._connection.cursor()
            for start in range(0, len(keys), 400):
                chunk = keys[start:start + 400]
                placeholders = ",".join("?" * len(chunk))
                cursor.execute(
                    f"SELECT key, value FROM translations WHERE key IN ({placeholders})",
                    chunk,
                )
                values = dict(cursor.fetchall())
                for offset, key in enumerate(chunk):
                    value = values.get(key)
                    if value:
                        found[start + offset] = value
        return found

    def put_many(self, target: str, pairs: list[tuple[str, str]]) -> None:
        if not pairs:
            return
        now = int(time.time())
        rows = [(self._key(target, text), value, now) for text, value in pairs]
        with _cache_lock:
            self._connection.executemany(
                "INSERT OR REPLACE INTO translations (key, value, made) VALUES (?, ?, ?)",
                rows,
            )
            self._connection.commit()

    def count(self) -> int:
        with _cache_lock:
            cursor = self._connection.execute("SELECT COUNT(*) FROM translations")
            return int(cursor.fetchone()[0])


# --------------------------------------------------------------------------- status

STATE_RANK = {"idle": 0, "ok": 1, "degraded": 2, "fail": 3}
STATUS_HISTORY_MINUTES = 180
STATE_COLOUR = {
    "ok": "#22c55e",
    "degraded": "#f59e0b",
    "fail": "#ef4444",
    "idle": "#253041",
}


class Monitor:
    """One row per minute so the status page draws real history, not a guess.

    A minute holds the worst state seen in it. A minute with no traffic stays absent and
    renders as idle, which is different from a minute that answered requests successfully.
    """

    def __init__(self, path: Path) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False)
        self._connection.execute(
            "CREATE TABLE IF NOT EXISTS minutes ("
            "minute INTEGER PRIMARY KEY, state TEXT NOT NULL, requests INTEGER NOT NULL,"
            "failures INTEGER NOT NULL, ms INTEGER NOT NULL, note TEXT NOT NULL)"
        )
        self._connection.commit()
        self.started_at = int(time.time())
        self.requests = 0
        self.ok = 0
        self.failed = 0
        self.cache_hits = 0
        self.last_error = ""
        self.last_error_at = 0
        self.last_ok_at = 0
        self.last_ms = 0

    def record(self, state: str, elapsed_ms: int, note: str = "") -> None:
        minute = int(time.time() // 60)
        with self._lock:
            self.requests += 1
            self.last_ms = elapsed_ms
            if state == "fail":
                self.failed += 1
                self.last_error = note or "translation failed"
                self.last_error_at = int(time.time())
            else:
                self.ok += 1
                self.last_ok_at = int(time.time())
            row = self._connection.execute(
                "SELECT state, requests, failures, ms FROM minutes WHERE minute = ?",
                (minute,),
            ).fetchone()
            failed = 1 if state == "fail" else 0
            if row is None:
                self._connection.execute(
                    "INSERT INTO minutes (minute, state, requests, failures, ms, note)"
                    " VALUES (?, ?, 1, ?, ?, ?)",
                    (minute, state, failed, elapsed_ms, note),
                )
            else:
                worst = state if STATE_RANK[state] >= STATE_RANK[row[0]] else row[0]
                self._connection.execute(
                    "UPDATE minutes SET state = ?, requests = ?, failures = ?, ms = ?,"
                    " note = ? WHERE minute = ?",
                    (worst, row[1] + 1, row[2] + failed, row[3] + elapsed_ms,
                     note or "", minute),
                )
            self._connection.commit()

    def history(self, minutes: int = STATUS_HISTORY_MINUTES) -> list[dict]:
        since = int(time.time() // 60) - minutes + 1
        with self._lock:
            rows = self._connection.execute(
                "SELECT minute, state, requests, failures, ms FROM minutes"
                " WHERE minute >= ? ORDER BY minute",
                (since,),
            ).fetchall()
        return [
            {"minute": row[0], "state": row[1], "requests": row[2],
             "failures": row[3], "ms": row[4]}
            for row in rows
        ]

    def uptime_percent(self, minutes: int = STATUS_HISTORY_MINUTES) -> float:
        history = self.history(minutes)
        if not history:
            return 100.0
        bad = sum(1 for row in history if row["state"] == "fail")
        return round(100.0 * (len(history) - bad) / len(history), 2)


# --------------------------------------------------------------------------- engines

class EngineUnavailable(Exception):
    pass


def cooling(engine: str) -> bool:
    with _engine_lock:
        until = _cooldown.get(engine, 0.0)
        return until > time.time()


def mark_cooling(engine: str, seconds: float = ENGINE_COOLDOWN_SECONDS) -> None:
    with _engine_lock:
        _cooldown[engine] = time.time() + seconds
    log(f"engine {engine} cooling for {int(seconds)}s")


def cooling_left(engine: str) -> int:
    with _engine_lock:
        until = _cooldown.get(engine, 0.0)
    return max(0, int(until - time.time()))


def http_request(url: str, data: bytes | None = None,
                 headers: dict[str, str] | None = None) -> bytes:
    request = urllib.request.Request(url, data=data, headers=dict(headers or {}))
    request.add_header("User-Agent", USER_AGENT)
    request.add_header("Accept", "*/*")
    with urllib.request.urlopen(request, timeout=READ_TIMEOUT) as response:
        return response.read()


def google_translate(texts: list[str], target: str, client: str) -> list[str]:
    marked = "".join(f"###{i}###\n{text}\n" for i, text in enumerate(texts))
    url = (
        "https://translate.googleapis.com/translate_a/single"
        f"?client={client}&dj=1&dt=t&sl=en&tl={urllib.parse.quote(target)}"
    )
    body = urllib.parse.urlencode({"q": marked}).encode("utf-8")
    raw = http_request(
        url,
        body,
        {"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"},
    )
    document = json.loads(raw.decode("utf-8"))
    sentences = document.get("sentences") or []

    results: list[str] = []
    current = -1
    for sentence in sentences:
        piece = sentence.get("trans", "")
        if not piece:
            continue
        marker = MARKER_RE.match(piece.strip())
        if marker:
            if 0 <= current < len(texts):
                while len(results) <= current:
                    results.append("")
                results[current] = " ".join(results[current].split())
            current = int(marker.group(1))
            if current >= len(texts):
                raise EngineUnavailable("google marker out of range")
        elif current >= 0:
            while len(results) <= current:
                results.append("")
            results[current] += piece

    if 0 <= current < len(texts):
        while len(results) <= current:
            results.append("")
        results[current] = " ".join(results[current].split())

    if len(results) < len(texts) or any(not value.strip() for value in results[:len(texts)]):
        raise EngineUnavailable("google returned an incomplete mapping")
    return [results[i].strip() for i in range(len(texts))]


def bing_handshake() -> dict[str, str]:
    page = http_request("https://www.bing.com/translator").decode("utf-8", "replace")
    abuse = ABUSE_RE.search(page)
    ident = IG_RE.search(page)
    iid = IID_RE.search(page)
    if not abuse or not ident:
        raise EngineUnavailable("bing handshake failed")
    return {
        "ig": ident.group(1),
        "iid": iid.group(1) if iid else "translator.5023",
        "key": abuse.group(1),
        "token": abuse.group(2),
    }


def bing_request(text: str, target: str) -> str:
    global _bing_session
    with _bing_lock:
        if not _bing_session:
            _bing_session = bing_handshake()
        session = dict(_bing_session)

    url = (
        "https://www.bing.com/ttranslatev3?isVertical=1"
        f"&IG={session['ig']}&IID={session['iid']}"
    )
    body = urllib.parse.urlencode({
        "fromLang": "en",
        "to": target,
        "text": text,
        "token": session["token"],
        "key": session["key"],
    }).encode("utf-8")
    raw = http_request(
        url,
        body,
        {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Referer": "https://www.bing.com/translator",
        },
    )
    document = json.loads(raw.decode("utf-8"))
    if document.get("statusCode") not in (None, 200):
        with _bing_lock:
            _bing_session = {}
        raise EngineUnavailable("bing refused the request")
    translations = document.get("translations") or []
    if not translations:
        raise EngineUnavailable("bing returned no translation")
    return html.unescape(translations[0].get("text", ""))


def mymemory_translate(text: str, target: str) -> str:
    url = (
        "https://api.mymemory.translated.net/get?q="
        + urllib.parse.quote(text)
        + f"&langpair=en|{urllib.parse.quote(target)}"
    )
    document = json.loads(http_request(url).decode("utf-8", "replace"))
    value = (document.get("responseData") or {}).get("translatedText", "")
    if not value or "MYMEMORY WARNING" in value.upper():
        raise EngineUnavailable("mymemory returned no translation")
    return html.unescape(value)


# --------------------------------------------------------------------------- pipeline

def chunk(texts: list[str], limit: int) -> list[list[int]]:
    groups: list[list[int]] = []
    current: list[int] = []
    used = 0
    for index, text in enumerate(texts):
        size = len(text) + 12
        if current and used + size > limit:
            groups.append(current)
            current = []
            used = 0
        current.append(index)
        used += size
    if current:
        groups.append(current)
    return groups


def run_google(texts: list[str], target: str) -> list[str]:
    groups = chunk(texts, GOOGLE_BATCH_CHARS)
    output = [""] * len(texts)
    failures: list[Exception] = []

    def work(group: list[int]) -> None:
        subset = [texts[i] for i in group]
        for client in ("at", "gtx"):
            engine = "google-" + client
            if cooling(engine):
                continue
            try:
                translated = google_translate(subset, target, client)
            except (EngineUnavailable, urllib.error.HTTPError, urllib.error.URLError,
                    socket.timeout, json.JSONDecodeError) as error:
                if isinstance(error, urllib.error.HTTPError) and error.code in (429, 403):
                    mark_cooling(engine)
                log(f"google-{client} failed: {error}")
                continue
            for slot, value in zip(group, translated):
                output[slot] = value
            return
        failures.append(EngineUnavailable("every google bucket is unavailable"))

    with ThreadPoolExecutor(max_workers=PARALLEL_REQUESTS) as pool:
        list(pool.map(work, groups))

    if failures:
        raise EngineUnavailable(str(failures[0]))
    return output


def run_bing(texts: list[str], target: str) -> list[str]:
    output = [""] * len(texts)
    for group in chunk(texts, BING_BATCH_CHARS):
        for index in group:
            text = texts[index]
            if len(text) > BING_BATCH_CHARS:
                raise EngineUnavailable("segment too long for bing")
            try:
                output[index] = bing_request(text, target)
            except (EngineUnavailable, urllib.error.HTTPError, urllib.error.URLError,
                    socket.timeout, json.JSONDecodeError, KeyError) as error:
                raise EngineUnavailable(f"bing failed: {error}") from error
    return output


def run_mymemory(texts: list[str], target: str) -> list[str]:
    output = [""] * len(texts)
    for index, text in enumerate(texts):
        if len(text) > MYMEMORY_BATCH_CHARS:
            raise EngineUnavailable("segment too long for mymemory")
        try:
            output[index] = mymemory_translate(text, target)
        except (EngineUnavailable, urllib.error.HTTPError, urllib.error.URLError,
                socket.timeout, json.JSONDecodeError) as error:
            raise EngineUnavailable(f"mymemory failed: {error}") from error
    return output


ENGINES = (
    ("google", run_google),
    ("bing", run_bing),
    ("mymemory", run_mymemory),
)


def translate_missing(texts: list[str], target: str) -> tuple[list[str], str]:
    last_error: Exception | None = None
    for name, function in ENGINES:
        if cooling(name):
            continue
        try:
            return function(texts, target), name
        except EngineUnavailable as error:
            last_error = error
            log(f"engine {name} gave up: {error}")
    raise EngineUnavailable(f"no engine available: {last_error}")


def translate(texts: list[str], target: str) -> dict:
    started = time.time()
    cached = CACHE.get_many(target, texts)
    missing = [i for i in range(len(texts)) if i not in cached]
    engine = "cache"

    if missing:
        pending = [texts[i] for i in missing]
        translated, engine = translate_missing(pending, target)
        pairs = list(zip(pending, translated))
        CACHE.put_many(target, pairs)
        for slot, value in zip(missing, translated):
            cached[slot] = value

    return {
        "t": [cached[i] for i in range(len(texts))],
        "engine": engine,
        "cached": len(texts) - len(missing),
        "ms": int((time.time() - started) * 1000),
    }


# --------------------------------------------------------------------------- status page

STATUS_CSS = """\
:root { color-scheme: dark; }
* { box-sizing: border-box; }
body {
  margin: 0; padding: 36px 20px 72px; background: #0a141d; color: #e6edf6;
  font: 15px/1.6 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
}
.wrap { max-width: 1000px; margin: 0 auto; }
h1 { font-size: 22px; margin: 0; letter-spacing: -0.2px; }
.head { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.sub { color: #7d8da3; font-size: 13px; margin: 4px 0 24px; }
.card {
  background: rgba(43, 48, 60, 0.35); border: 1px solid rgba(255, 255, 255, 0.07);
  border-radius: 12px; padding: 20px 22px; margin-bottom: 14px;
}
.dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; }
.pill {
  font-size: 12px; padding: 3px 10px; border-radius: 999px;
  border: 1px solid rgba(255, 255, 255, 0.12); color: #b8c6d8;
}
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 14px; }
.k { color: #7d8da3; font-size: 11px; text-transform: uppercase; letter-spacing: .07em; }
.v { font-size: 20px; font-weight: 600; }
.bars { display: flex; gap: 2px; margin-top: 14px; }
.bars span { flex: 1 1 0; height: 26px; border-radius: 2px; min-width: 2px; }
.legend { display: flex; gap: 16px; margin-top: 12px; font-size: 12px; color: #7d8da3; }
.legend i { display: inline-block; width: 9px; height: 9px; border-radius: 2px; margin-right: 5px; }
.chip {
  display: inline-flex; align-items: center; gap: 7px; font-size: 13px;
  padding: 6px 12px; border-radius: 999px; border: 1px solid rgba(255, 255, 255, 0.09);
  margin: 8px 6px 0 0;
}
code { color: #9fc6ff; font-size: 13px; }
.foot { color: #5c6b80; font-size: 12px; margin-top: 22px; }
.err { color: #ffb4b4; font-size: 13px; margin-top: 10px; word-break: break-word; }
a { color: #9fc6ff; }
"""


def overall_state() -> str:
    if MON.last_error_at >= MON.last_ok_at and MON.last_error_at:
        if time.time() - MON.last_error_at < 600:
            return "fail"
    if any(cooling(name) for name, _ in ENGINES):
        return "degraded"
    return "ok"


def status_document() -> dict:
    now = int(time.time())
    return {
        "ok": overall_state() != "fail",
        "state": overall_state(),
        "service": "thai-subs-api",
        "by": "Xezy",
        "uptime_seconds": now - MON.started_at,
        "uptime_percent": MON.uptime_percent(),
        "cached": CACHE.count(),
        "requests": MON.requests,
        "succeeded": MON.ok,
        "failed": MON.failed,
        "last_ms": MON.last_ms,
        "last_error": MON.last_error,
        "engines": {name: {"cooling": cooling_left(name)} for name, _ in ENGINES},
        "history": MON.history(),
    }


def render_status() -> str:
    now = int(time.time())
    state = overall_state()
    history = {row["minute"]: row for row in MON.history()}
    current = now // 60
    first = current - STATUS_HISTORY_MINUTES + 1

    bars = []
    for minute in range(first, current + 1):
        row = history.get(minute)
        bar_state = row["state"] if row else "idle"
        when = time.strftime("%H:%M", time.localtime(minute * 60))
        if row:
            tip = (f"{when} | {bar_state} | {row['requests']} requests"
                   f" | {row['failures']} failed | {row['ms']} ms total")
        else:
            tip = f"{when} | no traffic"
        bars.append(
            '<span style="background:' + STATE_COLOUR[bar_state]
            + '" title="' + html.escape(tip) + '"></span>'
        )

    chips = []
    for name, _ in ENGINES:
        left = cooling_left(name)
        if left:
            chips.append(
                '<span class="chip"><i class="dot" style="background:#f59e0b"></i>'
                + html.escape(name) + ' &middot; cooling ' + str(left) + 's</span>'
            )
        else:
            chips.append(
                '<span class="chip"><i class="dot" style="background:#22c55e"></i>'
                + html.escape(name) + ' &middot; ready</span>'
            )

    uptime = MON.uptime_percent()
    uptime_colour = "#22c55e" if uptime >= 99 else "#f59e0b" if uptime >= 95 else "#ef4444"
    since = time.strftime("%Y-%m-%d %H:%M", time.localtime(MON.started_at))
    age = now - MON.started_at
    hours, remainder = divmod(age, 3600)
    minutes = remainder // 60

    error_block = ""
    if MON.last_error:
        when = time.strftime("%H:%M", time.localtime(MON.last_error_at))
        error_block = ('<div class="err">last error at ' + html.escape(when) + ': '
                       + html.escape(MON.last_error) + '</div>')

    legend = "".join(
        '<span><i style="background:' + STATE_COLOUR[key] + '"></i>'
        + label + '</span>'
        for key, label in (("ok", "ok"), ("degraded", "degraded"),
                           ("fail", "failed request"), ("idle", "no traffic"))
    )

    body = (
        '<div class="wrap">'
        '<div class="head"><span class="dot" style="background:'
        + STATE_COLOUR[state] + '"></span><h1>thai-subs-api</h1>'
        '<span class="pill">' + state + '</span>'
        '<span class="pill">by Xezy</span></div>'
        '<div class="sub">English captions to Thai. Refreshes every 30 seconds. '
        'Started ' + html.escape(since) + '.</div>'

        '<div class="card"><div class="grid">'
        '<div><div class="k">Uptime 30 days</div><div class="v" style="color:'
        + uptime_colour + '">' + f"{uptime:.2f}" + '%</div></div>'
        '<div><div class="k">Requests</div><div class="v">' + str(MON.requests)
        + '</div></div>'
        '<div><div class="k">Failed</div><div class="v">' + str(MON.failed)
        + '</div></div>'
        '<div><div class="k">Cache entries</div><div class="v">' + str(CACHE.count())
        + '</div></div>'
        '<div><div class="k">Last request</div><div class="v">' + str(MON.last_ms)
        + ' ms</div></div>'
        '<div><div class="k">Up</div><div class="v">' + f"{hours}h {minutes}m"
        + '</div></div>'
        '</div>' + error_block + '</div>'

        '<div class="card"><div class="k">Last ' + str(STATUS_HISTORY_MINUTES)
        + ' minutes</div><div class="bars">' + "".join(bars) + '</div>'
        '<div class="legend">' + legend + '</div></div>'

        '<div class="card"><div class="k">Engines</div><div>' + "".join(chips)
        + '</div></div>'

        '<div class="foot">Machine readable: <a href="/status.json">/status.json</a> '
        '&middot; health probe: <a href="/healthz">/healthz</a></div>'
        '</div>'
    )
    return ("<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">"
            "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
            "<title>thai-subs-api status</title><style>" + STATUS_CSS + "</style>"
            "<meta http-equiv=\"refresh\" content=\"30\"></head><body>"
            + body + "</body></html>")


# --------------------------------------------------------------------------- server

class Handler(BaseHTTPRequestHandler):
    server_version = "ThaiSubsAPI/1.0"

    def log_message(self, fmt: str, *args) -> None:
        log(f"{self.client_address[0]} {fmt % args}")

    def _send(self, status: int, document: dict) -> None:
        payload = json.dumps(document, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(payload)

    def _send_html(self, status: int, markup: str) -> None:
        payload = markup.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.send_header("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        route = self.path.rstrip("/")
        if route in ("", "/health", "/healthz"):
            self._send(200, {
                "ok": True,
                "service": "thai-subs-api",
                "by": "Xezy",
                "cached": CACHE.count(),
                "engines": [name for name, _ in ENGINES],
                "cooling": [name for name, _ in ENGINES if cooling(name)],
            })
            return
        if route == "/status":
            self._send_html(200, render_status())
            return
        if route == "/status.json":
            self._send(200, status_document())
            return
        self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        if self.path.rstrip("/") not in ("/translate", ""):
            self._send(404, {"error": "not found"})
            return

        if not client_allowed(self.client_address[0]):
            self._send(429, {"error": "too many requests, slow down"})
            return

        if API_TOKEN:
            header = self.headers.get("Authorization", "")
            if header != f"Bearer {API_TOKEN}":
                self._send(401, {"error": "bad token"})
                return

        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length <= 0 or length > MAX_BODY_BYTES:
            self._send(400, {"error": "bad body size"})
            return

        try:
            document = json.loads(self.rfile.read(length).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send(400, {"error": "bad json"})
            return

        raw = document.get("q")
        if isinstance(raw, str):
            texts = [raw]
        elif isinstance(raw, list) and all(isinstance(item, str) for item in raw):
            texts = raw
        else:
            self._send(400, {"error": "q must be a string or an array of strings"})
            return

        target = str(document.get("to") or DEFAULT_TARGET)
        if not re.fullmatch(r"[a-z]{2,3}(-[A-Za-z]{2,4})?", target):
            self._send(400, {"error": "bad target language"})
            return
        if not texts:
            self._send(200, {"t": [], "engine": "none", "cached": 0, "ms": 0})
            return
        if len(texts) > MAX_SEGMENTS:
            self._send(413, {"error": f"at most {MAX_SEGMENTS} segments per request"})
            return
        if any(len(text) > MAX_SEGMENT_CHARS for text in texts):
            self._send(413, {"error": f"segments are limited to {MAX_SEGMENT_CHARS} characters"})
            return
        if sum(len(text) for text in texts) > MAX_TOTAL_CHARS:
            self._send(413, {"error": f"at most {MAX_TOTAL_CHARS} characters per request"})
            return

        started = time.time()
        try:
            result = translate(texts, target)
        except EngineUnavailable as error:
            MON.record("fail", int((time.time() - started) * 1000), str(error))
            log(f"translation failed: {error}")
            self._send(503, {"error": "no translation engine available"})
            return
        except Exception as error:  # keep the service alive on an unexpected failure
            MON.record("fail", int((time.time() - started) * 1000), repr(error))
            log(f"unexpected failure: {error!r}")
            self._send(500, {"error": "internal error"})
            return

        if result["engine"] == "cache":
            MON.cache_hits += 1
        degraded = any(cooling(name) for name, _ in ENGINES)
        MON.record("degraded" if degraded else "ok",
                   int((time.time() - started) * 1000))
        self._send(200, result)


def main() -> None:
    global CACHE, MON
    CACHE = Cache(CACHE_PATH)
    MON = Monitor(STATUS_PATH)
    port, source = resolve_port()
    log(f"cache ready with {CACHE.count()} entries at {CACHE_PATH.resolve()}")
    log(f"status history at {STATUS_PATH.resolve()}")
    log(f"listening on 0.0.0.0:{port} (from {source})")
    log(f"token protection {'on' if API_TOKEN else 'off'}")
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.daemon_threads = True
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("stopping")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
