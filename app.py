"""
Python Signal Hub — turn Python strategies into webhook signals.

  * Paste a Python strategy (def on_bar(df, ctx): ...) in the web page
  * Candles from Binance (spot / USDT-M futures) or Alpaca (stock / crypto / option)
  * Runs on every candle close, POSTs each signal as JSON to your webhook URL(s)
  * Test on the latest bar, replay history on a chart, full webhook history

Standard library web server — the only dependencies are pandas, numpy, requests.

    python app.py                 # serves http://127.0.0.1:8090
"""
from __future__ import annotations

import hmac
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BASE = Path(__file__).resolve().parent


def _load_env(path: Path):
    """Tiny .env loader (KEY=VALUE lines) so python-dotenv isn't required."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_env(BASE / ".env")

import requests  # noqa: E402

from engine import ALPACA_DATA, REGULAR_HOURS_SOURCES, SOURCES, TIGER_BARS, TF_SECONDS, fetch_news, fetch_quote, fetch_ticker, hot_symbols, us_regular_hours  # noqa: E402

HOST = os.getenv("HOST", "127.0.0.1")
PORT = int(os.getenv("PORT", "8090"))
DB_PATH = os.getenv("DB_PATH", str(BASE / "signals.db"))
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
SETTLE_SECONDS = int(os.getenv("SETTLE_SECONDS", "5"))      # wait after candle close before fetching
RUN_TIMEOUT = int(os.getenv("RUN_TIMEOUT", "45"))           # live / test run limit (s)
REPLAY_TIMEOUT = int(os.getenv("REPLAY_TIMEOUT", "180"))    # replay limit (s)
SCHEDULER_ON = os.getenv("SCHEDULER", "1") != "0"
WEBHOOK_TIMEOUT = int(os.getenv("WEBHOOK_TIMEOUT", "15"))

POOL = ThreadPoolExecutor(max_workers=int(os.getenv("WORKERS", "8")))
RUNNING: set[int] = set()
# a run refused by a data rate limit (HTTP 429, e.g. the shared Tiger candle service) is run again just after the
# next minute starts, on the same candle: {strategy id: (when, tries so far)}
RETRY_AT: dict[int, tuple[float, int]] = {}
RATE_LIMIT_RETRIES = int(os.getenv("RATE_LIMIT_RETRIES", "2"))
_run_lock = threading.Lock()
_db_lock = threading.Lock()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(*a):
    print(f"[{now_iso()}]", *a, flush=True)


# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS strategies(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL, code TEXT NOT NULL,
  source TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
  lookback INTEGER DEFAULT 300, params TEXT DEFAULT '{}',
  webhooks TEXT DEFAULT '', headers TEXT DEFAULT '{}', payload_template TEXT DEFAULT '',
  enabled INTEGER DEFAULT 0, state TEXT DEFAULT '{}', position REAL DEFAULT 0,
  last_bar_time TEXT, last_run TEXT, last_error TEXT, created_at TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS signals(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  strategy_id INTEGER, strategy_name TEXT, created_at TEXT, bar_time TEXT,
  action TEXT, symbol TEXT, qty TEXT, price REAL, payload TEXT, deliveries TEXT, ok INTEGER
);
CREATE INDEX IF NOT EXISTS ix_signals_strategy ON signals(strategy_id, id);
CREATE TABLE IF NOT EXISTS strategy_versions(
  id INTEGER PRIMARY KEY AUTOINCREMENT, strategy_id INTEGER, saved_at TEXT, note TEXT, data TEXT
);
CREATE INDEX IF NOT EXISTS ix_versions_strategy ON strategy_versions(strategy_id, id);
CREATE TABLE IF NOT EXISTS accounts(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, broker TEXT DEFAULT '', webhooks TEXT DEFAULT '',
  account_id TEXT DEFAULT '', headers TEXT DEFAULT '{}', created_at TEXT, updated_at TEXT
);
"""


def db_exec(sql, args=(), one=False):
    with _db_lock:
        con = sqlite3.connect(DB_PATH, timeout=30)
        con.row_factory = sqlite3.Row
        try:
            cur = con.execute(sql, args)
            rows = [dict(r) for r in cur.fetchall()]
            con.commit()
            last = cur.lastrowid
        finally:
            con.close()
    if one:
        return rows[0] if rows else None
    return rows if rows or not sql.lstrip().upper().startswith("INSERT") else last


MIGRATIONS = {
    "strategies": [("avg_price", "REAL"), ("fees", "TEXT"), ("capital", "REAL"), ("account_ids", "TEXT"),
                   ("last_price", "REAL"), ("last_price_at", "TEXT")],
    "signals": [("kind", "TEXT"), ("status", "TEXT"), ("reason", "TEXT"), ("position_before", "REAL"),
                ("position_after", "REAL"), ("pnl", "REAL"), ("order_type", "TEXT"), ("legs", "TEXT"),
                ("origin", "TEXT"), ("asset", "TEXT"), ("fee", "REAL"), ("reset_at", "TEXT")],
}


def init_db():
    with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.executescript(SCHEMA)
        for table, cols in MIGRATIONS.items():      # add new columns to databases from older versions
            have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            for name, typ in cols:
                if name not in have:
                    con.execute(f"ALTER TABLE {table} ADD COLUMN {name} {typ}")
        con.execute("UPDATE signals SET status = CASE WHEN ok=1 THEN 'sent' ELSE 'failed' END WHERE status IS NULL")
        con.commit()
        con.close()


def row_out(r: dict) -> dict:
    r = dict(r)
    for k in ("params", "headers", "state", "fees"):
        try:
            r[k] = json.loads(r.get(k) or "{}")
        except ValueError:
            r[k] = {}
    r["account_ids"] = clean_account_ids(r.get("account_ids"), check=False)
    r["status"] = STATUS.get(int(r.get("enabled") or 0), "stopped")
    r["enabled"] = bool(r.get("enabled"))
    r["running"] = r["id"] in RUNNING
    return r


def get_strategy(sid: int) -> dict | None:
    r = db_exec("SELECT * FROM strategies WHERE id=?", (sid,), one=True)
    return row_out(r) if r else None


class ApiError(Exception):
    def __init__(self, status, msg):
        super().__init__(msg)
        self.status, self.msg = status, msg


def check_code(code: str):
    """Explain clearly why pasted code can't run, instead of a generic error."""
    # characters copied from web pages / chat apps that Python can't read
    code = code.replace("\u00a0", " ").replace("\u200b", "").replace("\ufeff", "").replace("\r\n", "\n")
    code = code.replace("\u201c", '"').replace("\u201d", '"').replace("\u2018", "'").replace("\u2019", "'")
    if not code.strip():
        raise ApiError(400, "The code box is empty — paste your strategy or pick an example from the sidebar.")
    if re.search(r"^\s*//\s*@version|^\s*(indicator|strategy|study)\s*\(|\bta\.\w+\(|\bstrategy\.(entry|close|exit)\(", code, re.M):
        raise ApiError(400, "This looks like TradingView Pine Script. This page runs Python — it needs a def on_bar(df, ctx): function. "
                            "Convert the Pine script to Python first.")
    if re.search(r"^\s*(function\s+\w+|const\s+\w+\s*=|let\s+\w+\s*=|var\s+\w+\s*=)|=>\s*\{|module\.exports", code, re.M):
        raise ApiError(400, "This looks like JavaScript (e.g. a Trading Signal Custom Script). This page runs Python — "
                            "it needs a def on_bar(df, ctx): function.")
    try:
        compile(code, "<strategy>", "exec")
    except SyntaxError as e:
        line = (e.text or "").strip()
        raise ApiError(400, f"Python syntax error on line {e.lineno}: {e.msg}" + (f" →  {line[:80]}" if line else ""))
    if not re.search(r"^def\s+on_bar\s*\(", code, re.M):
        other = re.findall(r"^\s*def\s+(\w+)\s*\(([^)]*)\)", code, re.M)
        nested = re.search(r"^\s+def\s+on_bar\s*\(", code, re.M)
        if nested:
            raise ApiError(400, "on_bar is inside a class or another function. It must be a top-level function: "
                                "def on_bar(df, ctx): at the start of a line, not indented.")
        if other:
            names = ", ".join(f"{n}({a.strip()})" for n, a in other[:4])
            raise ApiError(400, f"No on_bar function found (found: {names}). Rename your main function to "
                                "def on_bar(df, ctx): — it is called on every closed candle.")
        raise ApiError(400, "No on_bar function found. Your code must contain: def on_bar(df, ctx):")
    return code


FEE_KEYS = ("per_order", "per_unit", "pct", "min")


def clean_fees(f) -> dict:
    """Trading fees for a strategy: $ per order, $ per share/contract, % of trade value, minimum $ per order."""
    if not f:
        return {}
    if not isinstance(f, dict):
        raise ApiError(400, "Fees must be a JSON object")
    out = {}
    for k in FEE_KEYS:
        v = f.get(k)
        if v in (None, ""):
            continue
        try:
            v = float(v)
        except (TypeError, ValueError):
            raise ApiError(400, f"Fee {k} must be a number")
        if v < 0 or v != v:
            raise ApiError(400, f"Fee {k} cannot be negative")
        if v:
            out[k] = v
    return out


def order_fee(fees: dict, sig: dict):
    """Fee for one order: per_order + per_unit x shares (or contracts) + pct% of value, at least `min`."""
    if not fees:
        return None
    q = abs(_f(sig.get("qty")) or 0)
    if not q:
        return None
    legs = sig.get("legs") or []
    option = bool(legs) or sig.get("asset") == "option"
    units = q * sum(int(l.get("ratio_qty", 1) or 1) for l in legs) if legs else q
    px = abs(_f(sig.get("price")) or 0)
    value = px * q * (100 if option else 1)
    fee = fees.get("per_order", 0) + fees.get("per_unit", 0) * units + fees.get("pct", 0) / 100 * value
    if fees.get("min"):             # a minimum alone works as a flat fee per order
        fee = max(fee, fees["min"])
    return round(fee, 4) if fee else None


def clean_capital(v):
    """Initial capital assigned to a strategy (display only: equity and return % in Order records). Empty = not set."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return None
    try:
        v = float(v)
    except (TypeError, ValueError):
        raise ApiError(400, "Initial capital must be a number")
    if not math.isfinite(v) or v < 0:
        raise ApiError(400, "Initial capital must be 0 or more")
    return v or None


def clean_account_ids(v, check=True) -> list[int]:
    """The trading accounts a strategy sends to: a list of account ids (stored as JSON text)."""
    if isinstance(v, str):
        try:
            v = json.loads(v or "[]")
        except ValueError:
            v = []
    if v is None:
        v = []
    if not isinstance(v, list) or not all(isinstance(i, int) and not isinstance(i, bool) for i in v):
        if check:
            raise ApiError(400, "account_ids must be a list of account ids")
        return []
    v = list(dict.fromkeys(v))
    if check and v:
        have = {r["id"] for r in db_exec("SELECT id FROM accounts")}
        missing = [i for i in v if i not in have]
        if missing:
            raise ApiError(400, f"Unknown trading account {missing[0]}")
    return v


def clean_strategy(b: dict) -> dict:
    if not isinstance(b, dict):
        raise ApiError(400, "JSON object expected")
    s = {
        "name": str(b.get("name") or "Untitled").strip()[:120],
        "code": str(b.get("code") or ""),
        "source": str(b.get("source") or "binance_spot"),
        "symbol": str(b.get("symbol") or "").strip(),
        "timeframe": str(b.get("timeframe") or "5m"),
        "lookback": int(b.get("lookback") or 300),
        "params": b.get("params") or {},
        "webhooks": str(b.get("webhooks") or ""),
        "headers": b.get("headers") or {},
        "payload_template": str(b.get("payload_template") or ""),
        "enabled": bool(b.get("enabled")),
        "fees": clean_fees(b.get("fees")),
        "capital": clean_capital(b.get("capital")),
        "account_ids": clean_account_ids(b.get("account_ids")),
    }
    s["code"] = check_code(s["code"])
    if s["source"] not in SOURCES:
        raise ApiError(400, f"Unknown source {s['source']}")
    if s["timeframe"] not in TF_SECONDS:
        raise ApiError(400, f"Unknown timeframe {s['timeframe']}")
    if not s["symbol"]:
        raise ApiError(400, "Symbol is required")
    if not (20 <= s["lookback"] <= 5000):
        raise ApiError(400, "Lookback must be between 20 and 5000 bars")
    if not isinstance(s["params"], dict) or not isinstance(s["headers"], dict):
        raise ApiError(400, "Params and headers must be JSON objects")
    for u in parse_urls(s["webhooks"], strict=False):
        if not re.match(r"^https?://", u):
            raise ApiError(400, f"Webhook URL must start with http:// or https:// — {u}")
    return s


# --------------------------------------------------------------------------- #
# Strategy runs (each in its own process, see engine.py)
# --------------------------------------------------------------------------- #
def run_engine(job: dict, timeout: int) -> dict:
    try:
        p = subprocess.run([sys.executable, str(BASE / "engine.py")], input=json.dumps(job),
                           capture_output=True, text=True, timeout=timeout, cwd=str(BASE))
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": f"Strategy run timed out after {timeout}s"}
    out = p.stdout or ""
    i = out.rfind("__RESULT__")
    if i < 0:
        return {"ok": False, "error": "Engine crashed", "trace": ((p.stderr or "") + out)[-4000:]}
    res = json.loads(out[i + len("__RESULT__"):].strip().splitlines()[0])
    if p.stderr and p.stderr.strip():
        res["stderr"] = p.stderr[-3000:]
    return res


def make_job(s: dict, mode: str) -> dict:
    return {"mode": mode, "code": s["code"], "source": s["source"], "symbol": s["symbol"],
            "timeframe": s["timeframe"], "lookback": s["lookback"], "params": s["params"],
            "state": s.get("state") or {}, "position": s.get("position") or 0,
            "last_bar_time": s.get("last_bar_time"), "paused": s.get("status") == "paused"}


# --------------------------------------------------------------------------- #
# Webhook payloads + delivery
# --------------------------------------------------------------------------- #
PLACEHOLDER = re.compile(r"\{\{\s*([\w.\-]+)\s*\}\}")


def parse_urls(text: str, strict=True) -> list[str]:
    urls = [u.strip() for u in re.split(r"[\n,]+", text or "") if u.strip() and not u.strip().startswith("#")]
    return [u for u in urls if re.match(r"^https?://", u)] if strict else urls


def account_out(r: dict) -> dict:
    r = dict(r)
    try:
        r["headers"] = json.loads(r.get("headers") or "{}")
    except ValueError:
        r["headers"] = {}
    return r


def targets(s: dict) -> list[dict]:
    """Where a strategy's orders go: the webhook URL(s) of each trading account it is set to, then its own URL(s).
    An account's headers are added to the strategy's for its URLs."""
    accs = {a["id"]: account_out(a) for a in db_exec("SELECT * FROM accounts")}
    out = []
    for aid in s.get("account_ids") or []:
        a = accs.get(aid)
        for u in parse_urls(a["webhooks"]) if a else []:
            out.append({"url": u, "headers": {**(s.get("headers") or {}), **a["headers"]}, "account": a})
    for u in parse_urls(s.get("webhooks") or ""):
        out.append({"url": u, "headers": s.get("headers") or {}, "account": None})
    return out


def account_vars(v: dict, a: dict | None) -> dict:
    """Signal fields for one account: {{account}} (its account ID, also in the default body when set),
    {{account.name}}, {{account.broker}}."""
    if not a:
        return v
    v = {**v, "account.name": a.get("name") or "", "account.broker": a.get("broker") or "",
         "account.id": a.get("account_id") or ""}
    if a.get("account_id"):
        v.setdefault("account", a["account_id"])
    return v


def send(s: dict, tg: list[dict], v: dict) -> list[dict]:
    """Deliver one signal to every target: each account gets the body with its own account fields."""
    groups: dict = {}
    for t in tg:
        a = t["account"]
        body = build_body(s, account_vars(v, a))
        key = (a["id"] if a else None, body, json.dumps(t["headers"], sort_keys=True))
        groups.setdefault(key, (body, t["headers"], a, []))[3].append(t["url"])
    out = []
    for body, hdrs, a, urls in groups.values():
        for d in deliver(urls, body, hdrs):
            d["account"] = a["name"] if a else None
            out.append(d)
    return out


def signal_vars(s: dict, sig: dict, bar_time: str, idx: int) -> dict:
    meta = SOURCES.get(s["source"], {})
    v = {
        "strategy": s["name"], "strategy_id": s.get("id"),
        "signal_id": f'{s.get("id") or "test"}-{bar_time}-{idx}',
        "exchange": meta.get("exchange"), "asset": meta.get("asset"),
        "source": s["source"], "timeframe": s["timeframe"],
        "bar_time": bar_time, "time": now_iso(),
    }
    for k, val in sig.items():
        if k == "position_after":
            v["position"] = val
        elif k != "bar_time":
            v[k] = val
    for k, val in (s.get("params") or {}).items():
        v[f"param.{k}"] = val
    # what a receiver such as I-QUANTS reads: `id` lets it drop a retried delivery, `assetClass` says stock, option or crypto
    v.setdefault("id", v["signal_id"])
    if v.get("asset") in ("stock", "option", "crypto"):
        v.setdefault("assetClass", v["asset"])
    return v


def _fmt(v) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() else repr(round(v, 10))
    if isinstance(v, int):
        return str(v)
    if isinstance(v, (dict, list)):
        return json.dumps(v)
    return json.dumps(str(v))[1:-1]   # escaped, safe inside a JSON string


def build_body(s: dict, v: dict) -> str:
    tpl = (s.get("payload_template") or "").strip()
    if not tpl:
        return json.dumps({k: val for k, val in v.items() if not k.startswith(("param.", "account."))}, default=str)
    def sub(m):
        val = v.get(m.group(1))
        in_quotes = m.start() > 0 and tpl[m.start() - 1] == '"'
        if val is None and not in_quotes:
            return "null"          # keeps  "qty": {{missing}}  valid JSON
        if in_quotes and isinstance(val, (dict, list)):
            return json.dumps(json.dumps(val))[1:-1]
        return _fmt(val)
    return PLACEHOLDER.sub(sub, tpl)


def deliver(urls: list[str], body: str, headers: dict) -> list[dict]:
    try:
        json.loads(body)
        ctype = "application/json"
    except ValueError:
        ctype = "text/plain; charset=utf-8"
    hdrs = {"Content-Type": ctype, "User-Agent": "py-signal-hub/1.0", **{str(k): str(v) for k, v in headers.items()}}
    out = []
    for url in urls:
        rec = {"url": url, "ok": False, "status": None, "response": ""}
        for attempt in (1, 2):
            try:
                r = requests.post(url, data=body.encode(), headers=hdrs, timeout=WEBHOOK_TIMEOUT)
                rec.update(status=r.status_code, ok=r.ok, response=r.text[:500])
                if r.status_code < 500:
                    break
            except requests.RequestException as e:
                rec.update(status=None, ok=False, response=f"{type(e).__name__}: {e}"[:500])
            if attempt == 1:
                time.sleep(1.5)
        out.append(rec)
    return out


STATUS = {0: "stopped", 1: "live", 2: "paused"}


def _f(v):
    try:
        f = float(v)
        return None if f != f else f
    except (TypeError, ValueError):
        return None


def classify(sig: dict, before: float, after: float) -> str:
    """entry / exit / reverse / signal — what this order does to the strategy's position."""
    a = sig.get("action")
    if a == "open":
        return "entry"
    if a == "close" and (sig.get("legs") or sig.get("asset") == "option"):
        return "exit"
    if abs(after - before) < 1e-12:
        return "signal"
    if before == 0:
        return "entry"
    if after == 0:
        return "exit"
    if after * before < 0:
        return "reverse"
    return "entry" if abs(after) > abs(before) else "exit"


def realized(sig: dict, before: float, after: float, avg):
    """Average-cost accounting. Returns (new_avg_price, realized_pnl or None). Options use a 100x multiplier."""
    mult = 100 if (sig.get("legs") or sig.get("asset") == "option") else 1
    if sig.get("legs"):  # multi-leg spread: the close signal carries P&L per share
        if sig.get("action") == "close":
            pps, q = _f(sig.get("pnl_per_share")), _f(sig.get("qty")) or 0
            return None, (round(pps * mult * q, 4) if pps is not None else None)
        return _f(sig.get("price")), None
    px = _f(sig.get("price"))
    if abs(after - before) < 1e-12:
        return avg, None
    if px is None:
        return (avg if after else None), None
    if before == 0 or (after * before > 0 and abs(after) > abs(before)):      # opening / adding
        if before == 0 or avg is None:
            return px, None
        return (avg * abs(before) + px * (abs(after) - abs(before))) / abs(after), None
    closed = abs(before) if (after == 0 or after * before < 0) else abs(before) - abs(after)
    pnl = None if avg is None else round((px - avg) * closed * (1 if before > 0 else -1) * mult, 4)
    return (None if after == 0 else (px if after * before < 0 else avg)), pnl


def realized_net(sig: dict, before: float, after: float, avg, fee, entry_fee=None):
    """realized() with fees: the opening part's fee goes into the average cost, the closing part's is
    taken off the P&L. Multi-leg: the close's P&L loses its own fee and the opening order's (entry_fee)."""
    if not fee:
        return realized(sig, before, after, avg)
    if sig.get("legs"):
        new_avg, pnl = realized(sig, before, after, avg)
        if pnl is not None:
            pnl = round(pnl - fee - (entry_fee or 0), 4)
        return new_avg, pnl
    px = _f(sig.get("price"))
    if px is None or abs(after - before) < 1e-12:
        return realized(sig, before, after, avg)
    mult = 100 if sig.get("asset") == "option" else 1
    reducing = before != 0 and not (after * before > 0 and abs(after) > abs(before))
    closed = (abs(before) if (after == 0 or after * before < 0) else abs(before) - abs(after)) if reducing else 0.0
    opened = abs(after) if (before == 0 or after * before < 0) else (abs(after) - abs(before) if not reducing else 0.0)
    fee_close = fee * closed / (closed + opened)
    fee_open = fee - fee_close
    px_open = px + (fee_open / (opened * mult) if opened else 0) * (1 if after > 0 else -1)   # cost incl. fee
    if not reducing:                                         # opening / adding
        if before == 0 or avg is None:
            return px_open, None
        return (avg * abs(before) + px_open * opened) / abs(after), None
    pnl = None if avg is None else round((px - avg) * closed * (1 if before > 0 else -1) * mult - fee_close, 4)
    return (None if after == 0 else (px_open if after * before < 0 else avg)), pnl


def record_order(s, sig, bar_time, idx, origin, pos_before, avg, urls, blocked=False):
    """Send one signal to the webhook(s) (unless blocked) and store it as an order record."""
    from engine import apply_position
    pos_after = pos_before if blocked else float(sig.get("position_after", pos_before) or 0)
    hypo_after = apply_position(pos_before, sig) if blocked else pos_after
    kind = classify(sig, pos_before, hypo_after)
    v = signal_vars(s, sig, bar_time, idx)
    body = build_body(s, account_vars(v, urls[0]["account"] if urls else None))   # the stored payload: first target's
    if blocked:
        dl, status = [], "skipped"
        new_avg, pnl, fee = avg, None, None
    else:
        dl = send(s, urls, v) if urls else []
        status = "sent" if dl and all(d["ok"] for d in dl) else ("no_webhook" if not urls else "failed")
        fee = order_fee(s.get("fees") or {}, sig)
        entry_fee = None
        if fee and sig.get("legs") and sig.get("action") == "close":   # a spread's opening fee, from its open order
            r = db_exec("SELECT fee FROM signals WHERE strategy_id=? AND legs IS NOT NULL AND action='open' "
                        "AND status!='skipped' ORDER BY id DESC LIMIT 1", (s["id"],), one=True)
            entry_fee = (r or {}).get("fee")
        new_avg, pnl = realized_net(sig, pos_before, pos_after, avg, fee, entry_fee)
    order_type = "mleg" if sig.get("legs") else ("limit" if sig.get("limit_price") is not None else "market")
    reason = sig.get("reason") or sig.get("skip_reason") or sig.get("comment") or sig.get("note")
    db_exec("INSERT INTO signals(strategy_id,strategy_name,created_at,bar_time,action,symbol,qty,price,payload,deliveries,ok,"
            "kind,status,reason,position_before,position_after,pnl,order_type,legs,origin,asset,fee)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (s["id"], s["name"], now_iso(), bar_time, sig.get("action"), str(sig.get("symbol")), str(sig.get("qty")),
             _f(sig.get("price")), body, json.dumps(dl), int(status == "sent"), kind, status, reason,
             pos_before, pos_after if not blocked else hypo_after, pnl, order_type,
             json.dumps(sig.get("legs")) if sig.get("legs") else None, origin,
             sig.get("asset") or SOURCES.get(s["source"], {}).get("asset"), fee))
    log(f"#{s['id']} {s['name']}: [{origin}] {status.upper()} {kind} {sig.get('action')} {sig.get('symbol')} "
        f"x{sig.get('qty')}" + (f" pnl {pnl:+.2f}" if pnl is not None else "") +
        ("" if blocked else " -> " + (", ".join(str(d["status"]) for d in dl) or "no webhook")))
    fail = None
    if status in ("failed", "no_webhook"):
        fail = "No webhook URL or trading account set" if status == "no_webhook" else \
            " | ".join(f'{d["url"]}: {d["status"]} {d["response"][:120]}' for d in dl if not d["ok"])
    return pos_after, new_avg, {"signal": sig, "payload": body, "deliveries": dl, "status": status,
                                "kind": kind, "pnl": pnl, "fail": fail}


def _claim(sid, wait=0.0) -> bool:
    """Mark a strategy as running; optionally wait for an in-flight run to finish."""
    deadline = time.time() + wait
    while True:
        with _run_lock:
            if sid not in RUNNING:
                RUNNING.add(sid)
                return True
        if time.time() >= deadline:
            return False
        time.sleep(0.25)


def process_live(sid: int, origin: str = "auto") -> dict:
    """Evaluate the newest closed bar; send any signals; persist state. Never sends the same bar twice."""
    if not _claim(sid):
        return {"ok": False, "error": "This strategy is already running"}
    try:
        s = get_strategy(sid)
        if not s:
            return {"ok": False, "error": "Strategy not found"}
        res = run_engine(make_job(s, "live"), RUN_TIMEOUT)
        ts = now_iso()
        pending = RETRY_AT.pop(sid, None)                     # this run does the work of a pending retry
        tries = pending[1] if pending and origin == "retry" else 0
        if not res.get("ok"):
            err = res.get("error") or "error"
            if "HTTP 429" in err and origin in ("auto", "retry") and tries < RATE_LIMIT_RETRIES:
                at = (time.time() // 60 + 1) * 60 + 3          # limits like Tiger's reset each minute
                RETRY_AT[sid] = (at, tries + 1)
                err = (f"Data rate limit reached (HTTP 429) — trying again at "
                       f"{datetime.fromtimestamp(at, timezone.utc).strftime('%H:%M:%S')} UTC "
                       f"(try {tries + 2} of {RATE_LIMIT_RETRIES + 1}). {err}")
            db_exec("UPDATE strategies SET last_run=?, last_error=? WHERE id=?", (ts, err[:2000], sid))
            log(f"#{sid} {s['name']}: ERROR {err}")
            return res
        last_px = res.get("close") if isinstance(res.get("close"), (int, float)) else None   # for unrealized P&L
        if res.get("skipped"):
            db_exec("UPDATE strategies SET last_run=?, last_price=COALESCE(?, last_price), "
                    "last_price_at=CASE WHEN ? IS NULL THEN last_price_at ELSE ? END WHERE id=?", (ts, last_px, last_px, ts, sid))
            return res
        bar_time, urls, sent, failures = res["bar_time"], targets(s), [], []
        pos, avg = float(s.get("position") or 0), s.get("avg_price")
        for i, sig in enumerate(res.get("signals") or []):
            pos, avg, rec = record_order(s, sig, bar_time, i, "auto" if origin == "retry" else origin, pos, avg, urls)
            sent.append(rec)
            if rec["fail"]:
                failures.append(rec["fail"])
        for j, sig in enumerate(res.get("blocked") or []):
            record_order(s, sig, bar_time, 100 + j, "auto" if origin == "retry" else origin, pos, avg, urls, blocked=True)
        db_exec("UPDATE strategies SET state=?, position=?, avg_price=?, last_bar_time=?, last_run=?, last_error=?, "
                "last_price=COALESCE(?, last_price), last_price_at=CASE WHEN ? IS NULL THEN last_price_at ELSE ? END WHERE id=?",
                (json.dumps(res.get("state") or {}), res.get("position") or 0, avg, bar_time, ts,
                 ("Webhook failed — " + " | ".join(failures))[:2000] if failures else None, last_px, last_px, ts, sid))
        res["deliveries"] = sent
        return res
    except Exception as e:  # keep the scheduler alive no matter what
        traceback.print_exc()
        db_exec("UPDATE strategies SET last_run=?, last_error=? WHERE id=?", (now_iso(), str(e)[:2000], sid))
        return {"ok": False, "error": str(e)}
    finally:
        RUNNING.discard(sid)


def has_open_position(s: dict) -> bool:
    st = s.get("state") or {}
    return abs(float(s.get("position") or 0)) > 1e-12 or bool(st.get("spread")) or bool(st.get("contract"))


def fallback_close(s: dict) -> list[dict]:
    """Close-all orders built without the engine (used if the engine itself fails)."""
    st, pos, out = s.get("state") or {}, float(s.get("position") or 0), []
    sp = st.get("spread")
    if sp:
        flip = lambda side: "sell" if side == "buy" else "buy"
        out.append({"action": "close", "symbol": s["symbol"], "qty": sp.get("qty", 1), "asset": "option",
                    "order_class": "mleg", "strategy_type": sp.get("name"), "expiry": sp.get("expiry"),
                    "legs": [{**l, "side": flip(l["side"]), "position_intent": flip(l["side"]) + "_to_close",
                              "expiry": sp.get("expiry")} for l in sp.get("legs", [])],
                    "reason": "strategy stopped", "price": None, "position_after": 0.0})
    c = st.get("contract")
    if isinstance(c, dict) and c.get("symbol"):
        out.append({"action": "close", "symbol": c["symbol"], "qty": c.get("qty", 1), "asset": "option",
                    "reason": "strategy stopped", "price": None, "position_after": 0.0})
    if not out and abs(pos) > 1e-12:
        out.append({"action": "close", "symbol": s["symbol"], "qty": abs(pos), "side": "long" if pos > 0 else "short",
                    "reason": "strategy stopped", "price": None, "position_after": 0.0})
    return out


def stop_and_close(sid: int, origin: str = "stop") -> dict:
    """Stop the strategy, then send close orders for everything it holds and reset it."""
    db_exec("UPDATE strategies SET enabled=0 WHERE id=?", (sid,))      # no new scheduled runs from here on
    if not _claim(sid, wait=RUN_TIMEOUT + 15):                          # let an in-flight run finish first
        return {"ok": False, "error": "Strategy is busy — stopped, but positions were not closed. Try Stop again."}
    try:
        s = get_strategy(sid)
        if not s:
            return {"ok": False, "error": "Strategy not found"}
        if not has_open_position(s):
            db_exec("UPDATE strategies SET state='{}', position=0, avg_price=NULL, last_error=NULL WHERE id=?", (sid,))
            return {"ok": True, "closed": [], "message": "No open positions"}
        res = run_engine(make_job(s, "stop"), RUN_TIMEOUT)
        sigs, note = (res.get("signals") or [], res.get("data_error")) if res.get("ok") else (fallback_close(s), res.get("error"))
        if res.get("ok") and not sigs:
            sigs = fallback_close(s)
        urls, pos, avg, out, failures = targets(s), float(s.get("position") or 0), s.get("avg_price"), [], []
        stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")   # unique signal_id per stop
        for i, sig in enumerate(sigs):
            sig.setdefault("position_after", 0.0)
            pos, avg, rec = record_order(s, sig, stamp, i, origin, pos, avg, urls)
            out.append(rec)
            if rec["fail"]:
                failures.append(rec["fail"])
        if failures:   # keep the position on record so Stop can be pressed again to retry the close
            db_exec("UPDATE strategies SET last_run=?, last_error=? WHERE id=?",
                    (stamp, ("Close order not delivered — position still open, press Stop again to retry. "
                             + " | ".join(failures))[:2000], sid))
        else:
            db_exec("UPDATE strategies SET state='{}', position=0, avg_price=NULL, last_run=?, last_error=NULL WHERE id=?",
                    (stamp, sid))
        return {"ok": not failures, "closed": out, "note": note, "logs": res.get("logs"),
                "error": ("Close order delivery failed: " + " | ".join(failures)) if failures else None}
    finally:
        RUNNING.discard(sid)


# --------------------------------------------------------------------------- #
# Scheduler: fire every enabled strategy a few seconds after each candle close
# --------------------------------------------------------------------------- #
# ---- Alpaca option data: live OPRA when the account allows it, else the free 15-min delayed "indicative" feed ----
OPT_FEED_FIXED = os.getenv("ALPACA_OPTIONS_FEED", "").strip()   # set in .env = that feed, no checking
_opt_feed = {"feed": OPT_FEED_FIXED or "indicative", "note": "set in .env" if OPT_FEED_FIXED else "not checked yet",
             "checked": None}


def check_options_feed():
    """Ask Alpaca once whether these keys may use OPRA. Strategy runs inherit the result through the environment."""
    if OPT_FEED_FIXED:
        return
    import engine
    hdr = engine._alpaca_headers()
    if not hdr:
        _opt_feed.update(feed="indicative", note="no Alpaca keys", checked=now_iso())
        return
    try:
        r = engine.HTTP.get(f"{ALPACA_DATA}/v1beta1/options/snapshots/SPY", params={"feed": "opra", "limit": 1},
                            headers=hdr, timeout=(5, 15))
    except Exception as e:
        _opt_feed.update(note=f"check failed: {type(e).__name__}", checked=now_iso())   # keep the current feed
        return
    if r.status_code == 200:
        feed, note = "opra", "live OPRA allowed for these keys"
    elif r.status_code in (401, 403):
        try:
            why = r.json().get("message") or r.text
        except ValueError:
            why = r.text
        feed, note = "indicative", f"live OPRA not allowed: {why}"[:200]
    else:
        _opt_feed.update(note=f"check failed: HTTP {r.status_code}", checked=now_iso())
        return
    if feed != _opt_feed["feed"]:
        log(f"Alpaca option data: {feed} ({note})")
    os.environ["ALPACA_OPTIONS_FEED"] = feed
    _opt_feed.update(feed=feed, note=note, checked=now_iso())


def options_feed_loop():
    while True:
        try:
            check_options_feed()
        except Exception:
            traceback.print_exc()
        time.sleep(6 * 3600)


def scheduler_loop():
    last_slot: dict[int, int] = {}
    log("scheduler started")
    while True:
        try:
            now = time.time()
            open_now = us_regular_hours(close_grace_min=10)   # the 3:55 PM candle closes at 4:00 PM
            for r in db_exec("SELECT id, timeframe, source FROM strategies WHERE enabled IN (1, 2)"):
                sid = r["id"]
                if r["source"] in REGULAR_HOURS_SOURCES and not open_now:
                    RETRY_AT.pop(sid, None)
                    continue   # no new candles outside 9:30 AM-4:00 PM New York: don't load the shared Tiger service
                due = RETRY_AT.get(sid)
                if due and now >= due[0] and sid not in RUNNING:
                    RETRY_AT[sid] = (float("inf"), due[1])   # submitted; process_live picks up the count
                    POOL.submit(process_live, sid, "retry")
                    continue
                # check at least every 15 min, so session-aligned bars (stocks 1h/4h/1d) are caught
                step = min(TF_SECONDS.get(r["timeframe"], 300), 900)
                slot = int(now // step * step)
                if now - slot < SETTLE_SECONDS or last_slot.get(sid) == slot or sid in RUNNING:
                    continue
                last_slot[sid] = slot
                POOL.submit(process_live, sid)
        except Exception:
            traceback.print_exc()
        time.sleep(1)


# --------------------------------------------------------------------------- #
# HTTP API
# --------------------------------------------------------------------------- #
def api_meta(_h, _b, _q):
    return {
        "sources": [{"id": k, **v} for k, v in SOURCES.items()],
        "timeframes": list(TF_SECONDS),
        "alpaca_keys": bool(os.getenv("ALPACA_KEY_ID") and os.getenv("ALPACA_SECRET_KEY")),
        "auth": bool(ADMIN_TOKEN), "scheduler": SCHEDULER_ON, "server_time": now_iso(),
        # for the header chips' detail cards: no secret is sent, only the last 4 characters of the key ID
        "alpaca": {"key_hint": (os.getenv("ALPACA_KEY_ID") or "")[-4:],
                   "data_host": ALPACA_DATA.split("//")[-1], "feed": os.getenv("ALPACA_FEED", "iex"),
                   "options_feed": _opt_feed["feed"], "options_feed_note": _opt_feed["note"],
                   "options_feed_checked": _opt_feed["checked"]},
        "settle_seconds": SETTLE_SECONDS, "regular_hours_sources": sorted(REGULAR_HOURS_SOURCES),
        "tiger_bars": bool(TIGER_BARS),
    }


def api_list(_h, _b, _q):
    return [row_out(r) for r in db_exec("SELECT * FROM strategies ORDER BY id")]


def api_create(_h, b, _q):
    s = clean_strategy(b)
    ts = now_iso()
    sid = db_exec("INSERT INTO strategies(name,code,source,symbol,timeframe,lookback,params,webhooks,headers,"
                  "payload_template,enabled,fees,capital,account_ids,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (s["name"], s["code"], s["source"], s["symbol"], s["timeframe"], s["lookback"],
                   json.dumps(s["params"]), s["webhooks"], json.dumps(s["headers"]), s["payload_template"],
                   int(s["enabled"]), json.dumps(s["fees"]), s["capital"], json.dumps(s["account_ids"]), ts, ts))
    return get_strategy(sid)


# The settings a save can change. Each save keeps the previous ones, so it can be compared and restored.
VERSION_KEYS = ("name", "code", "source", "symbol", "timeframe", "lookback", "params", "webhooks", "headers",
                "payload_template", "fees", "capital", "account_ids")
KEEP_VERSIONS = 30


def version_of(s: dict) -> dict:
    v = {k: s.get(k) for k in VERSION_KEYS}
    v["capital"] = float(v["capital"]) if v.get("capital") else None
    v["lookback"] = int(v["lookback"] or 300)
    v["account_ids"] = list(v.get("account_ids") or [])
    return v


def api_update(_h, b, _q, sid, note="before save"):
    old = get_strategy(sid)
    if not old:
        raise ApiError(404, "Strategy not found")
    s = clean_strategy(b)
    s["capital"] = s["capital"] if "capital" in b else old.get("capital")   # a client that doesn't send it keeps it
    if "account_ids" not in b:      # an older version (restore) or client without accounts keeps them
        s["account_ids"] = old.get("account_ids") or []
    # changing the market means old state / bar pointer no longer apply; refuse it (before saving) while a position is open
    market_changed = any(old[k] != s[k] for k in ("source", "symbol", "timeframe"))
    if market_changed and has_open_position(old):
        raise ApiError(409, "Stop the strategy (closing its positions) before changing source, symbol or timeframe.")
    before, after = version_of(old), version_of(s)
    if before == after:
        return old          # nothing changed: no new version
    db_exec("INSERT INTO strategy_versions(strategy_id, saved_at, note, data) VALUES(?,?,?,?)",
            (sid, old.get("updated_at") or old.get("created_at") or now_iso(), note, json.dumps(before)))
    db_exec("DELETE FROM strategy_versions WHERE strategy_id=? AND id NOT IN "
            "(SELECT id FROM strategy_versions WHERE strategy_id=? ORDER BY id DESC LIMIT ?)", (sid, sid, KEEP_VERSIONS))
    db_exec("UPDATE strategies SET name=?,code=?,source=?,symbol=?,timeframe=?,lookback=?,params=?,webhooks=?,"
            "headers=?,payload_template=?,fees=?,capital=?,account_ids=?,updated_at=? WHERE id=?",
            (s["name"], s["code"], s["source"], s["symbol"], s["timeframe"], s["lookback"], json.dumps(s["params"]),
             s["webhooks"], json.dumps(s["headers"]), s["payload_template"], json.dumps(s["fees"]), s["capital"],
             json.dumps(s["account_ids"]), now_iso(), sid))
    if market_changed:
        db_exec("UPDATE strategies SET state='{}', position=0, avg_price=NULL, last_bar_time=NULL WHERE id=?", (sid,))
    return get_strategy(sid)


def api_fees(_h, b, _q):
    """Fee settings: put one set of fees on several strategies. Body {"fees": {...}, "ids": [1, 2]}.
    Each strategy whose fees change keeps its previous settings in History. Past order records keep their fees."""
    if not isinstance(b, dict):
        raise ApiError(400, "JSON object expected")
    fees, ids = clean_fees(b.get("fees")), b.get("ids")
    if not isinstance(ids, list) or not ids or not all(isinstance(i, int) for i in ids):
        raise ApiError(400, "Choose at least one strategy")
    olds = [get_strategy(i) for i in dict.fromkeys(ids)]
    if not all(olds):
        raise ApiError(404, "Strategy not found")
    updated = []
    for old in olds:
        if (old.get("fees") or {}) == fees:
            continue
        db_exec("INSERT INTO strategy_versions(strategy_id, saved_at, note, data) VALUES(?,?,?,?)",
                (old["id"], old.get("updated_at") or old.get("created_at") or now_iso(), "before fee settings",
                 json.dumps(version_of(old))))
        db_exec("DELETE FROM strategy_versions WHERE strategy_id=? AND id NOT IN "
                "(SELECT id FROM strategy_versions WHERE strategy_id=? ORDER BY id DESC LIMIT ?)",
                (old["id"], old["id"], KEEP_VERSIONS))
        db_exec("UPDATE strategies SET fees=?, updated_at=? WHERE id=?", (json.dumps(fees), now_iso(), old["id"]))
        updated.append(old["id"])
    if updated:
        log(f"fee settings {fees or 'none'} -> strategies {updated}")
    return {"fees": fees, "updated": updated, "unchanged": [o["id"] for o in olds if o["id"] not in updated]}


def api_versions(_h, _b, _q, sid):
    """Earlier saved settings of a strategy, newest first. saved_at = when that version was saved."""
    if not get_strategy(sid):
        raise ApiError(404, "Strategy not found")
    rows = db_exec("SELECT id, saved_at, note, data FROM strategy_versions WHERE strategy_id=? ORDER BY id DESC", (sid,))
    return [{**r, "data": json.loads(r["data"])} for r in rows]


def api_restore(_h, _b, _q, sid, vid):
    """Put an earlier version back. The settings it replaces become a version too, so a restore can be undone."""
    r = db_exec("SELECT data FROM strategy_versions WHERE id=? AND strategy_id=?", (vid, sid), one=True)
    if not r:
        raise ApiError(404, "Version not found")
    return api_update(_h, json.loads(r["data"]), _q, sid, note="before restore")


def api_delete(_h, _b, _q, sid):
    s = get_strategy(sid)
    if not s:
        raise ApiError(404, "Strategy not found")
    res = stop_and_close(sid, origin="delete") if has_open_position(s) else {"ok": True}
    if not res.get("ok") and res.get("error") and "busy" in res["error"]:
        raise ApiError(409, res["error"])
    db_exec("DELETE FROM strategies WHERE id=?", (sid,))   # order records are kept
    db_exec("DELETE FROM strategy_versions WHERE strategy_id=?", (sid,))
    return {"ok": True, "stop": res}


def api_status(_h, b, _q, sid):
    """live / paused / stopped. Stopped closes every open position first."""
    if not get_strategy(sid):
        raise ApiError(404, "Strategy not found")
    want = str((b or {}).get("status") or "").lower()
    if want not in ("live", "paused", "stopped"):
        raise ApiError(400, "status must be live, paused or stopped")
    stop = None
    if want == "stopped":
        stop = stop_and_close(sid)
    else:
        db_exec("UPDATE strategies SET enabled=?, last_error=NULL WHERE id=?", (1 if want == "live" else 2, sid))
    log(f"#{sid}: status -> {want}")
    return {"strategy": get_strategy(sid), "stop": stop}


def api_enable(h, b, q, sid):   # kept for compatibility: true = live, false = stop (closes positions)
    return api_status(h, {"status": "live" if (b or {}).get("enabled") else "stopped"}, q, sid)


def api_reset(_h, _b, _q, sid):
    db_exec("UPDATE strategies SET state='{}', position=0, avg_price=NULL, last_bar_time=NULL, last_error=NULL WHERE id=?", (sid,))
    return get_strategy(sid)


def api_run(_h, _b, _q, sid):
    if not get_strategy(sid):
        raise ApiError(404, "Strategy not found")
    return process_live(sid, origin="manual")


def api_test(_h, b, _q):
    s = clean_strategy(b)
    mode = "replay" if (b or {}).get("mode") == "replay" else "test"
    sid = (b or {}).get("id")
    saved = get_strategy(int(sid)) if sid else None
    if saved and mode == "test":   # use the live state/position so position-aware logic is realistic
        s["state"], s["position"] = saved["state"], saved["position"]
    s["id"] = sid
    res = run_engine(make_job(s, mode), REPLAY_TIMEOUT if mode == "replay" else RUN_TIMEOUT)
    for i, sig in enumerate((res.get("signals") or [])[-50:]):
        sig["payload"] = build_body(s, signal_vars(s, sig, sig.get("bar_time") or res.get("bar_time"), i))
    return res


TEST_COMMENT = "TEST signal from Quant Hub — ignore"


def api_webhook_test(_h, b, _q):
    """Send one test signal to the form's webhook(s). Body: the strategy form, plus optional "signal" (the signal to
    send: action, qty, price, …, e.g. one from a test run) and "dry": true to only build the payload. Nothing is
    stored, the strategy's position is not changed and the signal is marked "test": true."""
    s = clean_strategy(b)
    tg = targets(s)
    urls = [t["url"] for t in tg]
    if not urls and not b.get("dry"):
        raise ApiError(400, "Choose a trading account or add a webhook URL first")
    if isinstance(b.get("id"), int) and db_exec("SELECT id FROM strategies WHERE id=?", (b["id"],), one=True):
        s["id"] = b["id"]
    given = b.get("signal") if isinstance(b.get("signal"), dict) else {}
    sig = {"action": "buy", "symbol": s["symbol"], "qty": s["params"].get("qty", 1), "price": 0,
           "comment": TEST_COMMENT, "position_after": 0}
    sig.update({k: v for k, v in given.items() if k not in ("payload", "deliveries")})
    action = str(sig.get("action") or "").strip().lower()
    if not action or len(action) > 20:
        raise ApiError(400, "Choose an action")
    sig["action"] = action
    for k in ("qty", "price"):
        if sig.get(k) not in (None, ""):
            f = _f(sig[k])
            if f is None:
                raise ApiError(400, f"{k} must be a number")
            sig[k] = int(f) if f.is_integer() else f
    sig["comment"] = str(sig.get("comment") or TEST_COMMENT)[:200]
    sig["test"] = True
    bar_time = sig.pop("bar_time", None) or now_iso()
    v = signal_vars(s, sig, bar_time, 0)
    body = build_body(s, account_vars(v, tg[0]["account"] if tg else None))
    accounts = [t["account"]["name"] if t["account"] else None for t in tg]
    if b.get("dry"):
        return {"payload": body, "urls": urls, "accounts": accounts, "deliveries": []}
    log(f"test webhook ({s['name'] or 'unsaved'}): {action} {sig.get('symbol')} -> {len(urls)} URL(s)")
    return {"payload": body, "urls": urls, "accounts": accounts, "deliveries": send(s, tg, v)}


_hot_cache: dict[str, tuple[float, dict]] = {}


_ticker_cache = {"t": 0.0, "res": None, "busy": False}
_ticker_lock = threading.Lock()


def _ticker_ttl() -> int:
    """Seconds between price-tape refreshes. Tiger is shared and rate-limited, and has no candles outside
    9:30 AM-4:00 PM New York, so refresh every 2 min in regular hours and every 15 min otherwise."""
    return 120 if us_regular_hours(close_grace_min=10) else 900


def _ticker_refresh():
    try:
        res = fetch_ticker()
    except Exception as e:  # never let the tape break the page
        res = {"items": [], "errors": [f"tape: {e}"[:200]], "time": now_iso()}
    with _ticker_lock:
        old = _ticker_cache["res"]
        if old and res["items"]:   # keep the last good price of any symbol that failed this time
            got = {i["symbol"] for i in res["items"]}
            res["items"] = [{**i, "stale": True} for i in old["items"] if i["symbol"] not in got] + res["items"]
            order = [i["symbol"] for i in old["items"]]
            res["items"].sort(key=lambda i: order.index(i["symbol"]) if i["symbol"] in order else 99)
        if res["items"] or not old:
            _ticker_cache["res"] = res
            _ticker_cache["t"] = time.time()
        else:   # everything failed: keep the old prices, try again in 2 min
            _ticker_cache["res"] = {**old, "errors": res["errors"]}
            _ticker_cache["t"] = time.time() - _ticker_ttl() + 120
        _ticker_cache["busy"] = False


def api_ticker(_h, _b, _q):
    """Header price tape, shared by every open page. Answers from the cache at once and refreshes in the background."""
    with _ticker_lock:
        first = _ticker_cache["res"] is None
        stale = time.time() - _ticker_cache["t"] > _ticker_ttl()
        start = (first or stale) and not _ticker_cache["busy"]
        if start:
            _ticker_cache["busy"] = True
    if start and first:
        _ticker_refresh()
    elif start:
        threading.Thread(target=_ticker_refresh, daemon=True).start()
    return _ticker_cache["res"] or {"items": [], "errors": ["loading"], "time": now_iso()}


_quote_cache: dict = {}


def api_quote(_h, _b, q):
    """Quote for the search box. Kept 30 s per symbol (60 s while the market is closed) so a busy page
    does not use up the data provider's request limit."""
    raw = (q.get("symbol") or [""])[0]
    key = raw.strip().upper()
    hit = _quote_cache.get(key)
    if hit and time.time() - hit[0] < (30 if us_regular_hours() else 60):
        return hit[1]
    try:
        res = fetch_quote(raw)
    except ValueError as e:
        raise ApiError(400, str(e))
    except Exception as e:
        msg = str(e)
        if "429" in msg:
            msg = "Data rate limit reached (HTTP 429). Try again in a minute."
        elif "404" in msg or "not found" in msg.lower():
            msg = f"No prices for {key}. Check the symbol."
        raise ApiError(502, msg[:300])
    if len(_quote_cache) > 200:
        _quote_cache.clear()
    _quote_cache[key] = (time.time(), res)
    return res


_news_cache: dict = {}


def api_news(_h, _b, q):
    """Headlines for the Market page: ?symbols=NVDA,TQQQ (empty = all market news). Kept 5 minutes per list."""
    raw = (q.get("symbols") or [""])[0]
    syms = sorted({x.strip().upper() for x in raw.split(",") if x.strip()})[:20]
    key = ",".join(syms)
    hit = _news_cache.get(key)
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    try:
        items = fetch_news(syms, 30)
    except Exception as e:
        msg = str(e)
        if "429" in msg:
            msg = "News rate limit reached (HTTP 429). Try again in a minute."
        raise ApiError(502, msg[:300])
    res = {"symbols": syms, "items": items, "fetched_at": now_iso()}
    if len(_news_cache) > 100:
        _news_cache.clear()
    _news_cache[key] = (time.time(), res)
    return res


def api_hot(_h, _b, q):
    source = (q.get("source") or ["binance_spot"])[0]
    if source not in ("binance_spot", "binance_futures", "alpaca_crypto"):
        return {"source": source, "live": False, "symbols": []}
    hit = _hot_cache.get(source)
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    res = hot_symbols(source, 10)
    _hot_cache[source] = (time.time() if res["live"] else time.time() - 240, res)  # retry soon if not live
    return res


def api_signals(_h, _b, q):
    limit = max(1, min(int((q.get("limit") or ["100"])[0]), 1000))
    sid = (q.get("strategy_id") or [None])[0]
    if sid:
        rows = db_exec("SELECT * FROM signals WHERE strategy_id=? AND reset_at IS NULL ORDER BY id DESC LIMIT ?",
                       (int(sid), limit))
    else:
        rows = db_exec("SELECT * FROM signals WHERE reset_at IS NULL ORDER BY id DESC LIMIT ?", (limit,))
    for r in rows:
        r["deliveries"] = json.loads(r.get("deliveries") or "[]")
        r["legs"] = json.loads(r["legs"]) if r.get("legs") else None
    return rows


def _reset_scope(b) -> tuple[str, tuple]:
    if not isinstance(b, dict):
        raise ApiError(400, "JSON object expected")
    if b.get("all") is True:
        return "", ()
    sid = b.get("strategy_id")
    if not isinstance(sid, int):
        raise ApiError(400, "Give strategy_id, or all: true")
    return " AND strategy_id=?", (sid,)


def api_signals_reset(_h, b, _q):
    """Reset order records: hide them from Order records (one strategy, or all: true). Nothing is deleted, so it can
    be undone with /api/signals/restore. Body {"strategy_id": 1} or {"all": true}; "dry": true only counts them.
    Strategies, positions and live trading are not affected."""
    where, args = _reset_scope(b)
    n = db_exec(f"SELECT COUNT(*) AS n FROM signals WHERE reset_at IS NULL{where}", args, one=True)["n"]
    if b.get("dry") or not n:
        return {"count": n, "reset_at": None}
    ts = now_iso()
    db_exec(f"UPDATE signals SET reset_at=? WHERE reset_at IS NULL{where}", (ts, *args))
    log(f"order records reset ({'all' if not args else 'strategy ' + str(args[0])}): {n}")
    return {"count": n, "reset_at": ts}


def api_signals_restore(_h, b, _q):
    """Undo a reset: bring back the records hidden at reset_at (same scope as the reset)."""
    where, args = _reset_scope(b)
    ts = b.get("reset_at")
    if not isinstance(ts, str) or not ts:
        raise ApiError(400, "reset_at required")
    n = db_exec(f"SELECT COUNT(*) AS n FROM signals WHERE reset_at=?{where}", (ts, *args), one=True)["n"]
    db_exec(f"UPDATE signals SET reset_at=NULL WHERE reset_at=?{where}", (ts, *args))
    if n:
        log(f"order records restored: {n}")
    return {"count": n}


# ---- trading accounts: a named place to send orders (a webhook URL, e.g. one I-QUANTS account) ----
def clean_account(b) -> dict:
    if not isinstance(b, dict):
        raise ApiError(400, "JSON object expected")
    a = {"name": str(b.get("name") or "").strip()[:80], "broker": str(b.get("broker") or "").strip()[:60],
         "webhooks": str(b.get("webhooks") or "").strip(), "account_id": str(b.get("account_id") or "").strip()[:80],
         "headers": b.get("headers") or {}}
    if not a["name"]:
        raise ApiError(400, "Give the account a name")
    if not isinstance(a["headers"], dict):
        raise ApiError(400, "Headers must be a JSON object")
    urls = parse_urls(a["webhooks"], strict=False)
    if not urls:
        raise ApiError(400, "Add the account's webhook URL")
    for u in urls:
        if not re.match(r"^https?://", u):
            raise ApiError(400, f"Webhook URL must start with http:// or https:// — {u}")
    return a


def _account_users() -> dict[int, list[str]]:
    users: dict[int, list[str]] = {}
    for r in db_exec("SELECT name, account_ids FROM strategies"):
        for aid in clean_account_ids(r.get("account_ids"), check=False):
            users.setdefault(aid, []).append(r["name"])
    return users


def api_accounts(_h, _b, _q):
    users = _account_users()
    return [{**account_out(r), "used_by": users.get(r["id"], [])} for r in db_exec("SELECT * FROM accounts ORDER BY id")]


def api_account_create(_h, b, _q):
    a, ts = clean_account(b), now_iso()
    aid = db_exec("INSERT INTO accounts(name,broker,webhooks,account_id,headers,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                  (a["name"], a["broker"], a["webhooks"], a["account_id"], json.dumps(a["headers"]), ts, ts))
    log(f"trading account added: {a['name']}")
    return {**account_out(db_exec("SELECT * FROM accounts WHERE id=?", (aid,), one=True)), "used_by": []}


def api_account_update(_h, b, _q, aid):
    if not db_exec("SELECT id FROM accounts WHERE id=?", (aid,), one=True):
        raise ApiError(404, "Account not found")
    a = clean_account(b)
    db_exec("UPDATE accounts SET name=?,broker=?,webhooks=?,account_id=?,headers=?,updated_at=? WHERE id=?",
            (a["name"], a["broker"], a["webhooks"], a["account_id"], json.dumps(a["headers"]), now_iso(), aid))
    log(f"trading account changed: {a['name']}")
    return {**account_out(db_exec("SELECT * FROM accounts WHERE id=?", (aid,), one=True)),
            "used_by": _account_users().get(aid, [])}


def api_account_delete(_h, _b, _q, aid):
    r = db_exec("SELECT name FROM accounts WHERE id=?", (aid,), one=True)
    if not r:
        raise ApiError(404, "Account not found")
    users = _account_users().get(aid, [])
    if users:
        raise ApiError(409, f"{r['name']} is used by {', '.join(users)}. Choose another account there first.")
    db_exec("DELETE FROM accounts WHERE id=?", (aid,))
    log(f"trading account deleted: {r['name']}")
    return {"ok": True}


ROUTES = [
    ("GET", r"/api/meta", api_meta),
    ("GET", r"/api/strategies", api_list),
    ("POST", r"/api/strategies", api_create),
    ("PUT", r"/api/strategies/(\d+)", api_update),
    ("DELETE", r"/api/strategies/(\d+)", api_delete),
    ("GET", r"/api/strategies/(\d+)/versions", api_versions),
    ("POST", r"/api/strategies/(\d+)/versions/(\d+)/restore", api_restore),
    ("POST", r"/api/strategies/(\d+)/enable", api_enable),
    ("POST", r"/api/strategies/(\d+)/status", api_status),
    ("POST", r"/api/strategies/(\d+)/reset", api_reset),
    ("POST", r"/api/strategies/(\d+)/run", api_run),
    ("POST", r"/api/test", api_test),
    ("POST", r"/api/webhook-test", api_webhook_test),
    ("POST", r"/api/fees", api_fees),
    ("GET", r"/api/accounts", api_accounts),
    ("POST", r"/api/accounts", api_account_create),
    ("PUT", r"/api/accounts/(\d+)", api_account_update),
    ("DELETE", r"/api/accounts/(\d+)", api_account_delete),
    ("GET", r"/api/signals", api_signals),
    ("POST", r"/api/signals/reset", api_signals_reset),
    ("POST", r"/api/signals/restore", api_signals_restore),
    ("GET", r"/api/hot-symbols", api_hot),
    ("GET", r"/api/quote", api_quote),
    ("GET", r"/api/news", api_news),
    ("GET", r"/api/ticker", api_ticker),
]


class Handler(BaseHTTPRequestHandler):
    server_version = "PySignalHub/1.0"

    def log_message(self, fmt, *args):  # quieter access log
        if os.getenv("ACCESS_LOG") == "1":
            super().log_message(fmt, *args)

    def _send(self, status, payload, ctype="application/json"):
        data = payload if isinstance(payload, bytes) else json.dumps(payload, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _handle(self, method):
        url = urlparse(self.path)
        path = re.sub(r"/+$", "", url.path) or "/"
        if path.endswith("/healthz"):
            return self._send(200, {"ok": True, "time": now_iso()})
        # everything that isn't the API serves the page (works behind any URL prefix)
        if "/api/" not in path + "/":
            if method != "GET":
                return self._send(404, {"detail": "Not found"})
            page = (BASE / "static" / "index.html").read_bytes()
            return self._send(200, page, "text/html; charset=utf-8")
        api_path = path[path.find("/api/"):] if "/api/" in path else path[path.find("/api"):]
        if ADMIN_TOKEN:
            token = self.headers.get("X-Admin-Token", "")
            if not hmac.compare_digest(token, ADMIN_TOKEN):
                return self._send(401, {"detail": "Admin token required"})
        body = None
        if method in ("POST", "PUT"):
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(n) if n else b""
            try:
                body = json.loads(raw or b"{}")
            except ValueError:
                return self._send(400, {"detail": "Invalid JSON body"})
        q = parse_qs(url.query)
        for m, pattern, fn in ROUTES:
            mt = re.fullmatch(pattern, api_path)
            if m == method and mt:
                try:
                    args = [int(g) for g in mt.groups()]
                    return self._send(200, fn(self, body, q, *args))
                except ApiError as e:
                    return self._send(e.status, {"detail": e.msg})
                except Exception as e:
                    traceback.print_exc()
                    return self._send(500, {"detail": f"{type(e).__name__}: {e}"})
        return self._send(404, {"detail": "Not found"})

    def do_GET(self): self._handle("GET")
    def do_POST(self): self._handle("POST")
    def do_PUT(self): self._handle("PUT")
    def do_DELETE(self): self._handle("DELETE")


def main():
    init_db()
    if not ADMIN_TOKEN:
        log("WARNING: ADMIN_TOKEN is not set — anyone who can reach this port can run Python on your server.")
    if SCHEDULER_ON:
        threading.Thread(target=scheduler_loop, daemon=True).start()
    threading.Thread(target=options_feed_loop, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    log(f"Python Signal Hub on http://{HOST}:{PORT}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
