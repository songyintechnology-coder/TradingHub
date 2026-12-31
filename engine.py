"""
Python Signal Hub — strategy engine.

Market data (Binance spot/futures, Alpaca stock/crypto/option), indicator
helpers, option-chain helpers and the strategy runner.

The web app runs this file as a separate process for every strategy run:

    python engine.py  < job.json

so a crashing, slow or looping strategy can never take the server down.
The result is printed on the last line, prefixed with __RESULT__.
"""
from __future__ import annotations

import contextlib
import io
import json
import math
import os
import re
import sys
import time
import traceback
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import requests

try:
    from zoneinfo import ZoneInfo
    NY = ZoneInfo("America/New_York")
except Exception:  # pragma: no cover
    NY = timezone(timedelta(hours=-5))

# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
TF_SECONDS = {
    "1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400,
}
ALPACA_TF = {
    "1m": "1Min", "3m": "3Min", "5m": "5Min", "15m": "15Min", "30m": "30Min",
    "1h": "1Hour", "2h": "2Hour", "4h": "4Hour", "1d": "1Day",
}
SOURCES = {
    "binance_spot":    {"label": "Binance Spot",          "exchange": "BINANCE", "asset": "crypto",         "example": "BTCUSDT"},
    "binance_futures": {"label": "Binance USDT-M Futures", "exchange": "BINANCE", "asset": "crypto_futures", "example": "BTCUSDT"},
    "alpaca_stock":    {"label": "Alpaca Stock",          "exchange": "ALPACA",  "asset": "stock",          "example": "QQQ"},
    "alpaca_crypto":   {"label": "Alpaca Crypto",         "exchange": "ALPACA",  "asset": "crypto",         "example": "BTC/USD"},
    "alpaca_option":   {"label": "Alpaca Option contract", "exchange": "ALPACA", "asset": "option",         "example": "QQQ261218C00600000"},
    "tiger_stock":     {"label": "Tiger Stock (demo account data)", "exchange": "TIGER", "asset": "stock", "example": "QQQ"},
    "tiger_option":    {"label": "Tiger Option contract", "exchange": "TIGER", "asset": "option", "example": "QQQ261218C00640000"},
    "tiger_option_auto":  {"label": "Tiger Option (auto contract)",  "exchange": "TIGER",  "asset": "option", "example": "TQQQ"},
    "alpaca_option_auto": {"label": "Alpaca Option (auto contract)", "exchange": "ALPACA", "asset": "option", "example": "TQQQ"},
    "demo":            {"label": "Demo (random data)",    "exchange": "DEMO",    "asset": "demo",           "example": "DEMO"},
}

BINANCE_SPOT = os.getenv("BINANCE_SPOT_URL", "https://api.binance.com").rstrip("/")
BINANCE_FUT = os.getenv("BINANCE_FUTURES_URL", "https://fapi.binance.com").rstrip("/")
ALPACA_DATA = os.getenv("ALPACA_DATA_URL", "https://data.alpaca.markets").rstrip("/")
# Tiger candles come from a read-only service next to this app; it holds the Tiger login, this app never sees it
TIGER_BARS = os.getenv("TIGER_BARS_URL", "").rstrip("/")
# Where option chains and quotes come from: "tiger" or "alpaca". Default: Tiger for strategies on a Tiger data source,
# Alpaca otherwise (Alpaca's free option data is delayed 15 min). The Param "option_source" overrides it.
OPTION_SOURCE = "alpaca"

HTTP = requests.Session()
HTTP.headers["User-Agent"] = "py-signal-hub/1.0"


def _alpaca_headers() -> dict:
    k, s = os.getenv("ALPACA_KEY_ID"), os.getenv("ALPACA_SECRET_KEY")
    return {"APCA-API-KEY-ID": k, "APCA-API-SECRET-KEY": s} if k and s else {}


def _get(url, params=None, headers=None, retries=0):
    """GET JSON. With retries, a timed-out or dropped request is tried again after 2 s (first wait 15 s, then 20 s)."""
    for attempt in range(retries + 1):
        try:
            r = HTTP.get(url, params=params, headers=headers or {},
                         timeout=(5, 15) if attempt < retries else (5, 20))
            break
        except (requests.Timeout, requests.ConnectionError):
            if attempt >= retries:
                raise
            time.sleep(2)
    if r.status_code >= 400:
        raise RuntimeError(f"GET {url} -> HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


def _to_frame(rows) -> pd.DataFrame:
    cols = ["open", "high", "low", "close", "volume"]
    if not rows:
        return pd.DataFrame(columns=cols, index=pd.DatetimeIndex([], tz="UTC", name="time"), dtype=float)
    df = pd.DataFrame(rows, columns=["time"] + cols)
    df["time"] = pd.to_datetime(df["time"], utc=True)
    df = df.set_index("time").astype(float).sort_index()
    return df[~df.index.duplicated(keep="last")]


# --------------------------------------------------------------------------- #
# Candle fetchers
# --------------------------------------------------------------------------- #
def fetch_binance(symbol: str, tf: str, limit: int, futures: bool = False) -> pd.DataFrame:
    url = f"{BINANCE_FUT}/fapi/v1/klines" if futures else f"{BINANCE_SPOT}/api/v3/klines"
    sym = re.sub(r"[^A-Z0-9]", "", symbol.upper())
    cap = 1500 if futures else 1000
    want = limit + 1            # +1 because the newest kline is usually still open
    rows, end = [], None
    while len(rows) < want:
        p = {"symbol": sym, "interval": tf, "limit": min(cap, want - len(rows))}
        if end is not None:
            p["endTime"] = end
        k = _get(url, p)
        if not k:
            break
        rows = k + rows
        end = k[0][0] - 1
        if len(k) < p["limit"]:
            break
    return _to_frame([(pd.Timestamp(x[0], unit="ms", tz="UTC"), x[1], x[2], x[3], x[4], x[5]) for x in rows])


def _crypto_pair(symbol: str) -> str:
    s = symbol.upper().replace("-", "/").replace(" ", "")
    if "/" not in s:
        for q in ("USDT", "USDC", "USD", "BTC"):
            if s.endswith(q) and len(s) > len(q):
                return f"{s[:-len(q)]}/{q}"
    return s


def fetch_alpaca(kind: str, symbol: str, tf: str, limit: int) -> pd.DataFrame:
    secs = TF_SECONDS[tf]
    hdr = _alpaca_headers()
    if kind == "stock":
        url, sym = f"{ALPACA_DATA}/v2/stocks/bars", symbol.upper()
        extra = {"feed": os.getenv("ALPACA_FEED", "iex"), "adjustment": "raw"}
        factor = 2 if tf == "1d" else 8          # market hours + weekends
    elif kind == "crypto":
        url, sym, extra, factor = f"{ALPACA_DATA}/v1beta3/crypto/us/bars", _crypto_pair(symbol), {}, 2
    elif kind == "option":
        url, sym, extra, factor = f"{ALPACA_DATA}/v1beta1/options/bars", symbol.upper().replace(" ", ""), {}, 30
    else:
        raise ValueError(kind)
    if kind != "crypto" and not hdr:
        raise RuntimeError("ALPACA_KEY_ID / ALPACA_SECRET_KEY are not set (required for Alpaca stock & option data)")

    span = max(secs * (limit + 2) * factor, 7 * 86400)
    start = (datetime.now(timezone.utc) - timedelta(seconds=span)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows, token = [], None
    while len(rows) < limit + 1:
        p = {"symbols": sym, "timeframe": ALPACA_TF[tf], "start": start,
             "limit": min(10000, limit + 1 - len(rows)), "sort": "desc", **extra}
        if token:
            p["page_token"] = token
        data = _get(url, p, hdr)
        bars = (data.get("bars") or {}).get(sym) or []
        rows += [(b["t"], b["o"], b["h"], b["l"], b["c"], b.get("v", 0)) for b in bars]
        token = data.get("next_page_token")
        if not token or not bars:
            break
    return _to_frame(rows)


def _tiger_get(path: str, params: dict) -> dict:
    if not TIGER_BARS:
        raise RuntimeError("TIGER_BARS_URL is not set (Tiger data is not set up on this server)")
    return _get(f"{TIGER_BARS}{path}", params, retries=1)   # the shared Tiger service is sometimes slow


def _tiger_frame(data: dict) -> pd.DataFrame:
    return _to_frame([(pd.Timestamp(x["t"], unit="ms", tz="UTC"), x["o"], x["h"], x["l"], x["c"], x.get("v", 0))
                      for x in data.get("bars", [])])


def fetch_tiger(symbol: str, tf: str, limit: int) -> pd.DataFrame:
    return _tiger_frame(_tiger_get("/bars", {"symbol": symbol.upper().replace(" ", ""), "tf": tf, "limit": limit + 1}))


def fetch_tiger_option(symbol: str, tf: str, limit: int) -> pd.DataFrame:
    """Candles of one option contract (QQQ261218C00640000). Tiger has 1m 5m 15m 30m 1h and 1d for options."""
    return _tiger_frame(_tiger_get("/option-bars", {"symbol": symbol.upper().replace(" ", ""), "tf": tf, "limit": limit + 1}))


def fetch_demo(symbol: str, tf: str, limit: int) -> pd.DataFrame:
    """Deterministic random walk aligned to real candle times — for trying the page."""
    secs = TF_SECONDS[tf]
    now = int(datetime.now(timezone.utc).timestamp()) // secs * secs
    n = limit + 1
    t0 = now - (n - 1) * secs
    # stable per-bar noise so the same bar keeps the same price between runs
    idx = np.arange(t0 // secs, t0 // secs + n)
    seed = sum(map(ord, symbol)) + secs
    per_bar = [np.random.default_rng(int(i) * 7919 + seed) for i in idx]
    noise = np.array([g.normal(0, 1) for g in per_bar])
    close = 100 * np.exp(0.06 * np.sin(idx / 37) + 0.025 * np.sin(idx / 11.3) + 0.004 * noise)
    open_ = np.concatenate([[close[0]], close[:-1]])
    spread = np.array([abs(g.normal(0, 0.002)) for g in per_bar]) * close
    high = np.maximum(open_, close) + spread
    low = np.minimum(open_, close) - spread
    vol = np.array([g.integers(100, 1000) for g in per_bar])
    times = [pd.Timestamp(int(t0 + i * secs), unit="s", tz="UTC") for i in range(n)]
    return _to_frame(list(zip(times, open_, high, low, close, vol)))


def fetch_candles(source: str, symbol: str, tf: str, limit: int = 300) -> pd.DataFrame:
    """Return the last `limit` CLOSED candles (UTC index, columns open/high/low/close/volume)."""
    if tf not in TF_SECONDS:
        raise ValueError(f"Unsupported timeframe {tf!r}. Use one of {list(TF_SECONDS)}")
    limit = int(limit)
    if source in AUTO_OPTION:
        a = AUTO_OPTION[source]
        source = a["contract"] if OCC.match(str(symbol).upper().replace(" ", "")) else a["stock"]
    if source == "binance_spot":
        df = fetch_binance(symbol, tf, limit)
    elif source == "binance_futures":
        df = fetch_binance(symbol, tf, limit, futures=True)
    elif source == "alpaca_stock":
        df = fetch_alpaca("stock", symbol, tf, limit)
    elif source == "alpaca_crypto":
        df = fetch_alpaca("crypto", symbol, tf, limit)
    elif source == "alpaca_option":
        df = fetch_alpaca("option", symbol, tf, limit)
    elif source == "tiger_stock":
        df = fetch_tiger(symbol, tf, limit)
    elif source == "tiger_option":
        df = fetch_tiger_option(symbol, tf, limit)
    elif source == "demo":
        df = fetch_demo(symbol, tf, limit)
    else:
        raise ValueError(f"Unknown source {source!r}")
    if not df.empty:  # drop the candle that is still forming
        now = pd.Timestamp.now(tz="UTC")
        df = df[df.index + pd.Timedelta(seconds=TF_SECONDS[tf]) <= now]
    return df.tail(limit)


# --------------------------------------------------------------------------- #
# Hot crypto list (top by 24h quote volume)
# --------------------------------------------------------------------------- #
STABLES = {"USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "USDE", "USD1", "XUSD", "EUR", "AEUR",
           "EURI", "PYUSD", "USDS", "BFUSD", "RLUSD", "GBP", "TRY", "BRL"}
FALLBACK_HOT = ["BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "SUI", "LINK", "AVAX"]


def _binance_ranked(futures: bool) -> list[dict]:
    url = f"{BINANCE_FUT}/fapi/v1/ticker/24hr" if futures else f"{BINANCE_SPOT}/api/v3/ticker/24hr"
    out = []
    for t in _get(url):
        sym = t.get("symbol", "")
        if not sym.endswith("USDT") or "_" in sym:
            continue
        base = sym[:-4]
        if base in STABLES or re.search(r"(UP|DOWN|BULL|BEAR)$", base) or not int(t.get("count") or 0):
            continue
        out.append({"symbol": sym, "base": base, "last": float(t["lastPrice"]),
                    "change_pct": float(t["priceChangePercent"]), "quote_volume": float(t["quoteVolume"])})
    out.sort(key=lambda x: x["quote_volume"], reverse=True)
    return out


# Price tape shown in the page header. Index ETFs stand in for the indices; their prices come from Tiger
# (daily candles: latest close vs the previous close), crypto from Binance.
TICKER_STOCKS = [("SPY", "S&P 500"), ("QQQ", "Nasdaq 100"), ("DIA", "Dow 30"), ("IWM", "Russell 2000"),
                 ("TQQQ", "TQQQ"), ("SOXX", "Semis")]
TICKER_CRYPTO = [("BTCUSDT", "Bitcoin"), ("ETHUSDT", "Ethereum")]


def _ticker_item(sym, name, last, prev, kind, src):
    last = float(last) if last else None
    prev = float(prev) if prev else None
    chg = last - prev if last is not None and prev else None
    return {"symbol": sym, "name": name, "kind": kind, "source": src, "last": last,
            "change": chg, "change_pct": chg / prev * 100 if chg is not None else None}


def _tiger_quote(sym: str) -> tuple:
    """(last, previous close) from Tiger daily candles; during regular hours, if today's daily candle
    is not there yet, the last price comes from the newest 1-minute candle."""
    bars = _get(f"{TIGER_BARS}/bars", {"symbol": sym, "tf": "1d", "limit": 3}).get("bars") or []
    if len(bars) < 2:
        raise RuntimeError(f"{sym}: not enough daily candles")
    newest = datetime.fromtimestamp(bars[-1]["t"] / 1000, timezone.utc).astimezone(NY).date()
    if us_regular_hours() and newest < datetime.now(NY).date():
        m1 = _get(f"{TIGER_BARS}/bars", {"symbol": sym, "tf": "1m", "limit": 1}).get("bars") or []
        if m1:
            return m1[-1]["c"], bars[-1]["c"]
    return bars[-1]["c"], bars[-2]["c"]


def fetch_ticker() -> dict:
    items, errors = [], []
    if TIGER_BARS:
        for sym, name in TICKER_STOCKS:
            try:
                last, prev = _tiger_quote(sym)
                items.append(_ticker_item(sym, name, last, prev, "stock", "tiger"))
            except Exception as e:
                errors.append(f"stocks: {sym}: {e}"[:200])
    else:
        errors.append("stocks: TIGER_BARS_URL is not set")
    try:
        rows = _get(f"{BINANCE_SPOT}/api/v3/ticker/24hr",
                    {"symbols": json.dumps([s for s, _ in TICKER_CRYPTO], separators=(",", ":"))})
        by = {r["symbol"]: r for r in rows}
        for sym, name in TICKER_CRYPTO:
            r = by.get(sym)
            if r:   # 24h change, same as Binance's priceChangePercent
                items.append(_ticker_item(sym[:-4], name, r["lastPrice"],
                                          float(r["lastPrice"]) - float(r["priceChange"]), "crypto", "binance"))
    except Exception as e:
        errors.append(f"crypto: {e}"[:200])
    return {"items": items, "errors": errors, "time": datetime.now(timezone.utc).isoformat(timespec="seconds")}


CRYPTO_BASES = set(FALLBACK_HOT) | {"PEPE", "SHIB", "TRX", "DOT", "LTC", "BCH", "TON", "NEAR", "APT", "ARB", "OP"}


def fetch_news(symbols=None, limit: int = 30) -> list[dict]:
    """Latest headlines from Alpaca's news feed (Benzinga), newest first. symbols: list like ["NVDA", "BTCUSDT"]
    (crypto pairs are asked for by the coin, BTC); none = all market news."""
    hdr = _alpaca_headers()
    if not hdr:
        raise RuntimeError("Headlines need the Alpaca keys (ALPACA_KEY_ID / ALPACA_SECRET_KEY)")
    want = []
    for sym in symbols or []:
        v = str(sym).upper().replace(" ", "").replace("/", "")
        if re.search(r"(USDT|USDC)$", v) or (v.endswith("USD") and len(v) > 5):
            v = re.sub(r"(USDT|USDC|USD)$", "", v)          # Alpaca tags crypto news with the coin: BTC, ETH
        if re.fullmatch(r"[A-Z.]{1,10}", v) and v not in want:
            want.append(v)
    p = {"limit": max(1, min(int(limit), 50)), "sort": "desc", "include_content": "false"}
    if want:
        p["symbols"] = ",".join(want[:20])
    rows = _get(f"{ALPACA_DATA}/v1beta1/news", p, hdr).get("news") or []
    out = []
    for n in rows:
        imgs = n.get("images") or []
        thumb = next((i.get("url") for i in imgs if i.get("size") == "thumb"), None) or (imgs[0].get("url") if imgs else None)
        out.append({"id": n.get("id"), "headline": (n.get("headline") or "").strip(), "summary": (n.get("summary") or "").strip()[:400],
                    "url": n.get("url"), "source": n.get("source") or "", "author": n.get("author") or "",
                    "time": n.get("created_at"), "symbols": [re.sub(r"USD$", "", x) if x.endswith("USD") and len(x) > 5 else x
                                                              for x in (n.get("symbols") or [])][:8], "thumb": thumb})
    return [x for x in out if x["headline"] and x["url"]]


def quote_symbol(raw: str):
    """(symbol, kind) for a search: "btc", "BTCUSDT", "BTC/USD" -> ("BTCUSDT", "crypto"); "nvda" -> ("NVDA", "stock")."""
    sym = re.sub(r"[^A-Z0-9.]", "", str(raw or "").upper())
    if not sym or len(sym) > 15:
        raise ValueError("Type a stock symbol like NVDA, or a crypto like BTC")
    base = re.sub(r"(USDT|USDC|USD)$", "", sym)
    if sym.endswith(("USDT", "USDC")) or base in CRYPTO_BASES and base != sym or sym in CRYPTO_BASES:
        return base + "USDT", "crypto"
    return sym, "stock"


def fetch_quote(raw: str) -> dict:
    """A quote for the search box: last price, change vs the previous close, today's open / high / low / volume,
    the 52-week range and today's price line. Stocks from Tiger (2 requests), crypto from Binance (24h figures)."""
    sym, kind = quote_symbol(raw)
    if kind == "crypto":
        t = _get(f"{BINANCE_SPOT}/api/v3/ticker/24hr", {"symbol": sym})
        line = fetch_binance(sym, "5m", 288)
        yr = fetch_binance(sym, "1d", 365)
        last, prev = float(t["lastPrice"]), float(t["lastPrice"]) - float(t["priceChange"])
        res = {"open": float(t["openPrice"]), "high": float(t["highPrice"]), "low": float(t["lowPrice"]),
               "volume": float(t["volume"]), "prev_label": "24h ago", "session": "24h", "source": "binance"}
    else:
        if not TIGER_BARS:
            raise RuntimeError("Stock quotes need Tiger (TIGER_BARS_URL is not set)")
        yr = fetch_tiger(sym, "1d", 260)
        if yr.empty:
            raise ValueError(f"No prices for {sym}. Check the symbol (US stocks and ETFs, e.g. NVDA, SPY)")
        line = fetch_tiger(sym, "5m", 200)
        today = datetime.now(NY).date()
        day = yr.index[-1].tz_convert(NY).date()
        if not line.empty:      # keep only the newest session's candles
            ld = line.index.tz_convert(NY).date
            line = line[ld == ld[-1]]
        live_day = not line.empty and line.index[-1].tz_convert(NY).date() > day
        if live_day:            # today's daily candle not out yet: build the day from the 5-minute candles
            last, prev = float(line["close"].iloc[-1]), float(yr["close"].iloc[-1])
            o, h, l, v = line["open"].iloc[0], line["high"].max(), line["low"].min(), line["volume"].sum()
        else:
            last, prev = float(yr["close"].iloc[-1]), float(yr["close"].iloc[-2]) if len(yr) > 1 else None
            o, h, l, v = yr["open"].iloc[-1], yr["high"].iloc[-1], yr["low"].iloc[-1], yr["volume"].iloc[-1]
        res = {"open": float(o), "high": float(h), "low": float(l), "volume": float(v), "prev_label": "Prev close",
               "session": "open" if us_regular_hours() else "closed", "source": "tiger",
               "day": (line.index[-1].tz_convert(NY).date() if not line.empty else day).isoformat(),
               "today": today.isoformat()}
    chg = last - prev if prev else None
    res.update({
        "symbol": sym, "kind": kind, "last": last, "prev": prev, "change": chg,
        "change_pct": chg / prev * 100 if chg is not None else None,
        "high_52w": float(yr["high"].max()) if not yr.empty else None,
        "low_52w": float(yr["low"].min()) if not yr.empty else None,
        "line": [[int(t.timestamp()), float(c)] for t, c in zip(line.index, line["close"])],
        # daily closes for the 1M / 1Y chart (already loaded for the 52-week range: no extra request)
        "daily": [[int(t.timestamp()), float(c)] for t, c in zip(yr.index, yr["close"])] if not yr.empty else [],
        "time": (line.index[-1] + pd.Timedelta(minutes=5)).isoformat() if not line.empty else None,
    })
    return res


def hot_symbols(source: str, n: int = 10) -> dict:
    """Top-n cryptos by 24h USDT volume (Binance), shaped for the chosen source."""
    futures = source == "binance_futures"
    try:
        ranked, live = _binance_ranked(futures), True
    except Exception:  # Binance blocked (e.g. HTTP 451) -> try the other Binance market, then a static list
        try:
            ranked, live = _binance_ranked(not futures), True
        except Exception:
            ranked, live = [{"symbol": b + "USDT", "base": b, "last": None, "change_pct": None,
                             "quote_volume": None} for b in FALLBACK_HOT], False
    if source in ("binance_spot", "binance_futures"):
        res = ranked[:n]
    elif source == "alpaca_crypto":
        # keep only pairs Alpaca actually lists, using Alpaca's own prices
        cands = [re.sub(r"^1000+(?=[A-Z])", "", r["base"]) for r in ranked[: n * 4]]
        pairs = [f"{b}/USD" for b in dict.fromkeys(cands)]
        try:
            snaps = _get(f"{ALPACA_DATA}/v1beta3/crypto/us/snapshots", {"symbols": ",".join(pairs)},
                         _alpaca_headers()).get("snapshots") or {}
        except Exception:
            snaps = {}
        res = []
        for p in pairs:
            s = snaps.get(p)
            if not s:
                continue
            last = (s.get("latestTrade") or {}).get("p") or (s.get("dailyBar") or {}).get("c")
            prev = (s.get("prevDailyBar") or {}).get("c")
            res.append({"symbol": p, "base": p.split("/")[0], "last": last,
                        "change_pct": (last / prev - 1) * 100 if last and prev else None,
                        "quote_volume": None})
            if len(res) >= n:
                break
        if not res:
            res = [{"symbol": f"{b}/USD", "base": b, "last": None, "change_pct": None, "quote_volume": None}
                   for b in FALLBACK_HOT if b not in ("BNB", "ADA", "SUI")][:n]
            live = False
    else:
        res = []
    out = {"source": source, "live": live, "symbols": res}
    if not live:
        out["note"] = "Live ranking unavailable from this server — showing a default list."
    return out


# --------------------------------------------------------------------------- #
# Options helpers (Alpaca)
# --------------------------------------------------------------------------- #
OCC = re.compile(r"^([A-Z]{1,6})(\d{6})([CP])(\d{8})$")


def et_today() -> date:
    return datetime.now(NY).date()


# Sources whose data only covers US regular hours (9:30 AM-4:00 PM New York, Monday-Friday)
REGULAR_HOURS_SOURCES = {"tiger_stock", "tiger_option", "tiger_option_auto"}


def us_regular_hours(now: datetime | None = None, close_grace_min: int = 0) -> bool:
    """True from 9:30 AM to 4:00 PM New York time (+ close_grace_min), Monday to Friday. Holidays not checked."""
    t = (now or datetime.now(timezone.utc)).astimezone(NY)
    m = t.hour * 60 + t.minute
    return t.weekday() < 5 and 570 <= m < 960 + close_grace_min


def _tiger_option_chain(underlying, type=None, expiration=None, expiration_gte=None,
                        expiration_lte=None, strike_gte=None, strike_lte=None, max_expiries=3) -> list[dict]:
    """The same list as the Alpaca chain, from Tiger: the nearest `max_expiries` expiries inside the window."""
    u = underlying.upper()
    if expiration:
        dates = [str(expiration)]
    else:
        lo = str(expiration_gte or et_today().isoformat())
        hi = str(expiration_lte) if expiration_lte else None
        dates = [d for d in _tiger_get("/option-expirations", {"underlying": u}).get("dates", [])
                 if d >= lo and (hi is None or d <= hi)][:max_expiries]
    out = []
    for d in dates:
        p = {"underlying": u, "expiry": d}
        if type:
            p["right"] = type
        if strike_gte is not None:
            p["minStrike"] = strike_gte
        if strike_lte is not None:
            p["maxStrike"] = strike_lte
        for r in _tiger_get("/option-chain", p).get("rows", []):
            out.append({"symbol": r["symbol"], "underlying": u, "expiry": r.get("expiry") or d, "type": r["type"],
                        "strike": r["strike"], "bid": r.get("bid"), "ask": r.get("ask"), "last": r.get("last"),
                        "delta": r.get("delta"), "iv": r.get("iv")})
    out.sort(key=lambda c: (c["expiry"], c["type"], c["strike"]))
    return out


def default_option_source(source: str, params: dict | None = None) -> str:
    want = str((params or {}).get("option_source") or "").lower()
    if want in ("tiger", "alpaca"):
        return want
    return "tiger" if str(source).startswith("tiger") else "alpaca"


def option_chain(underlying, type=None, expiration=None, expiration_gte=None,
                 expiration_lte=None, strike_gte=None, strike_lte=None, source=None) -> list[dict]:
    if (source or OPTION_SOURCE) == "tiger":
        return _tiger_option_chain(underlying, type, expiration, expiration_gte, expiration_lte, strike_gte, strike_lte)
    hdr = _alpaca_headers()
    if not hdr:
        raise RuntimeError("ALPACA_KEY_ID / ALPACA_SECRET_KEY are not set (required for option chains)")
    p = {"feed": os.getenv("ALPACA_OPTIONS_FEED", "indicative"), "limit": 1000}
    if type:
        p["type"] = type
    for k, v in (("expiration_date", expiration), ("expiration_date_gte", expiration_gte),
                 ("expiration_date_lte", expiration_lte), ("strike_price_gte", strike_gte),
                 ("strike_price_lte", strike_lte)):
        if v is not None:
            p[k] = str(v)
    out, token = [], None
    for _ in range(30):
        if token:
            p["page_token"] = token
        data = _get(f"{ALPACA_DATA}/v1beta1/options/snapshots/{underlying.upper()}", p, hdr)
        for sym, snap in (data.get("snapshots") or {}).items():
            m = OCC.match(sym)
            if not m:
                continue
            q, t, g = snap.get("latestQuote") or {}, snap.get("latestTrade") or {}, snap.get("greeks") or {}
            out.append({
                "symbol": sym, "underlying": m.group(1),
                "expiry": datetime.strptime(m.group(2), "%y%m%d").date().isoformat(),
                "type": "call" if m.group(3) == "C" else "put",
                "strike": int(m.group(4)) / 1000,
                "bid": q.get("bp"), "ask": q.get("ap"), "last": t.get("p"),
                "delta": g.get("delta"), "iv": snap.get("impliedVolatility"),
            })
        token = data.get("next_page_token")
        if not token:
            break
    out.sort(key=lambda c: (c["expiry"], c["type"], c["strike"]))
    return out


def pick_option(underlying, side="call", dte=0, offset=0, price=None, source=None) -> dict | None:
    """Nearest expiry >= today+dte, strike nearest `price`; offset>0 = further OTM."""
    side = "call" if str(side).lower().startswith("c") else "put"
    target = et_today() + timedelta(days=int(dte))
    chain = option_chain(underlying, type=side, expiration_gte=target.isoformat(),
                         expiration_lte=(target + timedelta(days=21)).isoformat(), source=source)
    if not chain:
        return None
    exp = min(c["expiry"] for c in chain)
    strikes = sorted((c for c in chain if c["expiry"] == exp), key=lambda c: c["strike"])
    if price is None:
        return strikes[len(strikes) // 2]
    i = min(range(len(strikes)), key=lambda j: abs(strikes[j]["strike"] - float(price)))
    i = i + int(offset) if side == "call" else i - int(offset)
    return strikes[max(0, min(len(strikes) - 1, i))]


# --------------------------------------------------------------------------- #
# Option data sources with an automatically picked contract
# --------------------------------------------------------------------------- #
# Symbol = the underlying (TQQQ). Params choose the contract:
#   option_side "call" | "put"      (default "call")
#   option_dte  days to expiry      (default 0 = nearest expiry from today)
#   option_offset strikes from ATM  (default 0; +1 = one strike out of the money)
#   option_roll "daily" | "expiry"  (default "daily": re-pick each New York day while flat)
# The picked contract is kept in ctx.state["auto_contract"] and never changes while a position is open.
AUTO_OPTION = {
    "tiger_option_auto":  {"contract": "tiger_option",  "stock": "tiger_stock",  "chain": "tiger"},
    "alpaca_option_auto": {"contract": "alpaca_option", "stock": "alpaca_stock", "chain": "alpaca"},
}


def resolve_auto_contract(job: dict, allow_pick: bool = True) -> dict:
    """For an auto-contract source: pick (or keep) the contract and return the job set up to run on it."""
    if job.get("source") not in AUTO_OPTION:
        return job
    a, p = AUTO_OPTION[job["source"]], job.get("params") or {}
    underlying = str(job["symbol"]).upper().replace(" ", "")
    if OCC.match(underlying):
        raise ValueError(f"Auto-contract source: put the underlying in Symbol (e.g. TQQQ), not a contract ({underlying})")
    side = "call" if str(p.get("option_side", "call")).lower().startswith("c") else "put"
    dte, offset = int(p.get("option_dte", 0) or 0), int(p.get("option_offset", 0) or 0)
    roll = str(p.get("option_roll", "daily")).lower()
    state = dict(job.get("state") or {})
    cur, today = state.get("auto_contract"), et_today().isoformat()
    holding = abs(float(job.get("position") or 0)) > 1e-12
    want = {"underlying": underlying, "side": side, "dte": dte, "offset": offset}
    keep = bool(cur) and (holding or not allow_pick or (
        all(cur.get(k) == v for k, v in want.items())
        and str(cur.get("expiry") or "") >= today
        and (roll == "expiry" or cur.get("picked_on") == today)))
    if not keep and allow_pick and not us_regular_hours():
        if not cur:   # options only trade 9:30 AM-4:00 PM New York: pick once they do
            raise RuntimeError("Waiting for the option market to open (9:30 AM New York time) to pick a contract")
        keep = True   # keep the last contract until the market opens
    if not keep and allow_pick:
        under = fetch_candles(a["stock"], underlying, job["timeframe"], 5)
        if under.empty:
            raise RuntimeError(f"No {underlying} candles to price the option pick")
        px = float(under["close"].iloc[-1])
        c = pick_option(underlying, side=side, dte=dte, offset=offset, price=px, source=a["chain"])
        if not c:
            raise RuntimeError(f"No {side} contracts found for {underlying} from {today} + {dte} days")
        cur = {**want, "symbol": c["symbol"], "strike": c["strike"], "expiry": str(c["expiry"]),
               "type": c.get("type") or side, "picked_on": today, "underlying_price": round(px, 4)}
        state["auto_contract"] = cur
    if not cur:
        return {**job, "underlying": underlying}
    return {**job, "symbol": cur["symbol"], "underlying": underlying, "contract": cur, "state": state}


def _mid(q: dict):
    b, a = q.get("bid"), q.get("ask")
    if a and a > 0 and b is not None and b >= 0 and a >= b:
        return (a + b) / 2
    return q.get("last")


def option_snapshots(symbols, source=None) -> dict:
    """Latest bid/ask/last/mid for specific option contracts."""
    if (source or OPTION_SOURCE) == "tiger":
        out, symbols = {}, list(dict.fromkeys(symbols))
        for i in range(0, len(symbols), 8):
            for q in _tiger_get("/option-quotes", {"symbols": ",".join(symbols[i:i + 8])}).get("quotes", []):
                rec = {"bid": q.get("bid"), "ask": q.get("ask"), "last": q.get("last")}
                rec["mid"] = _mid(rec)
                out[q["symbol"]] = rec
        return out
    hdr = _alpaca_headers()
    if not hdr:
        raise RuntimeError("ALPACA_KEY_ID / ALPACA_SECRET_KEY are not set (required for option quotes)")
    out, symbols = {}, list(dict.fromkeys(symbols))
    for i in range(0, len(symbols), 100):
        data = _get(f"{ALPACA_DATA}/v1beta1/options/snapshots",
                    {"symbols": ",".join(symbols[i:i + 100]), "feed": os.getenv("ALPACA_OPTIONS_FEED", "indicative")}, hdr)
        for sym, snap in (data.get("snapshots") or {}).items():
            q, t = snap.get("latestQuote") or {}, snap.get("latestTrade") or {}
            rec = {"bid": q.get("bp"), "ask": q.get("ap"), "last": t.get("p")}
            rec["mid"] = _mid(rec)
            out[sym] = rec
    return out


def build_option_legs(underlying: str, spec: list[dict], dte=0, price=None):
    """
    Turn leg specs into real contracts on ONE expiry (nearest >= today + dte).
    spec item: {"type": "call"|"put", "side": "buy"|"sell", "offset": int, "ratio": 1}
      offset = strike steps from the at-the-money strike (+ higher strike, - lower strike)
    """
    target = et_today() + timedelta(days=int(dte))
    chain = []
    for days, band in ((7, 0.12), (35, 0.25)):     # narrow query first, widen if empty
        kw = {"expiration_gte": target.isoformat(), "expiration_lte": (target + timedelta(days=days)).isoformat()}
        if price:
            kw.update(strike_gte=round(price * (1 - band), 2), strike_lte=round(price * (1 + band), 2))
        chain = option_chain(underlying, **kw)
        if chain:
            break
    if not chain:
        raise RuntimeError(f"No option chain found for {underlying} from {target}")
    exp = min(c["expiry"] for c in chain)
    by_type = {t: sorted((c for c in chain if c["expiry"] == exp and c["type"] == t), key=lambda c: c["strike"])
               for t in ("call", "put")}
    legs = []
    for leg in spec:
        t = "call" if str(leg.get("type", "call")).lower().startswith("c") else "put"
        lst = by_type[t]
        if not lst:
            raise RuntimeError(f"No {t}s listed for {underlying} {exp}")
        atm = min(range(len(lst)), key=lambda j: abs(lst[j]["strike"] - float(price)))
        i = atm + int(leg.get("offset", 0))
        if not 0 <= i < len(lst):
            raise RuntimeError(f"Strike offset {leg.get('offset')} is outside the {t} chain for {exp}")
        c, side = lst[i], str(leg.get("side", "buy")).lower()
        legs.append({"symbol": c["symbol"], "side": side, "ratio_qty": int(leg.get("ratio", 1)),
                     "position_intent": f"{side}_to_open", "type": t, "strike": c["strike"], "expiry": exp,
                     "bid": c["bid"], "ask": c["ask"],
                     "mid": None if _mid(c) is None else round(_mid(c), 4)})
    if len({l["symbol"] for l in legs}) != len(legs):
        raise RuntimeError("Two legs landed on the same contract — increase the strike width/offset")
    return legs, exp


def net_premium(legs, mids=None):
    """+ = debit paid, - = credit received (per 1 spread, per share)."""
    total = 0.0
    for i, l in enumerate(legs):
        m = mids[i] if mids is not None else l.get("mid")
        if m is None:
            return None
        total += (1 if l["side"] == "buy" else -1) * float(m) * int(l.get("ratio_qty", 1))
    return total


# --------------------------------------------------------------------------- #
# Indicators (available directly inside strategies)
# --------------------------------------------------------------------------- #
def sma(s, n): return pd.Series(s).rolling(int(n)).mean()
def ema(s, n): return pd.Series(s).ewm(span=int(n), adjust=False).mean()
def rma(s, n): return pd.Series(s).ewm(alpha=1 / int(n), adjust=False).mean()
def highest(s, n): return pd.Series(s).rolling(int(n)).max()
def lowest(s, n): return pd.Series(s).rolling(int(n)).min()


def rsi(s, n=14):
    d = pd.Series(s).diff()
    up, dn = rma(d.clip(lower=0), n), rma(-d.clip(upper=0), n)
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))


def atr(df, n=14):
    pc = df["close"].shift()
    tr = pd.concat([df["high"] - df["low"], (df["high"] - pc).abs(), (df["low"] - pc).abs()], axis=1).max(axis=1)
    return rma(tr, n)


def macd(s, fast=12, slow=26, signal=9):
    m = ema(s, fast) - ema(s, slow)
    sig = ema(m, signal)
    return pd.DataFrame({"macd": m, "signal": sig, "hist": m - sig})


def bbands(s, n=20, k=2.0):
    mid = sma(s, n)
    sd = pd.Series(s).rolling(int(n)).std(ddof=0)
    return pd.DataFrame({"mid": mid, "upper": mid + k * sd, "lower": mid - k * sd})


def supertrend(df, n=10, mult=3.0):
    """TradingView-style Supertrend. Returns DataFrame[supertrend, direction] (1 = bull, -1 = bear)."""
    hl2 = (df["high"] + df["low"]) / 2
    a = atr(df, n).to_numpy()
    c = df["close"].to_numpy()
    up_b, dn_b = (hl2 - mult * a).to_numpy(), (hl2 + mult * a).to_numpy()
    n_ = len(df)
    fu, fd, st, dr = np.full(n_, np.nan), np.full(n_, np.nan), np.full(n_, np.nan), np.ones(n_)
    for i in range(n_):
        if np.isnan(a[i]):
            continue
        if i == 0 or np.isnan(fu[i - 1]):
            fu[i], fd[i], dr[i] = up_b[i], dn_b[i], 1
        else:
            fu[i] = max(up_b[i], fu[i - 1]) if c[i - 1] > fu[i - 1] else up_b[i]
            fd[i] = min(dn_b[i], fd[i - 1]) if c[i - 1] < fd[i - 1] else dn_b[i]
            if dr[i - 1] == -1 and c[i] > fd[i - 1]:
                dr[i] = 1
            elif dr[i - 1] == 1 and c[i] < fu[i - 1]:
                dr[i] = -1
            else:
                dr[i] = dr[i - 1]
        st[i] = fu[i] if dr[i] == 1 else fd[i]
    return pd.DataFrame({"supertrend": st, "direction": dr}, index=df.index)


def _last2(x):
    if isinstance(x, (pd.Series, np.ndarray, list, tuple)):
        arr = np.asarray(x, dtype=float)
        return (arr[-2], arr[-1]) if len(arr) > 1 else (np.nan, np.nan)
    return float(x), float(x)


def crossover(a, b) -> bool:
    """True if `a` crossed above `b` on the last bar."""
    a0, a1 = _last2(a); b0, b1 = _last2(b)
    return bool(a1 > b1 and a0 <= b0)


def crossunder(a, b) -> bool:
    """True if `a` crossed below `b` on the last bar."""
    a0, a1 = _last2(a); b0, b1 = _last2(b)
    return bool(a1 < b1 and a0 >= b0)


def to_et(df):
    """Same candles with the index in New York time (for session / opening-range logic)."""
    return df.tz_convert(NY)


INDICATORS = dict(sma=sma, ema=ema, rma=rma, rsi=rsi, atr=atr, macd=macd, bbands=bbands,
                  supertrend=supertrend, highest=highest, lowest=lowest,
                  crossover=crossover, crossunder=crossunder, to_et=to_et)


# --------------------------------------------------------------------------- #
# Strategy context
# --------------------------------------------------------------------------- #
def order_qty_for_amount(amount, price, source, params=None, option=False):
    """How many units `amount` dollars buys at `price`: whole shares for stocks, whole contracts (x100) for options,
    down to Params "qty_step" (or 0.000001) for crypto. Rounded down, but never below one step."""
    if not price or price <= 0:
        return None
    asset = SOURCES.get(source, {}).get("asset", "")
    option = option or asset == "option"
    unit_cost = price * (100 if option else 1)
    step = _num((params or {}).get("qty_step"))
    if not step or step <= 0:
        step = 1 if (option or asset == "stock") else 0.000001
    q = math.floor(amount / unit_cost / step + 1e-9) * step
    q = max(q, step)
    return int(round(q)) if float(step).is_integer() else float(f"{q:.10g}")


class Ctx:
    """The `ctx` object passed to on_bar(df, ctx)."""

    def __init__(self, job, df, state, position, replay=False, cache=None):
        self.symbol = job["symbol"]
        self.underlying = job.get("underlying") or job["symbol"]   # auto-contract sources: the stock; else = symbol
        self.contract = job.get("contract")                         # auto-contract sources: the picked contract
        self.source = job["source"]
        self.timeframe = job["timeframe"]
        self.params = job.get("params") or {}
        global OPTION_SOURCE
        OPTION_SOURCE = default_option_source(job["source"], self.params)
        self.state = state                # dict, saved between runs (JSON-serialisable values only)
        self.position = position          # net qty implied by this strategy's past signals
        self.replay = replay
        self.paused = bool(job.get("paused"))   # paused: entries are blocked, exits still go out
        self.time = df.index[-1].to_pydatetime() if len(df) else None
        self.close = float(df["close"].iloc[-1]) if len(df) else None
        self._cache = cache if cache is not None else {}
        # Order size by amount: Params "order_amount" ($ per order) sets "qty" from this bar's price
        amt = _num(self.params.get("order_amount"))
        if amt and amt > 0:
            q = order_qty_for_amount(amt, self.close, self.source, self.params, bool(self.contract))
            if q is not None:
                self.params = {**self.params, "qty": q}
        self.order_qty = self.params.get("qty", 1)
        # Take profit by amount: Params "tp_amount" ($ per order) sets the code's own % key ("tp_amount_key") from
        # this bar's price and the order quantity, so a lot bought now aims for that many dollars
        tpa, key = _num(self.params.get("tp_amount")), self.params.get("tp_amount_key")
        if tpa and tpa > 0 and isinstance(key, str) and key and self.close:
            q = _num(self.params.get("tp_amount_qty")) or _num(self.params.get("qty")) or 1
            cap = _num(self.params.get("max_order_qty"))
            if cap and cap > 0:
                q = min(q, cap)
            value = abs(q) * self.close * (100 if (self.contract or self.source.endswith("_option")) else 1)
            if value > 0:
                self.params = {**self.params, key: round(tpa / value * 100, 6)}

    def candles(self, symbol=None, timeframe=None, limit=300, source=None) -> pd.DataFrame:
        """Extra closed candles, e.g. a higher timeframe or another symbol."""
        key = (source or self.source, symbol or self.symbol, timeframe or self.timeframe, int(limit))
        if key not in self._cache:
            self._cache[key] = fetch_candles(*key)
        df = self._cache[key]
        if self.replay and self.time is not None:
            df = df[df.index + pd.Timedelta(seconds=TF_SECONDS[key[2]]) <= pd.Timestamp(self.time) + pd.Timedelta(seconds=TF_SECONDS[self.timeframe])]
        return df

    def option_chain(self, underlying=None, **kw):
        return option_chain(underlying or self.symbol, **kw)

    def pick_option(self, underlying=None, side="call", dte=0, offset=0, price=None):
        u = underlying or self.symbol
        price = self.close if price is None else price
        if self.replay:  # never hit the live chain while replaying history
            side = "call" if str(side).lower().startswith("c") else "put"
            k = round(price)
            return {"symbol": f"{u}-{side.upper()}-{k}", "underlying": u, "type": side, "strike": k,
                    "expiry": None, "bid": None, "ask": None, "last": None, "replay_placeholder": True}
        return pick_option(u, side=side, dte=dte, offset=offset, price=price)

    # ---- time helpers -------------------------------------------------- #
    @property
    def now_et(self) -> datetime:
        """Close time of the current bar, in New York time."""
        return (pd.Timestamp(self.time) + pd.Timedelta(seconds=TF_SECONDS[self.timeframe])).tz_convert(NY).to_pydatetime()

    def in_session(self, start="09:30", end="16:00") -> bool:
        """True if the current bar closes between start and end (HH:MM, New York time)."""
        t = self.now_et.strftime("%H:%M")
        return self.now_et.weekday() < 5 and start <= t <= end

    # ---- multi-leg options ---------------------------------------------- #
    def open_spread(self, name, legs, dte=0, qty=None, direction=None, **extra):
        """
        Open a multi-leg option position (spread / condor / butterfly) on ctx.symbol.
        legs: [{"type": "call"|"put", "side": "buy"|"sell", "offset": strikes_from_ATM, "ratio": 1}, ...]
        Returns the signal (action "open", order_class "mleg", legs in Alpaca format) and remembers
        the position in ctx.state["spread"]. Returns None if a spread is already open.
        """
        if self.state.get("spread"):
            return None
        if self.paused:
            self.log(f"paused — {name} entry skipped")
            return None
        qty = qty or self.params.get("qty", 1)
        if self.replay:   # never touch the live chain while replaying history
            exp = (self.now_et.date() + timedelta(days=int(dte))).isoformat()
            out = [{"symbol": f'{self.symbol}-{l["type"][0].upper()}{round(self.close) + int(l.get("offset", 0))}',
                    "side": l["side"], "ratio_qty": int(l.get("ratio", 1)), "position_intent": f'{l["side"]}_to_open',
                    "type": l["type"], "strike": round(self.close) + int(l.get("offset", 0)), "expiry": exp,
                    "bid": None, "ask": None, "mid": None, "replay_placeholder": True} for l in legs]
        else:
            out, exp = build_option_legs(self.symbol, legs, dte=dte, price=self.close)
        net = net_premium(out)
        self.state["spread"] = {
            "name": name, "direction": direction, "qty": qty, "expiry": exp, "entry_net": net,
            "opened": self.now_et.isoformat(),
            "legs": [{k: l[k] for k in ("symbol", "side", "ratio_qty", "type", "strike")} for l in out],
        }
        self.state["last_entry_date"] = self.now_et.date().isoformat()
        sig = {"action": "open", "symbol": self.symbol, "qty": qty, "asset": "option", "order_class": "mleg",
               "strategy_type": name, "direction": direction, "underlying": self.symbol,
               "underlying_price": self.close, "expiry": exp, "legs": out,
               "price_type": None if net is None else ("debit" if net > 0 else "credit"),
               "limit_price": None if net is None else round(abs(net), 2), "price": None if net is None else round(abs(net), 2)}
        sig.update(extra)
        return sig

    def spread_value(self):
        """Current net value of the open spread (+ debit / - credit), from live quotes."""
        sp = self.state.get("spread")
        if not sp or self.replay:
            return None
        q = option_snapshots([l["symbol"] for l in sp["legs"]])
        return net_premium(sp["legs"], [q.get(l["symbol"], {}).get("mid") for l in sp["legs"]])

    def spread_exit(self, take_profit_pct=None, stop_loss_pct=None, exit_time=None, exit_days_before=0):
        """
        Close signal for the open spread if an exit rule hits, else None.
          take_profit_pct / stop_loss_pct: % of the entry debit (or credit received)
          exit_time: "HH:MM" New York time on the last day (expiry minus exit_days_before)
        """
        sp = self.state.get("spread")
        if not sp:
            return None
        reason, cur, pnl = None, None, None
        et = self.now_et
        if exit_time and sp.get("expiry"):
            last_day = date.fromisoformat(sp["expiry"]) - timedelta(days=int(exit_days_before or 0))
            if et.date() > last_day or (et.date() == last_day and et.strftime("%H:%M") >= exit_time):
                reason = "time exit"
        if (take_profit_pct or stop_loss_pct) and sp.get("entry_net") is not None and not self.replay:
            try:
                cur = self.spread_value()
            except Exception as e:
                self.log(f"quote error: {e}")
            if cur is not None:
                basis = abs(sp["entry_net"]) or 1e-9
                pnl = cur - sp["entry_net"]            # per share, works for debit and credit
                sp["last_value"], sp["pnl_pct"] = round(cur, 4), round(pnl / basis * 100, 1)
                self.log(f'{sp["name"]}: entry {sp["entry_net"]:+.2f}  now {cur:+.2f}  P&L {pnl / basis:+.0%}')
                if not reason and take_profit_pct and pnl >= basis * take_profit_pct / 100:
                    reason = f"take profit {pnl / basis:+.0%}"
                elif not reason and stop_loss_pct and pnl <= -basis * stop_loss_pct / 100:
                    reason = f"stop loss {pnl / basis:+.0%}"
        return self.close_spread(reason, cur, pnl) if reason else None

    def close_spread(self, reason="exit", value=None, pnl=None):
        """Close signal for the open spread (every leg reversed)."""
        sp = self.state.pop("spread", None)
        if not sp:
            return None
        legs = [{**l, "side": "sell" if l["side"] == "buy" else "buy",
                 "position_intent": ("sell" if l["side"] == "buy" else "buy") + "_to_close", "expiry": sp["expiry"]}
                for l in sp["legs"]]
        return {"action": "close", "symbol": self.symbol, "qty": sp["qty"], "asset": "option", "order_class": "mleg",
                "strategy_type": sp["name"], "direction": sp.get("direction"), "underlying": self.symbol,
                "underlying_price": self.close, "expiry": sp["expiry"], "legs": legs, "reason": reason,
                "limit_price": None if value is None else round(abs(value), 2),
                "price": None if value is None else round(abs(value), 2),
                "entry_price": None if sp.get("entry_net") is None else round(abs(sp["entry_net"]), 2),
                "pnl_per_share": None if pnl is None else round(pnl, 4)}

    def log(self, *a):
        print(*a)


# --------------------------------------------------------------------------- #
# Runner
# --------------------------------------------------------------------------- #
OPEN_LONG = {"buy", "long", "buy_to_open", "enter_long", "open"}
OPEN_SHORT = {"sell", "short", "sell_short", "enter_short", "sell_to_close"}
FLAT = {"close", "exit", "flat", "close_all", "close_long", "close_short", "exit_long", "exit_short"}


def compile_strategy(code: str) -> dict:
    """Run the strategy source and return its namespace (on_bar is required, on_stop is optional)."""
    ns = {"pd": pd, "np": np, "math": math, "datetime": datetime, "timedelta": timedelta, **INDICATORS}
    exec(compile(code, "<strategy>", "exec"), ns)
    if not callable(ns.get("on_bar")):
        raise ValueError("Your strategy must define a function: def on_bar(df, ctx): ...")
    return ns


def _num(v):
    try:
        f = float(v)
        return None if math.isnan(f) else f
    except (TypeError, ValueError):
        return None


OCC_RE = re.compile(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$")


def named_contract(sig: dict) -> str | None:
    """The OCC option contract a signal names in `option_symbol` or `contract`, when it did not set its own `symbol`."""
    if sig.get("symbol") or sig.get("legs"):
        return None
    for key in ("option_symbol", "contract"):
        v = sig.get(key)
        if isinstance(v, str) and OCC_RE.match(v.replace(" ", "").upper()):
            return v.replace(" ", "").upper()
    return None


def contract_price(contract: str, action: str, ctx) -> float:
    """The premium a signal for `contract` should carry: a buy pays the ask, a sell gets the bid (mid or last when that side is empty),
    else the contract's last candle. Raises when nothing is known: a signal with the wrong price must not reach the receiver."""
    if ctx.replay:   # replay may hold a placeholder contract: nothing is asked of the data source
        return ctx.close
    try:
        q = option_snapshots([contract], source=OPTION_SOURCE).get(contract) or {}
        side = q.get("ask") if action == "buy" else q.get("bid")
        for v in (side, q.get("mid"), q.get("last")):
            if v and v > 0:
                return float(v)
    except Exception as e:   # fall through to the candle
        ctx.log(f"option quote for {contract} failed: {e}")
    src = "tiger_option" if OPTION_SOURCE == "tiger" else "alpaca_option"
    df = fetch_candles(src, contract, ctx.timeframe, 2)
    if len(df) and float(df["close"].iloc[-1]) > 0:
        return float(df["close"].iloc[-1])
    raise RuntimeError(f"no price for option contract {contract}: the {action} signal was not sent (it is tried again on the next bar)")


def normalize(raw, ctx: Ctx) -> list[dict]:
    if raw is None or raw is False:
        return []
    if isinstance(raw, (str, dict)):
        raw = [raw]
    out = []
    for s in raw:
        if not s:
            continue
        s = {"action": s} if isinstance(s, str) else dict(s)
        a = str(s.get("action", "")).strip().lower()
        if not a:
            continue
        s["action"] = a
        if contract := named_contract(s):
            # the strategy trades this contract, whatever contract the source picked: the order is for it, at its own premium
            s["symbol"], s["asset"] = contract, "option"
            s.setdefault("underlying", re.match(r"[A-Z]+", contract).group())
            if s.get("price") is None:
                s["price"] = contract_price(contract, a, ctx)
        s.setdefault("symbol", ctx.symbol)
        s.setdefault("qty", ctx.params.get("qty", 1))
        if ctx.contract and s["symbol"] == ctx.symbol:   # auto-contract source: the order is for the option
            s.setdefault("asset", "option")
            s.setdefault("underlying", ctx.underlying)
            if s.get("price") is None and not s.get("legs"):
                s["price"] = ctx.close             # the option's own close
        # options / multi-leg: price is the option premium, never the underlying's close
        if s.get("price") is None and not s.get("legs") and s.get("asset") != "option":
            s["price"] = ctx.close
        out.append(s)
    return out


def apply_position(pos: float, sig: dict) -> float:
    a, q = sig["action"], _num(sig.get("qty")) or 0
    if a in FLAT:
        return 0.0
    if a in OPEN_LONG:
        return pos + q
    if a in OPEN_SHORT:
        return pos - q
    return pos


def max_order_qty(job: dict):
    """The strategy's max quantity per order (Params max_order_qty), or None."""
    v = _num((job.get("params") or {}).get("max_order_qty"))
    return v if v and v > 0 else None


def cap_order(pos: float, sig: dict, cap) -> dict:
    """Max quantity per order: an order that opens or grows a position trades at most `cap`. One that only reduces
    or closes it is never cut (a position can always be closed). A reversal keeps its close and caps the new side.
    The order says so in its reason."""
    q = _num(sig.get("qty")) or 0
    if not cap or sig.get("action") in FLAT or q <= cap + 1e-12:
        return sig
    after = apply_position(pos, sig)
    if after * pos >= 0 and abs(after) <= abs(pos) + 1e-12:
        return sig                                    # only reduces the position
    new_q = cap if (pos == 0 or after * pos > 0) else abs(pos) + min(abs(after), cap)
    if new_q >= q - 1e-12:
        return sig
    new_q = round(new_q, 10)
    if isinstance(sig.get("qty"), int) and float(new_q).is_integer():
        new_q = int(new_q)
    note = f"qty capped {q:g} → {new_q:g} (max {cap:g} per order)"
    reason = sig.get("reason")
    return {**sig, "qty": new_q, "qty_wanted": q, "reason": f"{reason} · {note}" if reason else note}


def max_position(job: dict):
    """The strategy's max position (Params max_position: most shares / contracts / coins held at once), or None."""
    v = _num((job.get("params") or {}).get("max_position"))
    return v if v and v > 0 else None


def cap_position(pos: float, sig: dict, cap):
    """Max position: an order that opens or adds may take the position (long or short) up to `cap` and no further.
    Returns the order, cut to fit (its reason says so), or None when the position is already at the max.
    Orders that only reduce or close it are never cut; a reversal keeps its close and caps the new side."""
    if not cap or sig.get("action") in FLAT:
        return sig
    q = _num(sig.get("qty")) or 0
    after = apply_position(pos, sig)
    if abs(after) <= cap + 1e-12 or (after * pos >= 0 and abs(after) <= abs(pos) + 1e-12):
        return sig
    room = cap - abs(pos) if (pos == 0 or after * pos > 0) else None
    new_q = abs(pos) + cap if room is None else room      # reversal: close all, open up to cap
    new_q = round(max(new_q, 0.0), 10)
    if new_q <= 1e-12:
        return None
    if isinstance(sig.get("qty"), int) and float(new_q).is_integer():
        new_q = int(new_q)
    note = f"qty cut {q:g} → {new_q:g} (max position {cap:g})"
    reason = sig.get("reason")
    return {**sig, "qty": new_q, "qty_wanted": sig.get("qty_wanted", q),
            "reason": f"{reason} · {note}" if reason else note}


_OFF = ("false", "0", "off", "no")


def side_switches(job: dict):
    """Params allow_calls / allow_puts (default on). Returns the set of option sides switched off."""
    p = job.get("params") or {}
    return {side for side, k in (("call", "allow_calls"), ("put", "allow_puts"))
            if p.get(k) is False or str(p.get(k, "")).strip().lower() in _OFF}


def option_side(sig: dict, job: dict):
    """'call' / 'put' for an option order (option_type, the contract, or the auto-picked contract), else None."""
    t = str(sig.get("option_type") or sig.get("right") or "").lower()
    if t.startswith("c") or t.startswith("p"):
        return "call" if t.startswith("c") else "put"
    for v in (sig.get("contract"), sig.get("option_symbol"), sig.get("symbol")):
        if isinstance(v, dict):
            t = str(v.get("type") or v.get("right") or "").lower()
            if t[:1] in ("c", "p"):
                return "call" if t[:1] == "c" else "put"
            v = v.get("symbol")
        m = OCC.match(str(v or "").upper().replace(" ", ""))
        if m:
            return "call" if m.group(3) == "C" else "put"
    c = job.get("contract")
    if isinstance(c, dict) and sig.get("symbol") in (None, c.get("symbol")):
        t = str(c.get("type") or "").lower()
        if t[:1] in ("c", "p"):
            return "call" if t[:1] == "c" else "put"
    return None


_HM = re.compile(r"^([01]?\d|2[0-3]):([0-5]\d)$")


def trading_hours(job: dict):
    """Params trade_start / trade_end ("HH:MM", New York time): the window new entries are allowed in, or None.
    A window that ends before it starts runs over midnight (e.g. 20:00-04:00)."""
    p = job.get("params") or {}
    a, b = str(p.get("trade_start") or "").strip(), str(p.get("trade_end") or "").strip()
    ma, mb = _HM.match(a), _HM.match(b)
    if not (ma or mb):
        return None
    return (int(ma[1]) * 60 + int(ma[2])) if ma else 0, (int(mb[1]) * 60 + int(mb[2])) if mb else 24 * 60


# Nasdaq 23/5 sessions, New York time (the same as the clock on the page). The week runs Sunday 9 PM to Friday 8 PM.
SESSIONS = {"overnight": "Overnight", "pre": "Pre-market", "regular": "Regular", "after": "After-hours"}


def session_at(t) -> str:
    """'overnight' / 'pre' / 'regular' / 'after' / 'paused' (8-9 PM) / 'closed' (the weekend) for a New York time.
    A candle that closes exactly at a session's end counts in that session (the 4:00 PM close is Regular)."""
    m, wd = t.hour * 60 + t.minute, t.weekday()
    if wd == 5 or (wd == 6 and m < 1260) or (wd == 4 and m > 1200):
        return "closed"
    if m > 1260 or m < 240:
        return "overnight"
    if m == 1260:
        return "paused" if wd != 6 else "closed"
    if m <= 240:
        return "overnight"
    if m <= 570:
        return "pre"
    if m <= 960:
        return "regular"
    if m <= 1200:
        return "after"
    return "paused"


def trading_sessions(job: dict):
    """Params trade_sessions ("pre,regular" or a list): the sessions new entries are allowed in, or None (all)."""
    v = (job.get("params") or {}).get("trade_sessions")
    if v in (None, "", []):
        return None
    items = v if isinstance(v, (list, tuple)) else re.split(r"[\s,]+", str(v))
    got = {str(x).strip().lower() for x in items} & set(SESSIONS)
    return None if not got or got == set(SESSIONS) else got


def hours_note(job: dict, bar_time, timeframe: str = None):
    """The skip note when this candle closes outside the strategy's trading hours or sessions, else None."""
    w, ses = trading_hours(job), trading_sessions(job)
    if not (w or ses) or bar_time is None:
        return None
    t = (pd.Timestamp(bar_time) + pd.Timedelta(seconds=TF_SECONDS.get(timeframe or job.get("timeframe"), 0))).tz_convert(NY)
    if ses:
        now = session_at(t)
        if now in ses:
            return None
        names = " + ".join(SESSIONS[k] for k in SESSIONS if k in ses)
        return f"outside trading sessions ({names}); {t:%a %H:%M} New York is {SESSIONS.get(now, now)} — entry skipped"
    m, (a, b) = t.hour * 60 + t.minute, w
    inside = a <= m <= b if a <= b else (m >= a or m <= b)
    if inside:
        return None
    f = lambda x: f"{x // 60:02d}:{x % 60:02d}"
    return f"outside trading hours {f(a)}–{f(b) if b < 1440 else '24:00'} New York ({t:%H:%M}) — entry skipped"


def side_blocked(pos: float, sig: dict, job: dict, off: set, hours: str = None):
    """A buy that opens or adds to a position while its option side is switched off, or outside the strategy's
    trading hours (hours: the note from hours_note): the skip note, else None. Exits are never blocked;
    the side switches leave spreads (legs) alone, the trading hours do not."""
    if (not off and not hours) or sig.get("action") in FLAT:
        return None
    after = apply_position(pos, sig)
    if not (sig.get("action") == "open" or (abs(after) > abs(pos) + 1e-12 and (pos == 0 or after * pos > 0))):
        return None
    if hours:
        return hours
    if sig.get("legs"):
        return None
    side = option_side(sig, job)
    if side in off:
        return f"buy {side}s is switched off — entry skipped"
    return None


def sync_capped_state(state: dict, sig: dict):
    """After a capped opening order, the spread / contract the strategy remembers holds the capped quantity, so its
    later close sells what was bought."""
    if "qty_wanted" not in sig or not isinstance(state, dict):
        return
    sp, c = state.get("spread"), state.get("contract")
    if sig.get("legs") and isinstance(sp, dict) and _num(sp.get("qty")) == sig["qty_wanted"]:
        sp["qty"] = sig["qty"]
    if isinstance(c, dict) and c.get("symbol") == sig.get("symbol") and _num(c.get("qty")) == sig["qty_wanted"]:
        c["qty"] = sig["qty"]
    if not sig.get("legs"):
        if _num(state.get("qty")) == sig["qty_wanted"]:         # e.g. state = {"entry": ..., "qty": 10}
            state["qty"] = sig["qty"]
        lots = state.get("lots")                                 # e.g. a ladder's newest lot {"entry", "qty"}
        if isinstance(lots, list) and lots and isinstance(lots[-1], dict) and _num(lots[-1].get("qty")) == sig["qty_wanted"]:
            lots[-1]["qty"] = sig["qty"]


def _clean(o):
    """Make anything JSON-safe (numpy, pandas, NaN, dates)."""
    if isinstance(o, dict):
        return {str(k): _clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [_clean(v) for v in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating, float)):
        f = float(o)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(o, np.bool_):
        return bool(o)
    if isinstance(o, (pd.Timestamp, datetime, date)):
        return o.isoformat()
    if isinstance(o, (str, int, bool)) or o is None:
        return o
    return str(o)


def _bars(df):
    return [[int(t.timestamp()), r.open, r.high, r.low, r.close] for t, r in zip(df.index, df.itertuples())]


def _marker(sig, t):
    return {"time": int(pd.Timestamp(t).timestamp()), "action": sig["action"],
            "price": _num(sig.get("price")), "text": f'{sig["action"]} {sig.get("qty", "")}'.strip()}


def default_close_all(ctx: Ctx) -> list[dict]:
    """Close-all orders used when a strategy is stopped (unless it defines on_stop(ctx))."""
    out = []
    sp = ctx.state.get("spread")
    if sp:
        cur = pnl = None
        try:
            cur = ctx.spread_value()
            if cur is not None and sp.get("entry_net") is not None:
                pnl = cur - sp["entry_net"]
        except Exception as e:
            print(f"quote error (closing without a limit price): {e}")
        out.append(ctx.close_spread("strategy stopped", cur, pnl))
    c = ctx.state.get("contract")
    if isinstance(c, dict) and c.get("symbol"):
        out.append({"action": "close", "symbol": c["symbol"], "qty": c.get("qty", 1), "asset": "option",
                    "underlying": ctx.symbol, "reason": "strategy stopped"})
    if not out and abs(ctx.position) > 1e-12:
        out.append({"action": "close", "qty": abs(ctx.position), "side": "long" if ctx.position > 0 else "short",
                    "reason": "strategy stopped"})
    return out


def execute_stop(job: dict) -> dict:
    buf, data_error = io.StringIO(), None
    job = resolve_auto_contract(job, allow_pick=False)   # close the contract that is held, never a new one
    try:
        df = fetch_candles(job["source"], job["symbol"], job["timeframe"], 50)
    except Exception as e:      # closing must work even if market data is down
        df, data_error = _to_frame([]), f"{type(e).__name__}: {e}"
    state, pos = dict(job.get("state") or {}), float(job.get("position") or 0)
    ctx = Ctx(job, df, state, pos)
    try:
        ns = compile_strategy(job["code"])
    except Exception as e:
        ns = {}
        print(f"strategy code error, using default close-all: {e}", file=buf)
    try:
        with contextlib.redirect_stdout(buf):
            raw = ns["on_stop"](ctx) if callable(ns.get("on_stop")) else default_close_all(ctx)
    except Exception as e:
        buf.write(f"on_stop failed ({type(e).__name__}: {e}) — using default close-all\n")
        ctx = Ctx(job, df, dict(job.get("state") or {}), pos)
        with contextlib.redirect_stdout(buf):
            raw = default_close_all(ctx)
    signals = normalize(raw, ctx)
    for s in signals:
        s.setdefault("reason", "strategy stopped")
        pos = apply_position(pos, s)
        s["position_after"] = pos
    return {"ok": True, "mode": "stop", "signals": signals, "state": {}, "position": 0.0,
            "bar_time": df.index[-1].isoformat() if len(df) else None,
            "close": float(df["close"].iloc[-1]) if len(df) else None,
            "data_error": data_error, "logs": buf.getvalue()[-6000:]}


def execute(job: dict) -> dict:
    mode = job.get("mode", "live")
    if mode == "stop":
        return execute_stop(job)
    lookback = int(job.get("lookback") or 300)
    job = resolve_auto_contract(job)
    df = fetch_candles(job["source"], job["symbol"], job["timeframe"], lookback)
    if df.empty:
        return {"ok": False, "error": f'No closed candles returned for {job["symbol"]} ({job["source"]}, {job["timeframe"]})'}
    fn = compile_strategy(job["code"])["on_bar"]
    buf = io.StringIO()
    if job.get("contract"):
        c = job["contract"]
        buf.write(f'option contract {c["symbol"]} ({c["underlying"]} {c["type"]} {c["strike"]} exp {c["expiry"]}, '
                  f'picked {c["picked_on"]} at {c["underlying"]} {c["underlying_price"]})\n')
    bar_time = df.index[-1].isoformat()
    close = float(df["close"].iloc[-1])

    cap, maxp = max_order_qty(job), max_position(job)
    if mode == "replay":
        warm = int((job.get("params") or {}).get("warmup", 50))
        warm = max(1, min(warm, len(df) - 1))
        state, pos, cache, signals = {}, 0.0, {}, []
        cash, own_pos = 0.0, 0.0
        mult = 100 if job.get("contract") else 1
        off = side_switches(job)
        win = trading_hours(job) or trading_sessions(job)
        try:
            with contextlib.redirect_stdout(buf):
                for i in range(warm, len(df)):
                    sub = df.iloc[: i + 1].copy()
                    hrs = hours_note(job, sub.index[-1]) if win else None
                    before_state = json.loads(json.dumps(state, default=str)) if off or hrs else None
                    ctx = Ctx(job, sub, state, pos, replay=True, cache=cache)
                    side_skip = False
                    for s in normalize(fn(sub, ctx), ctx):
                        if side_blocked(pos, s, job, off, hrs):
                            side_skip = True
                            continue
                        s = cap_order(pos, s, cap)
                        s2 = cap_position(pos, s, maxp)
                        if s2 is None:
                            continue
                        s = s2
                        sync_capped_state(ctx.state, s)
                        prev = pos
                        pos = apply_position(pos, s)
                        s["position_after"] = pos
                        s["bar_time"] = sub.index[-1].isoformat()
                        # rough P&L only for signals that trade the charted symbol itself
                        # (an auto-picked contract is charted itself, so it counts too, x100 per contract)
                        if s.get("symbol") == job["symbol"] and not s.get("legs") and (
                                s.get("asset") != "option" or job.get("contract")):
                            px = _num(s.get("price")) or ctx.close
                            cash -= (pos - prev) * px * mult
                            own_pos += pos - prev
                        signals.append(s)
                    # a switched-off side: the strategy forgets the buy, so it does not later sell what it never held
                    state = before_state if side_skip and before_state is not None else ctx.state
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}", "trace": traceback.format_exc()[-4000:],
                    "logs": buf.getvalue()[-6000:], "bars": _bars(df)}
        return {"ok": True, "mode": "replay", "bar_time": bar_time, "close": close,
                "signals": signals[-500:], "bars": _bars(df),
                "markers": [_marker(s, s["bar_time"]) for s in signals[-500:]],
                "stats": {"bars": len(df) - warm, "signals": len(signals),
                          "rough_pnl": cash + own_pos * close * mult, "open_position": pos},
                "logs": buf.getvalue()[-6000:]}

    # live / test: evaluate only the newest closed bar
    if mode == "live" and not job.get("force") and job.get("last_bar_time") == bar_time:
        return {"ok": True, "skipped": True, "bar_time": bar_time, "close": close}
    state = dict(job.get("state") or {})
    pos = float(job.get("position") or 0)
    off = side_switches(job)
    hrs = hours_note(job, df.index[-1]) if len(df) else None
    before_state = json.loads(json.dumps(state, default=str)) if off or hrs else None
    ctx = Ctx(job, df, state, pos)
    try:
        with contextlib.redirect_stdout(buf):
            signals = normalize(fn(df.copy(), ctx), ctx)
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}", "trace": traceback.format_exc()[-4000:],
                "logs": buf.getvalue()[-6000:], "bar_time": bar_time,
                "bars": _bars(df.tail(500)) if mode == "test" else None}
    kept, blocked = [], []
    for s in signals:
        note = side_blocked(pos, s, job, off, hrs)
        if note:
            blocked.append({**s, "skip_reason": note, "reason": f'{s["reason"]} · {note}' if s.get("reason") else note})
            continue
        s = cap_order(pos, s, cap)
        s2 = cap_position(pos, s, maxp)
        if s2 is None:
            note = f"max position {maxp:g} reached — entry skipped"
            blocked.append({**s, "skip_reason": note, "reason": f'{s["reason"]} · {note}' if s.get("reason") else note})
            continue
        s = s2
        sync_capped_state(ctx.state, s)
        before, after = pos, apply_position(pos, s)
        if ctx.paused:
            if s["action"] == "open" or (abs(after) > abs(before) + 1e-12 and (before == 0 or after * before > 0)):
                s["skip_reason"] = "paused — new entries are blocked"
                blocked.append(s)
                continue
            if before and after and after * before < 0:   # a reversal while paused only closes
                s = {**s, "action": "close", "qty": abs(before), "note": "paused — reversal reduced to a close"}
                after = 0.0
        pos = after
        s["position_after"] = pos
        kept.append(s)
    signals = kept
    if before_state is not None and any(("switched off" in (b.get("skip_reason") or "")) or (b.get("skip_reason") or "").startswith("outside trading") for b in blocked) and not kept:
        ctx.state = before_state      # the strategy forgets the skipped buy, so it never sells what it never held
    res = {"ok": True, "mode": mode, "bar_time": bar_time, "close": close, "signals": signals,
           "blocked": blocked, "state": ctx.state, "position": pos, "logs": buf.getvalue()[-6000:]}
    if mode == "test":
        res["bars"] = _bars(df.tail(500))
        res["markers"] = [_marker(s, df.index[-1]) for s in signals]
    return res


if __name__ == "__main__":
    try:
        res = execute(json.loads(sys.stdin.read()))
    except Exception as e:
        res = {"ok": False, "error": f"{type(e).__name__}: {e}", "trace": traceback.format_exc()[-4000:]}
    sys.stdout.write("\n__RESULT__" + json.dumps(_clean(res)) + "\n")
