# TQQQ EMA 4/6 Runner 23h — Nasdaq 23/5 sessions (long only)
# source: tiger_stock or alpaca_stock   symbol: TQQQ   timeframe: 5m   lookback: 300
# params: {"capital": 10000, "warmup": 52}
#
# Python port of the "TQQQ EMA 4/6 Runner 23h" custom script. Every CONFIG value below can be
# overridden in Params (JSON), e.g. {"capital": 10000, "night_buys": false}. Params win over CONFIG.
#
# Sessions (New York time): Day 04:00-20:00, pause 20:00-21:00, Night 21:00-04:00.
# Candles in the pause are ignored.
#
# BUY  (flat only; not from 19:30 until the 21:00 restart; not after 18:00 on Friday) when, on the
#      candle that just closed: the 4 EMA crosses above the 6 EMA, the close is above the 50 EMA,
#      and the 50 EMA is rising. The buy carries "stop_price" (2% below) for the receiving site.
# SELL the whole position when, on the candle that just closed:
#      1. Hard stop ....... its low reached -2% below entry
#      2. Break-even ...... the high has been +1% or more since entry, and the close is back at or below entry
#      3. Trend break ..... before +2% is reached: the close is more than 0.5% below the 50 EMA
#      4. Runner trail .... once the high has reached +2%: the close falls to the higher of
#                           +1.5% above entry, or 1% below the highest high since entry
#      5. Friday close .... on Friday, the candle ending at 19:50 or later (no weekend holds)
#      (optional) every day at 19:50 before the pause, if flat_before_pause is true
#
# The old platform's "Max losing trades in a row = 2" and "Loss cooldown = 3 h" settings are built
# in here: after 2 losing trades in a row, no new buys for 3 hours (then the count starts over).
#
# Position size: the hub has no account equity, so set "capital" (USD assigned to this strategy).
# Each buy is floor(capital * position_pct / 100 / close) whole shares. Without "capital" it buys "qty".

CONFIG = {
    "fast_ema": 4,
    "slow_ema": 6,
    "trend_ema": 50,               # uptrend filter for buys, and the early exit before the target
    "trend_exit_buffer_pct": 0.5,  # before the target, sell only if the close is this % below the 50 EMA
    "stop_loss_pct": 2.0,          # hard stop, % below entry
    "break_even_pct": 1.0,         # once the high has reached this % above entry, a close back at entry sells
    "target_pct": 2.0,             # once the high has reached this % above entry, the runner trail starts
    "lock_pct": 1.5,               # after the target: never let the close fall below this % above entry
    "trail_pct": 1.0,              # after the target: sell if the close is this % below the highest high
    "capital": None,               # USD for this strategy; None = use "qty"
    "position_pct": 100,           # % of capital per buy (whole shares)
    "qty": 1,                      # used only when capital is not set
    "pause_start": "20:00",        # New York time; Day session ends, candles until pause_end are ignored
    "pause_end": "21:00",          # Night session starts
    "night_start_end": "04:00",    # Night session ends / Day session starts
    "buy_cutoff": "19:30",         # no new buys on candles ending after this, until pause_end
    "night_buys": True,            # False = only buy in the Day session (04:00-20:00)
    "friday_flat_time": "19:50",   # on Friday, sell on the candle ending at or after this
    "friday_buy_cutoff": "18:00",  # on Friday, no new buys on candles ending after this
    "flat_before_pause": False,    # True = also sell every day at pause_flat_time
    "pause_flat_time": "19:50",
    "max_wick_pct_regular": 3.0,   # bad-print filter: clamp high/low to this % beyond open/close (09:30-16:00)
    "max_wick_pct_other": 1.5,     #                   same outside regular hours
    "max_losses_in_row": 2,        # 0 = off
    "loss_cooldown_hours": 3,
    "extended_hours": True,        # sent with every order, for the receiving site
}


def _cfg(ctx):
    c = dict(CONFIG)
    c.update({k: v for k, v in (ctx.params or {}).items() if k in CONFIG})
    return c


def _to_min(hm):
    return int(hm[:2]) * 60 + int(hm[3:5])


def _pine_ema(values, period):
    """EMA seeded with the SMA of the first `period` values (same as Pine ta.ema and the original script)."""
    period = int(period)
    out = np.full(len(values), np.nan)
    if len(values) < period:
        return out
    k = 2 / (period + 1)
    out[period - 1] = values[:period].mean()
    for i in range(period, len(values)):
        out[i] = values[i] * k + out[i - 1] * (1 - k)
    return out


def _clean_high(o, h, c, hm, cfg):
    reg = "09:30" <= hm < "16:00"
    cap = (cfg["max_wick_pct_regular"] if reg else cfg["max_wick_pct_other"]) / 100
    return min(h, max(o, c) * (1 + cap))


def _clean_low(o, l, c, hm, cfg):
    reg = "09:30" <= hm < "16:00"
    cap = (cfg["max_wick_pct_regular"] if reg else cfg["max_wick_pct_other"]) / 100
    return max(l, min(o, c) * (1 - cap))


def on_bar(df, ctx):
    cfg = _cfg(ctx)
    st = ctx.state
    n = len(df)
    if n < int(cfg["trend_ema"]) + 2:
        return  # EMAs still warming up

    ny = df.index.tz_convert("America/New_York")
    hms = ny.strftime("%H:%M")
    opens, highs = df["open"].to_numpy(float), df["high"].to_numpy(float)
    lows, closes = df["low"].to_numpy(float), df["close"].to_numpy(float)

    # a candle ENDS at its time + candle length; ignore candles that overlap the pause
    candle_min = int((df.index[-1] - df.index[-2]).total_seconds() // 60) if n > 1 else 5
    candle_min = {"1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60}.get(ctx.timeframe, candle_min)
    start_min = _to_min(hms[-1])
    end_min = start_min + candle_min
    pause_s, pause_e = _to_min(cfg["pause_start"]), _to_min(cfg["pause_end"])
    if start_min < pause_e and end_min > pause_s:
        return
    is_night = start_min >= pause_e or start_min < _to_min(cfg["night_start_end"])
    is_friday = ny[-1].weekday() == 4
    before_pause = start_min < pause_s
    bar_end = df.index[-1] + pd.Timedelta(minutes=candle_min)

    fast = _pine_ema(closes, cfg["fast_ema"])
    slow = _pine_ema(closes, cfg["slow_ema"])
    trend = _pine_ema(closes, cfg["trend_ema"])

    def cross_up_at(j):
        return (j >= 1 and not np.isnan(fast[j - 1]) and not np.isnan(slow[j - 1])
                and fast[j - 1] <= slow[j - 1] and fast[j] > slow[j])

    f1, s1, t1, t0 = fast[-1], slow[-1], trend[-1], trend[-2]
    if np.isnan(f1) or np.isnan(s1) or np.isnan(t1) or np.isnan(t0):
        return
    close = closes[-1]

    # ---- in a position --------------------------------------------------------
    if ctx.position > 0:
        entry = st.get("entry_price")

        def sell(reason, exit_px=None):
            px = close if exit_px is None else exit_px
            if entry:
                if px < entry:
                    st["loss_streak"] = st.get("loss_streak", 0) + 1
                    if cfg["max_losses_in_row"] and st["loss_streak"] >= cfg["max_losses_in_row"]:
                        st["cooldown_until"] = (bar_end + pd.Timedelta(hours=cfg["loss_cooldown_hours"])).isoformat()
                        st["loss_streak"] = 0
                        print(f"{cfg['max_losses_in_row']} losses in a row: no buys until {st['cooldown_until']}")
                else:
                    st["loss_streak"] = 0
            for k in ("entry_price", "entry_time", "peak"):
                st.pop(k, None)
            return {"action": "sell", "qty": ctx.position, "reason": reason,
                    "extended_hours": bool(cfg["extended_hours"])}

        # 5. Friday close; optional daily exit before the pause
        if is_friday and before_pause and end_min >= _to_min(cfg["friday_flat_time"]):
            return sell("friday close")
        if cfg["flat_before_pause"] and before_pause and end_min >= _to_min(cfg["pause_flat_time"]):
            return sell("flat before pause")
        if not entry:  # entry price unknown (state was reset): only the trend exit is left
            if close < t1:
                return sell("trend break (entry unknown)")
            return

        # 1. hard stop
        stop_px = entry * (1 - cfg["stop_loss_pct"] / 100)
        if _clean_low(opens[-1], lows[-1], closes[-1], hms[-1], cfg) <= stop_px:
            return sell(f"hard stop -{cfg['stop_loss_pct']}%", exit_px=min(stop_px, close))

        # highest high since entry: candles after the entry candle
        entry_idx = -1
        if st.get("entry_time"):
            after = np.nonzero(df.index > pd.Timestamp(st["entry_time"]))[0]
            if len(after):
                entry_idx = after[0] - 1
        if entry_idx < 0:  # fallback (as the original): latest 4/6 cross-up whose close is within 1% of entry
            for j in range(n - 2, 0, -1):
                if cross_up_at(j) and abs(closes[j] - entry) / entry <= 0.01:
                    entry_idx = j
                    break
        peak = max(entry, float(st.get("peak") or 0))
        for p in range(entry_idx + 1 if entry_idx >= 0 else n - 1, n):
            peak = max(peak, _clean_high(opens[p], highs[p], closes[p], hms[p], cfg))
        st["peak"] = peak
        gain_peak = (peak / entry - 1) * 100

        # 4. runner trail after the target
        if gain_peak >= cfg["target_pct"]:
            trail_stop = max(entry * (1 + cfg["lock_pct"] / 100), peak * (1 - cfg["trail_pct"] / 100))
            if close <= trail_stop:
                return sell(f"runner trail (peak +{gain_peak:.2f}%)")
            return

        # 2. break-even after +1%
        if gain_peak >= cfg["break_even_pct"] and close <= entry:
            return sell("break-even")

        # 3. trend break before the target
        if close < t1 * (1 - cfg["trend_exit_buffer_pct"] / 100):
            return sell("trend break")
        return  # never add to an open position

    # ---- flat: buy on a 4/6 cross up in an uptrend, inside the buy window ----
    for k in ("entry_price", "entry_time", "peak"):
        st.pop(k, None)
    if before_pause and end_min > _to_min(cfg["buy_cutoff"]):
        return
    if is_friday and before_pause and end_min > _to_min(cfg["friday_buy_cutoff"]):
        return
    if is_night and not cfg["night_buys"]:
        return
    if st.get("cooldown_until") and bar_end < pd.Timestamp(st["cooldown_until"]):
        return
    if cross_up_at(n - 1) and close > t1 and t1 > t0:
        if cfg["capital"]:
            shares = math.floor(float(cfg["capital"]) * cfg["position_pct"] / 100 / close)
        else:
            shares = cfg["qty"]
        if not shares or shares < 1:
            print(f"capital too small for 1 share at {close:.2f}")
            return
        st["entry_price"] = float(close)
        st["entry_time"] = df.index[-1].isoformat()
        st["peak"] = float(close)
        return {"action": "buy", "qty": shares, "side": "long",
                "stop_price": round(close * (1 - cfg["stop_loss_pct"] / 100), 2),
                "extended_hours": bool(cfg["extended_hours"]),
                "reason": "EMA 4/6 cross up above rising 50 EMA"}
