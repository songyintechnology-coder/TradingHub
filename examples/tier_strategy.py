# Name: NVDA Tier Ladder
# Source: tiger_stock  Symbol: NVDA  Timeframe: 1m
#
# Tiered buy / profit-target sell strategy (from the whiteboard), for the hub.
#
# BUY   One buy of `qty` shares on every tier from tier_high down to tier_low, spaced by
#       tier_step, until max_position is reached. Tiers already held are skipped.
# SELL  One sell of the whole position at average cost + a $ target per share.
#       The target depends on how many shares are held (target_profit).
#       When the position is sold, the cycle starts again.
# STOP  Optional. When price reaches the stop, sell the whole position at market.
#       restart_after_stop False = stop trading until you press Reset state.
#
# Differences from the stand-alone Alpaca script: the hub checks once per closed candle
# (not every 5 s) and sends signals to your webhook; nothing rests at the broker.
# A tier buys when a candle closes at or below it, as a limit order at the tier price
# (so it fills at that price or better); the sell goes the same way at its target.
# Any setting can be changed in Params with the same name.

DEFAULTS = {
    "tier_low": 100.0,         # buying tier: lowest price
    "tier_high": 130.0,        # buying tier: highest price
    "tier_step": 5.0,          # $ to the next buy tier
    "qty": 5,                  # shares per order
    "max_position": 30,        # max shares held
    # shares held : $ profit per share. In-between sizes use the row below
    # (15, 20 and 25 shares use the 10 row).
    "target_profit": {"1": 8.00, "2": 6.00, "5": 5.00, "10": 4.00, "30": 2.35},
    "stop_loss_on": True,      # True = on, False = off
    "stop_loss_type": "price",  # "price" = sell at this price; "percent" = this % below average cost
    "stop_loss_value": 95.0,   # a price like 95.0, or a % like 10.0
    "restart_after_stop": False,  # False = stop trading, True = start a new cycle
}


def settings(ctx):
    p = dict(DEFAULTS)
    p.update({k: v for k, v in (ctx.params or {}).items() if k in DEFAULTS})
    p["target_profit"] = {int(float(k)): float(v) for k, v in p["target_profit"].items()}
    return p


def tiers(p):
    """Tier prices, highest first."""
    low, price, step = (round(float(p[k]) * 100) for k in ("tier_low", "tier_high", "tier_step"))
    out = []
    while price >= low:
        out.append(price / 100)
        price -= step
    return out


def target_per_share(p, qty):
    tp = p["target_profit"]
    rows = [q for q in tp if q <= qty]
    return tp[max(rows) if rows else min(tp)]


def sell_price(p, avg, qty):
    return round(avg + target_per_share(p, qty) + 1e-9, 2)


def stop_price(p, avg):
    if not p["stop_loss_on"]:
        return None
    if p["stop_loss_type"] == "price":
        return float(p["stop_loss_value"])
    return round(avg * (1 - float(p["stop_loss_value"]) / 100), 2)


def below_fixed_stop(p, tier):
    return p["stop_loss_on"] and p["stop_loss_type"] == "price" and tier <= float(p["stop_loss_value"])


def check_settings(p):
    assert 0 < p["tier_low"] <= p["tier_high"], "tier_low must be above 0 and not above tier_high"
    assert p["tier_step"] >= 0.01, "tier_step must be at least 0.01"
    for name in ("qty", "max_position"):
        assert float(p[name]) == int(float(p[name])) and float(p[name]) > 0, f"{name} must be a whole number above 0"
    assert p["target_profit"] and all(q > 0 and v > 0 for q, v in p["target_profit"].items()), \
        "target_profit needs share counts and profits above 0"
    if p["stop_loss_on"]:
        assert p["stop_loss_type"] in ("price", "percent"), 'stop_loss_type must be "price" or "percent"'
        top = p["tier_high"] if p["stop_loss_type"] == "price" else 50
        assert 0 < p["stop_loss_value"] < top, \
            f"stop_loss_value must be above 0 and below {top} for {p['stop_loss_type']}"


def on_bar(df, ctx):
    p = settings(ctx)
    check_settings(p)
    qty_per, max_pos = int(float(p["qty"])), int(float(p["max_position"]))
    close = float(df["close"].iloc[-1])
    st = ctx.state

    if st.get("halted"):
        print(f"[tier] stopped by an earlier stop loss ({st['halted']}). Press Reset state to trade again.")
        return None

    # tier -> [shares bought there, their cost]. A limit buy fills at the tier or lower: when the price has
    # already dropped past it (a gap), the fill is about the close, so that is what the average uses.
    held = {float(k): list(v) for k, v in st.get("held", {}).items()}
    qty = sum(q for q, _ in held.values())
    if qty and abs(ctx.position) < 1e-9:     # position cleared outside this code (e.g. Reset state)
        held, qty = {}, 0
    avg = sum(c for _, c in held.values()) / qty if qty else 0.0

    # STOP: sell everything at market
    stop = stop_price(p, avg) if qty else None
    if stop is not None and close <= stop:
        st["held"] = {}
        if not p["restart_after_stop"]:
            st["halted"] = f"{close:.2f} reached the stop {stop:.2f}"
        return {"action": "close", "qty": qty, "order_type": "market",
                "reason": f"stop loss: {close:.2f} reached {stop:.2f} (average {avg:.2f} x {qty}, "
                          f"loss ${(avg - close) * qty:.2f})"}

    # SELL: the whole position at average + target
    target = sell_price(p, avg, qty) if qty else None
    if qty and close >= target:
        st["held"] = {}
        st["cycles"] = st.get("cycles", 0) + 1
        return {"action": "sell", "qty": qty, "order_type": "limit", "limit_price": target,
                "reason": f"target {target:.2f}: average {avg:.2f} x {qty}, +{target - avg:.2f}/share, "
                          f"profit ${(target - avg) * qty:.2f}"}

    # BUY: every tier the close is at or below, highest first, until max_position
    if ctx.paused:          # the hub blocks entries while paused: keep the tiers free
        return None
    cap = float((ctx.params or {}).get("max_order_qty") or 0)
    if cap > 0:             # Max per order in the hub: buy no more than it lets through
        qty_per = min(qty_per, int(cap))
    signals, room = [], max_pos - qty
    for t in tiers(p):
        q0, c0 = held.get(t, [0, 0.0])
        need, fill = min(qty_per - q0, room), min(t, close)
        if need <= 0 or t < close or below_fixed_stop(p, t) or (target and fill >= target):
            continue
        avg_now = (sum(c for _, c in held.values()) + need * fill) / (qty + need)
        if p["stop_loss_on"] and close <= stop_price(p, avg_now):
            break           # already at the stop: buying now would be sold straight back
        held[t] = [q0 + need, c0 + need * fill]
        room -= need
        qty += need
        target = sell_price(p, avg_now, qty)
        signals.append({"action": "buy", "qty": need, "order_type": "limit", "limit_price": t, "tier": t,
                        "reason": f"tier {t:.2f} x {need}" + (f" (price already {close:.2f})" if fill < t else "")
                                  + f" -> position {avg_now:.2f} x {qty}, sell at {target:.2f}"})
    st["held"] = {f"{t:.2f}": v for t, v in held.items()}
    if not signals:
        print(f"[tier] close {close:.2f} · holding {qty}" + (f" @ {avg:.2f}, sell at {target:.2f}"
              + (f", stop {stop:.2f}" if stop is not None else "") if qty else " · waiting for a tier"))
    return signals or None
