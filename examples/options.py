# QQQ options — EMA cross calls/puts
# source: alpaca_stock   symbol: QQQ   timeframe: 5m
# params: {"qty":1, "dte":0, "offset":0}

# Signal on the underlying (QQQ 5m), trade an ATM option chosen from
# Alpaca's live chain. Needs ALPACA keys on the server.
def on_bar(df, ctx):
    p = ctx.params
    fast, slow = ema(df.close, 9), ema(df.close, 21)
    held = ctx.state.get("contract")

    # exit the open contract when the trend flips against it
    if held:
        flip = crossunder(fast, slow) if held["type"] == "call" else crossover(fast, slow)
        if flip:
            ctx.state.pop("contract")
            return {"action": "sell", "symbol": held["symbol"], "qty": held["qty"],
                    "asset": "option", "underlying": ctx.symbol}
        return None

    side = "call" if crossover(fast, slow) else "put" if crossunder(fast, slow) else None
    if not side:
        return None
    c = ctx.pick_option(side=side, dte=p.get("dte", 0), offset=p.get("offset", 0))
    if not c:
        ctx.log("no contract found")
        return None
    qty = p.get("qty", 1)
    ctx.state["contract"] = {"symbol": c["symbol"], "type": side, "qty": qty}
    return {"action": "buy", "symbol": c["symbol"], "qty": qty, "asset": "option",
            "underlying": ctx.symbol, "option_type": side, "strike": c["strike"],
            "expiry": c["expiry"], "price": c["ask"] or c["last"] or ctx.close}
