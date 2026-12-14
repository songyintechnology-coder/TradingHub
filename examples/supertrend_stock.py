# QQQ — Supertrend flip (long)
# source: alpaca_stock   symbol: QQQ   timeframe: 5m
# params: {"qty":1, "max_position":5}

# Alpaca stock data. Enter on Supertrend(7,2) turning bullish,
# exit on Supertrend(10,2) turning bearish. Long only.
def on_bar(df, ctx):
    entry = supertrend(df, 7, 2).direction
    exit_ = supertrend(df, 10, 2).direction
    qty = ctx.params.get("qty", 1)
    max_pos = ctx.params.get("max_position", 5)

    if entry.iloc[-2] == -1 and entry.iloc[-1] == 1 and ctx.position + qty <= max_pos:
        return {"action": "buy", "qty": qty, "comment": "ST(7,2) bullish"}

    if ctx.position > 0 and exit_.iloc[-2] == 1 and exit_.iloc[-1] == -1:
        return {"action": "sell", "qty": ctx.position, "comment": "ST(10,2) bearish"}
