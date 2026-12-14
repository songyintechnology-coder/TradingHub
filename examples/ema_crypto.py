# BTC futures — EMA cross L/S
# source: binance_futures   symbol: BTCUSDT   timeframe: 15m
# params: {"qty":0.01, "fast":9, "slow":21, "warmup":50}

# Binance USDT-M futures, long & short. Flips position on each cross.
def on_bar(df, ctx):
    p = ctx.params
    fast, slow = ema(df.close, p.get("fast", 9)), ema(df.close, p.get("slow", 21))
    qty = p.get("qty", 0.01)

    if crossover(fast, slow) and ctx.position <= 0:
        sigs = [{"action": "close", "comment": "cover short"}] if ctx.position < 0 else []
        return sigs + [{"action": "buy", "qty": qty, "side": "long"}]

    if crossunder(fast, slow) and ctx.position >= 0:
        sigs = [{"action": "close", "comment": "exit long"}] if ctx.position > 0 else []
        return sigs + [{"action": "sell", "qty": qty, "side": "short"}]
