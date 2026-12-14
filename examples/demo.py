# Demo — EMA cross
# source: demo   symbol: DEMO   timeframe: 1m
# params: {"qty":1, "fast":9, "slow":21}

# Runs on random demo data — use it to try the page and your webhook.
def on_bar(df, ctx):
    fast = ema(df.close, ctx.params.get("fast", 9))
    slow = ema(df.close, ctx.params.get("slow", 21))

    if crossover(fast, slow) and ctx.position <= 0:
        return {"action": "buy", "comment": "EMA up-cross"}
    if crossunder(fast, slow) and ctx.position > 0:
        return {"action": "sell", "qty": ctx.position, "comment": "EMA down-cross"}
