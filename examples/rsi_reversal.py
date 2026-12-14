# TSLA — RSI 35/65 reversal
# source: alpaca_stock   symbol: TSLA   timeframe: 15m
# params: {"qty":1, "length":14, "buy_below":35, "sell_above":65}

# Buy when RSI crosses back up through the oversold line, sell at overbought.
def on_bar(df, ctx):
    p = ctx.params
    r = rsi(df.close, p.get("length", 14))
    print("RSI", round(r.iloc[-1], 2))          # shows in the Logs tab

    if ctx.position <= 0 and crossover(r, p.get("buy_below", 35)):
        return {"action": "buy", "qty": p.get("qty", 1), "rsi": round(r.iloc[-1], 2)}

    if ctx.position > 0 and crossover(r, p.get("sell_above", 65)):
        return {"action": "sell", "qty": ctx.position, "rsi": round(r.iloc[-1], 2)}
