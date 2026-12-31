# Python Signal Hub

A self-hosted page that turns a **Python strategy** into **trading signals** and POSTs them to
**another site's webhook** (your execution bot, a TradingView-style receiver, Discord, anything that accepts HTTP).

- Data: **Binance** spot / USDT-M futures, **Alpaca** stock / crypto / option contracts, plus a demo feed
- Runs automatically a few seconds after **every candle close** (1m … 1d), only on closed candles
- **Test** on the latest bar, **Replay** the lookback window bar-by-bar on a candlestick chart — nothing is sent
- Options helpers: `ctx.option_chain(...)` and `ctx.pick_option(side="call", dte=0, offset=0)` — from Tiger for strategies on a Tiger data source, otherwise Alpaca (Alpaca option data is the free 15-min delayed feed until your account allows live OPRA: the server checks every 6 h and switches by itself; `ALPACA_OPTIONS_FEED` in `.env` pins a feed); set Param `"option_source": "tiger"` or `"alpaca"` to choose
- Webhook: multiple URLs, custom headers, optional payload template with `{{placeholders}}`, retry, full history
- Each bar is processed **once** — restarts or "Run now" never send the same bar twice
- Strategies run in a separate process with a time limit, so a broken strategy can't crash the server
- Only dependencies: `pandas`, `numpy`, `requests` (the web server is Python's standard library)

This app **generates signals only**. Order execution stays on the site that receives the webhook.

## Run it

```bash
pip install -r requirements.txt
cp .env.example .env        # set ADMIN_TOKEN, and Alpaca keys if you use Alpaca data
python app.py               # -> http://127.0.0.1:8090
```

Open the page, click 🔑 and enter your `ADMIN_TOKEN`. Pick an example from the sidebar, press
**Test latest bar** / **Replay history**, add your webhook URL, **Send test webhook**, then **Save** with **Live** on.

Run a **single process** (the scheduler lives inside it). Python 3.9+.

### Behind nginx on your site (e.g. `https://your-site.com/admin/py-signal/`)

```nginx
location /admin/py-signal/ {
    proxy_pass http://127.0.0.1:8090/;
    proxy_read_timeout 300s;          # replays can take a while
}
```

The page uses relative URLs, so it works under any prefix (open it with the trailing `/`).

### Keep it running (systemd)

```ini
# /etc/systemd/system/py-signal-hub.service
[Unit]
Description=Python Signal Hub
After=network.target

[Service]
WorkingDirectory=/opt/py-signal-hub
ExecStart=/usr/bin/python3 /opt/py-signal-hub/app.py
Restart=always
User=www-data

[Install]
WantedBy=multi-user.target
```

`sudo systemctl enable --now py-signal-hub` · logs: `journalctl -u py-signal-hub -f`

## Writing a strategy

Define one function. It is called once per closed candle.

```python
def on_bar(df, ctx):
    fast, slow = ema(df.close, 9), ema(df.close, 21)
    if crossover(fast, slow) and ctx.position <= 0:
        return {"action": "buy", "qty": ctx.params.get("qty", 1)}
    if crossunder(fast, slow) and ctx.position > 0:
        return {"action": "sell", "qty": ctx.position}
```

**`df`** — pandas DataFrame of *closed* candles, newest last. Columns `open high low close volume`, UTC index.

**`ctx`**

| | |
|---|---|
| `ctx.symbol`, `ctx.source`, `ctx.timeframe` | what this strategy runs on |
| `ctx.params` | the Params JSON from the page (`qty`, thresholds, a `secret` for the payload…) |
| `ctx.position` | net quantity implied by this strategy's own past signals (buy +qty, sell −qty, close → 0) |
| `ctx.state` | dict you can write to; saved between runs (JSON values only) |
| `ctx.close`, `ctx.time` | last closed bar's close and open time |
| `ctx.candles(symbol, timeframe, limit, source)` | extra data — another timeframe or symbol |
| `ctx.option_chain(underlying, type=, expiration=, expiration_gte=, strike_gte=…)` | Alpaca option snapshots: symbol, expiry, type, strike, bid, ask, last, delta, iv |
| `ctx.pick_option(underlying=None, side="call", dte=0, offset=0)` | nearest expiry ≥ today+dte, strike nearest the price; `offset` > 0 = further OTM |
| `print()` / `ctx.log()` | shows in the Logs tab |

**Built-in helpers:** `ema sma rma rsi atr macd bbands supertrend highest lowest crossover crossunder`,
plus `pd`, `np`, `math`. Any installed library can be imported.

**Return** `None` (no signal), `"buy"`, a dict, or a list of dicts. `action` is required; `symbol`, `qty`
(defaults to `params.qty` or 1) and `price` (defaults to the close) are filled in. **Any extra keys** you
return (`"side"`, `"strike"`, `"tp"`, `"sl"`…) go into the webhook.

Actions that move `ctx.position`: `buy/long` (+qty), `sell/short` (−qty), `close/exit/flat` (→ 0).
Other action names are passed through unchanged.

`params.warmup` (default 50) sets how many bars Replay skips before calling `on_bar`.

### Replay notes
Replay calls `on_bar` on each bar of the lookback window. "Rough P&L / unit" is a quick sanity check
(price difference × qty for signals on the charted symbol, no fees/slippage) — not a backtest.
During replay `pick_option` returns a placeholder contract instead of hitting the live chain.

## Live · Pause · Stop

Each strategy in the sidebar has its own controls, and every change asks for confirmation:

| State | Light | What happens |
|---|---|---|
| **Live** ▶ | green | Runs on every candle close and sends entries and exits |
| **Paused** ⏸ | blue | **No new entries** (they're recorded as *skipped*); exits — take profit, stop loss, time exit, closing signals — still go out, so open positions are never left unmanaged. A reversal while paused only closes. |
| **Stopped** ■ | red | **Stop closes all positions first**: it sends close orders for whatever the strategy holds (option spread, option contract, or stock/crypto position), then stops and resets the strategy |
| Error | yellow | The last run or webhook failed (hover the strategy to see why) |

If a close order can't be delivered, the position is kept on record, the light shows **CLOSE FAILED**, and ■
stays available to retry. Deleting a strategy also closes its positions first; its order records are kept.

Want custom close logic? Define `on_stop(ctx)` in your strategy and return the close signals yourself;
otherwise the default closes `ctx.state["spread"]`, `ctx.state["contract"]`, or the net `ctx.position`.

## Quote search

The search box in the header (press `/` to jump to it) shows a quote for any US stock or ETF (from Tiger) or crypto
(`BTC`, `ETH`, `SOLUSDT`… from Binance): last price, change against the previous close (24 h for crypto), open, high,
low, volume, the day and 52-week ranges, and today's price line. It refreshes every 30 s while open; clicking a price in
the header tape opens its quote too, and **Use in strategy** puts the symbol (and its data source) in the strategy being
edited. Quotes are kept 30 s per symbol on the server (`GET /api/quote?symbol=NVDA`), and a stock quote costs two Tiger
requests, so searching does not use up the candle limit the strategies need.

The strategy's own price also shows under **Symbol**: a chip with the last price and today's change (an option
contract shows its underlying; crypto shows the 24-hour change). It refreshes every minute while the page is open, uses the
same 30–60 s quote cache as the search, and opens the full quote when clicked.

The price bar under the header shows only the symbols your strategies trade (an option contract counts as its underlying),
standing still; click one for its quote. Symbols the server's index list already carries cost no extra data requests;
the others use the cached quote, refreshed every 2 minutes in market hours and every 10 minutes otherwise.

The sidebar is **Market**, **Strategies** and **Settings**. **Market** opens a page of its own (the address ends in
`#market`, so a reload stays there): a price list with the indexes from the price tape, **Your strategies** (each
strategy's stock or crypto not already listed; an option contract counts as its underlying) and a **Watchlist** kept in
this browser, next to a detail panel with the chart (**1D** intraday, **1M** / **1Y** daily closes, with the change over the range), day and 52-week ranges and the strategies that use the symbol. Search
any stock or crypto at the top, then **Add to watchlist**. Clicking a strategy, or the Strategies heading, goes back to the
editor. Under them, **Headlines** lists the latest news (Benzinga, through the Alpaca news feed and the
server's Alpaca keys; kept 5 minutes on the server): **Your symbols**, **All market**, or one symbol (each strategy
symbol, plus the one you are looking at). Headlines open the article in a new tab. **Settings** opens into **Fees** and **Trading accounts**.

## Order records

Every signal is stored as an order: time (MYT), strategy, **entry / exit / reverse**, action, symbol, qty,
price, legs, position before → after, **realized P&L**, delivery status (sent / failed / no webhook /
skipped while paused), how it was triggered (auto, manual run, stop, delete), the exact payload and the
webhook's response. Filter by strategy, status or type, and **Export CSV**.

P&L uses average-cost accounting on the signal prices (options ×100, spreads from the close's
`pnl_per_share`) — before fees and slippage, so your broker's fills are the final word.

## Option data with an auto-picked contract

Data sources **Tiger Option (auto contract)** and **Alpaca Option (auto contract)**: put the underlying in Symbol
(e.g. `TQQQ`) and the hub picks the option contract, then runs your strategy on that contract's candles.
Choose the contract in Params:

| Param | Default | |
|---|---|---|
| `option_side` | `"call"` | `"call"` or `"put"` |
| `option_dte` | `0` | days to expiry: the nearest expiry on or after today + this |
| `option_offset` | `0` | strikes from at-the-money (priced from the underlying's last close); `1` = one strike out of the money |
| `option_roll` | `"daily"` | `"daily"`: pick again each New York day while flat; `"expiry"`: keep until it expires |

The contract never changes while a position is open. It is kept in `ctx.state["auto_contract"]`; your code sees it as
`ctx.contract` (symbol, strike, expiry, type) and `ctx.symbol`, and the stock as `ctx.underlying`. Signals default to
that contract with `asset: "option"` and the option's price, and P&L counts ×100. Options only trade 9:30 AM–4:00 PM New York time.

## Paste a script, the form fills itself

Pasting a whole strategy (anything with `def on_bar`) into the code box fills Name, Data source, Symbol, Timeframe,
Lookback, Capital, Fees and Params from it, and says what it changed (with Undo). Put them in the first comment lines:

```python
# NVDA Grid Ladder
# source: tiger_stock   symbol: NVDA   timeframe: 1m   lookback: 300
# capital: 1000   fee: 2
# params: {"qty": 2, "step": 5}
```

or in a `META = {"name": …, "source": …, "symbol": …, "timeframe": …}` dict. A top-level `DEFAULTS = {…}` (or `PARAMS`)
dict fills Params when there is no `# params:` line. With none of these, the first comment line becomes the Name, and a
ticker at its start (e.g. `NVDA`) becomes the Symbol.

The webhook message (**Payload template**) fills in too, from a top-level `MESSAGE`, `TEMPLATE`, `PAYLOAD_TEMPLATE`,
`WEBHOOK_TEMPLATE`, `WEBHOOK_MESSAGE`, `ALERT_MESSAGE` or `PAYLOAD`: a string is sent as plain text, a dict as JSON, with
the `{{placeholders}}` filled (or `"template"` in `META`):

```python
MESSAGE = """
{{action}} {{qty}} {{symbol}} @ {{price}} ({{reason}})
"""
# or
PAYLOAD_TEMPLATE = {"secret": "{{param.secret}}", "side": "{{action}}", "ticker": "{{symbol}}", "qty": "{{qty}}"}
```

## Buy calls / buy puts switches

Option strategies (an option source, or a script that trades options) show **Option sides** under Order size: **Buy calls
(long)** and **Buy puts**, both on by default. Switching one off sets Params `allow_calls` / `allow_puts` to `false`; the
hub then skips that side's buys (recorded as skipped in Order records) and the strategy forgets the skipped buy, so it never
sends a sell for a contract it never held. Exits of trades already open always go out. Works for any script, without
changing its code; the side is read from the order's `option_type`, its contract symbol, or the auto-picked contract.

**Trading hours** (every strategy, under the order size): switch the sessions new buys may go out in, the same
ones as the clock: **Overnight** 9:00 PM – 4:00 AM, **Pre-market** 4:00 – 9:30 AM, **Regular** 9:30 AM – 4:00 PM,
**After-hours** 4:00 – 8:00 PM (New York time; the week runs Sunday 9 PM to Friday 8 PM; US holidays are not
checked). **All** (or every session on) = no limit. Or pick **Custom** for any From / To (a window that ends before it starts runs
overnight). Saved in Params as `trade_sessions` (e.g. `"pre,regular"`) or `trade_start` / `trade_end`. A buy on a
candle that closes outside is skipped (shown as skipped in Order records, also in Replay); sells and closes always
go out. Tiger stock candles only come in Regular hours, so for those strategies the other sessions add no trades.

## Rules and parameters from the script

The Strategy card reads the code and shows two panels, updated as the code changes:

- **Buy / sell rules** (**Option buy / sell rules** for option scripts): the script's header comments, or `on_bar`'s
  docstring when there are none, with lines starting `BUY`, `BUY CALL`, `BUY PUT`, `SELL`, `EXIT`, `STOP`, `TP`,
  `Entries`, `Contract`… marked. The `Name:` / `Source:` / `Page settings:` lines are left out (the form shows them).
- **Strategy parameters** (**Option strategy parameters**): one box per `"key": value` line of the code's settings dict
  (`CONFIG`, `DEFAULTS`, `p = {...}`…), labelled from the key with the line's `# comment` as help: numbers, text, and
  On/Off switches for True/False. Settings that have their own box above (qty, take profit / stop loss, max lots…) are
  not repeated. A change goes into Params, and on Save into the code's default line, so it works even for code that
  ignores Params. Settings that share a line (`"fast": 4, "slow": 6`) are shown greyed: change those in the code.

A script that picks its own contracts (`ctx.pick_option`, `option_chain`, `open_spread`) gets a note under Data source.
On a stock source it says the candles are the underlying's price and the orders are the script's contracts (keep it that
way). On an *Option (auto contract)* source it warns that the script would run on one hub-picked contract's candles instead.

For option scripts on stock candles, the take profit / stop loss line says the % is of the option's own price instead of
showing a $ amount worked out from the stock.

## Save, undo and history

**Save** shows what will change (settings, Params key by key, and a line-by-line diff of the code) and asks first.
Each save keeps the version it replaces (the last 30 per strategy, in the `strategy_versions` table).
**Undo last save** puts the previous version back; **History** lists the earlier versions, with **Compare**
(that version against the current one) and **Restore**. A restore is itself kept as a version, so it can be undone.
Versions cover the strategy's settings and code, not its live state, position or orders.

## Order size

The Strategy card's **Order size** sets what each order trades, kept in Params:

- **Quantity** — `"qty"`: the same number every order (shares, contracts or coins). Strategies read it as `ctx.params["qty"]`
  and it is the default `qty` of any signal that doesn't give one.
- **Amount ($)** — `"order_amount"`: dollars per order. On every candle the hub sets `ctx.params["qty"]` (and `ctx.order_qty`)
  to amount ÷ price, rounded down: whole shares for stocks, whole contracts (price × 100) for options, 0.000001 for crypto,
  or Params `"qty_step"`; never below one step. A strategy that exits with `ctx.params["qty"]` instead of its position may
  then close a slightly different size than it opened, so exit with the position (or the lot's own qty).

### Max lots

When the code has a lot limit (`max_lots`, `levels`, `max_levels`, `max_positions`, …) a **Max lots** field appears
next to Order size, which then reads *Qty per lot*. The hint shows the most the strategy can hold, e.g.
"3 lots × 0.002 = 0.006 BTC ≈ $293.52". Empty = the code's default; a value goes into Params and, on Save, the code.

### Take profit / Stop loss

The Strategy card's **Take profit %** and **Stop loss %** use the code's own setting, whatever it is called: the first
of `take_profit_pct`, `tp_pct`, `tp_net_pct`, … and `stop_loss_pct`, `sl_pct`, `stop_pct`, … that the code has. The
code's value shows (greyed) as the default; empty = that default. A value goes into Params under the code's name and,
on Save, into the code's line. If the code has no such setting the fields say so — add one to its defaults and use it.
Each has an **On/Off** switch bound to the code's `use_tp` / `use_sl` (or `tp_on`, `use_take_profit`, …): Off = no
take profit / stop loss, On = the % applies, and **0% = exit when the price is back at the buy price**. A code without
such a setting shows the switch greyed out (always on); add e.g. `"use_sl": True` to its defaults and use it.

### Params and the code stay in step

On **Save**, each Params value is also written into the code's matching default, when the code has it as a plain
value on a line of its own, as in a defaults dict:

```python
p = {
    "qty": 0.005,        # Params {"qty": 0.002, "max_lots": 5} turns these into 0.002 and 5
    "max_lots": 3,
}
p.update(ctx.params or {})
```

Numbers, `True`/`False`, `None` and strings are updated, and a trailing `# comment` keeps its column. Left alone:
inline dicts such as `{"action": "buy", "qty": 1}`, computed values, keys written with different values in different
places, and `qty` while Order size is an Amount. The Save dialog lists the code change and History keeps it. Typing a
quantity in Order size updates the code's `qty` line straight away.

**% or $.** The **% | $** switch beside Take profit sets it as dollars per order instead: Params `"tp_amount"` (the $
wanted) and `"tp_amount_key"` (the code's % setting it drives, e.g. `tp_net_pct`). On every candle the hub turns the
dollars into that % from the candle's close and the order quantity (Order size, Max per order, or `"tp_amount_qty"` when
the code fixes its own quantity; × 100 for option contracts), so a lot bought on that candle aims for that many dollars.
When the code's % is after fees (`tp_net_pct`), so are the dollars. Switching back turns the dollars into today's %.

## Trading accounts

**Trading accounts** (sidebar) keeps named places to send orders: a name, broker / platform, the account's webhook
URL(s), an optional **account ID** and optional headers. On each strategy, **Trading account** chooses which
account(s) it trades; its orders go to every chosen account, plus any other webhook URLs on the strategy. Each account
gets the body with its own fields: `account` (the account ID, also in the default JSON when set), `account.name` and
`account.broker` for templates. An account used by a strategy can't be deleted. API: `GET/POST /api/accounts`,
`PUT/DELETE /api/accounts/{id}`; a strategy's `account_ids` is a list of account ids.

## Max quantity per order

A safety limit next to Order size, kept in Params as `max_order_qty`; empty means no limit. The hub enforces it on every
signal the code sends, in live runs, *Test latest bar* and *Replay history* alike:

- an order that opens or adds to a position trades at most this much, and its reason says so ("qty capped 5 → 2");
- an order that reduces or closes a position is never cut, so a position can always be closed in full;
- a reversal (long to short or back) keeps its close and caps only the new side.

When an option contract or spread is capped, the quantity the strategy remembers is capped too, so its exit sells what
was bought.

## Max position

The most a strategy holds at once (shares, contracts or coins), next to Max per order and kept in Params as
`max_position`; empty means no limit. The hub enforces it on every signal, live, in *Test latest bar* and in
*Replay history*: a buy (or short) that would go over is cut to fit, and its reason says so ("qty cut 10 → 5"); one sent
while the position is already at the max is recorded as **skipped** ("max position 30 reached"); sells and closes are
never cut, and a reversal keeps its close and caps the new side. When a buy is cut, a quantity the strategy remembers
for it (`ctx.state["qty"]`, the newest of `ctx.state["lots"]`, an option contract or spread) is cut too, so its exit
sells what was bought.

## Unrealized P&L

The open position's P&L at the latest price: (latest close − average entry) × position (× 100 for option contracts),
before fees. The latest close is the one the strategy's last run fetched, so it adds no data requests. It shows under
Position in the status bar, as a tile next to Realized P&L (summed in *All strategies*) and in the sidebar.
Auto-picked option strategies and spreads show "—": their candles are the underlying's, not the contract's.

## Reset order records

**Reset…** in Order records clears the records shown (this strategy, or all strategies in the *All strategies* view)
after a confirmation that says how many, with an *Export CSV first* link. The records are only hidden, not deleted:
**Undo** right after brings them back (`POST /api/signals/reset` with `{"strategy_id": 1}` or `{"all": true}`,
`POST /api/signals/restore` with the `reset_at` it returned). Strategies, positions and live trading are not affected.

## Fees

Each strategy has optional **Fees per trade**, set in **Fee settings** (button on the Strategy card, or the + menu): pick
or type the amounts, tick the strategies they apply to, Apply. Each change is kept in the strategy's History. Fees are $ per order, $ per share or contract, % of trade value
(options ×100) and a minimum per order. Every order the hub sends gets its fee: `per order + per unit × qty + % × value`,
raised to the minimum. In Order records the entry fee is added to the position's cost and the exit fee is taken off,
so P&L and P&L % are after fees (a spread's close also pays its opening order's fee). Fees apply to orders from the
time they are set; replays don't include them.

## Option strategy builder

Pick a strategy in the sidebar under **Option strategy builder** and the script and Params are written for you:

| Strategy | Bias | Legs (strike steps from ATM) | Premium |
|---|---|---|---|
| **Long spread** | directional | bull: buy call `k`, sell call `k+w` · bear: buy put `−k`, sell put `−(k+w)` | debit |
| **Short spread** | directional | bull: sell put `−s`, buy put `−(s+w)` · bear: sell call `+s`, buy call `+(s+w)` | credit |
| **Iron condor** | neutral | buy put `−(s+w)`, sell put `−s`, sell call `+s`, buy call `+(s+w)` | credit |
| **Iron butterfly** | neutral | buy put `−w`, sell put ATM, sell call ATM, buy call `+w` | credit |

**Entry triggers** — directional: EMA cross, Supertrend flip, RSI reversal, opening range breakout, time of day
(fixed bias). Neutral: RSI in a range, Bollinger squeeze, time of day.
**Exits** — take profit / stop loss as % of the entry debit or credit (from live option quotes), close by a set
New York time on expiry day (or N days before), and for directional spreads, exit on the opposite signal.
Entries only inside the trading window, optionally max one per day.

Changing a number in the builder only updates Params; changing the strategy or trigger regenerates the code
(it asks first if you edited it). Signals run on the underlying (`alpaca_stock`, e.g. QQQ). Contracts come from
Alpaca's live chain at the nearest expiry ≥ today + DTE, so **Alpaca keys are required**. Replay uses placeholder
contracts (no historical option prices), so it shows *when* trades would open/close, not option P&L.

Helpers you can also use in your own scripts: `ctx.open_spread(name, legs, dte, qty, direction)`,
`ctx.spread_exit(take_profit_pct, stop_loss_pct, exit_time, exit_days_before)`, `ctx.close_spread(reason)`,
`ctx.spread_value()`, `ctx.now_et`, `ctx.in_session(start, end)`, `to_et(df)`.

Multi-leg signals use `action: "open"` / `"close"` and carry Alpaca-style legs:

```json
{"action": "open", "symbol": "QQQ", "qty": 1, "asset": "option", "order_class": "mleg",
 "strategy_type": "iron_condor", "direction": "neutral", "expiry": "2026-10-27",
 "price_type": "credit", "limit_price": 0.8, "underlying_price": 600.12,
 "legs": [{"symbol": "QQQ261027P00595000", "side": "buy",  "ratio_qty": 1, "position_intent": "buy_to_open",  "type": "put",  "strike": 595, "mid": 0.05},
          {"symbol": "QQQ261027P00597000", "side": "sell", "ratio_qty": 1, "position_intent": "sell_to_open", "type": "put",  "strike": 597, "mid": 0.45},
          {"symbol": "QQQ261027C00603000", "side": "sell", "ratio_qty": 1, "position_intent": "sell_to_open", "type": "call", "strike": 603, "mid": 0.45},
          {"symbol": "QQQ261027C00605000", "side": "buy",  "ratio_qty": 1, "position_intent": "buy_to_open",  "type": "call", "strike": 605, "mid": 0.05}]}
```

The close signal reverses every leg (`sell_to_close` / `buy_to_close`) and adds `reason`, `entry_price` and
`pnl_per_share`. In a custom template use `{{legs}}` (inserted as a JSON array), `{{limit_price}}`, `{{price_type}}`.

## Webhook payload

With an empty template the body is JSON with every field:

```json
{"strategy": "BTC futures — EMA cross L/S", "strategy_id": 3, "signal_id": "3-2026-10-27T03:45:00+00:00-0",
 "exchange": "BINANCE", "asset": "crypto_futures", "source": "binance_futures", "timeframe": "15m",
 "bar_time": "2026-10-27T03:45:00+00:00", "time": "2026-10-27T04:00:05+00:00",
 "action": "buy", "symbol": "BTCUSDT", "qty": 0.01, "price": 68250.1, "side": "long", "position": 0.01}
```

Or write your own template (click **Insert JSON template**). Placeholders: `{{action}} {{symbol}} {{qty}}
{{price}} {{strategy}} {{strategy_id}} {{signal_id}} {{exchange}} {{asset}} {{source}} {{timeframe}}
{{bar_time}} {{time}} {{position}} {{comment}}`, `{{param.NAME}}` for any param, and any extra key your
strategy returns. Missing values become `null` (or empty inside quotes). A body that is valid JSON is sent as
`application/json`, otherwise `text/plain`. Use **Extra headers** for auth headers. `signal_id` is unique per
signal — use it on the receiving side to ignore duplicates.

Failed deliveries are retried once and shown in **Sent signals** and as the strategy's last error.

## Security
The page executes Python on your server. Always set `ADMIN_TOKEN`, serve it over HTTPS, and keep it on an
admin path. API keys stay in `.env` on the server and are never sent to the browser.

## Files
- `app.py` — web server, API, scheduler, webhook delivery, SQLite storage (`signals.db`)
- `engine.py` — data fetchers, indicators, option helpers, strategy runner (also runnable: `python engine.py < job.json`)
- `static/index.html` — the page
- `examples/` — the example strategies as `.py` files
