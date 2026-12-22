"""A signal that names an option contract is sent for that contract, at its own price, with an id (run: pytest tests)."""
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import app  # noqa: E402
import engine  # noqa: E402

CALL, PUT = "TQQQ261221C00055000", "TQQQ261223P00028000"


def ctx(replay=False, contract=CALL):
    return SimpleNamespace(symbol=contract, contract=contract, underlying="TQQQ", params={"qty": 1}, close=0.05,
                           replay=replay, timeframe="5m", log=lambda *a: None)


def quotes(monkeypatch, q):
    monkeypatch.setattr(engine, "option_snapshots", lambda symbols, source=None: {PUT: q})


def test_the_named_contract_replaces_the_sources_auto_contract(monkeypatch):
    quotes(monkeypatch, {"bid": 0.03, "ask": 0.04, "last": 0.05, "mid": 0.035})
    buy, = engine.normalize({"action": "buy", "contract": PUT, "option_symbol": PUT}, ctx())
    assert (buy["symbol"], buy["asset"], buy["underlying"], buy["price"]) == (PUT, "option", "TQQQ", 0.04)
    sell, = engine.normalize({"action": "sell", "option_symbol": PUT}, ctx())
    assert sell["price"] == 0.03   # a sell gets the bid


def test_what_the_strategy_set_itself_is_kept(monkeypatch):
    monkeypatch.setattr(engine, "option_snapshots", lambda *a, **k: pytest.fail("no lookup when the price is given"))
    sig, = engine.normalize({"action": "buy", "symbol": PUT, "price": 0.07, "contract": PUT}, ctx())
    assert (sig["symbol"], sig["price"]) == (PUT, 0.07)
    sig, = engine.normalize({"action": "buy", "contract": PUT, "price": 0.06}, ctx())
    assert (sig["symbol"], sig["price"]) == (PUT, 0.06)


def test_replay_asks_the_data_source_nothing():
    sig, = engine.normalize({"action": "buy", "contract": PUT}, ctx(replay=True))
    assert (sig["symbol"], sig["price"]) == (PUT, 0.05)


def test_no_price_anywhere_means_no_signal(monkeypatch):
    quotes(monkeypatch, {})
    monkeypatch.setattr(engine, "fetch_candles", lambda *a, **k: pd.DataFrame({"close": []}))
    with pytest.raises(RuntimeError, match="not sent"):
        engine.normalize({"action": "buy", "contract": PUT}, ctx())


def test_a_plain_stock_signal_is_unchanged():
    sig, = engine.normalize({"action": "buy"}, SimpleNamespace(symbol="TQQQ", contract=None, underlying="TQQQ", params={"qty": 3},
                                                              close=54.0, replay=False, timeframe="5m", log=print))
    assert (sig["symbol"], sig["price"], sig["qty"]) == ("TQQQ", 54.0, 3)


def test_the_payload_carries_an_id_and_the_asset_class():
    s = {"id": 1, "name": "QHS01", "source": "tiger_option_auto", "timeframe": "5m", "params": {}}
    v = app.signal_vars(s, {"action": "buy", "symbol": PUT, "asset": "option"}, "2026-12-21T16:05:00+00:00", 0)
    assert v["id"] == v["signal_id"] == "1-2026-12-21T16:05:00+00:00-0" and v["assetClass"] == "option"
