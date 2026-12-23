from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from nifty_algo.arb import ArbEngine, adr_signal, comex_signal, spx_signal
from nifty_algo.config import IST
from nifty_algo.journal import Journal
from nifty_algo.notify import Notifier

DAY = pd.Timestamp("2026-12-24")          # a Thursday
PREV = pd.Timestamp("2026-12-23")


def _daily(values, end=PREV, open_=None):
    idx = pd.bdate_range(end=end, periods=len(values))
    v = np.asarray(values, float)
    return pd.DataFrame({"Open": open_ if open_ is not None else v, "High": v * 1.01, "Low": v * 0.99, "Close": v}, index=idx)


def test_adr_signal_long_when_adr_rich():
    n = 120
    loc = _daily(np.full(n, 1500.0))
    fx = _daily(np.full(n, 85.0))
    a = np.full(n, 1500.0 / 85.0) * (1 + np.random.default_rng(0).normal(0, 0.001, n))
    a[-1] *= 1.03                                            # ADR jumps 3% after the Indian close
    side, z, d = adr_signal(_daily(a), loc, fx, DAY)
    assert side == "LONG" and z > 1.5 and d == PREV


def test_spx_signal_threshold():
    assert spx_signal(_daily([100, 100, 101.5]), DAY)[0] == "SHORT"
    assert spx_signal(_daily([100, 100, 100.5]), DAY)[0] is None


def test_comex_signal_window():
    idx = pd.date_range(PREV + pd.Timedelta(hours=8), DAY + pd.Timedelta(hours=5), freq="5min")
    s = pd.Series(2000.0, index=idx)
    s[s.index >= PREV + pd.Timedelta(hours=12)] = 2014.0     # +0.7% after 15:30 IST
    side, mv = comex_signal(s, PREV, DAY, 0.005)
    assert side == "LONG" and mv == pytest.approx(0.007)


class FakeFeed:
    """BankNifty opens 50000, closes 49500 today; S&P +1.5% last night -> SHORT; other signals quiet."""
    def __init__(self, session=True):
        self.session = session

    def daily(self, sym, rng="1y"):
        end = DAY if self.session else PREV
        if sym == "^GSPC":
            return _daily([100, 100, 101.5])
        if sym == "^NSEBANK":
            d = _daily(np.full(30, 50000.0), end=end)
            if self.session:
                d.loc[DAY, ["Open", "Close"]] = [50000.0, 49500.0]
            return d
        return _daily(np.full(120, 1000.0), end=end)

    def intraday(self, sym, interval="5m", rng="5d"):
        idx = pd.date_range(PREV + pd.Timedelta(hours=3), DAY + pd.Timedelta(hours=10), freq="1min")
        v = 50000.0 if sym == "^NSEBANK" else 2000.0
        return pd.DataFrame({"Open": v, "High": v, "Low": v, "Close": v}, index=idx)


def _at(h, m, day=DAY):
    return datetime(day.year, day.month, day.day, h, m, tzinfo=IST)


def test_lifecycle_entry_at_open_exit_at_close(tmp_path):
    eng = ArbEngine(Journal(str(tmp_path / "a.db")), FakeFeed(), Notifier())
    assert eng.tick(_at(9, 10)) == []                        # before the open: nothing
    assert "entry" in eng.tick(_at(9, 17))
    pos = eng.j.open_positions()
    assert [(p["symbol"], p["side"], p["entry_price"]) for p in pos] == [("BANKNIFTY", "SHORT", 50000.0)]
    assert "entry" not in eng.tick(_at(9, 30))               # once per day
    assert "exit" not in eng.tick(_at(14, 0))                # holds until the close
    assert "exit" in eng.tick(_at(15, 40))
    c = eng.j.closed_positions()[0]
    assert c["exit_price"] == 49500.0 and c["net_inr"] == pytest.approx((0.01 - 0.0003) * 100000)   # short gained 1%
    assert any("SELL" in m and "BANKNIFTY" in m for m in eng.n.sent) and any("exits" in m for m in eng.n.sent)


def test_holiday_no_trades(tmp_path):
    eng = ArbEngine(Journal(str(tmp_path / "a.db")), FakeFeed(session=False), Notifier())
    eng.tick(_at(9, 17)); eng.tick(_at(15, 40))
    assert eng.j.open_positions() == [] and eng.j.closed_positions() == []
