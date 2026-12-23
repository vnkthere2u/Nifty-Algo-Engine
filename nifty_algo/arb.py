"""Arb Tracker: paper-trades the three lead-lag ideas from research7/ (intraday, long or short).

  1. ADR premium  - |60-day z| of log(ADR close x USDINR / Indian close) > 1.5 after the last US session:
                    z > +1.5 -> BUY the Indian share at the open; z < -1.5 -> SHORT it. 5 pairs.
  2. Bank Nifty   - S&P 500 rose > 1% in its last session -> SHORT Bank Nifty at the open.
  3. Gold/Silver  - COMEX move from 15:30 IST (previous NSE day) to 09:15 IST today:
                    GOLDBEES follows a move > 0.5%, SILVERBEES follows a move > 1% (long if up, short if down).
Entries are paper-filled at the day's 09:15 opening price, exits at the day's close (as backtested).
Costs (round trip): shares 0.06%, Bank Nifty futures 0.03%, ETFs 0.05%. Rs 1 L notional per trade.
"""
from __future__ import annotations

import json
import logging
import time
import traceback
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import requests

from .config import IST, state_dir
from .journal import Journal
from .notify import Notifier, esc

log = logging.getLogger("nifty_algo.arb")

ADR_PAIRS = [("INFY", "INFY.NS", "INFY"), ("HDB", "HDFCBANK.NS", "HDFCBANK"), ("IBN", "ICICIBANK.NS", "ICICIBANK"),
             ("WIT", "WIPRO.NS", "WIPRO"), ("RDY", "DRREDDY.NS", "DRREDDY")]
STRATS = {
    "ADR": {"name": "ADR premium", "cost": 0.0006, "bt": "2022-26: 55% win, PF 1.30, ~14 bps/trade"},
    "BANKNIFTY": {"name": "Bank Nifty fade US rally", "cost": 0.0003, "bt": "2022-26: 58% win, PF 1.59, ~14 bps/trade"},
    "GOLDSILVER": {"name": "Gold/Silver ETF catch-up", "cost": 0.0005, "bt": "2024-26: 57% win, PF 1.69, ~13 bps/trade"},
}
CAPITAL = 100000.0
Z_THR, SPX_THR, GOLD_THR, SILVER_THR = 1.5, 0.01, 0.005, 0.01
ENTRY_MIN, EXIT_MIN = 9 * 60 + 16, 15 * 60 + 35        # IST minutes


# ------------------------------------------------------------------ data
class ArbFeed:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers["User-Agent"] = "Mozilla/5.0"
        self._cache = {}

    def _chart(self, sym, interval, rng):
        key = (sym, interval, rng)
        hit = self._cache.get(key)
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(sym)}"
        for a in range(3):
            try:
                r = self.s.get(url, params={"interval": interval, "range": rng}, timeout=(5, 15))
                if r.status_code == 200:
                    res = (r.json()["chart"]["result"] or [None])[0]
                    if not res or not res.get("timestamp"):
                        return None
                    q = res["indicators"]["quote"][0]
                    d = pd.DataFrame({k.capitalize(): q[k] for k in ("open", "high", "low", "close")},
                                     index=pd.to_datetime(res["timestamp"], unit="s", utc=True)).dropna()
                    d = d[(d.Close > 0) & (d.Open > 0)]
                    d.attrs["tz"] = res["meta"].get("exchangeTimezoneName", "UTC")
                    self._cache[key] = (time.time(), d)
                    return d
            except Exception:
                pass
            time.sleep(1 + a)
        return None

    def daily(self, sym, rng="1y"):
        d = self._chart(sym, "1d", rng)
        if d is None:
            return None
        d = d.copy()
        tz = d.attrs.get("tz", "UTC")
        d.index = d.index.tz_convert(tz).tz_localize(None).normalize()
        d = d[~d.index.duplicated(keep="last")]
        if tz == "Asia/Kolkata":                       # Yahoo's NSE daily bars lag 1-2 days: rebuild recent days from 5m bars
            m = self._chart(sym, "5m", "5d")
            if m is not None and len(m):
                mi = m.copy()
                mi.index = mi.index.tz_convert(tz).tz_localize(None)
                g = mi.groupby(mi.index.normalize())
                recent = pd.DataFrame({"Open": g.Open.first(), "High": g.High.max(), "Low": g.Low.min(), "Close": g.Close.last()})
                d = pd.concat([d[~d.index.isin(recent.index)], recent]).sort_index()
        return d

    def intraday(self, sym, interval="5m", rng="5d"):
        d = self._chart(sym, interval, rng)
        if d is None:
            return None
        d = d.copy()
        d.index = d.index.tz_convert("UTC").tz_localize(None)
        return d


def _last_before(s: pd.Series, day: pd.Timestamp):
    s = s.dropna()
    s = s[s.index < day]
    return (float(s.iloc[-1]), s.index[-1]) if len(s) else (None, None)


def _price_at(s: pd.Series, t_utc: pd.Timestamp, max_gap_h=2):
    x = s[s.index <= t_utc]
    if not len(x) or (t_utc - x.index[-1]) > pd.Timedelta(hours=max_gap_h):
        return None
    return float(x.iloc[-1])


# ------------------------------------------------------------------ signals (pure, testable)
def adr_signal(adr: pd.DataFrame, loc: pd.DataFrame, fx: pd.DataFrame, today: pd.Timestamp):
    """Return (side, z, adr_date) for the Indian share today, or (None, z, date)."""
    lc = loc.Close.reindex(adr.index.union(loc.index)).ffill().reindex(adr.index)
    fxa = fx.Close.reindex(adr.index.union(fx.index)).ffill().reindex(adr.index)
    prem = np.log(adr.Close * fxa / lc)
    z = (prem - prem.rolling(60).mean()) / prem.rolling(60).std()
    zv, zd = _last_before(z, today)
    if zv is None:
        return None, None, None
    side = "LONG" if zv > Z_THR else "SHORT" if zv < -Z_THR else None
    return side, zv, zd


def spx_signal(spx: pd.DataFrame, today: pd.Timestamp):
    r, d = _last_before(spx.Close.pct_change(), today)
    return ("SHORT" if r is not None and r > SPX_THR else None), r, d


def comex_signal(comex_5m: pd.Series, prev_nse_day: pd.Timestamp, today: pd.Timestamp, thr: float):
    """COMEX move from 15:30 IST (10:00 UTC) on the previous NSE day to 09:15 IST (03:45 UTC) today."""
    p0 = _price_at(comex_5m, prev_nse_day + pd.Timedelta(hours=10))
    p1 = _price_at(comex_5m, today + pd.Timedelta(hours=3, minutes=45))
    if p0 is None or p1 is None:
        return None, None
    m = p1 / p0 - 1
    return ("LONG" if m > thr else "SHORT" if m < -thr else None), m


# ------------------------------------------------------------------ engine
class ArbEngine:
    name = "ARB"

    def __init__(self, journal: Journal, feed, notifier: Notifier | None = None):
        self.j, self.feed, self.n = journal, feed, notifier or Notifier()

    def tick(self, now: datetime) -> list:
        now = now.astimezone(IST) if now.tzinfo else now.replace(tzinfo=IST)
        self.j.set("heartbeat", {"ts": now.isoformat(timespec="seconds")})
        m = now.hour * 60 + now.minute
        done = []
        try:
            if self.j.open_positions() and (m >= EXIT_MIN or self._stale_open(now)):
                if self.exit_all(now):
                    done.append("exit")
            today = now.date().isoformat()
            if m >= ENTRY_MIN and now.weekday() < 5 and self.j.get("arb_planned") != today:
                if self.plan_and_enter(now):
                    done.append("entry")
        except Exception as e:
            self.j.event("ERROR", "arb", f"{e}\n{traceback.format_exc()}")
            log.exception("arb tick failed")
        return done

    def _stale_open(self, now) -> bool:
        return any(p["entry_date"] < now.date().isoformat() for p in self.j.open_positions())

    # -------------------------------------------------------------
    def plan_and_enter(self, now: datetime) -> bool:
        today = pd.Timestamp(now.date())
        nse = self.feed.daily("^NSEBANK", "1mo")
        if nse is None:
            return False
        if today not in nse.index:
            if now.hour * 60 + now.minute >= EXIT_MIN:          # no NSE session today (holiday)
                self.j.set("arb_planned", today.date().isoformat())
                self.j.record_decision(today.date().isoformat(), "ARB", None, "NO_SESSION", "ARB", None, None, ["market closed"], {})
            return False
        prev_day = nse.index[nse.index < today][-1]
        late = now.hour * 60 + now.minute > ENTRY_MIN + 14
        plan, notes = [], []

        # 1. ADR premium
        fx = self.feed.daily("INR=X", "1y")
        for adr_sym, loc_sym, label in ADR_PAIRS:
            a, l = self.feed.daily(adr_sym, "1y"), self.feed.daily(loc_sym, "1y")
            if a is None or l is None or fx is None:
                notes.append(f"{label}: data missing"); continue
            side, z, zd = adr_signal(a, l, fx, today)
            if z is not None:
                notes.append(f"{label} ADR z {z:+.2f}")
            if side:
                plan.append(("ADR", label, loc_sym, side, f"ADR premium z {z:+.2f} after US close {zd.date()}"))
        # 2. Bank Nifty
        spx = self.feed.daily("^GSPC", "3mo")
        if spx is not None:
            side, r, d = spx_signal(spx, today)
            if r is not None:
                notes.append(f"S&P {100 * r:+.2f}%")
            if side:
                plan.append(("BANKNIFTY", "BANKNIFTY", "^NSEBANK", side, f"S&P 500 rose {100 * r:+.2f}% on {d.date()}"))
        # 3. Gold / Silver ETFs
        for comex, etf, label, thr in (("GC=F", "GOLDBEES.NS", "GOLDBEES", GOLD_THR), ("SI=F", "SILVERBEES.NS", "SILVERBEES", SILVER_THR)):
            c = self.feed.intraday(comex, "5m", "5d")
            if c is None:
                notes.append(f"{label}: COMEX data missing"); continue
            side, mv = comex_signal(c.Close, prev_day, today, thr)
            if mv is not None:
                notes.append(f"{label[:-4]} overnight {100 * mv:+.2f}%")
            if side:
                plan.append(("GOLDSILVER", label, etf, side, f"COMEX {'gold' if label == 'GOLDBEES' else 'silver'} moved {100 * mv:+.2f}% overnight"))

        # paper fills at today's opening price
        entered = []
        for strat, label, sym, side, why in plan:
            o = self._open_price(sym, today)
            if o is None:
                self.j.event("WARN", "arb", f"no opening price for {sym} on {today.date()}"); continue
            self.j.insert_position(allow_multiple=True, symbol=label, side=side, lots=1, lot_size=1,
                                   entry_ts=now.isoformat(timespec="seconds"), entry_date=today.date().isoformat(),
                                   entry_price=o, entry_atr=None, disaster_stop=None, setup=strat, confidence=None,
                                   confidence_low=None, features=json.dumps({"yahoo": sym, "why": why}), last_price=o,
                                   last_price_ts=now.isoformat(timespec="seconds"))
            entered.append((strat, label, side, o, why))
        self.j.set("arb_planned", today.date().isoformat())
        self.j.record_decision(today.date().isoformat(), "ARB", None, "ENTRY" if entered else "NO_TRADE", "ARB", None, None,
                               [f"{s} {l} @ {o:,.2f}: {w}" for _, l, s, o, w in entered] or ["no arb signals today"],
                               {"signals": notes})
        if entered:
            lines = [f"{'🟢 BUY' if s == 'LONG' else '🔴 SELL'} <b>{esc(l)}</b> @ {o:,.2f} ({STRATS[st]['name']}): {esc(w)}"
                     for st, l, s, o, w in entered]
            self.n.send(f"📡 <b>Arb Tracker — {today:%d-%b} entries</b>{' (late: filled at the 09:15 open)' if late else ''}\n"
                        + "\n".join(lines) + "\nIntraday: all exit at today's close. ₹1 L each (paper).")
        else:
            self.n.send(f"📡 <b>Arb Tracker — {today:%d-%b}</b>: no arb signals today\n" + esc(" · ".join(notes)[:300]))
        return True

    def _open_price(self, sym, day):
        d = self.feed.intraday(sym, "1m", "5d")
        if d is not None:
            x = d[d.index >= day + pd.Timedelta(hours=3, minutes=45)]        # 09:15 IST
            x = x[x.index < day + pd.Timedelta(hours=10, minutes=1)]
            if len(x):
                return float(x.Open.iloc[0])
        dd = self.feed.daily(sym, "1mo")
        if dd is not None and day in dd.index:
            return float(dd.Open[day])
        return None

    def _close_price(self, sym, day, now):
        dd = self.feed.daily(sym, "1mo")
        after_close = pd.Timestamp(now.date()) > day or now.hour * 60 + now.minute >= EXIT_MIN
        if dd is not None and day in dd.index and after_close:
            return float(dd.Close[day])
        return None

    def exit_all(self, now: datetime) -> bool:
        closed = []
        for p in self.j.open_positions():
            info = json.loads(p["features"] or "{}")
            day = pd.Timestamp(p["entry_date"])
            px = self._close_price(info.get("yahoo", p["symbol"]), day, now)
            if px is None:
                continue
            sign = 1 if p["side"] == "LONG" else -1
            cost = STRATS.get(p["setup"], {}).get("cost", 0.0005)
            ret = sign * (px / p["entry_price"] - 1) - cost
            self.j.update_position(p["id"], status="CLOSED", exit_ts=now.isoformat(timespec="seconds"), exit_date=p["entry_date"],
                                   exit_price=px, exit_reason="day close", gross_pts=sign * (px - p["entry_price"]),
                                   net_pts=ret * p["entry_price"], net_inr=ret * CAPITAL, last_price=px)
            closed.append((p, px, ret))
        if not closed:
            return False
        late = any(p["entry_date"] < now.date().isoformat() for p, _, _ in closed)
        lines = [f"{'✅' if r > 0 else '🛑'} {esc(p['symbol'])} {p['side']}: {p['entry_price']:,.2f} → {px:,.2f} = "
                 f"<b>{100 * r:+.2f}%</b> (₹{r * CAPITAL:+,.0f})" for p, px, r in closed]
        day_pnl = sum(r * CAPITAL for _, _, r in closed)
        st = self.stats()
        summary = " · ".join(f"{STRATS[k]['name']}: {v['n']} trades, {v['win']:.0f}% win, ₹{v['pnl']:+,.0f}" for k, v in st.items() if v["n"])
        self.n.send(f"🏁 <b>Arb Tracker — exits{' (late)' if late else ''}</b>\n" + "\n".join(lines)
                    + f"\nToday: <b>₹{day_pnl:+,.0f}</b>\nRunning: {esc(summary)}")
        return True

    def stats(self) -> dict:
        out = {k: {"n": 0, "win": 0.0, "pnl": 0.0} for k in STRATS}
        rows = self.j.closed_positions()
        for k in STRATS:
            t = [r for r in rows if r["setup"] == k]
            if t:
                out[k] = {"n": len(t), "win": 100 * sum(1 for r in t if (r["net_inr"] or 0) > 0) / len(t),
                          "pnl": sum(r["net_inr"] or 0 for r in t)}
        return out


def arb_db_path() -> str:
    return f"{state_dir()}/arb.db"
