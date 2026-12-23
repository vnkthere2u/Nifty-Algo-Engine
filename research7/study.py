"""Lead-lag / arbitrage study. Every rule uses only information available BEFORE its entry time.
Costs per round trip: index/commodity futures 0.03%, stocks/ETFs intraday 0.05%, pairs 0.10% (two legs).
Daily tests: tuning (IS) 2010-2021, held-out (OOS) 2022-2026. Hourly tests: first half vs second half."""
import os
import numpy as np
import pandas as pd

D = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "arb")
CUT = pd.Timestamp("2022-01-01")
TZ = {"Asia/Kolkata": ["NIFTY", "BANKNIFTY", "GOLDBEES", "SILVERBEES", "INFY", "HDFCBANK", "ICICIBANK", "WIPRO", "DRREDDY"],
      "Europe/London": ["USDINR"]}


def daily(name):
    d = pd.read_pickle(f"{D}/{name}_1d.pkl")
    tz = next((k for k, v in TZ.items() if name in v), "America/New_York")
    d.index = d.index.tz_convert(tz).tz_localize(None).normalize()
    d = d[~d.index.duplicated(keep="last")]
    return d[d.index >= "2009-01-01"]


def hourly(name):
    d = pd.read_pickle(f"{D}/{name}_1h.pkl")
    d.index = d.index.tz_convert("UTC").tz_localize(None)
    return d


def last_before(src: pd.Series, dates: pd.DatetimeIndex) -> pd.Series:
    """Value of `src` from its last date strictly before each date (e.g. last completed US session before an NSE day)."""
    s = src.sort_index()
    pos = np.searchsorted(s.index.values, dates.values, side="left") - 1
    out = pd.Series(np.where(pos >= 0, s.values[np.clip(pos, 0, None)], np.nan), index=dates)
    return out


def evaluate(ret: pd.Series, label: str, cost: float, rows: list, extra=""):
    """ret: gross per-trade returns (already signed by direction), index = trade date."""
    ret = ret.dropna()
    net = ret - cost
    out = {"strategy": label}
    for lbl, x in (("IS", net[net.index < CUT]), ("OOS", net[net.index >= CUT])):
        if len(x) < 10:
            out.update({f"{lbl}_n": len(x)}); continue
        w = x > 0
        pf = x[w].sum() / -x[~w].sum() if (~w).any() else np.inf
        t = x.mean() / (x.std() / np.sqrt(len(x))) if x.std() > 0 else 0
        out.update({f"{lbl}_n": len(x), f"{lbl}_win%": round(100 * w.mean(), 1), f"{lbl}_avg_bps": round(1e4 * x.mean(), 1),
                    f"{lbl}_PF": round(pf, 2), f"{lbl}_t": round(t, 2), f"{lbl}_ann%": round(100 * x.sum() / (len(x) / 250 + 1e-9) / 1, 1) if False else None})
    out["note"] = extra
    rows.append(out)


def corr_table(x, y, label, rows):
    j = pd.concat([x, y], axis=1).dropna()
    for lbl, part in (("IS", j[j.index < CUT]), ("OOS", j[j.index >= CUT])):
        if len(part) > 20:
            rows.append({"test": label, "period": lbl, "n": len(part), "corr": round(part.iloc[:, 0].corr(part.iloc[:, 1]), 3),
                         "beta": round(np.polyfit(part.iloc[:, 0], part.iloc[:, 1], 1)[0], 3)})


def main():
    R, C = [], []
    # ------------------------------------------------------------------ 2. US -> NIFTY / BANKNIFTY (overnight signal, trade open->close)
    spx = daily("SPX"); spx_ret = spx.Close.pct_change()
    for idx in ("NIFTY", "BANKNIFTY"):
        n = daily(idx)
        n = n[n.index >= "2010-01-01"]
        sig = last_before(spx_ret, n.index)
        gap = n.Open / n.Close.shift() - 1
        oc = n.Close / n.Open - 1
        corr_table(sig, gap, f"S&P overnight -> {idx} opening gap (priced at open?)", C)
        corr_table(sig, oc, f"S&P overnight -> {idx} open->close", C)
        for thr in (0.0, 0.01):
            up, dn = sig > thr, sig < -thr
            evaluate(pd.concat([oc[up], -oc[dn]]).sort_index(), f"{idx}: follow US move (thr {thr:.0%}) open->close", 0.0003, R)
            evaluate(pd.concat([-oc[up], oc[dn]]).sort_index(), f"{idx}: fade US move (thr {thr:.0%}) open->close", 0.0003, R)
        # gap fade: big gap -> trade against it intraday
        big_up, big_dn = gap > 0.007, gap < -0.007
        evaluate(pd.concat([-oc[big_up], oc[big_dn]]).sort_index(), f"{idx}: fade opening gap >0.7% (open->close)", 0.0003, R)
        evaluate(pd.concat([oc[big_up], -oc[big_dn]]).sort_index(), f"{idx}: follow opening gap >0.7% (open->close)", 0.0003, R)

    # ------------------------------------------------------------------ 3. ADRs -> Indian shares
    fx = daily("USDINR").Close
    for adr, loc in (("INFY_ADR", "INFY"), ("HDB_ADR", "HDFCBANK"), ("IBN_ADR", "ICICIBANK"), ("WIT_ADR", "WIPRO"), ("RDY_ADR", "DRREDDY")):
        a, l = daily(adr), daily(loc)
        l = l[l.index >= "2010-01-01"]
        # premium of ADR over local (in USD) on the same calendar date; ADR closes ~11h after the Indian close
        fxl = fx.reindex(l.index.union(fx.index)).ffill().reindex(l.index)
        a_on = a.Close.reindex(l.index.union(a.index)).ffill().reindex(l.index)
        prem = np.log(a.Close / (l.Close.reindex(a.index.union(l.index)).ffill().reindex(a.index) *
                                 (1 / fx.reindex(a.index.union(fx.index)).ffill().reindex(a.index))))
        z = (prem - prem.rolling(60).mean()) / prem.rolling(60).std()
        zsig = last_before(z, l.index)                       # premium after the last US close before the NSE day
        adr_ret = last_before(a.Close.pct_change(), l.index)
        loc_prev = l.Close.pct_change().shift(1)            # local return of the previous NSE day
        unexplained = adr_ret - loc_prev                     # ADR moved but India hadn't
        oc = l.Close / l.Open - 1
        gap = l.Open / l.Close.shift() - 1
        corr_table(unexplained, gap, f"{adr} unexplained move -> {loc} opening gap", C)
        corr_table(unexplained, oc, f"{adr} unexplained move -> {loc} open->close", C)
        corr_table(zsig, oc, f"{adr} premium z -> {loc} open->close", C)
        for thr in (1.5, 2.0):
            evaluate(pd.concat([oc[zsig > thr], -oc[zsig < -thr]]).sort_index(), f"{loc}: ADR premium z>{thr} -> local catches up (open->close)", 0.0005, R)
        evaluate(pd.concat([oc[unexplained > 0.02], -oc[unexplained < -0.02]]).sort_index(), f"{loc}: ADR led by >2% -> follow (open->close)", 0.0005, R)
        evaluate(pd.concat([-oc[unexplained > 0.02], oc[unexplained < -0.02]]).sort_index(), f"{loc}: ADR led by >2% -> fade (open->close)", 0.0005, R)

    # ------------------------------------------------------------------ 4. COMEX gold -> GOLDBEES (NSE-hours ETF)
    gold = daily("GOLD"); g_ret = gold.Close.pct_change()
    for etf, met in (("GOLDBEES", g_ret), ("SILVERBEES", daily("SILVER").Close.pct_change())):
        e = daily(etf); e = e[e.index >= "2010-01-01"]
        sig = last_before(met, e.index)
        oc = e.Close / e.Open - 1
        gap = e.Open / e.Close.shift() - 1
        corr_table(sig, gap, f"COMEX overnight -> {etf} opening gap", C)
        corr_table(sig, oc, f"COMEX overnight -> {etf} open->close", C)
        evaluate(pd.concat([oc[sig > 0.01], -oc[sig < -0.01]]).sort_index(), f"{etf}: follow COMEX move >1% (open->close)", 0.0005, R)
        evaluate(pd.concat([-oc[sig > 0.01], oc[sig < -0.01]]).sort_index(), f"{etf}: fade COMEX move >1% (open->close)", 0.0005, R)
        # long-only version: buy at open only after an up-move
        evaluate(oc[sig > 0.01], f"{etf}: LONG-ONLY buy at open after COMEX +1% (open->close)", 0.0005, R)

    # ------------------------------------------------------------------ 5. DXY -> USDINR (daily)
    dxy = daily("DXY"); usd = daily("USDINR")
    usd = usd[usd.index >= "2010-01-01"]
    sig = last_before(dxy.Close.pct_change(), usd.index)
    r = usd.Close.pct_change()
    corr_table(sig, r, "DXY previous day -> USDINR next day", C)
    evaluate(pd.concat([r[sig > 0.004], -r[sig < -0.004]]).sort_index(), "USDINR: follow DXY move >0.4% (next day)", 0.0002, R)

    # ------------------------------------------------------------------ 6. pair spreads (need a short leg: information only)
    def pair(a, b, label):
        pa, pb = daily(a).Close, daily(b).Close
        j = pd.concat([pa, pb], axis=1).dropna(); j.columns = ["a", "b"]; j = j[j.index >= "2010-01-01"]
        s = np.log(j.a / j.b); z = (s - s.rolling(60).mean()) / s.rolling(60).std()
        ra, rb = j.a.pct_change().shift(-1), j.b.pct_change().shift(-1)          # next-day return of each leg
        spread_next = ra - rb
        pos = pd.Series(0.0, index=j.index); state = 0.0
        for t in range(len(j)):                                                # enter |z|>2, exit at z crossing 0
            zt = z.iloc[t]
            if state == 0 and zt > 2: state = -1
            elif state == 0 and zt < -2: state = 1
            elif state == -1 and zt <= 0: state = 0
            elif state == 1 and zt >= 0: state = 0
            pos.iloc[t] = state
        trade_rets = []; cur = 0.0; inpos = False; start = None
        for t in range(len(j) - 1):
            if pos.iloc[t] != 0:
                if not inpos: inpos, cur, start = True, 0.0, j.index[t]
                cur += pos.iloc[t] * spread_next.iloc[t]
            elif inpos:
                trade_rets.append((start, cur)); inpos = False
        tr = pd.Series({d: v for d, v in trade_rets})
        evaluate(tr, f"PAIR {label}: z-score mean reversion (|z|>2 -> 0)", 0.0010, R, "needs a short leg")
    pair("GOLD", "SILVER", "gold/silver"); pair("NIFTY", "BANKNIFTY", "NIFTY/BankNifty"); pair("WTI", "BRENT", "WTI/Brent")

    # ------------------------------------------------------------------ 1. MCX-close -> MCX-open (hourly, ~2 years): the user's hypothesis
    H = []
    for name in ("GOLD", "SILVER", "WTI"):
        h = hourly(name).Close
        # MCX evening close ~23:30 IST = 18:00 UTC; next MCX open 09:00 IST = 03:30 UTC (use 03:00-04:00 bar open ~ 03:00 UTC)
        dates = pd.date_range(h.index[0].normalize(), h.index[-1].normalize(), freq="D")
        rows = []
        for dday in dates:
            t_mcx_open = dday + pd.Timedelta(hours=3, minutes=30)            # 09:00 IST same day
            t_mcx_close = dday + pd.Timedelta(hours=18)                      # 23:30 IST
            t_next_open = dday + pd.Timedelta(days=1, hours=3, minutes=30)
            def px(t):
                s = h[:t]
                return s.iloc[-1] if len(s) and (t - s.index[-1]) <= pd.Timedelta(hours=2) else np.nan
            p0, p1, p2 = px(t_mcx_open), px(t_mcx_close), px(t_next_open)
            if dday.weekday() < 5 and not np.isnan([p0, p1, p2]).any():
                rows.append((dday, p1 / p0 - 1, p2 / p1 - 1))
        x = pd.DataFrame(rows, columns=["d", "day_ret", "overnight_ret"]).set_index("d")
        half = x.index[len(x) // 2]
        for lbl, part in (("1st half", x[x.index < half]), ("2nd half", x[x.index >= half])):
            sig_up, sig_dn = part.day_ret > 0.005, part.day_ret < -0.005
            follow = pd.concat([part.overnight_ret[sig_up], -part.overnight_ret[sig_dn]]) - 0.0003
            longonly = part.overnight_ret[sig_up] - 0.0003
            uncond = part.overnight_ret - 0.0003
            H.append({"asset": name, "period": lbl, "days": len(part),
                      "corr(day move, overnight move)": round(part.day_ret.corr(part.overnight_ret), 3),
                      "follow: win%": round(100 * (follow > 0).mean(), 1), "follow: avg bps": round(1e4 * follow.mean(), 1),
                      "long-after-up: win%": round(100 * (longonly > 0).mean(), 1), "long-after-up: avg bps": round(1e4 * longonly.mean(), 1),
                      "always-long overnight: avg bps": round(1e4 * uncond.mean(), 1)})

    pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200); pd.set_option("display.max_columns", 30)
    print("=== HOURLY: MCX close (23:30 IST) -> next MCX open (09:00 IST), signal = 09:00-23:30 IST move ===")
    print(pd.DataFrame(H).to_string(index=False))
    print("\n=== CORRELATIONS: is the overnight move priced in at the open, and does anything carry into the day? ===")
    print(pd.DataFrame(C).to_string(index=False))
    print("\n=== TRADING RULES (net of costs) ===")
    T = pd.DataFrame(R).drop(columns=[c for c in pd.DataFrame(R).columns if c.endswith("ann%")])
    print(T.to_string(index=False))
    T.to_csv(f"{D}/../arb_rules.csv", index=False); pd.DataFrame(C).to_csv(f"{D}/../arb_corr.csv", index=False)
    pd.DataFrame(H).to_csv(f"{D}/../arb_hourly.csv", index=False)


if __name__ == "__main__":
    main()
