import numpy as np, pandas as pd
from study import daily, hourly, last_before, CUT

def stats(x, cost):
    x = x.dropna() - cost
    if len(x) < 10: return dict(n=len(x))
    w = x > 0
    return dict(n=len(x), win=round(100 * w.mean(), 1), bps=round(1e4 * x.mean(), 1),
                pf=round(x[w].sum() / -x[~w].sum(), 2), t=round(x.mean() / (x.std() / np.sqrt(len(x))), 2))

def split(x, cost, label, rows, extra=None):
    a, b = stats(x[x.index < CUT], cost), stats(x[x.index >= CUT], cost)
    rows.append({"rule": label, **{f"IS_{k}": v for k, v in a.items()}, **{f"OOS_{k}": v for k, v in b.items()}, **(extra or {})})

pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
R = []
# ---------------- A. ADR premium -> local open->close, pooled 5 ADRs
fx = daily("USDINR").Close
sigs = {}
for adr, loc in (("INFY_ADR", "INFY"), ("HDB_ADR", "HDFCBANK"), ("IBN_ADR", "ICICIBANK"), ("WIT_ADR", "WIPRO"), ("RDY_ADR", "DRREDDY")):
    a, l = daily(adr), daily(loc); l = l[l.index >= "2010-01-01"]
    lc = l.Close.reindex(a.index.union(l.index)).ffill().reindex(a.index)
    fxa = fx.reindex(a.index.union(fx.index)).ffill().reindex(a.index)
    prem = np.log(a.Close * fxa / lc)
    z = (prem - prem.rolling(60).mean()) / prem.rolling(60).std()
    sigs[loc] = (last_before(z, l.index), l.Close / l.Open - 1)
for thr in (1.0, 1.25, 1.5, 1.75, 2.0):
    longs = pd.concat([oc[z > thr] for z, oc in sigs.values()]).sort_index()
    shorts = pd.concat([-oc[z < -thr] for z, oc in sigs.values()]).sort_index()
    split(longs, 0.0006, f"ADR pooled LONG-only z>{thr}", R)
    split(pd.concat([longs, shorts]).sort_index(), 0.0006, f"ADR pooled long+short |z|>{thr}", R)
for loc, (z, oc) in sigs.items():
    split(oc[z > 1.5], 0.0006, f"  {loc} LONG-only z>1.5", R)
longs = pd.concat([oc[z > 1.5] for z, oc in sigs.values()]).sort_index() - 0.0006
print("ADR pooled long-only z>1.5, by year (win%, avg bps, n):")
print(longs.groupby(longs.index.year).agg(win=lambda x: round(100 * (x > 0).mean()), bps=lambda x: round(1e4 * x.mean(), 1), n="size").T.to_string())

# ---------------- B. BankNifty / NIFTY fade big US moves
spx_ret = daily("SPX").Close.pct_change()
for idx in ("BANKNIFTY", "NIFTY"):
    n = daily(idx); n = n[n.index >= "2010-01-01"]
    sig = last_before(spx_ret, n.index); oc = n.Close / n.Open - 1
    for thr in (0.0075, 0.01, 0.015):
        split(pd.concat([-oc[sig > thr], oc[sig < -thr]]).sort_index(), 0.0003, f"{idx} fade US >{thr:.2%} (long+short)", R)
        split(oc[sig < -thr], 0.0003, f"{idx} LONG-only: buy open after US fell >{thr:.2%}", R)
        split(-oc[sig > thr], 0.0003, f"{idx} SHORT-only: sell open after US rose >{thr:.2%}", R)

# ---------------- C. DXY -> USDINR at NSE currency-futures hours (hourly, ~2y)
d, u = hourly("DXY").Close, hourly("USDINR").Close
days = pd.date_range(u.index[0].normalize(), u.index[-1].normalize(), freq="D")
rows = []
def px(s, t):
    x = s[:t]; return x.iloc[-1] if len(x) and t - x.index[-1] <= pd.Timedelta(hours=2) else np.nan
for dd in days:
    if dd.weekday() >= 5: continue
    prev = dd - pd.Timedelta(days=3 if dd.weekday() == 0 else 1)
    t_close_prev, t_open, t_close = prev + pd.Timedelta(hours=11, minutes=30), dd + pd.Timedelta(hours=3, minutes=30), dd + pd.Timedelta(hours=11, minutes=30)
    a0, a1 = px(d, t_close_prev), px(d, t_open)          # DXY from prev NSE-FX close (17:00 IST) to today's open (09:00 IST)
    b1, b2 = px(u, t_open), px(u, t_close)                 # USDINR during NSE-FX session today
    b0 = px(u, t_close_prev)
    if not np.isnan([a0, a1, b0, b1, b2]).any():
        rows.append((dd, a1 / a0 - 1, b1 / b0 - 1, b2 / b1 - 1))
x = pd.DataFrame(rows, columns=["d", "dxy_overnight", "inr_gap", "inr_session"]).set_index("d")
print("\nDXY overnight -> USDINR (hourly, tradable timing): n=", len(x),
      "| corr with INR opening gap:", round(x.dxy_overnight.corr(x.inr_gap), 3),
      "| corr with INR session move (tradable):", round(x.dxy_overnight.corr(x.inr_session), 3))
fol = pd.concat([x.inr_session[x.dxy_overnight > 0.002], -x.inr_session[x.dxy_overnight < -0.002]]).sort_index() - 0.0002
print("   follow DXY>0.2% during NSE session:", stats(fol + 0.0002, 0.0002))

# ---------------- D. COMEX -> GOLDBEES/SILVER at true NSE times (hourly gold, daily-open ETF), 2024-26
g = hourly("GOLD").Close
gb = daily("GOLDBEES"); gb = gb[gb.index >= g.index[0].normalize()]
rows = []
for dd in gb.index[1:]:
    prev = gb.index[gb.index < dd][-1]
    g0, g1 = px(g, prev + pd.Timedelta(hours=10)), px(g, dd + pd.Timedelta(hours=3, minutes=45))   # 15:30 IST prev -> 09:15 IST
    if not np.isnan([g0, g1]).any():
        rows.append((dd, g1 / g0 - 1, gb.Open[dd] / gb.Close[prev] - 1, gb.Close[dd] / gb.Open[dd] - 1))
y = pd.DataFrame(rows, columns=["d", "gold_overnight", "etf_gap", "etf_session"]).set_index("d")
print("\nCOMEX overnight (15:30->09:15 IST) -> GOLDBEES: n=", len(y), "| corr gap:", round(y.gold_overnight.corr(y.etf_gap), 3),
      "| gap beta:", round(np.polyfit(y.gold_overnight, y.etf_gap, 1)[0], 2), "| corr session (tradable):", round(y.gold_overnight.corr(y.etf_session), 3))
fol = pd.concat([y.etf_session[y.gold_overnight > 0.005], -y.etf_session[y.gold_overnight < -0.005]]) - 0.0005
print("   follow gold >0.5%:", stats(fol + 0.0005, 0.0005), "| long-only after +0.5%:", stats(y.etf_session[y.gold_overnight > 0.005], 0.0005))

print("\n=== VALIDATION RULES (net of costs: ADR stocks 0.06%, index futures 0.03%) ===")
print(pd.DataFrame(R).to_string(index=False))
