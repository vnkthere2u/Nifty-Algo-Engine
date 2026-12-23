"""Daily (max history) and hourly (730d) Yahoo data for the lead-lag / arbitrage study."""
import os, time, pandas as pd, requests
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "arb")
DAILY = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "SPX": "^GSPC", "ES": "ES=F", "GOLD": "GC=F", "SILVER": "SI=F",
         "WTI": "CL=F", "BRENT": "BZ=F", "USDINR": "INR=X", "DXY": "DX-Y.NYB", "GOLDBEES": "GOLDBEES.NS",
         "SILVERBEES": "SILVERBEES.NS", "INFY_ADR": "INFY", "INFY": "INFY.NS", "HDB_ADR": "HDB", "HDFCBANK": "HDFCBANK.NS",
         "IBN_ADR": "IBN", "ICICIBANK": "ICICIBANK.NS", "WIT_ADR": "WIT", "WIPRO": "WIPRO.NS", "RDY_ADR": "RDY",
         "DRREDDY": "DRREDDY.NS", "GLD": "GLD", "SLV": "SLV"}
HOURLY = {"GOLD": "GC=F", "SILVER": "SI=F", "WTI": "CL=F", "ES": "ES=F", "NIFTY": "^NSEI", "USDINR": "INR=X",
          "GOLDBEES": "GOLDBEES.NS", "DXY": "DX-Y.NYB"}
S = requests.Session(); S.headers["User-Agent"] = "Mozilla/5.0"

def get(sym, interval, **kw):
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(sym)}"
    for a in range(4):
        r = S.get(url, params={"interval": interval, "events": "div,splits", "includeAdjustedClose": "true", **kw}, timeout=30)
        if r.status_code == 200: break
        time.sleep(2 ** a)
    res = (r.json()["chart"]["result"] or [None])[0]
    if not res or not res.get("timestamp"): return None
    q = res["indicators"]["quote"][0]
    idx = pd.to_datetime(res["timestamp"], unit="s", utc=True)
    d = pd.DataFrame({k.capitalize(): q[k] for k in ("open", "high", "low", "close", "volume")}, index=idx)
    if interval == "1d" and "adjclose" in res["indicators"]:
        adj = pd.Series(res["indicators"]["adjclose"][0]["adjclose"], index=idx)
        f = (adj / d.Close).where(lambda x: x > 0)
        for c in ("Open", "High", "Low", "Close"): d[c] = d[c] * f
    d = d.dropna(subset=["Open", "Close"]); d = d[(d.Close > 0) & (d.Open > 0)]
    d.attrs["tz"] = res["meta"].get("exchangeTimezoneName")
    return d[~d.index.duplicated(keep="last")]

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for name, sym in DAILY.items():
        d = get(sym, "1d", period1=946684800, period2=int(time.time()))
        if d is None: print("MISSING daily", name); continue
        d.to_pickle(f"{OUT}/{name}_1d.pkl"); print(f"daily  {name:10s} {len(d):5d} {d.index[0].date()} -> {d.index[-1].date()} tz={d.attrs.get('tz')}")
        time.sleep(0.3)
    for name, sym in HOURLY.items():
        d = get(sym, "60m", range="730d")
        if d is None: print("MISSING hourly", name); continue
        d.to_pickle(f"{OUT}/{name}_1h.pkl"); print(f"hourly {name:10s} {len(d):5d} {d.index[0]} -> {d.index[-1]}")
        time.sleep(0.3)
