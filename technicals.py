"""Price history from tastytrade's DXLink feed, plus standard technical indicators.

Daily candles come from tastytrade's own market-data stream (regular trading hours only),
then the indicators are worked out with the usual textbook formulas:
  SMA  - simple average of closes (5/20/50/100/200 days)
  RSI  - Wilder's 14-day Relative Strength Index
  ATR  - Wilder's 14-day Average True Range (and a simple 14-day average, for comparison)
  ADX  - Wilder's 14-day trend strength, with +DI / -DI
  MACD - 12/26 EMA difference with a 9-day signal line
"""
from __future__ import annotations

import asyncio
import json
import math
import time
from datetime import datetime, timedelta, timezone

import websockets

DXLINK_VERSION = "0.1-DXF-JS/0.3.0"
CANDLE_FIELDS = ["eventType", "eventSymbol", "eventFlags", "time", "open", "high", "low", "close", "volume"]
SNAPSHOT_END, SNAPSHOT_SNIP, REMOVE_EVENT = 0x08, 0x10, 0x02


async def fetch_candles(tasty, symbol: str, interval: str = "1d", days: int = 420,
                        max_wait: float = 20.0) -> list[dict]:
    """Daily (or other interval) candles for one symbol, oldest first."""
    tok = await tasty.get("/api-quote-tokens")
    url, token = tok["dxlink-url"], tok["token"]
    start_ms = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp() * 1000)
    dx_symbol = f"{symbol}{{={interval},tho=true}}"
    candles: dict[int, dict] = {}
    fields = CANDLE_FIELDS
    done = False
    async with websockets.connect(url, ping_interval=None, max_size=None, open_timeout=15) as ws:
        await ws.send(json.dumps({"type": "SETUP", "channel": 0, "keepaliveTimeout": 60,
                                  "acceptKeepaliveTimeout": 60, "version": DXLINK_VERSION}))
        deadline = time.monotonic() + max_wait
        last_data = None
        while time.monotonic() < deadline and not done:
            timeout = 3.0 if last_data else max(0.5, deadline - time.monotonic())
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
            except asyncio.TimeoutError:
                if last_data:  # data has stopped arriving: treat history as complete
                    break
                continue
            msg = json.loads(raw)
            t = msg.get("type")
            if t == "AUTH_STATE" and msg.get("state") == "UNAUTHORIZED":
                await ws.send(json.dumps({"type": "AUTH", "channel": 0, "token": token}))
            elif t == "AUTH_STATE" and msg.get("state") == "AUTHORIZED":
                await ws.send(json.dumps({"type": "CHANNEL_REQUEST", "channel": 1, "service": "FEED",
                                          "parameters": {"contract": "AUTO"}}))
            elif t == "CHANNEL_OPENED" and msg.get("channel") == 1:
                await ws.send(json.dumps({"type": "FEED_SETUP", "channel": 1, "acceptAggregationPeriod": 0.1,
                                          "acceptDataFormat": "COMPACT",
                                          "acceptEventFields": {"Candle": CANDLE_FIELDS}}))
                await ws.send(json.dumps({"type": "FEED_SUBSCRIPTION", "channel": 1, "reset": True,
                                          "add": [{"type": "Candle", "symbol": dx_symbol, "fromTime": start_ms}]}))
            elif t == "FEED_CONFIG":
                got = (msg.get("eventFields") or {}).get("Candle")
                if got:
                    fields = got
            elif t == "FEED_DATA":
                last_data = time.monotonic()
                data = msg.get("data") or []
                if len(data) == 2 and data[0] == "Candle" and isinstance(data[1], list):
                    flat, n = data[1], len(fields)
                    rows = [dict(zip(fields, flat[i:i + n])) for i in range(0, len(flat) - n + 1, n)]
                elif data and isinstance(data[0], dict):
                    rows = data
                else:
                    rows = []
                for r in rows:
                    flags = int(r.get("eventFlags") or 0)
                    ts = r.get("time")
                    if ts is None:
                        continue
                    if flags & REMOVE_EVENT:
                        candles.pop(int(ts), None)
                    else:
                        c = _num(r.get("close"))
                        if c is not None and c > 0:
                            candles[int(ts)] = {
                                "time": int(ts), "open": _num(r.get("open")), "high": _num(r.get("high")),
                                "low": _num(r.get("low")), "close": c, "volume": _num(r.get("volume")) or 0.0,
                            }
                    if flags & (SNAPSHOT_END | SNAPSHOT_SNIP):
                        done = True
            elif t == "ERROR":
                raise RuntimeError(f"tastytrade data stream error: {msg.get('message')}")
            elif t == "KEEPALIVE":
                await ws.send(json.dumps({"type": "KEEPALIVE", "channel": 0}))
    out = [candles[k] for k in sorted(candles)]
    for c in out:
        c["date"] = datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        for k in ("open", "high", "low"):
            if not c[k]:
                c[k] = c["close"]
    return out


def _num(v):
    try:
        f = float(v)
        return None if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return None


def sma(xs, n):
    return sum(xs[-n:]) / n if len(xs) >= n else None


def ema_series(xs, n):
    if len(xs) < n:
        return []
    k = 2 / (n + 1)
    out = [sum(xs[:n]) / n]
    for x in xs[n:]:
        out.append(x * k + out[-1] * (1 - k))
    return out  # aligned to xs[n-1:]


def wilder(values, n):
    """Wilder smoothing: first value is a simple mean, then (prev*(n-1)+x)/n."""
    if len(values) < n:
        return []
    out = [sum(values[:n]) / n]
    for v in values[n:]:
        out.append((out[-1] * (n - 1) + v) / n)
    return out


def rsi(closes, n=14):
    if len(closes) <= n:
        return None
    gains = [max(closes[i] - closes[i - 1], 0) for i in range(1, len(closes))]
    losses = [max(closes[i - 1] - closes[i], 0) for i in range(1, len(closes))]
    ag, al = wilder(gains, n), wilder(losses, n)
    if not ag:
        return None
    if al[-1] == 0:
        return 100.0
    return 100 - 100 / (1 + ag[-1] / al[-1])


def true_ranges(h, l, c):
    return [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, len(c))]


def adx(h, l, c, n=14):
    if len(c) < 2 * n + 1:
        return None, None, None
    tr = true_ranges(h, l, c)
    pdm = [(h[i] - h[i - 1]) if (h[i] - h[i - 1]) > (l[i - 1] - l[i]) and (h[i] - h[i - 1]) > 0 else 0
           for i in range(1, len(c))]
    ndm = [(l[i - 1] - l[i]) if (l[i - 1] - l[i]) > (h[i] - h[i - 1]) and (l[i - 1] - l[i]) > 0 else 0
           for i in range(1, len(c))]
    # Wilder sums (not means) for DI
    def wsum(xs):
        s = [sum(xs[:n])]
        for x in xs[n:]:
            s.append(s[-1] - s[-1] / n + x)
        return s
    trs, ps, ns = wsum(tr), wsum(pdm), wsum(ndm)
    pdi = [100 * p / t if t else 0 for p, t in zip(ps, trs)]
    ndi = [100 * q / t if t else 0 for q, t in zip(ns, trs)]
    dx = [100 * abs(a - b) / (a + b) if (a + b) else 0 for a, b in zip(pdi, ndi)]
    ad = wilder(dx, n)
    return (ad[-1] if ad else None), pdi[-1], ndi[-1]


def r(v, d=2):
    return None if v is None else round(v, d)


COMMON_RATIOS = [2, 3, 4, 5, 6, 8, 10, 15, 20, 25, 30, 40, 50, 100]


def adjust_splits(candles: list[dict]) -> tuple[list[dict], list[dict]]:
    """Detect share splits in unadjusted daily bars and rescale earlier bars.

    A split shows as an overnight gap of at least 2x (or at most 1/2) between one close
    and the next open that sits within 6% of a common split ratio. Leveraged ETFs can
    move ~30-40% in a day, but not 2x overnight, so real moves are left alone."""
    adj = [dict(x) for x in candles]
    found = []
    for i in range(len(adj) - 1, 0, -1):
        prev_close, today_open = adj[i - 1]["close"], adj[i]["open"] or adj[i]["close"]
        if not prev_close or not today_open:
            continue
        g = prev_close / today_open
        for ratio in COMMON_RATIOS:
            for f, kind in ((ratio, "forward"), (1 / ratio, "reverse")):
                if abs(g / f - 1) <= 0.06:
                    for j in range(i):
                        for k in ("open", "high", "low", "close"):
                            adj[j][k] = adj[j][k] / f
                        adj[j]["volume"] = adj[j]["volume"] * f
                    found.append({"date": adj[i]["date"], "type": kind,
                                  "ratio": f"{ratio}-for-1" if kind == "forward" else f"1-for-{ratio}"})
                    break
            else:
                continue
            break
    return adj, found


def compute(candles: list[dict]) -> dict:
    candles, splits = adjust_splits(candles)
    c = [x["close"] for x in candles]
    h = [x["high"] for x in candles]
    l = [x["low"] for x in candles]
    v = [x["volume"] for x in candles]
    last = c[-1]
    tr = true_ranges(h, l, c)
    atr_w = wilder(tr, 14)
    atr14 = atr_w[-1] if atr_w else None
    e12, e26 = ema_series(c, 12), ema_series(c, 26)
    macd_line = [a - b for a, b in zip(e12[14:], e26)] if len(e26) else []
    sig = ema_series(macd_line, 9)
    a14, pdi, ndi = adx(h, l, c, 14)
    smas = {f"sma_{n}": r(sma(c, n)) for n in (5, 20, 50, 100, 200)}
    def pct_from(x):
        return r((last / x - 1) * 100) if x else None
    day_change = last - c[-2] if len(c) > 1 else None
    look = candles[-20:]
    look50 = candles[-50:]
    yr = candles[-252:]
    return {
        "last_close": r(last),
        "last_bar_date": candles[-1]["date"],
        "bars_used": len(candles),
        "split_adjustments": splits,
        **smas,
        "pct_vs_sma_20": pct_from(sma(c, 20)),
        "pct_vs_sma_50": pct_from(sma(c, 50)),
        "pct_vs_sma_200": pct_from(sma(c, 200)),
        "sma_50_above_200": (sma(c, 50) > sma(c, 200)) if sma(c, 200) else None,
        "rsi_14": r(rsi(c, 14)),
        "rsi_9": r(rsi(c, 9)),
        "macd": r(macd_line[-1], 3) if macd_line else None,
        "macd_signal": r(sig[-1], 3) if sig else None,
        "macd_histogram": r(macd_line[-1] - sig[-1], 3) if sig else None,
        "macd_hist_prev": r(macd_line[-2] - sig[-2], 3) if len(sig) > 1 else None,
        "atr_14_wilder": r(atr14),
        "atr_14_simple": r(sum(tr[-14:]) / 14) if len(tr) >= 14 else None,
        "atr_14_pct": r(atr14 / last * 100) if atr14 else None,
        "adx_14": r(a14), "plus_di_14": r(pdi), "minus_di_14": r(ndi),
        "last_day_change": r(day_change),
        "last_day_change_pct": r(day_change / c[-2] * 100) if day_change is not None else None,
        "last_day_move_in_atrs": r(day_change / atr14) if (atr14 and day_change is not None) else None,
        "volume_vs_50d_avg": r(v[-1] / (sum(v[-51:-1]) / 50)) if len(v) > 51 and sum(v[-51:-1]) else None,
        "low_20d": r(min(x["low"] for x in look)), "high_20d": r(max(x["high"] for x in look)),
        "low_50d": r(min(x["low"] for x in look50)), "high_50d": r(max(x["high"] for x in look50)),
        "low_52w": r(min(x["low"] for x in yr)), "high_52w": r(max(x["high"] for x in yr)),
        "recent_bars": [{k: (r(x[k]) if k != "date" else x[k]) for k in ("date", "open", "high", "low", "close")}
                        for x in candles[-10:]],
    }
