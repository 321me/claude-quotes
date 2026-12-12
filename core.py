"""Core tastytrade logic for Claude quotes (no web server). A small READ-ONLY bridge from Claude to tastytrade.

It holds a read-only tastytrade login (OAuth refresh token) and answers these
questions for Claude: live stock/ETF quotes, an option chain with live prices,
the account's positions and cash, a chart read (technicals), and upcoming
earnings and dividend dates. It has no code that places, changes or
cancels orders, and the tastytrade token itself only carries the "read" scope.

Settings (environment variables on the host):
  TASTY_CLIENT_SECRET   tastytrade OAuth app client secret
  TASTY_REFRESH_TOKEN   read-only refresh token
  CONNECTOR_KEY         private key Claude must send as "Authorization: Bearer <key>"
"""
from __future__ import annotations

import asyncio
import os
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Literal
from zoneinfo import ZoneInfo

import httpx

API_URL = "https://api.tastyworks.com"
API_VERSION = "20251101"
CHUNK = 100  # tastytrade's limit per market-data request


class Tasty:
    """Minimal async tastytrade client: refreshes the access token and does GETs."""

    def __init__(self, secret: str, refresh_token: str):
        self.secret = secret
        self.refresh_token = refresh_token
        self.access_token = ""
        self.expires = 0.0
        self.lock = asyncio.Lock()
        self.client = httpx.AsyncClient(
            base_url=API_URL,
            timeout=20,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Accept-Version": API_VERSION,
                "User-Agent": "claude-quotes/1.0",
            },
        )

    async def _refresh(self) -> None:
        if time.time() < self.expires - 60:
            return
        async with self.lock:
            if time.time() < self.expires - 60:
                return
            r = await self.client.post(
                "/oauth/token",
                json={
                    "grant_type": "refresh_token",
                    "client_secret": self.secret,
                    "refresh_token": self.refresh_token,
                },
            )
            if r.status_code >= 400:
                raise RuntimeError(f"tastytrade login failed (HTTP {r.status_code}): {r.text[:200]}")
            body = r.json()
            self.access_token = body["access_token"]
            self.expires = time.time() + int(body.get("expires_in", 900))

    async def get(self, path: str, params: Any = None) -> dict:
        await self._refresh()
        r = await self.client.get(path, params=params, headers={"Authorization": f"Bearer {self.access_token}"})
        if r.status_code == 401:  # token revoked or expired early: one retry with a fresh login
            self.expires = 0
            await self._refresh()
            r = await self.client.get(path, params=params, headers={"Authorization": f"Bearer {self.access_token}"})
        if r.status_code >= 400:
            raise RuntimeError(f"tastytrade error (HTTP {r.status_code}) on {path}: {r.text[:200]}")
        return r.json().get("data", {})

    async def market_data(self, equities: list[str] | None = None, options: list[str] | None = None,
                          indices: list[str] | None = None) -> list[dict]:
        out: list[dict] = []
        groups = [("equity", equities or []), ("equity-option", options or []), ("index", indices or [])]
        for key, syms in groups:
            for i in range(0, len(syms), CHUNK):
                data = await self.get("/market-data/by-type", params={key: syms[i:i + CHUNK]})
                out.extend(data.get("items", []))
        return out


_tasty: Tasty | None = None


def tasty() -> Tasty:
    global _tasty
    if _tasty is None:
        secret, token = os.environ.get("TASTY_CLIENT_SECRET"), os.environ.get("TASTY_REFRESH_TOKEN")
        if not secret or not token:
            raise RuntimeError("Server is missing TASTY_CLIENT_SECRET or TASTY_REFRESH_TOKEN.")
        _tasty = Tasty(secret, token)
    return _tasty


def num(v: Any) -> float | None:
    try:
        return None if v in (None, "") else round(float(v), 4)
    except (TypeError, ValueError):
        return None


def now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def quote_row(d: dict) -> dict:
    bid, ask, last, prev = num(d.get("bid")), num(d.get("ask")), num(d.get("last")), num(d.get("prev-close"))
    mid = round((bid + ask) / 2, 4) if bid is not None and ask is not None else num(d.get("mid"))
    ref = last if last is not None else mid
    chg = round(ref - prev, 4) if ref is not None and prev else None
    return {
        "symbol": d.get("symbol"),
        "bid": bid,
        "ask": ask,
        "mid": mid,
        "last": last,
        "mark": num(d.get("mark")),
        "prev_close": prev,
        "change": chg,
        "change_pct": round(chg / prev * 100, 2) if chg is not None and prev else None,
        "day_high": num(d.get("day-high-price")),
        "day_low": num(d.get("day-low-price")),
        "volume": num(d.get("volume")),
        "year_high": num(d.get("year-high-price")),
        "year_low": num(d.get("year-low-price")),
        "halted": d.get("trading-halted"),
        "quote_updated_at": d.get("updated-at"),
    }


async def get_quotes(symbols: list[str]) -> dict:
    """Live quotes from tastytrade for US stocks and ETFs (e.g. ["NVDA","SOXL","DRAM"]).
    For indices prefix with $ (e.g. "$SPX", "$VIX"). Returns bid, ask, mid, last,
    previous close, change, day range, volume, 52-week range and the quote time."""
    syms = [s.strip().upper() for s in symbols if s and s.strip()][:100]
    idx = [s.lstrip("$") for s in syms if s.startswith("$")]
    eq = [s for s in syms if not s.startswith("$")]
    items = await tasty().market_data(equities=eq, indices=idx)
    rows = [quote_row(d) for d in items]
    found = {r["symbol"] for r in rows}
    missing = [s for s in eq + idx if s not in found]
    return {"fetched_at": now_utc(), "source": "tastytrade", "quotes": rows, "not_found": missing}


async def get_option_chain(
    symbol: str,
    option_type: Literal["put", "call", "both"] = "both",
    min_dte: int = 0,
    max_dte: int = 60,
    strike_pct_range: float = 25.0,
    min_strike: float | None = None,
    max_strike: float | None = None,
    max_contracts: int = 400,
) -> dict:
    """Live option chain from tastytrade for one underlying.
    Filters by days to expiry (min_dte..max_dte) and strikes. By default strikes
    within +/- strike_pct_range % of the current stock price; or pass min_strike/
    max_strike. Returns each contract's expiry, DTE, strike, type, bid, ask, mid,
    last, volume and open interest, plus the underlying quote and fetch time."""
    sym = symbol.strip().upper()
    t = tasty()
    und = await t.market_data(equities=[sym])
    uq = quote_row(und[0]) if und else None
    spot = (uq or {}).get("mid") or (uq or {}).get("last") or (uq or {}).get("mark")
    lo, hi = min_strike, max_strike
    if spot and lo is None:
        lo = spot * (1 - strike_pct_range / 100)
    if spot and hi is None:
        hi = spot * (1 + strike_pct_range / 100)

    data = await t.get(f"/option-chains/{sym}/nested")
    wanted: list[tuple[str, dict]] = []
    for chain in data.get("items", []):
        for exp in chain.get("expirations", []):
            dte = int(exp.get("days-to-expiration", 0))
            if dte < min_dte or dte > max_dte:
                continue
            for s in exp.get("strikes", []):
                k = float(s["strike-price"])
                if (lo is not None and k < lo) or (hi is not None and k > hi):
                    continue
                base = {"expiry": exp.get("expiration-date"), "dte": dte, "strike": k,
                        "settlement": exp.get("settlement-type"), "expiry_type": exp.get("expiration-type")}
                if option_type in ("call", "both") and s.get("call"):
                    wanted.append((s["call"], {**base, "type": "C"}))
                if option_type in ("put", "both") and s.get("put"):
                    wanted.append((s["put"], {**base, "type": "P"}))
    truncated = len(wanted) > max_contracts
    wanted.sort(key=lambda x: (x[1]["dte"], x[1]["strike"], x[1]["type"]))
    wanted = wanted[:max_contracts]

    md = {d.get("symbol"): d for d in await t.market_data(options=[w[0] for w in wanted])}
    rows = []
    for occ, meta in wanted:
        d = md.get(occ, {})
        bid, ask = num(d.get("bid")), num(d.get("ask"))
        rows.append({
            **meta,
            "symbol": occ,
            "bid": bid,
            "ask": ask,
            "mid": round((bid + ask) / 2, 4) if bid is not None and ask is not None else None,
            "last": num(d.get("last")),
            "volume": num(d.get("volume")),
            "open_interest": num(d.get("open-interest")),
            "quote_updated_at": d.get("updated-at"),
        })
    return {
        "fetched_at": now_utc(),
        "source": "tastytrade",
        "underlying": uq,
        "strike_window": [round(lo, 2) if lo else None, round(hi, 2) if hi else None],
        "contracts": rows,
        "truncated": truncated,
        "note": "No greeks/IV from this endpoint; estimate them from mid prices if needed.",
    }


async def get_account_positions() -> dict:
    """Read-only view of every tastytrade account on this login: open positions
    (symbol, quantity, direction, average open price, latest close price) and cash
    balances (cash balance, net liquidating value, buying power, pending cash)."""
    t = tasty()
    accts = await t.get("/customers/me/accounts")
    out = []
    for item in accts.get("items", []):
        acct = item.get("account", {})
        num_ = acct.get("account-number")
        if not num_:
            continue
        pos = await t.get(f"/accounts/{num_}/positions")
        bal = await t.get(f"/accounts/{num_}/balances")
        out.append({
            "account": num_,
            "nickname": acct.get("nickname"),
            "type": acct.get("account-type-name"),
            "balances": {
                "cash_balance": num(bal.get("cash-balance")),
                "net_liquidating_value": num(bal.get("net-liquidating-value")),
                "equity_buying_power": num(bal.get("equity-buying-power")),
                "derivative_buying_power": num(bal.get("derivative-buying-power")),
                "pending_cash": num(bal.get("pending-cash")),
            },
            "positions": [
                {
                    "symbol": p.get("symbol"),
                    "underlying": p.get("underlying-symbol"),
                    "instrument_type": p.get("instrument-type"),
                    "quantity": num(p.get("quantity")),
                    "direction": p.get("quantity-direction"),
                    "average_open_price": num(p.get("average-open-price")),
                    "close_price": num(p.get("close-price")),
                    "multiplier": num(p.get("multiplier")),
                    "expires_at": p.get("expires-at"),
                }
                for p in pos.get("items", [])
            ],
        })
    return {"fetched_at": now_utc(), "source": "tastytrade", "accounts": out}


async def get_technicals(symbol: str) -> dict:
    """Chart read for one US stock/ETF from tastytrade data: about a year of daily
    candles (regular hours) plus the live quote, with the 5/20/50/100/200-day simple
    moving averages, % distance from them, RSI (14 and 9), MACD (12/26/9) with the
    histogram direction, ATR 14 (typical daily range), ADX 14 with +DI/-DI (trend
    strength and direction), the last session's move measured in ATRs (a chasing
    check), volume vs its 50-day average, 20/50-day and 52-week highs and lows
    (support/resistance), and the last 10 daily bars. Use it to judge whether to buy
    now or wait, and where to put a limit order."""
    from technicals import compute, fetch_candles
    sym = symbol.strip().upper()
    t = tasty()
    candles = await fetch_candles(t, sym, "1d", days=420)
    if len(candles) < 30:
        return {"symbol": sym, "error": f"Only {len(candles)} daily candles came back; not enough to analyse."}
    q = await get_quotes([sym])
    return {
        "symbol": sym,
        "fetched_at": now_utc(),
        "source": "tastytrade (daily candles, regular trading hours)",
        "live_quote": (q.get("quotes") or [None])[0],
        "note": "Indicators use completed daily bars plus today's bar if the market is open (today's bar is partial).",
        "technicals": compute(candles),
    }


NY = ZoneInfo("America/New_York")


def _day(v: Any) -> date | None:
    try:
        return date.fromisoformat(str(v)[:10]) if v else None
    except ValueError:
        return None


def _days_until(d: date | None, today: date) -> int | None:
    return (d - today).days if d else None


def _when(d: date | None, today: date, expiry: date | None) -> dict:
    """Date, days from today, whether it is still ahead, and (if an expiry is given)
    whether it falls on or before that expiry."""
    out: dict[str, Any] = {"date": d.isoformat() if d else None, "days_until": _days_until(d, today),
                           "upcoming": (d >= today) if d else None}
    if expiry is not None:
        out["on_or_before_expiry"] = (today <= d <= expiry) if d else None
    return out


async def _history(t: Tasty, path: str, start: date) -> list[dict]:
    try:
        data = await t.get(path, params={"start-date": start.isoformat()})
    except RuntimeError:
        return []
    return data.get("items", []) if isinstance(data, dict) else []


async def get_events(symbols: list[str], expiry: str | None = None, include_history: bool = True) -> dict:
    """Upcoming earnings and dividend dates for US stocks/ETFs (e.g. ["AAPL","KO","SCHD"]),
    from tastytrade market metrics. For each symbol: next earnings date, time of day
    (BMO before open / AMC after close), whether the date is only estimated, and days
    until it; the ex-dividend date, pay date, dividend per share, annual dividend and
    yield. Pass expiry ("YYYY-MM-DD", an option expiry) to flag whether earnings or the
    ex-dividend date fall on or before it (event risk for a short put; early-assignment
    check for a covered call). With include_history, also the last ~4 dividends and
    earnings report dates, so the usual cadence can be seen when the next date is not
    yet announced. Dates are US/Eastern calendar days."""
    syms = [s.strip().upper() for s in symbols if s and s.strip()][:50]
    today = datetime.now(NY).date()
    exp = _day(expiry)
    if expiry and exp is None:
        return {"error": f"expiry must be YYYY-MM-DD, got {expiry!r}"}
    t = tasty()
    data = await t.get("/market-metrics", params={"symbols": ",".join(syms)}) if syms else {}
    by_sym = {str(m.get("symbol", "")).upper(): m for m in data.get("items", [])}

    rows = []
    for sym in syms:
        m = by_sym.get(sym)
        if m is None:
            continue
        e = m.get("earnings") or {}
        e_day = _day(e.get("expected-report-date"))
        ex_day = _day(m.get("dividend-ex-date"))
        row: dict[str, Any] = {
            "symbol": sym,
            "earnings": {
                **_when(e_day, today, exp),
                "time_of_day": e.get("time-of-day"),
                "estimated": e.get("estimated"),
                "quarter_end": e.get("quarter-end-date"),
                "consensus_eps": num(e.get("consensus-estimate")),
                "last_actual_eps": num(e.get("actual-eps")),
            },
            "dividend": {
                "ex_date": _when(ex_day, today, exp),
                "pay_date": m.get("dividend-pay-date"),
                "next_date": m.get("dividend-next-date"),
                "amount_per_share": num(m.get("dividend-rate-per-share")),
                "annual_per_share": num(m.get("annual-dividend-per-share")),
                "yield": num(m.get("dividend-yield")),
                "updated_at": m.get("dividend-updated-at"),
            },
        }
        if include_history:
            since = today - timedelta(days=400)
            divs = await _history(t, f"/market-metrics/historic-corporate-events/dividends/{sym}", since)
            earn = await _history(t, f"/market-metrics/historic-corporate-events/earnings-reports/{sym}", since)
            row["dividend_history"] = sorted(
                ({"ex_date": d.get("occurred-date"), "amount": num(d.get("amount"))} for d in divs),
                key=lambda d: d["ex_date"] or "", reverse=True)[:4]
            row["earnings_history"] = sorted(
                ({"date": d.get("occurred-date"), "eps": num(d.get("eps"))} for d in earn),
                key=lambda d: d["date"] or "", reverse=True)[:4]
        rows.append(row)

    found = {r["symbol"] for r in rows}
    return {
        "fetched_at": now_utc(),
        "source": "tastytrade market metrics",
        "today_us_eastern": today.isoformat(),
        "expiry_checked": exp.isoformat() if exp else None,
        "events": rows,
        "not_found": [s for s in syms if s not in found],
        "note": ("An ex-dividend date with upcoming=false is the last one, not the next; check "
                 "dividend_history for the cadence. Earnings with estimated=true are not yet "
                 "confirmed by the company."),
    }
