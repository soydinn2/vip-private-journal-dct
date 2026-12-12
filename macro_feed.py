"""
DCT Macro Feed  -  Outlook, Economic Calendar, Macro News & Quant Fundamental
=============================================================================
Drop this file NEXT TO the FastAPI backend file. The backend includes `router`
automatically (see the 3-line patch already applied in the delivered backend).

All data is fetched live, server-side (browsers cannot call most of these
sources directly because of CORS), cached briefly, and served to the app as JSON:

    GET /api/macro/calendar?week=this|next
    GET /api/macro/news
    GET /api/macro/markets
    GET /api/macro/quant
    GET /api/macro/health

Sources (no API key required unless noted)
------------------------------------------
Calendar : Forex Factory weekly JSON feed (nfs.faireconomy.media)
Central  : Federal Reserve press / monetary / speeches RSS, ECB press RSS,
banks      BLS + BEA release RSS
News     : FinancialJuice RSS, Bloomberg RSS, Yahoo Finance RSS, CNBC RSS,
           MarketWatch RSS, Reuters headlines (via Google News RSS query,
           because Reuters no longer publishes its own public RSS)
Markets  : Yahoo Finance chart API (indices, VIX, FX, yields, metals, crypto)
Macro    : FRED (St. Louis Fed). Works with no key through the public CSV
           endpoint; set env FRED_API_KEY to use the official JSON API.

Bloomberg Terminal / Reuters Eikon / FinancialJuice paid squawk have no free
public API. Their public RSS headlines are used where they exist.
"""

from __future__ import annotations

import csv
import html
import io
import json
import math
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse

router = APIRouter(prefix="/api/macro", tags=["macro"])

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 DCTJournal/1.0"
)
FRED_API_KEY = os.environ.get("FRED_API_KEY", "").strip()

# --------------------------------------------------------------------------
# Tiny TTL cache with stale-on-error fallback
# --------------------------------------------------------------------------
_cache: Dict[str, Tuple[float, Any]] = {}
_cache_lock = threading.Lock()


def cached(key: str, ttl: int, fn: Callable[[], Any]) -> Any:
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    try:
        val = fn()
    except Exception:
        if hit:  # serve stale data rather than failing the dashboard
            return hit[1]
        raise
    with _cache_lock:
        _cache[key] = (now, val)
    return val


def http_get(url: str, timeout: int = 10, accept: str = "*/*") -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def utc_iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or time.time(), tz=timezone.utc).isoformat()


def clip(x: float, lo: float = -1.0, hi: float = 1.0) -> float:
    return max(lo, min(hi, x))


def mean(xs: List[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def stdev(xs: List[float]) -> float:
    if len(xs) < 2:
        return 0.0
    m = mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


# ==========================================================================
# 1. ECONOMIC CALENDAR  (Forex Factory weekly feed)
# ==========================================================================
FF_URLS = {
    "this": "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
    "next": "https://nfs.faireconomy.media/ff_calendar_nextweek.json",
}
INVERSE_RE = re.compile(r"unemployment|jobless|claims|deficit|inventor", re.I)


def parse_num(raw: Any) -> Optional[Tuple[float, bool]]:
    """'0.3%' -> (0.3, True) ; '225K' -> (225000, False) ; returns None if n/a."""
    if raw is None:
        return None
    s = str(raw).strip().replace(",", "")
    m = re.match(r"^[<>]?\s*(-?\d+(?:\.\d+)?)\s*([%KMBT]?)", s, re.I)
    if not m:
        return None
    v = float(m.group(1))
    unit = m.group(2).upper()
    mult = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get(unit, 1.0)
    return v * mult, unit == "%"


def surprise_score(title: str, actual: Any, forecast: Any) -> Optional[float]:
    """
    Heuristic surprise in [-1, 1] (positive = better-than-expected for the currency).
    % figures:   0.25 percentage-point beat/miss = full score.
    other units: 5% relative beat/miss = full score.
    Inverse indicators (unemployment, claims, ...) are sign-flipped.
    """
    a, f = parse_num(actual), parse_num(forecast)
    if not a or not f:
        return None
    diff = a[0] - f[0]
    if a[1]:
        s = diff / 0.25
    else:
        base = abs(f[0]) if f[0] else 1.0
        s = (diff / base) / 0.05
    if INVERSE_RE.search(title or ""):
        s = -s
    return clip(s)


def _parse_ff(week: str) -> List[Dict[str, Any]]:
    raw = json.loads(http_get(FF_URLS[week], accept="application/json"))
    out: List[Dict[str, Any]] = []
    for r in raw:
        try:
            dt = datetime.fromisoformat(str(r.get("date")).replace("Z", "+00:00"))
            ts = int(dt.timestamp())
        except Exception:
            continue
        title = r.get("title", "")
        actual, forecast = r.get("actual"), r.get("forecast")
        out.append(
            {
                "title": title,
                "country": r.get("country", ""),
                "impact": r.get("impact", "Low"),
                "ts": ts,
                "iso": dt.astimezone(timezone.utc).isoformat(),
                "forecast": forecast or "",
                "previous": r.get("previous") or "",
                "actual": actual or "",
                "surprise": surprise_score(title, actual, forecast) if actual else None,
            }
        )
    out.sort(key=lambda e: e["ts"])
    return out


def get_calendar(week: str = "this") -> List[Dict[str, Any]]:
    week = "next" if week == "next" else "this"
    return cached(f"cal:{week}", 120, lambda: _parse_ff(week))


# ==========================================================================
# 2. NEWS  (official + wire RSS)
# ==========================================================================
NEWS_FEEDS: List[Tuple[str, str, str]] = [
    # (label, url, kind)
    ("Federal Reserve", "https://www.federalreserve.gov/feeds/press_all.xml", "official"),
    ("Fed Monetary Policy", "https://www.federalreserve.gov/feeds/press_monetary.xml", "official"),
    ("Fed Speeches", "https://www.federalreserve.gov/feeds/speeches_and_testimony.xml", "official"),
    ("ECB", "https://www.ecb.europa.eu/rss/press.html", "official"),
    ("BLS", "https://www.bls.gov/feed/bls_latest.rss", "official"),
    ("BEA", "https://apps.bea.gov/rss/rss.xml", "official"),
    ("FinancialJuice", "https://www.financialjuice.com/feed.ashx?xy=rss", "wire"),
    ("Bloomberg Markets", "https://feeds.bloomberg.com/markets/news.rss", "wire"),
    ("Bloomberg Economics", "https://feeds.bloomberg.com/economics/news.rss", "wire"),
    (
        "Reuters",
        "https://news.google.com/rss/search?q=site:reuters.com+(economy+OR+markets+OR+fed+OR+inflation)+when:1d&hl=en-US&gl=US&ceid=US:en",
        "wire",
    ),
    ("Yahoo Finance", "https://finance.yahoo.com/news/rssindex", "media"),
    ("CNBC Economy", "https://www.cnbc.com/id/20910258/device/rss/rss.html", "media"),
    ("MarketWatch", "https://feeds.content.dowjones.io/public/rss/mw_topstories", "media"),
]

TOPICS = [
    ("Rates / Fed", r"\bfed\b|fomc|powell|rate (cut|hike|decision)|interest rate|treasury yield|boe|ecb|boj|rba|boc|snb|rbnz|central bank"),
    ("Inflation", r"inflation|cpi\b|pce\b|ppi\b|prices?\b.*(rise|fall)|deflation"),
    ("Jobs", r"payroll|nfp|jobless|unemployment|employment|labor market|jobs report|claims"),
    ("Growth", r"\bgdp\b|recession|pmi\b|ism\b|retail sales|consumer (confidence|spending)|industrial production"),
    ("FX", r"dollar|\busd\b|euro\b|yen\b|sterling|forex|currency|dxy"),
    ("Commodities", r"\boil\b|crude|opec|gold\b|silver|copper|natural gas"),
    ("Geopolitics", r"tariff|sanction|war\b|ceasefire|trade (deal|war)|election|geopolit"),
    ("Crypto", r"bitcoin|crypto|ethereum|\bbtc\b"),
    ("Equities", r"stocks?\b|s&p|nasdaq|dow\b|earnings|equit"),
]
HAWK = re.compile(r"hike|hawkish|tighten|sticky|hotter|above expectations|beats?|surge|strong(er)? (than|jobs|data)|inflation (rises|accelerat)", re.I)
DOVE = re.compile(r"cut|dovish|ease|easing|cooler|below expectations|misses?|slump|weak(er)?|contraction|unemployment rises|inflation (cools|slows|falls)", re.I)


def _strip(s: Optional[str], limit: int = 240) -> str:
    if not s:
        return ""
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(re.sub(r"\s+", " ", s)).strip()
    return s[:limit] + ("…" if len(s) > limit else "")


def _parse_date(s: Optional[str]) -> Optional[int]:
    if not s:
        return None
    s = s.strip()
    try:
        return int(parsedate_to_datetime(s).timestamp())
    except Exception:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def _local(tag: str) -> str:
    return tag.split("}")[-1].lower()


def parse_feed(xml_bytes: bytes, source: str, kind: str) -> List[Dict[str, Any]]:
    root = ET.fromstring(xml_bytes)
    items: List[Dict[str, Any]] = []
    for node in root.iter():
        if _local(node.tag) not in ("item", "entry"):
            continue
        f: Dict[str, Any] = {}
        for c in node:
            n = _local(c.tag)
            if n == "link":
                f["link"] = c.get("href") or (c.text or "").strip() or f.get("link")
            elif n not in f:
                f[n] = (c.text or "").strip()
        title = _strip(f.get("title"), 220)
        if not title:
            continue
        ts = _parse_date(f.get("pubdate") or f.get("published") or f.get("updated") or f.get("date"))
        desc = _strip(f.get("description") or f.get("summary") or f.get("encoded"), 240)
        blob = f"{title} {desc}"
        topics = [name for name, rx in TOPICS if re.search(rx, blob, re.I)][:3]
        tone = "neutral"
        h, d = len(HAWK.findall(blob)), len(DOVE.findall(blob))
        if h > d:
            tone = "hawkish"
        elif d > h:
            tone = "dovish"
        items.append(
            {
                "title": title,
                "summary": desc if desc.lower() != title.lower() else "",
                "link": f.get("link", ""),
                "source": source,
                "kind": kind,
                "ts": ts or 0,
                "topics": topics,
                "tone": tone,
            }
        )
    return items


def _fetch_one_feed(feed: Tuple[str, str, str]) -> Tuple[str, Dict[str, Any], List[Dict[str, Any]]]:
    label, url, kind = feed
    t0 = time.time()
    try:
        items = parse_feed(http_get(url, timeout=9), label, kind)
        return label, {"ok": True, "count": len(items), "ms": int((time.time() - t0) * 1000), "kind": kind}, items
    except Exception as exc:
        return label, {"ok": False, "error": type(exc).__name__, "kind": kind}, []


def _build_news() -> Dict[str, Any]:
    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(_fetch_one_feed, NEWS_FEEDS))
    status = {label: st for label, st, _ in results}
    seen, merged = set(), []
    for _, _, items in results:
        for it in items:
            key = re.sub(r"\W+", "", it["title"].lower())[:90]
            if key in seen:
                continue
            seen.add(key)
            merged.append(it)
    now = int(time.time())
    merged = [m for m in merged if m["ts"] == 0 or m["ts"] <= now + 3600]
    merged.sort(key=lambda m: m["ts"], reverse=True)
    return {"asOf": utc_iso(), "sources": status, "items": merged[:120]}


def get_news() -> Dict[str, Any]:
    return cached("news", 60, _build_news)


# ==========================================================================
# 3. MARKETS  (Yahoo Finance chart API)
# ==========================================================================
MARKET_SYMBOLS: List[Tuple[str, str, str]] = [
    # (symbol, label, group)
    ("^GSPC", "S&P 500", "Equities"),
    ("^NDX", "Nasdaq 100", "Equities"),
    ("^DJI", "Dow Jones", "Equities"),
    ("^N225", "Nikkei 225", "Equities"),
    ("^FTSE", "FTSE 100", "Equities"),
    ("^GDAXI", "DAX", "Equities"),
    ("^VIX", "VIX", "Volatility"),
    ("DX-Y.NYB", "US Dollar Index", "FX"),
    ("EURUSD=X", "EUR/USD", "FX"),
    ("GBPUSD=X", "GBP/USD", "FX"),
    ("USDJPY=X", "USD/JPY", "FX"),
    ("AUDUSD=X", "AUD/USD", "FX"),
    ("NZDUSD=X", "NZD/USD", "FX"),
    ("USDCAD=X", "USD/CAD", "FX"),
    ("USDCHF=X", "USD/CHF", "FX"),
    ("^IRX", "US 13W Bill", "Rates"),
    ("^FVX", "US 5Y Yield", "Rates"),
    ("^TNX", "US 10Y Yield", "Rates"),
    ("^TYX", "US 30Y Yield", "Rates"),
    ("GC=F", "Gold", "Commodities"),
    ("SI=F", "Silver", "Commodities"),
    ("CL=F", "WTI Crude", "Commodities"),
    ("BZ=F", "Brent Crude", "Commodities"),
    ("HG=F", "Copper", "Commodities"),
    ("BTC-USD", "Bitcoin", "Crypto"),
    ("ETH-USD", "Ethereum", "Crypto"),
]


def _fetch_symbol(spec: Tuple[str, str, str]) -> Optional[Dict[str, Any]]:
    sym, label, group = spec
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=6mo&interval=1d"
    try:
        j = json.loads(http_get(url, timeout=9, accept="application/json"))
        res = j["chart"]["result"][0]
        meta = res["meta"]
        closes_raw = res["indicators"]["quote"][0]["close"]
        closes = [c for c in closes_raw if c is not None]
        if len(closes) < 2:
            return None
        price = float(meta.get("regularMarketPrice") or closes[-1])
        series = closes[:-1] + [price]
        prev = series[-2]
        rets = [series[i] / series[i - 1] - 1 for i in range(1, len(series)) if series[i - 1]]
        n = len(series)

        def chg(k: int) -> Optional[float]:
            return (series[-1] / series[-1 - k] - 1) * 100 if n > k and series[-1 - k] else None

        sma = lambda k: mean(series[-k:]) if n >= k else None  # noqa: E731
        return {
            "symbol": sym,
            "label": label,
            "group": group,
            "price": price,
            "prev": prev,
            "change": price - prev,
            "changePct": (price / prev - 1) * 100 if prev else 0.0,
            "chg5d": chg(5),
            "chg20d": chg(20),
            "chg60d": chg(60),
            "sma20": sma(20),
            "sma50": sma(50),
            "dailyVol": stdev(rets[-60:]) * 100 if rets else None,
            "spark": [round(x, 5) for x in series[-40:]],
            "marketTime": meta.get("regularMarketTime"),
            "state": meta.get("marketState") or "",
        }
    except Exception:
        return None


def _build_markets() -> Dict[str, Any]:
    with ThreadPoolExecutor(max_workers=10) as ex:
        rows = [r for r in ex.map(_fetch_symbol, MARKET_SYMBOLS) if r]
    if not rows:
        raise RuntimeError("Yahoo Finance returned no data")
    by = {r["symbol"]: r for r in rows}
    return {"asOf": utc_iso(), "source": "Yahoo Finance", "quotes": rows, "regime": risk_regime(by)}


def get_markets() -> Dict[str, Any]:
    return cached("markets", 45, _build_markets)


# ==========================================================================
# 4. FRED  (macro fundamentals)
# ==========================================================================
FRED_SERIES = {
    "CPIAUCSL": "CPI (all items)",
    "CPILFESL": "Core CPI",
    "PCEPILFE": "Core PCE",
    "UNRATE": "Unemployment rate",
    "PAYEMS": "Nonfarm payrolls",
    "ICSA": "Initial jobless claims",
    "GDPC1": "Real GDP",
    "DFF": "Fed funds (effective)",
    "DGS2": "US 2Y yield",
    "DGS10": "US 10Y yield",
    "T10Y2Y": "10Y-2Y spread",
    "T10Y3M": "10Y-3M spread",
    "DFII10": "10Y real yield",
    "T10YIE": "10Y breakeven",
    "BAMLH0A0HYM2": "HY credit spread",
    "NFCI": "Chicago Fed NFCI",
    "UMCSENT": "UMich sentiment",
}


def fred_series(sid: str, years: int = 12) -> List[Tuple[str, float]]:
    start = (datetime.now(timezone.utc) - timedelta(days=365 * years)).strftime("%Y-%m-%d")
    out: List[Tuple[str, float]] = []
    if FRED_API_KEY:
        q = urllib.parse.urlencode(
            {"series_id": sid, "api_key": FRED_API_KEY, "file_type": "json", "observation_start": start}
        )
        j = json.loads(http_get(f"https://api.stlouisfed.org/fred/series/observations?{q}", timeout=12))
        for o in j.get("observations", []):
            try:
                out.append((o["date"], float(o["value"])))
            except (ValueError, KeyError):
                continue
    else:
        url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}&cosd={start}"
        rdr = csv.reader(io.StringIO(http_get(url, timeout=12).decode("utf-8", "replace")))
        next(rdr, None)
        for row in rdr:
            if len(row) < 2:
                continue
            try:
                out.append((row[0], float(row[1])))
            except ValueError:
                continue
    return out


def _fetch_fred(sid: str) -> Tuple[str, List[Tuple[str, float]]]:
    try:
        return sid, cached(f"fred:{sid}", 3600, lambda: fred_series(sid))
    except Exception:
        return sid, []


def yoy(series: List[Tuple[str, float]], lag: int = 12) -> List[Tuple[str, float]]:
    return [(series[i][0], (series[i][1] / series[i - lag][1] - 1) * 100) for i in range(lag, len(series)) if series[i - lag][1]]


def zscore(values: List[float], x: float) -> Optional[float]:
    if len(values) < 24:
        return None
    sd = stdev(values)
    return (x - mean(values)) / sd if sd else None


# ==========================================================================
# 5. QUANT FUNDAMENTAL
# ==========================================================================
def risk_regime(by: Dict[str, Dict[str, Any]], fred: Optional[Dict[str, List[Tuple[str, float]]]] = None) -> Dict[str, Any]:
    comps: List[Dict[str, Any]] = []

    def add(name: str, value: Any, score: float, note: str) -> None:
        comps.append({"name": name, "value": value, "score": round(clip(score), 3), "note": note})

    vix = by.get("^VIX")
    if vix:
        add("VIX", round(vix["price"], 2), (20 - vix["price"]) / 10, "Below 20 = calm, above 30 = stress")
    spx = by.get("^GSPC")
    if spx and spx.get("sma50"):
        dev = (spx["price"] / spx["sma50"] - 1) * 100
        add("S&P 500 vs 50D", f"{dev:+.1f}%", dev / 5, "Trend of the risk benchmark")
    dxy = by.get("DX-Y.NYB")
    if dxy and dxy.get("chg20d") is not None:
        add("USD momentum (20D)", f"{dxy['chg20d']:+.1f}%", -dxy["chg20d"] / 3, "Strong USD = defensive tone")
    gold, cu = by.get("GC=F"), by.get("HG=F")
    if gold and cu and gold.get("chg20d") is not None and cu.get("chg20d") is not None:
        d = cu["chg20d"] - gold["chg20d"]
        add("Copper vs Gold (20D)", f"{d:+.1f}pp", d / 6, "Cyclical vs defensive leadership")
    t10, t13 = by.get("^TNX"), by.get("^IRX")
    if t10 and t13:
        sp = t10["price"] - t13["price"]
        add("10Y - 13W curve", f"{sp:+.2f}pp", sp / 1.0, "Inversion = growth scare")
    if fred and fred.get("BAMLH0A0HYM2"):
        oas = fred["BAMLH0A0HYM2"][-1][1]
        add("HY credit spread", f"{oas:.2f}%", (4.5 - oas) / 2, "Widening = credit stress")

    if not comps:
        return {"score": 0, "label": "No data", "components": []}
    score = round(mean([c["score"] for c in comps]) * 100)
    label = "Risk-On" if score >= 25 else "Risk-Off" if score <= -25 else "Neutral"
    return {"score": score, "label": label, "components": comps}


CCY_PAIRS = [
    ("EUR", "EURUSD=X", +1), ("GBP", "GBPUSD=X", +1), ("AUD", "AUDUSD=X", +1), ("NZD", "NZDUSD=X", +1),
    ("JPY", "USDJPY=X", -1), ("CAD", "USDCAD=X", -1), ("CHF", "USDCHF=X", -1),
]
TRADE_PAIRS = [
    ("EUR", "USD"), ("GBP", "USD"), ("AUD", "USD"), ("NZD", "USD"), ("USD", "JPY"), ("USD", "CAD"),
    ("USD", "CHF"), ("EUR", "GBP"), ("EUR", "JPY"), ("GBP", "JPY"), ("AUD", "JPY"), ("AUD", "NZD"),
]
IMPACT_W = {"High": 3.0, "Medium": 2.0, "Low": 1.0}


def currency_model(by: Dict[str, Dict[str, Any]], events: List[Dict[str, Any]]) -> Dict[str, Any]:
    # --- calendar surprise per currency (-100..100)
    num: Dict[str, float] = {}
    den: Dict[str, float] = {}
    cnt: Dict[str, int] = {}
    for e in events:
        s, ccy = e.get("surprise"), e.get("country")
        if s is None or ccy not in ("USD", "EUR", "GBP", "JPY", "AUD", "NZD", "CAD", "CHF"):
            continue
        w = IMPACT_W.get(e.get("impact"), 1.0)
        num[ccy] = num.get(ccy, 0.0) + w * s
        den[ccy] = den.get(ccy, 0.0) + w
        cnt[ccy] = cnt.get(ccy, 0) + 1
    surprise = {c: (num[c] / den[c]) * 100 * min(1.0, cnt[c] / 3) for c in num}

    # --- 20D FX momentum vs USD, scaled by realised vol
    mom: Dict[str, float] = {}
    for ccy, sym, sign in CCY_PAIRS:
        q = by.get(sym)
        if not q or q.get("chg20d") is None or not q.get("dailyVol"):
            continue
        z = (q["chg20d"] * sign) / (q["dailyVol"] * math.sqrt(20))
        mom[ccy] = clip(z / 2) * 100
    if mom:
        mom["USD"] = -mean(list(mom.values()))

    rows = []
    for ccy in ("USD", "EUR", "GBP", "JPY", "AUD", "NZD", "CAD", "CHF"):
        s, m = surprise.get(ccy, 0.0), mom.get(ccy, 0.0)
        comp = 0.6 * s + 0.4 * m
        rows.append(
            {
                "ccy": ccy,
                "surprise": round(s),
                "momentum": round(m),
                "composite": round(comp),
                "events": cnt.get(ccy, 0),
                "bias": "Bullish" if comp >= 20 else "Bearish" if comp <= -20 else "Neutral",
            }
        )
    comp_by = {r["ccy"]: r["composite"] for r in rows}
    pairs = []
    for b, q in TRADE_PAIRS:
        sc = comp_by.get(b, 0) - comp_by.get(q, 0)
        pairs.append(
            {
                "pair": f"{b}/{q}",
                "score": round(sc),
                "bias": "Long" if sc >= 25 else "Short" if sc <= -25 else "Flat",
            }
        )
    pairs.sort(key=lambda p: abs(p["score"]), reverse=True)
    return {"currencies": rows, "pairs": pairs}


def _last(series: List[Tuple[str, float]]) -> Optional[float]:
    return series[-1][1] if series else None


def _build_quant() -> Dict[str, Any]:
    with ThreadPoolExecutor(max_workers=8) as ex:
        fred = dict(ex.map(_fetch_fred, FRED_SERIES.keys()))

    sc: List[Dict[str, Any]] = []  # scorecard rows

    def row(factor: str, value: str, z: Optional[float], signal: float, reading: str, asof: str = "") -> None:
        sc.append(
            {
                "factor": factor,
                "value": value,
                "z": None if z is None else round(z, 2),
                "signal": round(clip(signal), 2),
                "reading": reading,
                "asOf": asof,
            }
        )

    # ---- Inflation ------------------------------------------------------
    core_pce = yoy(fred.get("PCEPILFE", []))
    cpi = yoy(fred.get("CPIAUCSL", []))
    core_cpi = yoy(fred.get("CPILFESL", []))
    infl_pressure = 0.0
    if core_pce:
        v = core_pce[-1][1]
        d6 = v - core_pce[-7][1] if len(core_pce) > 7 else 0
        infl_pressure = clip((v - 2.0) / 1.5) * 0.7 + clip(d6 / 0.6) * 0.3
        row("Core PCE YoY", f"{v:.2f}%", zscore([x[1] for x in core_pce], v), clip((v - 2) / 1.5),
            "Above 2% target = hawkish pressure" if v > 2.2 else "Near target" if v > 1.8 else "Below target = dovish room",
            core_pce[-1][0])
    if core_cpi:
        v = core_cpi[-1][1]
        row("Core CPI YoY", f"{v:.2f}%", zscore([x[1] for x in core_cpi], v), clip((v - 2) / 1.5),
            "Sticky" if v > 3 else "Moderating" if v > 2.3 else "Contained", core_cpi[-1][0])
    if cpi:
        v = cpi[-1][1]
        row("Headline CPI YoY", f"{v:.2f}%", zscore([x[1] for x in cpi], v), clip((v - 2) / 1.5), "Headline inflation", cpi[-1][0])
    be = fred.get("T10YIE", [])
    if be:
        v = be[-1][1]
        row("10Y breakeven", f"{v:.2f}%", zscore([x[1] for x in be], v), clip((v - 2.1) / 0.6), "Market-implied inflation", be[-1][0])

    # ---- Labour / Growth ------------------------------------------------
    growth_parts: List[float] = []
    un = fred.get("UNRATE", [])
    sahm = None
    if len(un) >= 15:
        v3 = [mean([x[1] for x in un[i - 2: i + 1]]) for i in range(2, len(un))]
        sahm = v3[-1] - min(v3[-13:-1])
        row("Sahm rule", f"{sahm:.2f}pp", None, -clip(sahm / 0.5),
            "RECESSION SIGNAL (>= 0.50)" if sahm >= 0.5 else "Labour market softening" if sahm >= 0.3 else "No recession signal", un[-1][0])
        growth_parts.append(-clip(sahm / 0.5))
    if un:
        v = un[-1][1]
        row("Unemployment rate", f"{v:.1f}%", zscore([x[1] for x in un], v), -clip((v - mean([x[1] for x in un[-60:]])) / 0.8),
            "Rising" if len(un) > 3 and v > un[-4][1] + 0.1 else "Stable / falling", un[-1][0])
    pay = fred.get("PAYEMS", [])
    if len(pay) > 15:
        diffs = [pay[i][1] - pay[i - 1][1] for i in range(1, len(pay))]
        p3 = mean(diffs[-3:])
        row("Payrolls 3M avg", f"{p3:,.0f}K", zscore(diffs, p3), clip((p3 - 100) / 150),
            "Strong hiring" if p3 > 180 else "Moderate" if p3 > 80 else "Weak hiring", pay[-1][0])
        growth_parts.append(clip((p3 - 100) / 150))
    cl = fred.get("ICSA", [])
    if len(cl) > 60:
        c4 = mean([x[1] for x in cl[-4:]])
        c52 = mean([x[1] for x in cl[-52:]])
        row("Jobless claims 4W", f"{c4:,.0f}", zscore([x[1] for x in cl], c4), -clip((c4 / c52 - 1) / 0.15),
            "Above 1Y average = softer labour" if c4 > c52 else "Below 1Y average", cl[-1][0])
        growth_parts.append(-clip((c4 / c52 - 1) / 0.15))
    gdp = fred.get("GDPC1", [])
    if len(gdp) > 5:
        q = ((gdp[-1][1] / gdp[-2][1]) ** 4 - 1) * 100
        row("Real GDP (QoQ ann.)", f"{q:.1f}%", None, clip((q - 2) / 2), "Above trend" if q > 2.2 else "Below trend", gdp[-1][0])
        growth_parts.append(clip((q - 2) / 2))
    sent = fred.get("UMCSENT", [])
    if sent:
        v = sent[-1][1]
        row("UMich sentiment", f"{v:.1f}", zscore([x[1] for x in sent], v), clip((v - mean([x[1] for x in sent])) / 15), "Consumer confidence", sent[-1][0])

    # ---- Policy / rates / credit -----------------------------------------
    dff = fred.get("DFF", [])
    if dff and core_pce:
        real_pol = dff[-1][1] - core_pce[-1][1]
        row("Fed funds", f"{dff[-1][1]:.2f}%", zscore([x[1] for x in dff], dff[-1][1]), clip(real_pol / 2),
            f"Real policy rate {real_pol:+.2f}pp ({'restrictive' if real_pol > 1 else 'neutral-ish' if real_pol > 0 else 'accommodative'})", dff[-1][0])
    for sid, name in (("T10Y2Y", "Curve 10Y-2Y"), ("T10Y3M", "Curve 10Y-3M")):
        s = fred.get(sid, [])
        if s:
            v = s[-1][1]
            row(name, f"{v:+.2f}pp", zscore([x[1] for x in s], v), clip(v / 1.0), "Inverted" if v < 0 else "Positive slope", s[-1][0])
    ry = fred.get("DFII10", [])
    if ry:
        v = ry[-1][1]
        row("10Y real yield", f"{v:.2f}%", zscore([x[1] for x in ry], v), clip((v - 1) / 1.5), "Headwind for gold / long-duration assets" if v > 1.5 else "Supportive for gold", ry[-1][0])
    hy = fred.get("BAMLH0A0HYM2", [])
    if hy:
        v = hy[-1][1]
        row("HY credit spread", f"{v:.2f}%", zscore([x[1] for x in hy], v), clip((4.5 - v) / 2), "Credit stress" if v > 5 else "Benign credit", hy[-1][0])
    nf = fred.get("NFCI", [])
    if nf:
        v = nf[-1][1]
        row("Financial conditions (NFCI)", f"{v:+.2f}", zscore([x[1] for x in nf], v), clip(-v / 0.5), "Tight" if v > 0 else "Loose", nf[-1][0])

    # ---- Growth x Inflation quadrant --------------------------------------
    g = mean(growth_parts) if growth_parts else 0.0
    i = infl_pressure
    if g >= 0 and i >= 0:
        quad, desc = "Reflation", "Growth up, inflation up: cyclicals, commodities and the USD tend to lead; central banks lean hawkish."
    elif g >= 0 and i < 0:
        quad, desc = "Goldilocks", "Growth up, inflation contained: risk assets favoured, central banks can ease or hold."
    elif g < 0 and i >= 0:
        quad, desc = "Stagflation", "Growth down, inflation sticky: hardest regime for risk; real assets and defensives hold up better."
    else:
        quad, desc = "Disinflationary slowdown", "Growth down, inflation falling: duration and safe havens favoured; rate-cut pricing builds."
    regime_macro = {"growth": round(g, 2), "inflation": round(i, 2), "quadrant": quad, "description": desc}

    # ---- Markets overlay + currency model ----------------------------------
    try:
        mk = get_markets()
        by = {q["symbol"]: q for q in mk["quotes"]}
        risk = risk_regime(by, fred)
    except Exception:
        by, risk = {}, {"score": 0, "label": "No data", "components": []}
    try:
        events = get_calendar("this")
    except Exception:
        events = []
    fx = currency_model(by, events) if by else {"currencies": [], "pairs": []}

    return {
        "asOf": utc_iso(),
        "fredMode": "api-key" if FRED_API_KEY else "public-csv",
        "macroRegime": regime_macro,
        "riskRegime": risk,
        "scorecard": sc,
        "currencies": fx["currencies"],
        "pairs": fx["pairs"],
        "method": {
            "surprise": "Calendar actual vs forecast (Forex Factory), scaled to [-1,1]: 0.25pp for % data, 5% relative otherwise, inverted for unemployment/claims, weighted High=3 Medium=2 Low=1.",
            "momentum": "20-day FX return divided by realised volatility (z-score), clipped at +/-2.",
            "composite": "Currency composite = 0.6 x surprise + 0.4 x momentum; pair score = base minus quote.",
            "regime": "Growth (payrolls, claims, Sahm rule, GDP) x Inflation (core PCE vs 2% and 6M change).",
            "z": "z-score of latest value against its ~12 year history from FRED.",
        },
    }


def get_quant() -> Dict[str, Any]:
    return cached("quant", 300, _build_quant)


# ==========================================================================
# Routes
# ==========================================================================
def _ok(payload: Any) -> JSONResponse:
    return JSONResponse(content=payload, headers={"Cache-Control": "no-store"})


@router.get("/calendar")
def api_calendar(week: str = Query("this", pattern="^(this|next)$")) -> JSONResponse:
    try:
        return _ok({"asOf": utc_iso(), "source": "Forex Factory", "week": week, "events": get_calendar(week)})
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Calendar source unavailable: {type(exc).__name__}")


@router.get("/news")
def api_news() -> JSONResponse:
    try:
        return _ok(get_news())
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"News sources unavailable: {type(exc).__name__}")


@router.get("/markets")
def api_markets() -> JSONResponse:
    try:
        return _ok(get_markets())
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Market source unavailable: {type(exc).__name__}")


@router.get("/quant")
def api_quant() -> JSONResponse:
    try:
        return _ok(get_quant())
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Quant model unavailable: {type(exc).__name__}")


@router.get("/health")
def api_macro_health() -> JSONResponse:
    return _ok({"status": "ok", "fred": "api-key" if FRED_API_KEY else "public-csv", "time": utc_iso()})
