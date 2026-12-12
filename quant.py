"""
D Capital Traders (DCT) — Quantitative Analytics & Multi-Format Trade Parser
Core mathematical engine for equity progression, drawdown profile, consistency
scoring, session killzone breakdown, and multi-format journal log extraction.
"""

import csv
import io
import json
import re
import zipfile
import zlib
from typing import Any, Dict, List, Optional

DEFAULT_CONFIG: Dict[str, str] = {
    "GOOGLE_CLIENT_ID": "510129251157-7ual7ho3ismhp5trj5vmtoljq1l3ub0i.apps.googleusercontent.com",
    "FIREBASE_RTDB_URL": "https://dct-web-journal-public-default-rtdb.firebaseio.com",
}

SETUP_CONFLUENCE_TAGS: List[str] = [
    "CISD",
    "FVG",
    "IFVG",
    "Liquidity Sweep",
    "OB",
    "Breaker Block",
    "SMT Divergence",
    "HTF Bias",
    "NY Killzone",
    "London Open",
    "Asia Range",
    "MSS",
    "OTE 0.62-0.79",
    "EQH / EQL",
    "IRL ERL",
    "ERL IRL",
    "PDH",
    "PDL",
    "PWH",
    "PWL",
    "PMH",
    "PML",
    "OLHC",
    "OHLC",
    "BB",
    "RDRB",
    "TPD",
    "PSP",
    "SMT",
    "Daily.C",
    "Monthly.C",
    "90M.c",
    "Micro.c",
]


def resolve_tradingview_image_url(raw_url: str) -> str:
    """
    Converts any TradingView snapshot URL (including regional subdomains such as
    www.tradingview.com, id.tradingview.com, in.tradingview.com, uk.tradingview.com,
    or direct S3 snapshot links) into the canonical S3 snapshot PNG URL.
    """
    if not raw_url:
        return ""
    clean = str(raw_url).strip().rstrip(".,;)]}>\"'")

    tv_match = re.search(
        r"(?:https?://)?(?:[a-z0-9-]+\.)?tradingview\.com/x/([a-zA-Z0-9]{6,12})",
        clean,
        re.IGNORECASE,
    )
    if tv_match:
        snap_id = tv_match.group(1)
        return f"https://s3.tradingview.com/snapshots/{snap_id[0].lower()}/{snap_id}.png"

    s3_match = re.search(
        r"(?:https?://)?s3\.tradingview\.com/snapshots/[a-z0-9]/([a-zA-Z0-9]{6,12})(?:\.[a-z0-9]+)?",
        clean,
        re.IGNORECASE,
    )
    if s3_match:
        snap_id = s3_match.group(1)
        return f"https://s3.tradingview.com/snapshots/{snap_id[0].lower()}/{snap_id}.png"

    if re.match(r"^https?://.+\.(png|jpg|jpeg|webp|gif|avif)(\?.*)?$", clean, re.IGNORECASE):
        return clean

    return ""


def compute_portfolio_analytics(trades: List[Dict[str, Any]], starting_capital: float = 0.0) -> Dict[str, Any]:
    """
    Computes institutional-grade trading performance metrics:
    - Net P&L, Return %, Current Equity
    - Win Rate, Profit Factor, Expectancy (R), Total Net R
    - Peak-to-trough Max Drawdown % and Equity Progression Curve
    - Daily Consistency Score %
    - Session Killzone Breakdown (Asia, London, NY AM, NY PM)
    """
    ordered = sorted(trades, key=lambda t: f"{t.get('date', '')} {t.get('time', '')}")
    total_trades = len(ordered)

    wins = [t for t in ordered if str(t.get("outcome", "")).upper() == "WIN"]
    losses = [t for t in ordered if str(t.get("outcome", "")).upper() == "LOSS"]

    win_rate = (len(wins) / total_trades * 100.0) if total_trades > 0 else 0.0
    gross_profit_r = sum(max(0.0, float(t.get("rr", 0) or 0)) for t in wins)
    gross_loss_r = sum(abs(float(t.get("rr", 1) or 1)) for t in losses)
    total_net_r = sum(float(t.get("rr", 0) or 0) for t in ordered)

    if gross_loss_r > 0:
        profit_factor = gross_profit_r / gross_loss_r
    else:
        profit_factor = gross_profit_r if gross_profit_r > 0 else 0.0

    expectancy_r = (total_net_r / total_trades) if total_trades > 0 else 0.0

    equity = float(starting_capital or 0.0)
    peak = equity
    max_dd_pct = 0.0
    equity_curve: List[Dict[str, Any]] = [{"label": "Start", "balance": round(equity, 2), "ddPct": 0.0}]
    daily_positive_pnl: Dict[str, float] = {}

    for idx, trd in enumerate(ordered, start=1):
        pnl = float(trd.get("pnl", 0) or 0)
        equity += pnl
        if equity > peak:
            peak = equity
        dd_pct = ((peak - equity) / peak * 100.0) if peak > 0 else 0.0
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct

        equity_curve.append(
            {
                "label": f"{trd.get('pair', 'PAIR')} #{idx}",
                "date": trd.get("date", ""),
                "balance": round(equity, 2),
                "ddPct": round(dd_pct, 2),
            }
        )

        if pnl > 0:
            d_key = str(trd.get("date", ""))
            daily_positive_pnl[d_key] = daily_positive_pnl.get(d_key, 0.0) + pnl

    net_pnl = equity - float(starting_capital or 0.0)
    return_pct = (net_pnl / starting_capital * 100.0) if starting_capital > 0 else 0.0

    pos_days = [v for v in daily_positive_pnl.values() if v > 0]
    total_pos_profit = sum(pos_days)
    consistency_pct = 0.0
    if total_pos_profit > 0 and pos_days:
        best_day_share = (max(pos_days) / total_pos_profit) * 100.0
        if len(pos_days) == 1:
            consistency_pct = 100.0
        else:
            consistency_pct = max(0.0, min(100.0, 100.0 - (best_day_share - (100.0 / len(pos_days)))))

    sessions = ["Asia", "London", "NY AM", "NY PM"]
    session_breakdown = []
    for sess in sessions:
        s_trades = [t for t in ordered if t.get("session") == sess]
        s_wins = sum(1 for t in s_trades if str(t.get("outcome", "")).upper() == "WIN")
        s_net_r = sum(float(t.get("rr", 0) or 0) for t in s_trades)
        s_net_pnl = sum(float(t.get("pnl", 0) or 0) for t in s_trades)
        s_wr = (s_wins / len(s_trades) * 100.0) if s_trades else 0.0
        session_breakdown.append(
            {
                "session": sess,
                "trades": len(s_trades),
                "winRate": round(s_wr, 1),
                "netR": round(s_net_r, 2),
                "netPnl": round(s_net_pnl, 2),
            }
        )

    return {
        "totalTrades": total_trades,
        "winsCount": len(wins),
        "lossesCount": len(losses),
        "winRate": round(win_rate, 2),
        "totalNetR": round(total_net_r, 2),
        "profitFactor": round(profit_factor, 2),
        "expectancyR": round(expectancy_r, 2),
        "startingCapital": round(float(starting_capital or 0.0), 2),
        "currentEquity": round(equity, 2),
        "netPnl": round(net_pnl, 2),
        "returnPct": round(return_pct, 2),
        "maxDrawdownPct": round(max_dd_pct, 2),
        "consistencyPct": round(consistency_pct, 2),
        "equityCurve": equity_curve,
        "sessionBreakdown": session_breakdown,
    }


def parse_raw_journal_text(
    raw_text: str,
    active_account_id: str = "acc_primary",
    starting_capital: float = 0.0,
    risk_percent: float = 1.0,
) -> List[Dict[str, Any]]:
    """
    Parses unstructured or structured journal text into normalized DCT trade objects,
    automatically extracting instrument pairs, dates, R:R multiples, setup tags, and
    TradingView /x/ snapshot image URLs across all regional TradingView subdomains.
    """
    risk_amount = (float(starting_capital or 0.0) * float(risk_percent or 1.0)) / 100.0
    tv_pattern = re.compile(
        r"https?://(?:[a-z0-9-]+\.)?tradingview\.com/x/[a-zA-Z0-9]{6,12}/?(?:\?[^\s\"'<>]*)?",
        re.IGNORECASE,
    )
    all_links = tv_pattern.findall(raw_text)

    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    blocks: List[str] = []
    current: List[str] = []

    header_re = re.compile(
        r"(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{2,4}|\b(?:NAS100|XAUUSD|EURUSD|GBPUSD|US30|SPX500|BTCUSDT|ETHUSDT|SOLUSDT|NVDA|AAPL|TSLA)\b)",
        re.IGNORECASE,
    )

    for line in lines:
        if header_re.search(line) and current:
            blocks.append(" ".join(current))
            current = [line]
        else:
            current.append(line)
    if current:
        blocks.append(" ".join(current))

    parsed: List[Dict[str, Any]] = []
    for idx, block in enumerate(blocks):
        pair_m = re.search(
            r"\b(NAS100|XAUUSD|EURUSD|GBPUSD|US30|SPX500|USDJPY|GBPJPY|BTCUSDT|ETHUSDT|SOLUSDT|NVDA|AAPL|TSLA|BBCA|BBRI)\b",
            block,
            re.IGNORECASE,
        )
        date_m = re.search(r"(\d{4}-\d{2}-\d{2})", block)
        dir_m = re.search(r"\b(LONG|BUY|SHORT|SELL)\b", block, re.IGNORECASE)
        out_m = re.search(r"\b(WIN|TP|PROFIT|LOSS|SL|BE)\b", block, re.IGNORECASE)
        rr_m = re.search(r"([+-]?\d+(?:\.\d+)?)\s*R\b", block, re.IGNORECASE)
        sess_m = re.search(r"\b(Asia|London|NY AM|NY PM|New York)\b", block, re.IGNORECASE)
        links = tv_pattern.findall(block)

        direction = "SHORT" if (dir_m and re.search(r"SHORT|SELL", dir_m.group(1), re.IGNORECASE)) else "LONG"
        outcome = "WIN"
        if out_m and re.search(r"LOSS|SL", out_m.group(1), re.IGNORECASE):
            outcome = "LOSS"
        elif out_m and re.match(r"^BE$", out_m.group(1), re.IGNORECASE):
            outcome = "BE"

        rr = float(rr_m.group(1)) if rr_m else (2.0 if outcome == "WIN" else (-1.0 if outcome == "LOSS" else 0.0))
        if outcome == "LOSS" and rr > 0:
            rr = -rr

        before_url = links[0] if links else (all_links[0] if len(blocks) == 1 and len(all_links) >= 1 else "")
        after_url = links[1] if len(links) > 1 else (all_links[1] if len(blocks) == 1 and len(all_links) >= 2 else "")
        before_img = resolve_tradingview_image_url(before_url)
        after_img = resolve_tradingview_image_url(after_url)

        session_val = "NY AM"
        if sess_m:
            raw_s = sess_m.group(1)
            session_val = "NY AM" if re.match(r"New York", raw_s, re.IGNORECASE) else raw_s

        tags = [
            tag for tag in SETUP_CONFLUENCE_TAGS if re.search(rf"\b{re.escape(tag)}\b", block, re.IGNORECASE)
        ]

        stable_crc = zlib.crc32(block.encode("utf-8")) & 0xFFFFFFFF
        parsed.append(
            {
                "id": f"trd_py_{idx}_{stable_crc}",
                "accountId": active_account_id,
                "marketClass": "Forex / CFD / Futures",
                "region": "CME / Index Futures",
                "pair": pair_m.group(1).upper() if pair_m else "NAS100",
                "date": date_m.group(1) if date_m else "2026-12-10",
                "time": "09:30 AM",
                "direction": direction,
                "session": session_val,
                "outcome": outcome,
                "rr": round(rr, 2),
                "fee": 0.0,
                "pnl": round(rr * risk_amount, 2),
                "setupTags": tags,
                "beforeUrl": before_url,
                "beforeImage": before_img,
                "afterUrl": after_url,
                "afterImage": after_img,
                "images": [u for u in [before_img, after_img] if u],
                "notes": block[:320],
            }
        )

    return parsed


def parse_uploaded_file_bytes(
    filename: str,
    content: bytes,
    active_account_id: str = "acc_primary",
    starting_capital: float = 0.0,
    risk_percent: float = 1.0,
) -> List[Dict[str, Any]]:
    """
    Extracts journal entries from DOCX, XLSX, CSV, JSON, or TXT byte payloads.
    """
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else "txt"
    extracted_text = ""

    if ext == "json":
        data = json.loads(content.decode("utf-8", errors="ignore"))
        if isinstance(data, list):
            return data
        if isinstance(data, dict) and isinstance(data.get("trades"), list):
            return data["trades"]
        extracted_text = json.dumps(data)

    elif ext == "docx":
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            doc_xml = zf.read("word/document.xml").decode("utf-8", errors="ignore")
            rels_xml = ""
            if "word/_rels/document.xml.rels" in zf.namelist():
                rels_xml = zf.read("word/_rels/document.xml.rels").decode("utf-8", errors="ignore")
            links = re.findall(r'Target="(https?://[^"]+)"', rels_xml)
            cleaned = re.sub(r"<w:p[^>]*>", "\n", doc_xml)
            cleaned = re.sub(r"<[^>]+>", " ", cleaned)
            extracted_text = cleaned + "\n" + "\n".join(links)

    elif ext in ("xlsx", "xls"):
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            shared = ""
            if "xl/sharedStrings.xml" in zf.namelist():
                s_xml = zf.read("xl/sharedStrings.xml").decode("utf-8", errors="ignore")
                shared = "\n".join(re.findall(r"<t[^>]*>([^<]*)</t>", s_xml))
            sheets_text = [shared]
            for name in zf.namelist():
                if name.startswith("xl/worksheets/sheet") and name.endswith(".xml"):
                    xml_str = zf.read(name).decode("utf-8", errors="ignore")
                    xml_str = re.sub(r"</row>", "\n", xml_str)
                    sheets_text.append(re.sub(r"<[^>]+>", " ", xml_str))
            extracted_text = "\n".join(sheets_text)

    elif ext == "csv":
        reader = csv.reader(io.StringIO(content.decode("utf-8", errors="ignore")))
        extracted_text = "\n".join(" ".join(row) for row in reader)

    else:
        extracted_text = content.decode("utf-8", errors="ignore")

    return parse_raw_journal_text(
        raw_text=extracted_text,
        active_account_id=active_account_id,
        starting_capital=starting_capital,
        risk_percent=risk_percent,
    )