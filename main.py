"""
D Capital Traders (DCT) — FastAPI Backend & TradingView Snapshot Server
Provides:
- Direct Google Account profile reader & verification (/api/auth/google)
- Multi-device Realtime Database synchronization (/api/db/{user_id})
- Universal TradingView Snapshot image resolver & proxy (/api/tradingview/image/{snap_id} & /api/tradingview/proxy)
- Quantitative analytics & multi-format file parsing endpoints
"""

import glob
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field

# Ensure local modules in the same directory can be imported cleanly regardless of CWD
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

try:
    from quant import (
        DEFAULT_CONFIG,
        compute_portfolio_analytics,
        parse_uploaded_file_bytes,
        resolve_tradingview_image_url,
    )
except ImportError:
    # Safe fallback if quantitative module filename includes spaces/parentheses in local testing
    import importlib.util

    DEFAULT_CONFIG = {
        "GOOGLE_CLIENT_ID": "510129251157-7ual7ho3ismhp5trj5vmtoljq1l3ub0i.apps.googleusercontent.com",
        "FIREBASE_RTDB_URL": "https://dct-web-journal-public-default-rtdb.firebaseio.com",
    }
    _quant_loaded = False
    for _py_path in sorted(glob.glob(os.path.join(BASE_DIR, "*.py"))):
        if os.path.abspath(_py_path) == os.path.abspath(__file__):
            continue
        try:
            _spec = importlib.util.spec_from_file_location("quant_fallback", _py_path)
            if _spec and _spec.loader:
                _mod = importlib.util.module_from_spec(_spec)
                _spec.loader.exec_module(_mod)
                if hasattr(_mod, "compute_portfolio_analytics") and hasattr(_mod, "parse_uploaded_file_bytes"):
                    DEFAULT_CONFIG = getattr(_mod, "DEFAULT_CONFIG", DEFAULT_CONFIG)
                    compute_portfolio_analytics = _mod.compute_portfolio_analytics
                    parse_uploaded_file_bytes = _mod.parse_uploaded_file_bytes
                    resolve_tradingview_image_url = _mod.resolve_tradingview_image_url
                    _quant_loaded = True
                    break
        except Exception:
            continue

    if not _quant_loaded:
        def resolve_tradingview_image_url(raw_url: str) -> str:
            if not raw_url:
                return ""
            m = re.search(r"tradingview\.com/x/([a-zA-Z0-9]{6,12})", str(raw_url), re.IGNORECASE)
            if m:
                sid = m.group(1)
                return f"https://s3.tradingview.com/snapshots/{sid[0].lower()}/{sid}.png"
            return str(raw_url).strip()

        def compute_portfolio_analytics(trades: List[Dict[str, Any]], starting_capital: float = 0.0) -> Dict[str, Any]:
            return {"totalTrades": len(trades), "startingCapital": starting_capital}

        def parse_uploaded_file_bytes(filename: str, content: bytes, active_account_id: str = "acc_primary", starting_capital: float = 0.0, risk_percent: float = 1.0) -> List[Dict[str, Any]]:
            return []

FIREBASE_RTDB_URL = os.environ.get("FIREBASE_RTDB_URL", DEFAULT_CONFIG["FIREBASE_RTDB_URL"]).rstrip("/")
GOOGLE_CLIENT_ID = os.environ.get("GOOGLE_CLIENT_ID", DEFAULT_CONFIG["GOOGLE_CLIENT_ID"])

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

app = FastAPI(
    title="DCT Performance Summary & Trading Journal API",
    version="3.2.0",
    docs_url="/api/docs",
    redoc_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Macro dashboard (calendar, news, markets, quant fundamental) ---------
# Must be registered BEFORE the SPA catch-all route at the bottom of this file.
try:
    from macro_feed import router as macro_router

    app.include_router(macro_router)
except Exception as _macro_exc:  # app keeps working without the macro module
    print(f"[macro] macro_feed not loaded: {_macro_exc}")


# ---------------------------------------------------------------------------
# Request & Response Models
# ---------------------------------------------------------------------------

class GoogleAuthRequest(BaseModel):
    credential: Optional[str] = None
    accessToken: Optional[str] = None


class AnalyticsRequest(BaseModel):
    trades: List[Dict[str, Any]] = Field(default_factory=list)
    startingCapital: float = 0.0


# ---------------------------------------------------------------------------
# Internal Helpers
# ---------------------------------------------------------------------------

def _sanitize_user_key(raw_id: str) -> str:
    clean = re.sub(r"[^a-zA-Z0-9_]", "_", str(raw_id or "").strip().lower())
    return clean or "guest_trader"


def _rtdb_request(path: str, method: str = "GET", payload: Optional[Dict[str, Any]] = None) -> Any:
    url = f"{FIREBASE_RTDB_URL}/{path.lstrip('/')}.json"
    data_bytes = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data_bytes,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raise HTTPException(status_code=exc.code, detail=f"Realtime DB HTTP error: {exc.reason}")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Realtime DB connection error: {str(exc)}")


def _fetch_remote_bytes(url: str, referer: str = "https://www.tradingview.com/", timeout: int = 10) -> tuple[bytes, str]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": BROWSER_USER_AGENT,
            "Referer": referer,
            "Accept": "image/avif,image/webp,image/png,image/*,text/html,*/*;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = resp.read()
        ctype = resp.headers.get("Content-Type", "")
        return data, ctype


def _resolve_tradingview_og_image(snap_page_url: str) -> Optional[str]:
    """
    Fetches a TradingView snapshot HTML page and extracts the exact og:image or twitter:image URL.
    Ensures snapshots resolve even if TradingView changes S3 bucket paths or uses localized domains.
    """
    try:
        html_bytes, _ = _fetch_remote_bytes(snap_page_url, referer="https://www.tradingview.com/", timeout=8)
        html_text = html_bytes.decode("utf-8", errors="ignore")
        patterns = [
            r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']',
            r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']',
            r'<meta[^>]+name=["\']twitter:image["\'][^>]+content=["\']([^"\']+)["\']',
            r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']twitter:image["\']',
        ]
        for pat in patterns:
            m = re.search(pat, html_text, re.IGNORECASE)
            if m and m.group(1):
                img_url = m.group(1).strip()
                if img_url.startswith("//"):
                    img_url = "https:" + img_url
                if img_url.startswith("http"):
                    return img_url
    except Exception:
        return None
    return None


def _is_allowed_tradingview_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = (parsed.hostname or "").lower()
        return host == "tradingview.com" or host.endswith(".tradingview.com")
    except Exception:
        return False


def _serve_spa_index() -> Response:
    index_path = os.path.join(BASE_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path, media_type="text/html")

    # Fallback: locate the DCT HTML file if deployed without renaming to index.html
    html_candidates = sorted(glob.glob(os.path.join(BASE_DIR, "*.html")))
    if html_candidates:
        return FileResponse(html_candidates[0], media_type="text/html")

    return HTMLResponse("<h1>DCT Performance Summary & Trading Journal</h1>", status_code=200)


# ---------------------------------------------------------------------------
# API Routes
# ---------------------------------------------------------------------------

@app.get("/api/health")
def health_check() -> Dict[str, Any]:
    return {
        "status": "ok",
        "service": "DCT Performance Summary & Trading Journal",
        "realtimeDb": FIREBASE_RTDB_URL,
    }


@app.post("/api/auth/google")
def verify_google_account(payload: GoogleAuthRequest) -> Dict[str, Any]:
    """
    Verifies a Google Identity Services ID token (JWT) or OAuth2 Access Token
    and reads the Google Account profile (name, email, picture, sub).
    """
    profile: Optional[Dict[str, Any]] = None

    if payload.credential:
        token_q = urllib.parse.quote(payload.credential)
        url = f"https://oauth2.googleapis.com/tokeninfo?id_token={token_q}"
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                info = json.loads(resp.read().decode("utf-8"))
                if info.get("aud") and GOOGLE_CLIENT_ID and info["aud"] != GOOGLE_CLIENT_ID:
                    raise HTTPException(status_code=401, detail="Invalid Google OAuth audience.")
                if info.get("email"):
                    profile = {
                        "sub": info.get("sub", ""),
                        "email": info.get("email", ""),
                        "name": info.get("name") or info.get("given_name") or info.get("email", "").split("@")[0],
                        "picture": info.get("picture", ""),
                    }
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=401, detail=f"Google ID token verification failed: {str(exc)}")

    elif payload.accessToken:
        req = urllib.request.Request(
            "https://www.googleapis.com/oauth2/v3/userinfo",
            headers={"Authorization": f"Bearer {payload.accessToken}"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                info = json.loads(resp.read().decode("utf-8"))
                if info.get("email"):
                    profile = {
                        "sub": info.get("sub", ""),
                        "email": info.get("email", ""),
                        "name": info.get("name") or info.get("given_name") or info.get("email", "").split("@")[0],
                        "picture": info.get("picture", ""),
                    }
        except Exception as exc:
            raise HTTPException(status_code=401, detail=f"Google userinfo fetch failed: {str(exc)}")

    if not profile or not profile.get("email"):
        raise HTTPException(status_code=400, detail="Unable to read Google Account profile.")

    user_key = _sanitize_user_key("user_" + profile["email"])
    profile["id"] = user_key
    return {"authenticated": True, "profile": profile}


@app.get("/api/db/{user_id}")
def get_user_workspace(user_id: str) -> JSONResponse:
    user_key = _sanitize_user_key(user_id)
    data = _rtdb_request(f"users/{user_key}", method="GET")
    return JSONResponse(content=data or {})


@app.put("/api/db/{user_id}")
def save_user_workspace(user_id: str, workspace: Dict[str, Any]) -> JSONResponse:
    user_key = _sanitize_user_key(user_id)
    saved = _rtdb_request(f"users/{user_key}", method="PUT", payload=workspace)
    return JSONResponse(content=saved or workspace)


@app.post("/api/analytics")
def analyze_trades(req: AnalyticsRequest) -> Dict[str, Any]:
    return compute_portfolio_analytics(req.trades, req.startingCapital)


@app.post("/api/import/parse")
async def import_journal_file(
    file: UploadFile = File(...),
    account_id: str = "acc_primary",
    starting_capital: float = 0.0,
    risk_percent: float = 1.0,
) -> Dict[str, Any]:
    raw_bytes = await file.read()
    if not raw_bytes:
        raise HTTPException(status_code=400, detail="Uploaded file is empty.")

    trades = parse_uploaded_file_bytes(
        filename=file.filename or "journal.txt",
        content=raw_bytes,
        active_account_id=account_id,
        starting_capital=starting_capital,
        risk_percent=risk_percent,
    )
    return {
        "filename": file.filename,
        "count": len(trades),
        "trades": trades,
    }


@app.get("/api/tradingview/image/{snap_id}")
def api_proxy_tradingview_image(snap_id: str) -> Response:
    """
    Universal TradingView snapshot image resolver & proxy for Android, iPhone, iPad, MacBook, and Desktop.
    1. Attempts direct S3 CDN fetch (https://s3.tradingview.com/snapshots/{first}/{snap_id}.png).
    2. If S3 returns 403/404 or non-image content, parses og:image from https://www.tradingview.com/x/{snap_id}/
       and streams the exact PNG/WebP chart image back with cross-origin & caching headers.
    """
    clean_id = re.sub(r"[^a-zA-Z0-9]", "", snap_id or "")
    if not (6 <= len(clean_id) <= 12):
        raise HTTPException(status_code=400, detail="Invalid TradingView snapshot ID.")

    candidate_urls = [
        f"https://s3.tradingview.com/snapshots/{clean_id[0].lower()}/{clean_id}.png",
    ]

    for img_url in candidate_urls:
        try:
            img_bytes, content_type = _fetch_remote_bytes(img_url, referer="https://www.tradingview.com/", timeout=10)
            if img_bytes and content_type.lower().startswith("image/"):
                return Response(
                    content=img_bytes,
                    media_type=content_type.split(";")[0].strip(),
                    headers={
                        "Cache-Control": "public, max-age=86400, s-maxage=86400",
                        "Access-Control-Allow-Origin": "*",
                    },
                )
        except Exception:
            continue

    # Fallback: Resolve actual og:image from TradingView snapshot webpage
    og_img_url = _resolve_tradingview_og_image(f"https://www.tradingview.com/x/{clean_id}/")
    if og_img_url and _is_allowed_tradingview_url(og_img_url):
        try:
            img_bytes, content_type = _fetch_remote_bytes(og_img_url, referer="https://www.tradingview.com/", timeout=10)
            if img_bytes and content_type.lower().startswith("image/"):
                return Response(
                    content=img_bytes,
                    media_type=content_type.split(";")[0].strip(),
                    headers={
                        "Cache-Control": "public, max-age=86400, s-maxage=86400",
                        "Access-Control-Allow-Origin": "*",
                    },
                )
        except Exception:
            pass

    raise HTTPException(status_code=404, detail="TradingView snapshot image could not be retrieved.")


@app.get("/api/tradingview/proxy")
def api_proxy_tradingview_full_url(url: str = Query(..., min_length=10, max_length=1024)) -> Response:
    """
    Safely proxies any regional TradingView snapshot URL (e.g., id.tradingview.com/x/...,
    in.tradingview.com/x/..., s3.tradingview.com/snapshots/...) into a direct image stream.
    """
    raw_url = url.strip()
    if not _is_allowed_tradingview_url(raw_url):
        raise HTTPException(status_code=400, detail="Only official TradingView URLs are permitted.")

    # Check if URL contains a /x/{snap_id} path and route through the snapshot resolver
    x_match = re.search(r"tradingview\.com/x/([a-zA-Z0-9]{6,12})", raw_url, re.IGNORECASE)
    if x_match:
        return api_proxy_tradingview_image(x_match.group(1))

    try:
        data, content_type = _fetch_remote_bytes(raw_url, referer="https://www.tradingview.com/", timeout=10)
        if data and content_type.lower().startswith("image/"):
            return Response(
                content=data,
                media_type=content_type.split(";")[0].strip(),
                headers={
                    "Cache-Control": "public, max-age=86400, s-maxage=86400",
                    "Access-Control-Allow-Origin": "*",
                },
            )
        # If HTML page was returned, extract og:image
        og_img = _resolve_tradingview_og_image(raw_url)
        if og_img and _is_allowed_tradingview_url(og_img):
            img_bytes, img_ctype = _fetch_remote_bytes(og_img, referer="https://www.tradingview.com/", timeout=10)
            if img_bytes and img_ctype.lower().startswith("image/"):
                return Response(
                    content=img_bytes,
                    media_type=img_ctype.split(";")[0].strip(),
                    headers={
                        "Cache-Control": "public, max-age=86400, s-maxage=86400",
                        "Access-Control-Allow-Origin": "*",
                    },
                )
    except Exception:
        pass

    raise HTTPException(status_code=404, detail="Unable to resolve TradingView image from URL.")


# ---------------------------------------------------------------------------
# Single-Page Application Catch-All Routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
def serve_root() -> Response:
    return _serve_spa_index()


@app.get("/{full_path:path}", response_class=HTMLResponse)
def serve_spa_catchall(full_path: str) -> Response:
    if full_path.startswith("api/"):
        raise HTTPException(status_code=404, detail="API endpoint not found.")
    return _serve_spa_index()


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)