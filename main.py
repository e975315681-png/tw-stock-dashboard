import io
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import pandas as pd
import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

try:
    from curl_cffi import requests as cffi_requests
except Exception:
    cffi_requests = None

try:
    import yfinance as yf
except Exception:
    yf = None

BASE_DIR = Path(__file__).resolve().parent

app = FastAPI(title="TW Stock & TSMC Ecosystem API", version="2.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

FINMIND_TOKEN = os.getenv("FINMIND_TOKEN", "")
_CACHE: Dict[str, Dict[str, Any]] = {}

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9,zh-TW;q=0.8",
}

TW_NAME_MAP: Dict[str, str] = {
    "2330": "台積電",
    "2317": "鴻海",
    "2382": "廣達",
    "3231": "緯創",
    "2454": "聯發科",
    "2303": "聯電",
    "3711": "日月光投控",
    "2449": "京元電子",
    "8150": "南茂",
    "3131": "弘塑",
    "3583": "辛耘",
    "6187": "萬潤",
    "3680": "家登",
    "2404": "漢唐",
    "5434": "崇越",
    "6196": "帆宣",
    "6139": "亞翔",
    "3017": "奇鋐",
    "3324": "雙鴻",
    "3450": "聯鈞",
    "3363": "上詮",
    "2345": "智邦",
    "2308": "台達電",
    "3037": "欣興",
    "1519": "華城",
    "2383": "台光電",
    "6669": "緯穎",
    "2376": "技嘉",
    "3481": "群創",
    "2409": "友達",
    "2603": "長榮",
    "2609": "陽明",
    "2881": "富邦金",
    "2882": "國泰金",
    "2891": "中信金",
    "0050": "元大台灣50",
    "006208": "富邦台50",
    "00878": "國泰永續高股息",
    "00922": "國泰台灣領袖50",
}

POTENTIAL_WATCHLIST: List[Dict[str, str]] = [
    {"code": "2330", "ticker": "2330.TW", "name": "台積電", "theme": "晶圓代工"},
    {"code": "2317", "ticker": "2317.TW", "name": "鴻海", "theme": "AI 伺服器"},
    {"code": "2382", "ticker": "2382.TW", "name": "廣達", "theme": "AI 伺服器"},
    {"code": "3231", "ticker": "3231.TW", "name": "緯創", "theme": "AI 伺服器"},
    {"code": "2454", "ticker": "2454.TW", "name": "聯發科", "theme": "IC 設計"},
    {"code": "2303", "ticker": "2303.TW", "name": "聯電", "theme": "晶圓代工"},
    {"code": "3711", "ticker": "3711.TW", "name": "日月光投控", "theme": "先進封裝"},
    {"code": "2449", "ticker": "2449.TW", "name": "京元電子", "theme": "AI 測試"},
    {"code": "8150", "ticker": "8150.TW", "name": "南茂", "theme": "封測"},
    {"code": "3131", "ticker": "3131.TWO", "name": "弘塑", "theme": "CoWoS 設備"},
    {"code": "3583", "ticker": "3583.TW", "name": "辛耘", "theme": "CoWoS 設備"},
    {"code": "6187", "ticker": "6187.TWO", "name": "萬潤", "theme": "CoWoS 設備"},
    {"code": "3680", "ticker": "3680.TWO", "name": "家登", "theme": "半導體耗材"},
    {"code": "2404", "ticker": "2404.TW", "name": "漢唐", "theme": "廠務工程"},
    {"code": "6196", "ticker": "6196.TW", "name": "帆宣", "theme": "廠務工程"},
    {"code": "3017", "ticker": "3017.TW", "name": "奇鋐", "theme": "AI 散熱"},
    {"code": "3324", "ticker": "3324.TWO", "name": "雙鴻", "theme": "AI 散熱"},
    {"code": "3450", "ticker": "3450.TW", "name": "聯鈞", "theme": "矽光子"},
    {"code": "3363", "ticker": "3363.TWO", "name": "上詮", "theme": "矽光子"},
    {"code": "2345", "ticker": "2345.TW", "name": "智邦", "theme": "AI 網通"},
    {"code": "2308", "ticker": "2308.TW", "name": "台達電", "theme": "電源散熱"},
    {"code": "3037", "ticker": "3037.TW", "name": "欣興", "theme": "ABF 載板"},
    {"code": "1519", "ticker": "1519.TW", "name": "華城", "theme": "重電能源"},
    {"code": "2383", "ticker": "2383.TW", "name": "台光電", "theme": "AI 銅箔基板"},
]

STOOQ_SYMBOL_MAP: Dict[str, str] = {
    "^DJI": "^dji",
    "^IXIC": "^ndq",
    "^GSPC": "^spx",
    "^TWII": "^twse",
    "TWD=X": "usdtwd",
    "TSM": "tsm.us",
    "NVDA": "nvda.us",
    "AAPL": "aapl.us",
    "AMD": "amd.us",
    "AVGO": "avgo.us",
    "QCOM": "qcom.us",
    "ASML": "asml.us",
    "AMAT": "amat.us",
    "LIN": "lin.us",
}


def get_cache(key: str, ttl_seconds: int) -> Optional[Any]:
    entry = _CACHE.get(key)
    if entry and (time.time() - entry["ts"] < ttl_seconds):
        return entry["data"]
    return None


def set_cache(key: str, data: Any) -> Any:
    _CACHE[key] = {"ts": time.time(), "data": data}
    return data


def safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    try:
        s = str(val).strip().replace(",", "").replace("%", "").replace("+", "")
        if s in ("", "-", "--", "X", "N/A", "nan", "None"):
            return None
        f = float(s)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except (TypeError, ValueError):
        return None


def safe_round(val: Any, digits: int = 2) -> Optional[float]:
    f = safe_float(val)
    return round(f, digits) if f is not None else None


def normalize_symbol(raw_query: str) -> str:
    q = raw_query.strip().upper().replace(".TW", "").replace(".TWO", "")
    for code, name in TW_NAME_MAP.items():
        if q == name.upper() or (len(q) >= 2 and q in name.upper()):
            return code
    return q


def http_get(url: str, params: Optional[dict] = None, timeout: int = 10, use_cffi: bool = False):
    """優先使用 curl_cffi 模擬 Chrome TLS 指紋避免雲端 IP 被 Yahoo 擋下"""
    if use_cffi and cffi_requests is not None:
        try:
            return cffi_requests.get(
                url,
                params=params,
                headers=BROWSER_HEADERS,
                impersonate="chrome",
                timeout=timeout,
            )
        except Exception:
            pass
    return requests.get(url, params=params, headers=BROWSER_HEADERS, timeout=timeout)


# ==========================================
# 資料源 1：Yahoo Finance v8 Chart API（直連＋Chrome TLS 模擬）
# ==========================================
def fetch_yahoo_chart(ticker: str, range_str: str = "10d") -> Tuple[Optional[pd.DataFrame], Dict[str, Any]]:
    encoded = quote(ticker, safe="")
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = f"https://{host}/v8/finance/chart/{encoded}"
        try:
            r = http_get(
                url,
                params={"range": range_str, "interval": "1d", "includePrePost": "false"},
                timeout=10,
                use_cffi=True,
            )
            if r.status_code != 200:
                continue
            payload = r.json()
            results = (payload.get("chart") or {}).get("result")
            if not results:
                continue
            res0 = results[0]
            meta = res0.get("meta") or {}
            timestamps = res0.get("timestamp") or []
            quotes = ((res0.get("indicators") or {}).get("quote") or [{}])[0]

            rows = []
            closes = quotes.get("close") or []
            highs = quotes.get("high") or []
            lows = quotes.get("low") or []
            opens = quotes.get("open") or []
            vols = quotes.get("volume") or []

            for i, ts in enumerate(timestamps):
                c = closes[i] if i < len(closes) else None
                if c is None:
                    continue
                rows.append(
                    {
                        "Date": datetime.fromtimestamp(ts).strftime("%Y-%m-%d"),
                        "Open": opens[i] if i < len(opens) and opens[i] is not None else c,
                        "High": highs[i] if i < len(highs) and highs[i] is not None else c,
                        "Low": lows[i] if i < len(lows) and lows[i] is not None else c,
                        "Close": float(c),
                        "Volume": float(vols[i]) if i < len(vols) and vols[i] is not None else 0.0,
                    }
                )

            if rows:
                df = pd.DataFrame(rows)
                return df, meta
        except Exception:
            continue

    # 備援：最新 yfinance（亦內建 curl_cffi）
    if yf is not None:
        try:
            hist = yf.Ticker(ticker).history(period=range_str)
            if hist is not None and not hist.empty:
                df = hist.reset_index()
                if "Date" in df.columns:
                    df["Date"] = df["Date"].astype(str).str[:10]
                return df[["Date", "Open", "High", "Low", "Close", "Volume"]].dropna(subset=["Close"]), {}
        except Exception:
            pass

    return None, {}


# ==========================================
# 資料源 2：證交所 TWSE / 櫃買中心 TPEx 官方每日收盤表（一次抓全市場）
# ==========================================
def fetch_tw_official_board() -> Dict[str, Dict[str, Any]]:
    cached = get_cache("tw_official_board", ttl_seconds=300)
    if cached:
        return cached

    board: Dict[str, Dict[str, Any]] = {}

    # 1. 上市全市場（TWSE OpenAPI）
    try:
        r = http_get("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", timeout=10)
        if r.status_code == 200:
            for row in r.json():
                code = str(row.get("Code", "")).strip()
                price = safe_float(row.get("ClosingPrice"))
                change = safe_float(row.get("Change"))
                vol = safe_float(row.get("TradeVolume")) or 0.0
                if code and price is not None:
                    prev = (price - change) if change is not None else price
                    pct = (change / prev * 100.0) if (change is not None and prev) else 0.0
                    board[code] = {
                        "name": str(row.get("Name", code)).strip(),
                        "price": safe_round(price),
                        "change": safe_round(change),
                        "change_pct": safe_round(pct),
                        "volume": int(vol),
                        "market": "TWSE",
                    }
    except Exception:
        pass

    # 2. 上櫃全市場（TPEx OpenAPI）
    try:
        r = http_get(
            "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes",
            timeout=10,
        )
        if r.status_code == 200:
            for row in r.json():
                code = str(row.get("SecuritiesCompanyCode", "")).strip()
                price = safe_float(row.get("Close"))
                change = safe_float(row.get("Change"))
                vol = safe_float(row.get("TradingShares")) or 0.0
                if code and price is not None:
                    prev = (price - change) if change is not None else price
                    pct = (change / prev * 100.0) if (change is not None and prev) else 0.0
                    board[code] = {
                        "name": str(row.get("CompanyName", code)).strip(),
                        "price": safe_round(price),
                        "change": safe_round(change),
                        "change_pct": safe_round(pct),
                        "volume": int(vol),
                        "market": "TPEx",
                    }
    except Exception:
        pass

    if board:
        set_cache("tw_official_board", board)
    return board


def fetch_twse_index_fallback() -> Optional[Dict[str, Any]]:
    """從證交所官方 FMTQIK 取得最新台灣加權指數收盤點位與漲跌"""
    try:
        r = http_get("https://openapi.twse.com.tw/v1/exchangeReport/FMTQIK", timeout=10)
        if r.status_code == 200:
            rows = r.json()
            if rows:
                last = rows[-1]
                price = safe_float(last.get("TAIEX"))
                change = safe_float(last.get("Change"))
                if price is not None:
                    prev = (price - change) if change is not None else price
                    pct = (change / prev * 100.0) if (change is not None and prev) else 0.0
                    return {
                        "ticker": "^TWII",
                        "price": safe_round(price),
                        "change": safe_round(change),
                        "change_pct": safe_round(pct),
                        "source": "TWSE",
                    }
    except Exception:
        pass
    return None


# ==========================================
# 資料源 3：FinMind 台股歷史日 K（Yahoo 失敗時的強力備援）
# ==========================================
def fetch_finmind_history(code: str, days: int = 420) -> Optional[pd.DataFrame]:
    start_date = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    params = {
        "dataset": "TaiwanStockPrice",
        "data_id": code,
        "start_date": start_date,
    }
    if FINMIND_TOKEN:
        params["token"] = FINMIND_TOKEN

    try:
        r = http_get("https://api.finmindtrade.com/api/v4/data", params=params, timeout=12)
        payload = r.json()
        if payload.get("status") != 200 or not payload.get("data"):
            return None
        df = pd.DataFrame(payload["data"])
        out = pd.DataFrame(
            {
                "Date": df["date"].astype(str),
                "Open": pd.to_numeric(df["open"], errors="coerce"),
                "High": pd.to_numeric(df["max"], errors="coerce"),
                "Low": pd.to_numeric(df["min"], errors="coerce"),
                "Close": pd.to_numeric(df["close"], errors="coerce"),
                "Volume": pd.to_numeric(df["Trading_Volume"], errors="coerce").fillna(0),
            }
        ).dropna(subset=["Close"])
        return out if not out.empty else None
    except Exception:
        return None


# ==========================================
# 資料源 4：Stooq CSV（美股指數／個股／匯率備援）
# ==========================================
def fetch_stooq_quote(ticker: str) -> Optional[Dict[str, Any]]:
    stooq_sym = STOOQ_SYMBOL_MAP.get(ticker)
    if not stooq_sym:
        return None
    try:
        url = f"https://stooq.com/q/d/l/?s={quote(stooq_sym, safe='')}&i=d"
        r = http_get(url, timeout=10)
        if r.status_code != 200 or "Close" not in r.text:
            return None
        df = pd.read_csv(io.StringIO(r.text)).dropna(subset=["Close"])
        if df.empty:
            return None
        latest = df.iloc[-1]
        prev = df.iloc[-2] if len(df) >= 2 else latest
        price = float(latest["Close"])
        prev_close = float(prev["Close"])
        change = price - prev_close
        pct = (change / prev_close * 100.0) if prev_close else 0.0
        return {
            "ticker": ticker,
            "price": safe_round(price),
            "change": safe_round(change),
            "change_pct": safe_round(pct),
            "volume": int(latest["Volume"]) if "Volume" in df.columns and not pd.isna(latest["Volume"]) else 0,
            "source": "Stooq",
        }
    except Exception:
        return None


# ==========================================
# 統一報價與歷史 K 線抓取函式（自動多源備援）
# ==========================================
def fetch_quote(ticker: str) -> Dict[str, Any]:
    # 1. 若為台股個股，優先查證交所/櫃買全市場官方快取表（最快、不吃額度）
    if ticker.endswith(".TW") or ticker.endswith(".TWO"):
        code = ticker.replace(".TW", "").replace(".TWO", "")
        board = fetch_tw_official_board()
        if code in board:
            b = board[code]
            return {
                "ticker": ticker,
                "price": b["price"],
                "change": b["change"],
                "change_pct": b["change_pct"],
                "volume": b["volume"],
                "source": b["market"],
            }

    # 2. Yahoo Finance v8 Chart API（Chrome TLS 模擬）
    df, meta = fetch_yahoo_chart(ticker, range_str="10d")
    if df is not None and not df.empty:
        latest_close = float(df["Close"].iloc[-1])
        prev_close = float(df["Close"].iloc[-2]) if len(df) >= 2 else safe_float(meta.get("chartPreviousClose")) or latest_close
        # 若盤中有即時價，優先使用 meta.regularMarketPrice
        reg_price = safe_float(meta.get("regularMarketPrice"))
        price = reg_price if reg_price is not None else latest_close
        change = price - prev_close
        pct = (change / prev_close * 100.0) if prev_close else 0.0
        return {
            "ticker": ticker,
            "price": safe_round(price),
            "change": safe_round(change),
            "change_pct": safe_round(pct),
            "volume": int(df["Volume"].iloc[-1]) if not df.empty else 0,
            "source": "Yahoo",
        }

    # 3. 台灣加權指數備援（證交所官方 FMTQIK + FinMind TAIEX）
    if ticker == "^TWII":
        twse_idx = fetch_twse_index_fallback()
        if twse_idx:
            return twse_idx
        fm_df = fetch_finmind_history("TAIEX", days=20)
        if fm_df is not None and len(fm_df) >= 2:
            p = float(fm_df["Close"].iloc[-1])
            prev = float(fm_df["Close"].iloc[-2])
            ch = p - prev
            return {
                "ticker": ticker,
                "price": safe_round(p),
                "change": safe_round(ch),
                "change_pct": safe_round(ch / prev * 100.0 if prev else 0.0),
                "source": "FinMind",
            }

    # 4. 美股／匯率 Stooq 備援
    stooq_q = fetch_stooq_quote(ticker)
    if stooq_q:
        return stooq_q

    # 5. 台股個股 FinMind 備援
    if ticker.endswith(".TW") or ticker.endswith(".TWO"):
        code = ticker.replace(".TW", "").replace(".TWO", "")
        fm_df = fetch_finmind_history(code, days=20)
        if fm_df is not None and len(fm_df) >= 2:
            p = float(fm_df["Close"].iloc[-1])
            prev = float(fm_df["Close"].iloc[-2])
            ch = p - prev
            return {
                "ticker": ticker,
                "price": safe_round(p),
                "change": safe_round(ch),
                "change_pct": safe_round(ch / prev * 100.0 if prev else 0.0),
                "volume": int(fm_df["Volume"].iloc[-1]),
                "source": "FinMind",
            }

    return {"ticker": ticker, "price": None, "change": None, "change_pct": None, "volume": 0, "source": "unavailable"}


def resolve_tw_history(symbol: str, days: int = 420) -> Tuple[str, pd.DataFrame, str]:
    """取得台股歷史日 K（Yahoo Chart 優先，失敗自動切換 FinMind）"""
    clean = normalize_symbol(symbol)
    range_str = "2y" if days >= 300 else "6mo"

    # 依官方市場表先判斷上市或上櫃順序，減少無效請求
    board = fetch_tw_official_board()
    if clean in board and board[clean].get("market") == "TPEx":
        suffixes = (".TWO", ".TW")
    else:
        suffixes = (".TW", ".TWO")

    for suffix in suffixes:
        full_ticker = f"{clean}{suffix}"
        df, _ = fetch_yahoo_chart(full_ticker, range_str=range_str)
        if df is not None and len(df) >= 5:
            return full_ticker, df, "Yahoo"

    # 完整備援：FinMind（免區分 .TW / .TWO）
    fm_df = fetch_finmind_history(clean, days=days)
    if fm_df is not None and len(fm_df) >= 5:
        suffix = ".TWO" if (clean in board and board[clean].get("market") == "TPEx") else ".TW"
        return f"{clean}{suffix}", fm_df, "FinMind"

    raise HTTPException(status_code=404, detail=f"找不到台股代號或名稱「{symbol}」的歷史報價資料")


# ==========================================
# 期交所 TAIFEX 台指期與外資未平倉（修正欄位解析）
# ==========================================
def fetch_taifex_txf() -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "contract": "TX (台指期近月)",
        "close": None,
        "change": None,
        "change_pct": None,
        "spread": None,
        "foreign_net_oi": None,
        "date": None,
    }
    try:
        r_fut = http_get("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", timeout=10)
        if r_fut.status_code == 200:
            rows = [
                row
                for row in r_fut.json()
                if str(row.get("Contract", "")).strip() == "TX"
                and "一般" in str(row.get("TradingSession", ""))
                and "/" not in str(row.get("ContractMonth(Week)", ""))
            ]
            if rows:
                near = rows[0]
                close_val = safe_float(near.get("Last"))
                chg_val = safe_float(near.get("Change"))
                pct_val = safe_float(near.get("Change%")) or safe_float(near.get("%Change"))
                if pct_val is None and close_val is not None and chg_val is not None:
                    prev_val = close_val - chg_val
                    if prev_val:
                        pct_val = chg_val / prev_val * 100.0
                result["close"] = safe_round(close_val)
                result["change"] = safe_round(chg_val)
                result["change_pct"] = safe_round(pct_val)
                result["date"] = str(near.get("Date", ""))

        r_oi = http_get(
            "https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate",
            timeout=10,
        )
        if r_oi.status_code == 200:
            for row in r_oi.json():
                row_vals = " ".join(str(v) for v in row.values())
                is_tx = ("臺股期貨" in row_vals) or ("台股期貨" in row_vals) or (str(row.get("ContractCode", "")).strip() == "TX")
                is_foreign = "外資" in row_vals
                if is_tx and is_foreign:
                    # 依序尋找常見淨未平倉口數欄位
                    oi_val = None
                    for k in (
                        "OpenInterestNetLot",
                        "NetOpenInterest",
                        "NetOpenInterestLot",
                        "OpenInterestNetVolume",
                        "NetOIVolume",
                    ):
                        if k in row and safe_float(row.get(k)) is not None:
                            oi_val = safe_float(row.get(k))
                            break
                    # 若無直接淨口數欄位，改以多單未平倉減空單未平倉計算
                    if oi_val is None:
                        long_oi = None
                        short_oi = None
                        for k, v in row.items():
                            kl = k.lower()
                            if "openinterest" in kl and ("lot" in kl or "volume" in kl) and "value" not in kl and "contract" not in kl:
                                if "long" in kl and "short" not in kl:
                                    long_oi = safe_float(v)
                                elif "short" in kl and "long" not in kl:
                                    short_oi = safe_float(v)
                        if long_oi is not None and short_oi is not None:
                            oi_val = long_oi - short_oi
                    if oi_val is not None:
                        result["foreign_net_oi"] = int(round(oi_val))
                        break
    except Exception:
        pass
    return result


def fetch_foreign_flow(code: str) -> Dict[str, Any]:
    start_date = (datetime.now() - timedelta(days=50)).strftime("%Y-%m-%d")
    params = {
        "dataset": "TaiwanStockInstitutionalInvestorsBuySell",
        "data_id": code,
        "start_date": start_date,
    }
    if FINMIND_TOKEN:
        params["token"] = FINMIND_TOKEN

    default_resp = {
        "foreign_5d_lots": 0,
        "foreign_20d_lots": 0,
        "trust_5d_lots": 0,
        "consecutive_days": 0,
        "trend_label": "暫無籌碼資料",
        "daily": [],
    }
    try:
        r = http_get("https://api.finmindtrade.com/api/v4/data", params=params, timeout=10)
        payload = r.json()
        if payload.get("status") != 200 or not payload.get("data"):
            return default_resp

        df = pd.DataFrame(payload["data"])
        df["net_lots"] = (df["buy"] - df["sell"]) / 1000.0

        foreign_df = (
            df[df["name"] == "Foreign_Investor"]
            .groupby("date")["net_lots"]
            .sum()
            .sort_index()
        )
        trust_df = (
            df[df["name"] == "Investment_Trust"]
            .groupby("date")["net_lots"]
            .sum()
            .sort_index()
        )

        if foreign_df.empty:
            return default_resp

        f5 = int(round(foreign_df.tail(5).sum()))
        f20 = int(round(foreign_df.tail(20).sum()))
        t5 = int(round(trust_df.tail(5).sum())) if not trust_df.empty else 0

        streak = 0
        vals = list(foreign_df.values)
        if vals:
            direction = 1 if vals[-1] >= 0 else -1
            for v in reversed(vals):
                if (v >= 0 and direction == 1) or (v < 0 and direction == -1):
                    streak += direction
                else:
                    break

        if f5 > 1500 and streak >= 2:
            trend = "外資偏多吸籌"
        elif f5 < -1500 and streak <= -2:
            trend = "外資持續調節"
        elif streak >= 2:
            trend = "外資小幅連買"
        elif streak <= -2:
            trend = "外資小幅連賣"
        else:
            trend = "籌碼震盪換手"

        daily_list = [
            {"date": str(d)[-5:], "foreign_lots": int(round(v))}
            for d, v in foreign_df.tail(10).items()
        ]

        return {
            "foreign_5d_lots": f5,
            "foreign_20d_lots": f20,
            "trust_5d_lots": t5,
            "consecutive_days": streak,
            "trend_label": trend,
            "daily": daily_list,
        }
    except Exception:
        return default_resp


# ==========================================
# 首頁託管、健康檢查與來源診斷
# ==========================================
@app.get("/health")
def health_check():
    return {"status": "ok", "version": "2.0.0", "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}


@app.get("/api/debug")
def debug_sources():
    """快速檢驗各外部免費 API 在雲端環境的連線狀態"""
    dji = fetch_quote("^DJI")
    twii = fetch_quote("^TWII")
    tsmc = fetch_quote("2330.TW")
    txf = fetch_taifex_txf()
    return {
        "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "curl_cffi_available": cffi_requests is not None,
        "sample_quotes": {"DJI": dji, "TAIEX": twii, "2330": tsmc},
        "txf": txf,
    }


@app.get("/", include_in_schema=False)
def serve_dashboard():
    html_path = BASE_DIR / "index.html"
    if html_path.exists():
        return FileResponse(html_path)
    return {"message": "API 運作中，請前往 /docs 測試端點"}


# ==========================================
# API 端點 1：大盤與台指期即時總覽
# ==========================================
@app.get("/api/overview")
def get_market_overview(force_refresh: bool = Query(default=False)):
    if not force_refresh:
        cached = get_cache("overview", ttl_seconds=90)
        if cached:
            return cached

    us_map = [
        ("道瓊工業", "DJI", "^DJI"),
        ("那斯達克", "NASDAQ", "^IXIC"),
        ("標普 500", "S&P 500", "^GSPC"),
        ("費城半導體", "SOX", "^SOX"),
    ]
    tw_map = [
        ("台灣加權指數", "TAIEX", "^TWII"),
        ("櫃買指數", "OTC", "^TWOII"),
    ]

    with ThreadPoolExecutor(max_workers=4) as ex:
        us_futs = [(n, en, ex.submit(fetch_quote, tk)) for n, en, tk in us_map]
        tw_futs = [(n, en, ex.submit(fetch_quote, tk)) for n, en, tk in tw_map]
        txf_fut = ex.submit(fetch_taifex_txf)

        us_data = [{**f.result(), "name": n, "en": en} for n, en, f in us_futs]
        tw_data = [{**f.result(), "name": n, "en": en} for n, en, f in tw_futs]
        txf = txf_fut.result()

    taiex_price = tw_data[0].get("price") if tw_data else None
    if txf.get("close") and taiex_price:
        txf["spread"] = safe_round(txf["close"] - taiex_price)

    data = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "us_market": us_data,
        "tw_market": tw_data,
        "txf": txf,
    }
    return set_cache("overview", data)


# ==========================================
# API 端點 2：台積電生態系與供應鏈／大客戶
# ==========================================
@app.get("/api/ecosystem")
def get_tsmc_ecosystem(force_refresh: bool = Query(default=False)):
    if not force_refresh:
        cached = get_cache("ecosystem", ttl_seconds=180)
        if cached:
            return cached

    # 預先暖機證交所/櫃買全市場官方表（1 次請求涵蓋所有台股供應鏈）
    fetch_tw_official_board()

    tw_supply_list = [
        ("弘塑", "3131.TWO", "CoWoS 濕製程設備"),
        ("辛耘", "3583.TW", "CoWoS 設備／再生晶圓"),
        ("萬潤", "6187.TWO", "CoWoS 點膠貼合設備"),
        ("家登", "3680.TWO", "EUV 光罩盒耗材"),
        ("漢唐", "2404.TW", "無塵室與廠務工程"),
        ("崇越", "5434.TW", "光阻液與矽晶圓材料"),
    ]
    us_fab_list = [
        ("漢唐", "2404.TW", "亞利桑那廠無塵室主力"),
        ("帆宣", "6196.TW", "廠務系統與氣體管路"),
        ("亞翔", "6139.TW", "潔淨室機電統包"),
        ("ASML", "ASML", "EUV 曝光機關鍵設備"),
        ("Applied Materials", "AMAT", "美系半導體製程設備"),
        ("Linde", "LIN", "美國廠工業特用氣體"),
    ]
    clients_list = [
        ("NVIDIA", "NVDA", "AI GPU 核心大客戶"),
        ("Apple", "AAPL", "3nm／2nm 首發最大客戶"),
        ("AMD", "AMD", "AI 加速器與伺服器 CPU"),
        ("Broadcom", "AVGO", "客製化 AI ASIC 與網通"),
        ("Qualcomm", "QCOM", "旗艦手機與車用 SoC"),
        ("聯發科", "2454.TW", "天璣旗艦晶片／AI ASIC"),
    ]

    all_tickers = list(
        dict.fromkeys(
            ["2330.TW", "TSM", "TWD=X"]
            + [tk for _, tk, _ in tw_supply_list + us_fab_list + clients_list]
        )
    )

    quote_map: Dict[str, Dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        fut_map = {ex.submit(fetch_quote, tk): tk for tk in all_tickers}
        for f in as_completed(fut_map):
            tk = fut_map[f]
            quote_map[tk] = f.result()

    tsmc_tw = quote_map.get("2330.TW", {})
    tsmc_adr = quote_map.get("TSM", {})
    usd_twd = quote_map.get("TWD=X", {}).get("price") or 32.0

    adr_premium_pct = None
    if tsmc_tw.get("price") and tsmc_adr.get("price"):
        adr_in_twd = (tsmc_adr["price"] * usd_twd) / 5.0
        adr_premium_pct = safe_round((adr_in_twd - tsmc_tw["price"]) / tsmc_tw["price"] * 100)

    def build_group(items: List[Tuple[str, str, str]]):
        res = []
        for name, tk, role in items:
            q = quote_map.get(tk, {})
            is_tw = tk.endswith(".TW") or tk.endswith(".TWO")
            res.append(
                {
                    "name": name,
                    "code": tk.replace(".TW", "").replace(".TWO", ""),
                    "ticker": tk,
                    "role": role,
                    "is_tw": is_tw,
                    "price": q.get("price"),
                    "change": q.get("change"),
                    "change_pct": q.get("change_pct"),
                }
            )
        return res

    nvda_pct = quote_map.get("NVDA", {}).get("change_pct") or 0
    aapl_pct = quote_map.get("AAPL", {}).get("change_pct") or 0
    avgo_pct = quote_map.get("AVGO", {}).get("change_pct") or 0

    client_insights = [
        f"AI 算力雙引擎（NVIDIA {nvda_pct:+.2f}%、Broadcom {avgo_pct:+.2f}%）：直接牽動台積電先進製程與台灣 CoWoS 封裝設備（弘塑、辛耘、萬潤）與測試（京元電子）訂單動能。",
        f"消費性電子龍頭（Apple {aapl_pct:+.2f}%）：主導 3nm／2nm 首波產能利用率，若股價與拉貨展望穩健，有利台灣光罩盒與材料耗材鏈（家登、崇越）。",
        "美國亞利桑那廠擴建與量產進度：持續帶動漢唐、帆宣、亞翔等海外廠務工程認列營收，並同步觀察美系設備商（ASML、AMAT）資本支出風向。",
    ]

    data = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "tsmc_core": {
            "tw_2330": tsmc_tw,
            "us_adr": tsmc_adr,
            "usd_twd": safe_round(usd_twd),
            "adr_premium_pct": adr_premium_pct,
        },
        "tw_supply_chain": build_group(tw_supply_list),
        "us_fab_supply_chain": build_group(us_fab_list),
        "key_clients": build_group(clients_list),
        "client_insights": client_insights,
    }
    return set_cache("ecosystem", data)


# ==========================================
# API 端點 3：個股深度搜尋、均線、外資與風險診斷
# ==========================================
@app.get("/api/stock/{symbol}")
def diagnose_stock(
    symbol: str,
    budget: int = Query(default=100000, ge=1000, description="預計投入預算（新台幣）"),
):
    code = normalize_symbol(symbol)
    cache_key = f"stock_{code}"
    raw_data = get_cache(cache_key, ttl_seconds=180)

    if not raw_data:
        full_ticker, hist, data_source = resolve_tw_history(code, days=420)
        close = hist["Close"]
        latest_price = float(close.iloc[-1])
        prev_close = float(close.iloc[-2]) if len(close) >= 2 else latest_price
        change = latest_price - prev_close
        change_pct = (change / prev_close * 100.0) if prev_close else 0.0

        ma20 = float(close.rolling(20).mean().iloc[-1]) if len(close) >= 20 else None
        ma60 = float(close.rolling(60).mean().iloc[-1]) if len(close) >= 60 else None
        ma240 = float(close.rolling(240).mean().iloc[-1]) if len(close) >= 240 else None

        recent_7d = hist.tail(7)
        high_7d = float(recent_7d["High"].max())
        low_7d = float(recent_7d["Low"].min())

        vol_latest = float(hist["Volume"].iloc[-1])
        vol_ma5 = (
            float(hist["Volume"].iloc[-6:-1].mean())
            if len(hist) >= 6
            else float(hist["Volume"].mean())
        ) or 1.0
        vol_ratio = vol_latest / vol_ma5

        foreign_flow = fetch_foreign_flow(code)

        # 從官方市場表補上中文股名
        board = fetch_tw_official_board()
        info_name = TW_NAME_MAP.get(code) or (board.get(code, {}).get("name")) or code

        raw_data = {
            "code": code,
            "ticker": full_ticker,
            "name": info_name,
            "data_source": data_source,
            "price": safe_round(latest_price),
            "change": safe_round(change),
            "change_pct": safe_round(change_pct),
            "ma20": safe_round(ma20),
            "ma60": safe_round(ma60),
            "ma240": safe_round(ma240),
            "high_7d": safe_round(high_7d),
            "low_7d": safe_round(low_7d),
            "vol_lots": int(round(vol_latest / 1000.0)),
            "vol_ratio": safe_round(vol_ratio),
            "foreign_flow": foreign_flow,
        }
        set_cache(cache_key, raw_data)

    price = raw_data["price"]
    ma20 = raw_data["ma20"]
    ma60 = raw_data["ma60"]
    ma240 = raw_data["ma240"]
    low_7d = raw_data["low_7d"]
    flow = raw_data["foreign_flow"]

    def calc_bias(ma_val: Optional[float]) -> Optional[float]:
        if not ma_val or not price:
            return None
        return safe_round((price - ma_val) / ma_val * 100.0)

    bias20 = calc_bias(ma20)
    bias60 = calc_bias(ma60)
    bias240 = calc_bias(ma240)

    short_support = min(x for x in [ma20, low_7d, price] if x is not None)
    short_entry_low = safe_round(short_support * 0.99)
    short_entry_high = safe_round(short_support * 1.015)
    short_stop_loss = safe_round(short_support * 0.94)
    short_amount = int(round(budget * 0.35, -2))
    short_est_shares = int(short_amount / price) if price else 0

    long_base = ma60 or ma20 or price
    long_low = min(x for x in [ma60, ma240, price * 0.92] if x is not None)
    long_amount_total = int(round(budget * 0.65, -2))
    long_per_tranche = int(round(long_amount_total / 3, -2))
    long_est_shares = int(long_amount_total / price) if price else 0

    warnings: List[str] = []
    risk_score = 0

    if bias20 is not None and bias20 > 8.0:
        warnings.append(f"短線月線正乖離達 +{bias20}%，短線過熱，慎防追高回檔。")
        risk_score += 2
    if ma20 and price < ma20:
        warnings.append(f"目前股價跌破月線（{ma20}），短線趨勢轉弱，反彈遇壓留意減碼。")
        risk_score += 1
    if ma60 and price < ma60:
        warnings.append(f"股價位於季線（{ma60}）之下，中期生命線失守，不宜重倉攤平。")
        risk_score += 2
    if ma240 and price < ma240:
        warnings.append(f"股價低於年線（{ma240}），長線空頭架構尚未扭轉。")
        risk_score += 2
    if flow["consecutive_days"] <= -3:
        warnings.append(
            f"外資已連續 {abs(flow['consecutive_days'])} 個交易日賣超（近 5 日 {flow['foreign_5d_lots']:+,} 張），籌碼面偏空。"
        )
        risk_score += 2
    if (
        raw_data["change_pct"] is not None
        and raw_data["change_pct"] <= -3.0
        and (raw_data["vol_ratio"] or 0) >= 1.5
    ):
        warnings.append("最新交易日出現帶量長黑（跌幅逾 3% 且量比放大），短線務必嚴守停損。")
        risk_score += 2

    if not warnings:
        warnings.append("目前均線結構與外資籌碼尚無明顯危險訊號，操作仍建議留意費半與台積電 ADR 隔夜波動。")

    if risk_score >= 4:
        risk_level = "高風險 / High"
    elif risk_score >= 2:
        risk_level = "中度風險 / Medium"
    else:
        risk_level = "相對穩健 / Low"

    return {
        **raw_data,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "moving_averages": {
            "ma20": {"value": ma20, "bias_pct": bias20},
            "ma60": {"value": ma60, "bias_pct": bias60},
            "ma240": {"value": ma240, "bias_pct": bias240},
        },
        "range_7d": {"high": raw_data["high_7d"], "low": raw_data["low_7d"]},
        "strategy": {
            "budget": budget,
            "short_term": {
                "entry_range": f"{short_entry_low} ~ {short_entry_high}",
                "suggested_amount": short_amount,
                "est_shares": short_est_shares,
                "stop_loss": short_stop_loss,
                "note": "回測月線或七日低點支撐不破再進場，跌破停損位嚴格執行風控。",
            },
            "long_term": {
                "entry_range": f"{safe_round(long_low)} ~ {safe_round(long_base)}",
                "suggested_amount": long_amount_total,
                "est_shares": long_est_shares,
                "tranches": f"建議分 3 批建倉，每批約 NT$ {long_per_tranche:,}",
            },
        },
        "risk_assessment": {
            "level": risk_level,
            "score": risk_score,
            "warnings": warnings,
        },
    }


# ==========================================
# API 端點 4：台股潛力股自動篩選雷達（改用多源備援）
# ==========================================
def _scan_one_watchlist_item(item: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        df, _ = fetch_yahoo_chart(item["ticker"], range_str="6mo")
        if df is None or len(df) < 25:
            df = fetch_finmind_history(item["code"], days=160)
        if df is None or len(df) < 25:
            return None

        close = df["Close"]
        volume = df["Volume"]

        price = float(close.iloc[-1])
        prev_close = float(close.iloc[-2])
        change = price - prev_close
        change_pct = (change / prev_close * 100.0) if prev_close else 0.0

        ma5 = float(close.rolling(5).mean().iloc[-1])
        ma20_series = close.rolling(20).mean()
        ma20 = float(ma20_series.iloc[-1])
        ma20_prev5 = float(ma20_series.iloc[-5])
        ma60 = float(close.rolling(60).mean().iloc[-1]) if len(close) >= 60 else None

        latest_vol = float(volume.iloc[-1])
        prev5_avg_vol = (
            float(volume.iloc[-6:-1].mean()) if len(volume) >= 6 else float(volume.mean())
        )
        vol_ratio = (latest_vol / prev5_avg_vol) if prev5_avg_vol > 0 else 0.0
        vol_lots = int(round(latest_vol / 1000.0))
        turnover_ntd = price * latest_vol
        bias20 = ((price - ma20) / ma20 * 100.0) if ma20 else 0.0

        flow = fetch_foreign_flow(item["code"])

        return {
            **item,
            "price": safe_round(price),
            "change": safe_round(change),
            "change_pct": safe_round(change_pct),
            "ma5": safe_round(ma5),
            "ma20": safe_round(ma20),
            "ma60": safe_round(ma60),
            "ma20_slope_up": ma20 > ma20_prev5,
            "bias20_pct": safe_round(bias20),
            "vol_lots": vol_lots,
            "vol_ratio": safe_round(vol_ratio),
            "turnover_mn": safe_round(turnover_ntd / 1_000_000.0, 1),
            "foreign_flow": flow,
        }
    except Exception:
        return None


def _build_watchlist_snapshot(
    watchlist: List[Dict[str, str]],
    cache_key: str,
    force_refresh: bool = False,
) -> List[Dict[str, Any]]:
    if not force_refresh:
        cached = get_cache(cache_key, ttl_seconds=900)
        if cached is not None:
            return cached

    snapshot: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(_scan_one_watchlist_item, item) for item in watchlist]
        for f in as_completed(futures):
            res = f.result()
            if res is not None:
                snapshot.append(res)

    if snapshot:
        set_cache(cache_key, snapshot)
    return snapshot


@app.get("/api/potential")
def get_potential_stocks(
    limit: int = Query(default=8, ge=1, le=24, description="回傳前幾檔潛力股"),
    min_vol_ratio: float = Query(default=1.3, ge=1.0, le=5.0, description="量能放大倍數門檻"),
    min_foreign_days: int = Query(default=2, ge=1, le=10, description="外資連續買超天數門檻"),
    strict: bool = Query(default=False, description="True 僅回傳三大條件全符合者；False 依綜合評分排序"),
    theme: Optional[str] = Query(default=None, description="篩選特定題材"),
    symbols: Optional[str] = Query(default=None, description="自訂台股代號清單（逗號分隔）"),
    force_refresh: bool = Query(default=False, description="是否忽略快取強制重新掃描"),
):
    if symbols:
        custom_codes = [normalize_symbol(c) for c in symbols.split(",") if c.strip()]
        watchlist = []
        for c in custom_codes:
            matched = next((x for x in POTENTIAL_WATCHLIST if x["code"] == c), None)
            if matched:
                watchlist.append(matched)
            else:
                watchlist.append(
                    {
                        "code": c,
                        "ticker": f"{c}.TW",
                        "name": TW_NAME_MAP.get(c, c),
                        "theme": "自訂追蹤",
                    }
                )
        cache_key = f"potential_custom_{'_'.join(sorted(custom_codes))}"
    else:
        watchlist = POTENTIAL_WATCHLIST
        cache_key = "potential_default_snapshot"

    snapshot = _build_watchlist_snapshot(watchlist, cache_key, force_refresh=force_refresh)

    results: List[Dict[str, Any]] = []
    for s in snapshot:
        if theme and theme != "ALL" and theme.lower() not in s["theme"].lower():
            continue

        if (s["turnover_mn"] or 0) < 50 and s["vol_lots"] < 300:
            continue

        price = s["price"]
        ma5, ma20, ma60 = s["ma5"], s["ma20"], s["ma60"]
        vol_ratio = s["vol_ratio"] or 0.0
        bias20 = s["bias20_pct"] or 0.0
        flow = s["foreign_flow"]
        f_days = flow.get("consecutive_days", 0)
        f5_lots = flow.get("foreign_5d_lots", 0)
        t5_lots = flow.get("trust_5d_lots", 0)

        score = 0
        signals: List[str] = []
        reasons: List[str] = []

        is_full_bullish = bool(
            ma5 and ma20 and ma60 and price > ma5 > ma20 > ma60 and s["ma20_slope_up"]
        )
        is_mid_bullish = bool(ma20 and ma60 and price > ma20 > ma60)

        if is_full_bullish:
            score += 40
            signals.append("均線多頭排列")
            reasons.append(f"站穩 5/20/60 日均線呈現完整多頭排列，月線（{ma20}）趨勢向上")
        elif is_mid_bullish:
            score += 25
            signals.append("站穩月季線")
            reasons.append(f"股價位於月線（{ma20}）與季線（{ma60}）之上，中期架構偏多")
        elif ma20 and price > ma20:
            score += 10

        is_foreign_buy = f_days >= min_foreign_days and f5_lots > 0
        if is_foreign_buy:
            score += 35 if f_days >= 3 else 28
            signals.append(f"外資連買 {f_days} 日")
            reasons.append(f"外資已連買 {f_days} 個交易日，近 5 日累計買超 {f5_lots:+,} 張")
        elif f5_lots > 500:
            score += 15
            signals.append("外資近 5 日偏多")
            reasons.append(f"外資近 5 日淨買超 {f5_lots:+,} 張，籌碼具支撐")

        if t5_lots > 0 and f5_lots > 0:
            score += 5
            signals.append("外資投信同買")

        is_vol_expanded = vol_ratio >= min_vol_ratio
        if is_vol_expanded:
            score += 25 if vol_ratio >= 1.8 else 20
            signals.append("爆量攻擊" if vol_ratio >= 1.8 else "量能放大")
            reasons.append(f"成交量達 {s['vol_lots']:,} 張，為前 5 日均量 {vol_ratio} 倍，動能升溫")
        elif vol_ratio >= 1.1:
            score += 10

        if bias20 > 12.0:
            score = max(0, score - 5)
            signals.append("短線乖離偏大")

        score = min(100, score)
        passed_all = is_full_bullish and is_foreign_buy and is_vol_expanded

        if strict and not passed_all:
            continue

        results.append(
            {
                "code": s["code"],
                "name": s["name"],
                "theme": s["theme"],
                "price": price,
                "change": s["change"],
                "change_pct": s["change_pct"],
                "score": score,
                "passed_all_criteria": passed_all,
                "signals": signals,
                "summary": "；".join(reasons) if reasons else "均線與量能整理中，列為觀察追蹤。",
                "metrics": {
                    "ma5": ma5,
                    "ma20": ma20,
                    "ma60": ma60,
                    "bias20_pct": bias20,
                    "vol_lots": s["vol_lots"],
                    "vol_ratio": vol_ratio,
                    "foreign_consecutive_days": f_days,
                    "foreign_5d_lots": f5_lots,
                    "trust_5d_lots": t5_lots,
                },
            }
        )

    results.sort(
        key=lambda x: (x["passed_all_criteria"], x["score"], x["metrics"]["vol_ratio"]),
        reverse=True,
    )

    return {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "criteria": {
            "bullish_ma": "Close > MA5 > MA20 > MA60 且月線上彎",
            "min_foreign_days": min_foreign_days,
            "min_vol_ratio": min_vol_ratio,
            "strict_mode": strict,
            "theme_filter": theme,
        },
        "scanned_count": len(snapshot),
        "matched_count": len(results),
        "stocks": results[:limit],
    }
