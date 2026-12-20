import math
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import requests
import yfinance as yf
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

BASE_DIR = Path(__file__).resolve().parent

app = FastAPI(title="TW Stock & TSMC Ecosystem API", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 選填：若有申請 FinMind 免費帳號，可在 Render 環境變數設定 FINMIND_TOKEN 提高額度
FINMIND_TOKEN = os.getenv("FINMIND_TOKEN", "")

# 簡易記憶體快取，減少對外部 API 的重複請求
_CACHE: Dict[str, Dict[str, Any]] = {}

# 常見台股中文名稱對照表（支援中文搜尋並讓診斷標題直接顯示中文名）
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

# 台股潛力股預設觀察池（涵蓋台積電生態系與主流 AI／半導體題材）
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


def get_cache(key: str, ttl_seconds: int) -> Optional[Any]:
    entry = _CACHE.get(key)
    if entry and (time.time() - entry["ts"] < ttl_seconds):
        return entry["data"]
    return None


def set_cache(key: str, data: Any) -> Any:
    _CACHE[key] = {"ts": time.time(), "data": data}
    return data


def safe_round(val: Any, digits: int = 2) -> Optional[float]:
    if val is None:
        return None
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return round(f, digits)
    except (TypeError, ValueError):
        return None


def normalize_symbol(raw_query: str) -> str:
    """支援輸入代號或常見中文股名，轉為純代號"""
    q = raw_query.strip().upper().replace(".TW", "").replace(".TWO", "")
    for code, name in TW_NAME_MAP.items():
        if q == name.upper() or (len(q) >= 2 and q in name.upper()):
            return code
    return q


def fetch_quote(ticker: str) -> Dict[str, Any]:
    """透過 yfinance 取得單一標的即時／最新收盤報價與漲跌幅"""
    try:
        t = yf.Ticker(ticker)
        hist = t.history(period="5d")
        if hist.empty:
            return {"ticker": ticker, "price": None, "change": None, "change_pct": None, "volume": 0}

        latest = hist.iloc[-1]
        prev = hist.iloc[-2] if len(hist) >= 2 else latest
        price = float(latest["Close"])
        prev_close = float(prev["Close"])
        change = price - prev_close
        change_pct = (change / prev_close * 100) if prev_close else 0.0

        return {
            "ticker": ticker,
            "price": safe_round(price),
            "change": safe_round(change),
            "change_pct": safe_round(change_pct),
            "volume": int(latest["Volume"]) if not pd.isna(latest["Volume"]) else 0,
        }
    except Exception as e:
        return {"ticker": ticker, "price": None, "change": None, "change_pct": None, "error": str(e)}


def resolve_tw_ticker(symbol: str) -> tuple[str, pd.DataFrame]:
    """自動判斷台股代碼是上市 (.TW) 還是上櫃 (.TWO)"""
    clean = normalize_symbol(symbol)
    for suffix in (".TW", ".TWO"):
        full_ticker = f"{clean}{suffix}"
        hist = yf.Ticker(full_ticker).history(period="18mo")
        if not hist.empty and len(hist) >= 5:
            return full_ticker, hist
    raise HTTPException(status_code=404, detail=f"找不到台股代號或名稱「{symbol}」的報價資料")


def fetch_taifex_txf() -> Dict[str, Any]:
    """抓取期交所台指期近月行情與外資期貨未平倉淨口數"""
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
        r_fut = requests.get(
            "https://openapi.taifex.com.tw/v1/DailyMarketReportFut", timeout=8
        )
        if r_fut.ok:
            rows = [
                row
                for row in r_fut.json()
                if row.get("Contract") == "TX" and row.get("TradingSession") == "一般"
            ]
            if rows:
                near = rows[0]
                result["close"] = safe_round(near.get("Last"))
                result["change"] = safe_round(near.get("Change"))
                pct_str = str(near.get("Change%", "")).replace("%", "")
                result["change_pct"] = safe_round(pct_str)
                result["date"] = near.get("Date")

        r_oi = requests.get(
            "https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate",
            timeout=8,
        )
        if r_oi.ok:
            for row in r_oi.json():
                if row.get("Contract") == "臺股期貨" and "外資" in str(row.get("Item", "")):
                    oi_val = row.get("OpenInterestNetLot") or row.get("NetOpenInterest")
                    if oi_val is not None:
                        result["foreign_net_oi"] = int(float(str(oi_val).replace(",", "")))
                    break
    except Exception:
        pass
    return result


def fetch_foreign_flow(code: str) -> Dict[str, Any]:
    """透過 FinMind Open API 取得近 30 個交易日外資與投信買賣超（單位：張）"""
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
        r = requests.get(
            "https://api.finmindtrade.com/api/v4/data", params=params, timeout=10
        )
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
# 首頁託管與健康檢查
# ==========================================
@app.get("/health")
def health_check():
    """供 Render 或 GitHub Actions 防休眠排程檢查服務狀態"""
    return {"status": "ok", "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}


@app.get("/", include_in_schema=False)
def serve_dashboard():
    """直接回傳同源看盤儀表板 index.html"""
    html_path = BASE_DIR / "index.html"
    if html_path.exists():
        return FileResponse(html_path)
    return {"message": "API 運作中，請前往 /docs 測試端點，或確認根目錄包含 index.html"}


# ==========================================
# API 端點 1：大盤與台指期即時總覽
# ==========================================
@app.get("/api/overview")
def get_market_overview(force_refresh: bool = Query(default=False)):
    if not force_refresh:
        cached = get_cache("overview", ttl_seconds=60)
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

    with ThreadPoolExecutor(max_workers=6) as ex:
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
        cached = get_cache("ecosystem", ttl_seconds=120)
        if cached:
            return cached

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
    with ThreadPoolExecutor(max_workers=8) as ex:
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

    def build_group(items: List[tuple[str, str, str]]):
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

    # 依據大客戶即時表現產出簡明連動分析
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
        full_ticker, hist = resolve_tw_ticker(code)
        close = hist["Close"]
        latest_price = float(close.iloc[-1])
        prev_close = float(close.iloc[-2]) if len(close) >= 2 else latest_price
        change = latest_price - prev_close
        change_pct = (change / prev_close * 100) if prev_close else 0.0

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

        info_name = TW_NAME_MAP.get(code)
        if not info_name:
            try:
                info = yf.Ticker(full_ticker).info
                info_name = info.get("shortName") or info.get("longName") or code
            except Exception:
                info_name = code

        raw_data = {
            "code": code,
            "ticker": full_ticker,
            "name": info_name,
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
        return safe_round((price - ma_val) / ma_val * 100)

    bias20 = calc_bias(ma20)
    bias60 = calc_bias(ma60)
    bias240 = calc_bias(ma240)

    # 短線參考（約投入預算 35%）
    short_support = min(x for x in [ma20, low_7d, price] if x is not None)
    short_entry_low = safe_round(short_support * 0.99)
    short_entry_high = safe_round(short_support * 1.015)
    short_stop_loss = safe_round(short_support * 0.94)
    short_amount = int(round(budget * 0.35, -2))
    short_est_shares = int(short_amount / price) if price else 0

    # 長線參考（約投入預算 65%，分 3 批）
    long_base = ma60 or ma20 or price
    long_low = min(x for x in [ma60, ma240, price * 0.92] if x is not None)
    long_amount_total = int(round(budget * 0.65, -2))
    long_per_tranche = int(round(long_amount_total / 3, -2))
    long_est_shares = int(long_amount_total / price) if price else 0

    # 風險評估引擎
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
# API 端點 4：台股潛力股自動篩選雷達
# ==========================================
def _extract_ticker_df(df_all: pd.DataFrame, ticker: str) -> pd.DataFrame:
    if df_all is None or df_all.empty:
        return pd.DataFrame()
    if isinstance(df_all.columns, pd.MultiIndex):
        if ticker in df_all.columns.get_level_values(0):
            return df_all[ticker].dropna(subset=["Close"])
        return pd.DataFrame()
    return df_all.dropna(subset=["Close"])


def _build_watchlist_snapshot(
    watchlist: List[Dict[str, str]],
    cache_key: str,
    force_refresh: bool = False,
) -> List[Dict[str, Any]]:
    if not force_refresh:
        cached = get_cache(cache_key, ttl_seconds=600)
        if cached is not None:
            return cached

    tickers = [item["ticker"] for item in watchlist]
    df_all = yf.download(
        tickers=tickers,
        period="5mo",
        group_by="ticker",
        auto_adjust=False,
        progress=False,
        threads=True,
    )

    tech_items: List[Dict[str, Any]] = []
    for item in watchlist:
        hist = _extract_ticker_df(df_all, item["ticker"])
        if hist.empty or len(hist) < 25:
            continue

        close = hist["Close"]
        volume = hist["Volume"]

        price = float(close.iloc[-1])
        prev_close = float(close.iloc[-2])
        change = price - prev_close
        change_pct = (change / prev_close * 100) if prev_close else 0.0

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
        bias20 = ((price - ma20) / ma20 * 100) if ma20 else 0.0

        tech_items.append(
            {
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
            }
        )

    flow_map: Dict[str, Dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=5) as executor:
        future_to_code = {
            executor.submit(fetch_foreign_flow, item["code"]): item["code"]
            for item in tech_items
        }
        for future in as_completed(future_to_code):
            code = future_to_code[future]
            try:
                flow_map[code] = future.result()
            except Exception:
                flow_map[code] = {
                    "foreign_5d_lots": 0,
                    "foreign_20d_lots": 0,
                    "trust_5d_lots": 0,
                    "consecutive_days": 0,
                    "trend_label": "暫無籌碼資料",
                }

    snapshot = [
        {**item, "foreign_flow": flow_map.get(item["code"], {})} for item in tech_items
    ]
    return set_cache(cache_key, snapshot)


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
