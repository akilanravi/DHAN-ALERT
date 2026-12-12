import os
import io
import json
import time
import threading
import pytz
import requests
import numpy as np
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path

# ==========================================
# 1. CONFIGURATION & SECRETS
# ==========================================
DHAN_CLIENT_ID     = os.environ.get("DHAN_CLIENT_ID", "")
DHAN_ACCESS_TOKEN  = os.environ.get("DHAN_ACCESS_TOKEN", "")
TG_BOT_TOKEN       = os.environ.get("TG_BOT_TOKEN", "")
TG_CHAT_ID         = os.environ.get("TG_CHAT_ID", "")
SEND_TEST          = os.environ.get("SEND_TEST", "false").lower() == "true"

STATE_FILE         = Path("alert_state.json")
UNIVERSE_FILE      = Path("fno_universe.csv")
SCRIP_MASTER_URL   = "https://images.dhan.co/api-data/api-scrip-master.csv"
IST                = pytz.timezone("Asia/Kolkata")

# Rate Limiting & Concurrency (DhanHQ Data API limit is 5 req/sec)
MAX_WORKERS        = 4
MIN_REQ_INTERVAL   = 0.23   # ~4.35 requests/sec across all threads (safe buffer under 5 req/sec)

# ==========================================
# 2. STRATEGY PARAMETERS (MATCHES TREND-DAY FILTERED V2 PINE SCRIPT)
# ==========================================
ENTRY_MODE         = "Both (Retest OR SMC OB)"  # Options: "Both (Retest OR SMC OB)", "Supertrend 50% Retest Only", "SMC Confluence Boost (Retest + SMC Bias)", "SMC Order Block Only"
MAX_TRADES_PER_DAY = 2
LAST_ENTRY_HOUR    = 14
LAST_ENTRY_MIN     = 15
NO_ENTRY_MINS      = 0      # Minutes after 09:15 IST to skip (0 = off)
USE_MID_BLOCK      = False  # Block 11:45 - 13:15 IST midday lull

# Anti-Chop & Sideways Market Shield
USE_CHOP_IDX       = True
CHOP_LEN           = 14
CHOP_MAX           = 50.0

USE_ST_COOL        = True
ST_MIN_BARS        = 6

USE_HTF            = True   # Require 15-min confirmed Supertrend + 20 EMA alignment

USE_CPR_WIDTH      = True
MAX_CPR_PCT        = 0.35
MIN_VWAP_DIST      = 0.12

USE_VWAP_X         = False
VWAP_WIN           = 24
VWAP_MAX_X         = 2

USE_ORB            = False
OR_MINS            = 15

# Supertrend & 50% Candle Retest Setup
ST_PERIOD          = 10
ST_FACTOR          = 2.0
C1_MIN_ATR         = 0.8
C1_BODY_RATIO      = 0.55
RETEST_BASE        = "Full Range"  # "Full Range" or "Body Only"
REQ_TOUCH          = False
TOUCH_TOL          = 0.15

# Supertrend Flip 50% Setup (FLIP50)
USE_FLIP_50        = True
FLIP_BASE          = "Full Range"
FLIP_MIN_BARS      = 1
FLIP_MAX_BARS      = 6
FLIP_TOUCH_TOL     = 0.15
FLIP_USE_CHOP      = False

# Strength & Momentum Filters
USE_ADX            = True
ADX_LEN            = 14
ADX_MIN            = 22.0
ADX_RISING         = True
ADX_RISE_BARS      = 1      # Compare ADX[1] vs ADX[1 + ADX_RISE_BARS]

USE_EMA            = False  # Off by default in v2 (redundant with ST/VWAP/HTF)
EMA_LEN            = 20

USE_VOL            = True
VOL_MULT           = 1.1

USE_CPR            = True

# SMC Suite (Swing Pivots, BOS/CHoCH, Order Blocks)
SWING_LEN          = 5
BOX_EXTEND         = 35
PD_LOOKBACK        = 100
SMC_USE_PD         = False  # Off by default in v2 so trend days aren't blocked

# Auto-Target & Dynamic Post-Target Trailing
AUTO_TARGET        = True
MANUAL_TGT_PCT     = 0.70
SL_TYPE            = "Candle Extreme"  # "Candle Extreme" or "Supertrend"
ATR_SL_MULT        = 0.5
USE_MIN_RR         = False
MIN_RR             = 1.2

DYN_EXIT_MODE      = "ATR Trailing Stop"  # "ATR Trailing Stop", "ADX Exhaustion", "Supertrend Flip", "None"
ATR_TRAIL_MUL      = 1.2
TRAIL_ACT_PCT      = 0.30
BE_LOCK            = False
BE_LOCK_PCT        = 0.05

TRAIL_AFTER_TGT    = True
POST_TGT_LOCK_FRAC = 0.50   # Lock 50% of target profit once target is hit
POST_TGT_MUL       = 1.0    # Trail 1.0x ATR below highest high / above lowest low after target hit
EOD_HOUR, EOD_MIN  = 15, 15

# Symbol Volatility Tiers (Matches Pine Script v2 Auto-Target Mapper)
TIER_1_SYMS = {
    "NIFTY", "BANKNIFTY", "FINNIFTY", "NIFTY1!", "BANKNIFTY1!",
    "HDFCBANK", "ICICIBANK", "KOTAKBANK", "INFY", "HCLTECH",
    "WIPRO", "ITC", "HINDUNILVR", "BHARTIARTL", "LT",
    "ASIANPAINT", "NTPC", "POWERGRID", "IOC", "NESTLEIND",
    "BRITANNIA", "CIPLA", "DRREDDY", "GRASIM", "MARICO",
    "COLPAL", "DABUR", "SBILIFE", "ICICIGI", "TATACONSUM",
    "TORNTPHARM", "ULTRACEMCO", "PETRONET"
}

TIER_2_SYMS = {
    "RELIANCE", "TCS", "SBIN", "M&M", "M_M", "MARUTI",
    "BAJAJ-AUTO", "BAJAJ_AUTO", "BAJAJFINSV", "TITAN", "TECHM", "JSWSTEEL",
    "TATAPOWER", "BEL", "GAIL", "ONGC", "BPCL",
    "LUPIN", "DIVISLAB", "INDUSINDBK", "HEROMOTOCO", "TVSMOTOR",
    "UPL", "ZYDUSLIFE", "SUNPHARMA", "ABB", "ALKEM",
    "ASHOKLEY", "CUMMINSIND", "DMART", "HAVELLS", "HDFCAMC",
    "HDFCLIFE", "HINDZINC", "ICICILIFE", "INDHOTEL", "IRFC",
    "LICI", "LTM", "MUTHOOTFIN", "NHPC", "OFSS",
    "PAGEIND", "PIDILITIND", "SHREECEM", "SOLARINDS", "360ONE"
}

TIER_4_SYMS = {
    "ANGELONE", "MCX", "BSE", "MAZDOCK", "COCHINSHIP",
    "BDL", "RVNL", "KPITTECH", "TATAELXSI", "KAYNES",
    "POLICYBZR", "PAYTM", "JSWENERGY", "RBLBANK", "IDFCFIRSTB",
    "APLAPOLLO", "BANKINDIA", "BHARATFORG", "CGPOWER", "DATAPATTNS",
    "DELHIVERY", "FORTIS", "GLENMARK", "GMRAIRPORT", "HINDPETRO",
    "IDEA", "INDIANB", "INOXWIND", "KEI", "KFINTECH",
    "LODHA", "MAHABANK", "MAXHEALTH", "MPHASIS", "NBCC",
    "PIIND", "PNBHOUSING", "SUZLON", "TIINDIA", "YESBANK"
}


def get_symbol_target_and_strike(symbol: str) -> tuple:
    tkr = symbol.upper().strip()
    if not AUTO_TARGET:
        tgt = MANUAL_TGT_PCT
    elif tkr in TIER_1_SYMS:
        tgt = 0.45
    elif tkr in TIER_2_SYMS:
        tgt = 0.55
    elif tkr in TIER_4_SYMS:
        tgt = 0.85
    else:
        tgt = 0.70
    strike = "ATM (0.50Δ)" if tgt <= 0.55 else "ITM (0.70Δ) / ATM"
    return tgt, strike


# ==========================================
# 3. GLOBAL THREAD-SAFE RATE LIMITER
# ==========================================
_rate_lock = threading.Lock()
_last_call_ts = 0.0


def dhan_post(url: str, payload: dict, retries: int = 2) -> dict:
    global _last_call_ts
    headers = {
        "access-token": DHAN_ACCESS_TOKEN,
        "client-id": DHAN_CLIENT_ID,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    for attempt in range(retries + 1):
        with _rate_lock:
            now = time.monotonic()
            wait = MIN_REQ_INTERVAL - (now - _last_call_ts)
            if wait > 0:
                time.sleep(wait)
            _last_call_ts = time.monotonic()

        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=15)
            if resp.status_code == 429:
                time.sleep(1.2 * (attempt + 1))
                continue
            data = resp.json()
            if isinstance(data, dict) and data.get("errorCode") == "RL001":
                time.sleep(1.2 * (attempt + 1))
                continue
            return data if isinstance(data, dict) else {}
        except Exception:
            if attempt == retries:
                return {}
            time.sleep(0.5)
    return {}


# ==========================================
# 4. AUTO-DISCOVER ALL F&O STOCKS + 3 INDICES
# ==========================================
def resolve_index_ids(df_master: pd.DataFrame) -> list:
    idx_df = df_master[
        (df_master["SEM_EXM_EXCH_ID"] == "NSE") &
        (df_master["SEM_SEGMENT"].isin(["I", "IDX_I"]))
    ].copy()

    targets = [
        ("NIFTY", ["NIFTY", "NIFTY 50"], "13"),
        ("BANKNIFTY", ["BANKNIFTY", "NIFTY BANK"], "25"),
        ("FINNIFTY", ["FINNIFTY", "NIFTY FIN SERVICE"], "27"),
    ]
    rows = []
    for label, aliases, fallback_id in targets:
        sec_id = fallback_id
        if not idx_df.empty:
            sym_col = idx_df["SEM_TRADING_SYMBOL"].astype(str).str.upper().str.strip()
            name_col = idx_df["SM_SYMBOL_NAME"].astype(str).str.upper().str.strip() if "SM_SYMBOL_NAME" in idx_df.columns else sym_col
            match = idx_df[sym_col.isin(aliases) | name_col.isin(aliases)]
            if not match.empty:
                sec_id = str(match.iloc[0]["SEM_SMST_SECURITY_ID"]).strip()
        rows.append({
            "symbol": label,
            "security_id": sec_id,
            "exchange_segment": "IDX_I",
            "instrument": "INDEX",
        })
    return rows


def build_or_load_fno_universe(today_str: str) -> pd.DataFrame:
    if UNIVERSE_FILE.exists():
        try:
            cached = pd.read_csv(UNIVERSE_FILE)
            if not cached.empty and "updated_date" in cached.columns and cached["updated_date"].iloc[0] == today_str:
                return cached
        except Exception:
            pass

    print("[UNIVERSE] Downloading DhanHQ scrip master to build active NSE F&O stock list...")
    resp = requests.get(SCRIP_MASTER_URL, timeout=30)
    resp.raise_for_status()

    usecols = [
        "SEM_EXM_EXCH_ID",
        "SEM_SEGMENT",
        "SEM_SMST_SECURITY_ID",
        "SEM_INSTRUMENT_NAME",
        "SEM_TRADING_SYMBOL",
        "SEM_SERIES",
        "SM_SYMBOL_NAME",
    ]
    df_m = pd.read_csv(io.StringIO(resp.text), usecols=lambda c: c in usecols, low_memory=False)

    fno_deriv = df_m[
        (df_m["SEM_EXM_EXCH_ID"] == "NSE") &
        (df_m["SEM_SEGMENT"] == "D") &
        (df_m["SEM_INSTRUMENT_NAME"] == "OPTSTK")
    ]
    fno_underlyings = set(
        fno_deriv["SEM_TRADING_SYMBOL"]
        .dropna()
        .astype(str)
        .str.split("-")
        .str[0]
        .str.strip()
        .str.upper()
    )

    nse_eq = df_m[
        (df_m["SEM_EXM_EXCH_ID"] == "NSE") &
        (df_m["SEM_SEGMENT"] == "E") &
        (df_m["SEM_SERIES"].astype(str).str.upper() == "EQ")
    ].copy()
    nse_eq["clean_sym"] = nse_eq["SEM_TRADING_SYMBOL"].astype(str).str.strip().str.upper()
    matched_eq = nse_eq[nse_eq["clean_sym"].isin(fno_underlyings)].drop_duplicates(subset=["clean_sym"])

    universe_rows = resolve_index_ids(df_m)
    for _, r in matched_eq.sort_values("clean_sym").iterrows():
        universe_rows.append({
            "symbol": r["clean_sym"],
            "security_id": str(r["SEM_SMST_SECURITY_ID"]).strip(),
            "exchange_segment": "NSE_EQ",
            "instrument": "EQUITY",
        })

    universe_df = pd.DataFrame(universe_rows)
    universe_df["updated_date"] = today_str
    universe_df.to_csv(UNIVERSE_FILE, index=False)
    print(f"[UNIVERSE] Built {len(universe_df)} instruments (3 indices + {len(universe_df) - 3} F&O stocks).")
    return universe_df


# ==========================================
# 5. STATE MANAGEMENT (ANTI-DUPLICATE, 2/DAY CAP, CPR & ACTIVE TRADES)
# ==========================================
def load_state(today_str: str) -> dict:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text())
            if data.get("date") == today_str:
                data.setdefault("cpr_cache", {})
                data.setdefault("counts", {})
                data.setdefault("sent_keys", [])
                data.setdefault("active_trades", {})
                return data
        except Exception:
            pass
    return {"date": today_str, "counts": {}, "sent_keys": [], "cpr_cache": {}, "active_trades": {}}


def save_state(state: dict):
    STATE_FILE.write_text(json.dumps(state, indent=2))


# ==========================================
# 6. TELEGRAM ALERT SENDER
# ==========================================
def send_telegram(message: str) -> bool:
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("[WARN] Telegram credentials missing. Message:\n", message)
        return False
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TG_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    resp = requests.post(url, json=payload, timeout=15)
    if not resp.ok:
        print(f"[ERROR] Telegram API failed: {resp.status_code} {resp.text}")
        return False
    return True


# ==========================================
# 7. DHANHQ V2 DATA FETCHERS
# ==========================================
def fetch_prev_day_cpr(sec_id: str, seg: str, instr: str, today_dt: datetime) -> tuple:
    from_date = (today_dt - timedelta(days=10)).strftime("%Y-%m-%d")
    to_date   = today_dt.strftime("%Y-%m-%d")
    payload = {
        "securityId": str(sec_id),
        "exchangeSegment": seg,
        "instrument": instr,
        "expiryCode": 0,
        "fromDate": from_date,
        "toDate": to_date,
    }
    data = dhan_post("https://api.dhan.co/v2/charts/historical", payload)
    if "timestamp" not in data or len(data["timestamp"]) == 0:
        return np.nan, np.nan

    df_d = pd.DataFrame({
        "ts": pd.to_datetime(data["timestamp"], unit="s", utc=True).tz_convert(IST),
        "high": data["high"],
        "low": data["low"],
        "close": data["close"],
    })
    df_d["date_str"] = df_d["ts"].dt.strftime("%Y-%m-%d")
    today_str = today_dt.strftime("%Y-%m-%d")
    prev_days = df_d[df_d["date_str"] < today_str]
    if prev_days.empty:
        return np.nan, np.nan

    last = prev_days.iloc[-1]
    pivot = (float(last["high"]) + float(last["low"]) + float(last["close"])) / 3.0
    bc    = (float(last["high"]) + float(last["low"])) / 2.0
    tc    = (pivot - bc) + pivot
    return float(max(tc, bc)), float(min(tc, bc))


def fetch_intraday_5m(sec_id: str, seg: str, instr: str, today_dt: datetime) -> pd.DataFrame:
    from_date = (today_dt - timedelta(days=7)).strftime("%Y-%m-%d 09:15:00")
    to_date   = today_dt.strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "securityId": str(sec_id),
        "exchangeSegment": seg,
        "instrument": instr,
        "interval": "5",
        "fromDate": from_date,
        "toDate": to_date,
    }
    data = dhan_post("https://api.dhan.co/v2/charts/intraday", payload)
    if "timestamp" not in data or len(data["timestamp"]) < 30:
        return pd.DataFrame()

    df = pd.DataFrame({
        "datetime": pd.to_datetime(data["timestamp"], unit="s", utc=True).tz_convert(IST),
        "open": data["open"],
        "high": data["high"],
        "low": data["low"],
        "close": data["close"],
        "volume": data.get("volume", [0] * len(data["timestamp"])),
    })
    return df.sort_values("datetime").reset_index(drop=True)


# ==========================================
# 8. INDICATOR ENGINE (MATCHES PINE V2 EXACTLY)
# ==========================================
def wilder_rma(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(alpha=1.0 / length, min_periods=length, adjust=False).mean()


def calc_supertrend(high: pd.Series, low: pd.Series, close: pd.Series, period: int, factor: float):
    prev_close = close.shift(1)
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    atr = wilder_rma(tr, period)
    hl2 = (high + low) / 2.0
    upper_band = (hl2 + factor * atr).to_numpy().copy()
    lower_band = (hl2 - factor * atr).to_numpy().copy()
    close_arr  = close.to_numpy()
    atr_arr    = atr.to_numpy()

    n = len(close)
    st_val = np.full(n, np.nan)
    st_dir = np.ones(n, dtype=int)

    for i in range(1, n):
        if np.isnan(atr_arr[i]):
            continue
        if np.isnan(atr_arr[i - 1]):
            st_dir[i] = -1
            st_val[i] = lower_band[i]
            continue

        if not (lower_band[i] > lower_band[i - 1] or close_arr[i - 1] < lower_band[i - 1]):
            lower_band[i] = lower_band[i - 1]
        if not (upper_band[i] < upper_band[i - 1] or close_arr[i - 1] > upper_band[i - 1]):
            upper_band[i] = upper_band[i - 1]

        if st_dir[i - 1] == -1:
            if close_arr[i] < lower_band[i]:
                st_dir[i], st_val[i] = 1, upper_band[i]
            else:
                st_dir[i], st_val[i] = -1, lower_band[i]
        else:
            if close_arr[i] > upper_band[i]:
                st_dir[i], st_val[i] = -1, lower_band[i]
            else:
                st_dir[i], st_val[i] = 1, upper_band[i]

    return st_val, st_dir


def calc_adx(high: pd.Series, low: pd.Series, close: pd.Series, length: int):
    prev_high, prev_low, prev_close = high.shift(1), low.shift(1), close.shift(1)
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    up_move, down_move = high - prev_high, prev_low - low

    plus_dm  = pd.Series(np.where((up_move > down_move) & (up_move > 0), up_move, 0.0), index=high.index)
    minus_dm = pd.Series(np.where((down_move > up_move) & (down_move > 0), down_move, 0.0), index=high.index)

    tr_rma   = wilder_rma(tr, length)
    di_plus  = 100.0 * wilder_rma(plus_dm, length) / tr_rma.replace(0, np.nan)
    di_minus = 100.0 * wilder_rma(minus_dm, length) / tr_rma.replace(0, np.nan)
    dx       = 100.0 * (di_plus - di_minus).abs() / (di_plus + di_minus).replace(0, np.nan)
    adx      = wilder_rma(dx, length)
    return di_plus, di_minus, adx


def compute_5m_and_15m_indicators(df: pd.DataFrame, cpr_top: float, cpr_bot: float) -> pd.DataFrame:
    df = df.copy()
    df["date"] = df["datetime"].dt.date

    # 5-min Base Indicators
    prev_close = df["close"].shift(1)
    tr1 = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    df["atr1"] = tr1  # ta.atr(1) equals True Range
    df["atr"]  = wilder_rma(tr1, 14)
    df["ema"]  = df["close"].ewm(span=EMA_LEN, adjust=False).mean()
    df["di_plus"], df["di_minus"], df["adx"] = calc_adx(df["high"], df["low"], df["close"], ADX_LEN)
    df["st_val"], df["st_dir"] = calc_supertrend(df["high"], df["low"], df["close"], ST_PERIOD, ST_FACTOR)

    has_vol = df["volume"].sum() > 0
    df["has_vol"] = has_vol
    if has_vol:
        df["vol_sma"] = df["volume"].rolling(20).mean()
        hlc3 = (df["high"] + df["low"] + df["close"]) / 3.0
        df["vwap"] = (hlc3 * df["volume"]).groupby(df["date"]).cumsum() / df["volume"].groupby(df["date"]).cumsum().replace(0, np.nan)
    else:
        df["vol_sma"] = np.nan
        hlc3 = (df["high"] + df["low"] + df["close"]) / 3.0
        df["vwap"] = hlc3.groupby(df["date"]).expanding().mean().reset_index(level=0, drop=True)

    # Choppiness Index (CHOP)
    atr_sum_chop = df["atr1"].rolling(CHOP_LEN).sum()
    hl_span_chop = (df["high"].rolling(CHOP_LEN).max() - df["low"].rolling(CHOP_LEN).min()).clip(lower=0.0001)
    df["chop"] = 100.0 * np.log10(atr_sum_chop / hl_span_chop) / np.log10(CHOP_LEN)

    # Bars since last Supertrend flip
    st_flip = df["st_dir"].diff().fillna(0) != 0
    flip_grp = st_flip.cumsum()
    df["bars_since_flip"] = df.groupby(flip_grp).cumcount()

    # VWAP Cross Counter
    above_vwap = df["close"] > df["vwap"]
    vwap_cross = (above_vwap != above_vwap.shift(1)) & df["vwap"].notna() & df["vwap"].shift(1).notna()
    df["vwap_cross_cnt"] = vwap_cross.astype(int).rolling(VWAP_WIN).sum()

    # 15-Minute Higher Timeframe Confirmed Alignment (Non-repainting)
    df_15 = (
        df.set_index("datetime")
        .resample("15min", origin="start_day", offset="15min")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        .dropna()
    )
    if len(df_15) >= 20:
        _, htf_st_dir = calc_supertrend(df_15["high"], df_15["low"], df_15["close"], ST_PERIOD, ST_FACTOR)
        df_15["htf_st_dir"] = htf_st_dir
        df_15["htf_ema"]    = df_15["close"].ewm(span=EMA_LEN, adjust=False).mean()
        # Shift by 1 so we only read the last COMPLETED 15m bar
        df_15["conf_st_dir"] = df_15["htf_st_dir"].shift(1)
        df_15["conf_ema"]    = df_15["htf_ema"].shift(1)
        df_15["conf_close"]  = df_15["close"].shift(1)
        df_15 = df_15[["conf_st_dir", "conf_ema", "conf_close"]].reset_index()
        df = pd.merge_asof(df, df_15, on="datetime", direction="backward")
    else:
        df["conf_st_dir"] = np.nan
        df["conf_ema"]    = np.nan
        df["conf_close"]  = np.nan

    # Anti-Chop Flags per bar
    chop_pass      = (not USE_CHOP_IDX) | (df["chop"] < CHOP_MAX)
    st_cool_pass   = (not USE_ST_COOL) | (df["bars_since_flip"] >= ST_MIN_BARS)
    cpr_width_pct  = ((cpr_top - cpr_bot) / df["close"]) * 100.0
    cpr_width_pass = (not USE_CPR_WIDTH) | (cpr_width_pct <= MAX_CPR_PCT)
    vwap_dist_pct  = ((df["close"] - df["vwap"]).abs() / df["close"]) * 100.0
    vwap_dist_pass = vwap_dist_pct >= MIN_VWAP_DIST
    vwap_x_pass    = (not USE_VWAP_X) | (df["vwap_cross_cnt"] <= VWAP_MAX_X)

    df["is_choppy_no_cool"] = ~(chop_pass & cpr_width_pass & vwap_dist_pass & vwap_x_pass)
    df["is_choppy_market"]  = df["is_choppy_no_cool"] | (~st_cool_pass)
    df["is_choppy_flip"]    = ~(cpr_width_pass & vwap_dist_pass & vwap_x_pass & ((not FLIP_USE_CHOP) | chop_pass))

    return df


# ==========================================
# 9. SMC + RETEST + FLIP50 SIGNAL EVALUATOR
# ==========================================
def detect_smc_state(df: pd.DataFrame) -> dict:
    """Replays confirmed swing pivots, BOS/CHoCH, and active invalidated/unmitigated Order Blocks."""
    n = len(df)
    highs  = df["high"].to_numpy()
    lows   = df["low"].to_numpy()
    opens  = df["open"].to_numpy()
    closes = df["close"].to_numpy()

    last_sh, last_sh_idx, sh_broken = np.nan, -1, False
    last_sl, last_sl_idx, sl_broken = np.nan, -1, False

    smc_trend = 0
    bull_ob_top, bull_ob_bot, bull_ob_exp, bull_ob_used = np.nan, np.nan, -1, True
    bear_ob_top, bear_ob_bot, bear_ob_exp, bear_ob_used = np.nan, np.nan, -1, True

    for i in range(SWING_LEN * 2, n):
        piv_idx = i - SWING_LEN
        win_h = highs[piv_idx - SWING_LEN : piv_idx + SWING_LEN + 1]
        win_l = lows[piv_idx - SWING_LEN : piv_idx + SWING_LEN + 1]
        if len(win_h) == 2 * SWING_LEN + 1:
            if highs[piv_idx] == np.max(win_h):
                last_sh, last_sh_idx, sh_broken = highs[piv_idx], piv_idx, False
            if lows[piv_idx] == np.min(win_l):
                last_sl, last_sl_idx, sl_broken = lows[piv_idx], piv_idx, False

        # Order block far-side invalidation
        if not bull_ob_used and not np.isnan(bull_ob_bot) and closes[i] < bull_ob_bot:
            bull_ob_used = True
        if not bear_ob_used and not np.isnan(bear_ob_top) and closes[i] > bear_ob_top:
            bear_ob_used = True

        # Bullish BOS / CHoCH
        if not np.isnan(last_sh) and not sh_broken and closes[i] > last_sh and closes[i - 1] <= last_sh:
            sh_broken = True
            smc_trend = 1
            for k in range(1, 11):
                if i - k >= 0 and closes[i - k] < opens[i - k]:
                    bull_ob_top  = highs[i - k]
                    bull_ob_bot  = lows[i - k]
                    bull_ob_exp  = i + BOX_EXTEND
                    bull_ob_used = False
                    break

        # Bearish BOS / CHoCH
        if not np.isnan(last_sl) and not sl_broken and closes[i] < last_sl and closes[i - 1] >= last_sl:
            sl_broken = True
            smc_trend = -1
            for k in range(1, 11):
                if i - k >= 0 and closes[i - k] > opens[i - k]:
                    bear_ob_top  = highs[i - k]
                    bear_ob_bot  = lows[i - k]
                    bear_ob_exp  = i + BOX_EXTEND
                    bear_ob_used = False
                    break

    last_idx = n - 1
    pd_slice = df.iloc[max(0, n - PD_LOOKBACK):]
    pd_eq = (float(pd_slice["high"].max()) + float(pd_slice["low"].min())) / 2.0

    return {
        "smc_trend": smc_trend,
        "valid_bull_ob": (not bull_ob_used) and (not np.isnan(bull_ob_top)) and (last_idx <= bull_ob_exp),
        "bull_ob_top": bull_ob_top,
        "bull_ob_bot": bull_ob_bot,
        "valid_bear_ob": (not bear_ob_used) and (not np.isnan(bear_ob_top)) and (last_idx <= bear_ob_exp),
        "bear_ob_top": bear_ob_top,
        "bear_ob_bot": bear_ob_bot,
        "pd_eq": pd_eq,
    }


def evaluate_signal(symbol: str, df: pd.DataFrame, cpr_top: float, cpr_bot: float, now_ist: datetime):
    # Drop currently forming incomplete 5-min bar so we evaluate ONLY closed bars
    current_slot_start = now_ist.replace(minute=(now_ist.minute // 5) * 5, second=0, microsecond=0)
    df = df[df["datetime"] < current_slot_start].reset_index(drop=True)
    if len(df) < 35 or np.isnan(cpr_top):
        return None

    df = compute_5m_and_15m_indicators(df, cpr_top, cpr_bot)
    today_date = now_ist.date()

    # Session & Time Window Guards
    c1 = df.iloc[-2]  # bar[2] relative to live bar
    c2 = df.iloc[-1]  # bar[1] relative to live bar (just closed)
    if c1["date"] != today_date or c2["date"] != today_date:
        return None
    if np.isnan(c2["atr"]) or np.isnan(c2["st_val"]):
        return None

    mins_from_open = now_ist.hour * 60 + now_ist.minute - (9 * 60 + 15)
    if mins_from_open < NO_ENTRY_MINS:
        return None
    if USE_MID_BLOCK and (11 * 60 + 45 <= now_ist.hour * 60 + now_ist.minute <= 13 * 60 + 15):
        return None

    # Opening Range Day Filter (if enabled)
    or_pass_ce, or_pass_pe = True, True
    if USE_ORB:
        today_bars = df[df["date"] == today_date]
        or_cutoff = now_ist.replace(hour=9, minute=15, second=0, microsecond=0) + timedelta(minutes=OR_MINS)
        or_bars = today_bars[today_bars["datetime"] < or_cutoff]
        post_or = today_bars[(today_bars["datetime"] >= or_cutoff) & (today_bars["datetime"] < c2["datetime"])]
        if or_bars.empty or post_or.empty:
            return None
        or_h, or_l = float(or_bars["high"].max()), float(or_bars["low"].min())
        broke_up = bool((post_or["close"] > or_h).any())
        broke_dn = bool((post_or["close"] < or_l).any())
        or_pass_ce = broke_up and (not broke_dn)
        or_pass_pe = broke_dn and (not broke_up)

    # Higher Timeframe (15m) Alignment
    htf_bull_pass = (not USE_HTF) or ((c2["conf_st_dir"] == -1) and (c2["conf_close"] > c2["conf_ema"]))
    htf_bear_pass = (not USE_HTF) or ((c2["conf_st_dir"] == 1) and (c2["conf_close"] < c2["conf_ema"]))

    # Common Filters at c2
    has_vol  = bool(c2["has_vol"])
    vol_pass = (not USE_VOL) or (not has_vol) or (c1["volume"] >= c1["vol_sma"] * VOL_MULT)

    adx_ref_idx = max(0, len(df) - 1 - ADX_RISE_BARS)
    adx_prev_val = float(df.iloc[adx_ref_idx]["adx"])
    adx_base = (c2["adx"] >= ADX_MIN) and ((not ADX_RISING) or (c2["adx"] > adx_prev_val))
    adx_ce   = (not USE_ADX) or (adx_base and (c2["di_plus"] > c2["di_minus"]))
    adx_pe   = (not USE_ADX) or (adx_base and (c2["di_minus"] > c2["di_plus"]))

    ema_ce   = (not USE_EMA) or ((c2["close"] > c2["ema"]) and (c2["ema"] > c1["ema"]))
    ema_pe   = (not USE_EMA) or ((c2["close"] < c2["ema"]) and (c2["ema"] < c1["ema"]))

    cpr_ce   = (not USE_CPR) or (c2["close"] > cpr_top)
    cpr_pe   = (not USE_CPR) or (c2["close"] < cpr_bot)

    vwap_ce  = c2["close"] > c2["vwap"]
    vwap_pe  = c2["close"] < c2["vwap"]

    # 1. RETEST Setup
    c1_range = c1["high"] - c1["low"]
    c1_body  = abs(c1["close"] - c1["open"])
    c1_mid   = ((c1["high"] + c1["low"]) / 2.0) if RETEST_BASE == "Full Range" else ((c1["open"] + c1["close"]) / 2.0)

    c1_imp_ce = (c1["close"] > c1["open"]) and (c1["close"] > c1["st_val"]) and (c1_body >= c1["atr"] * C1_MIN_ATR) and (c1_body >= c1_range * C1_BODY_RATIO) and vol_pass
    c1_imp_pe = (c1["close"] < c1["open"]) and (c1["close"] < c1["st_val"]) and (c1_body >= c1["atr"] * C1_MIN_ATR) and (c1_body >= c1_range * C1_BODY_RATIO) and vol_pass

    c2_touch_ce = (not REQ_TOUCH) or (c2["low"] <= c1_mid + c2["atr"] * TOUCH_TOL)
    c2_touch_pe = (not REQ_TOUCH) or (c2["high"] >= c1_mid - c2["atr"] * TOUCH_TOL)

    c2_holds_ce = (c2["close"] >= c1_mid) and (c2["low"] >= c1["low"]) and c2_touch_ce
    c2_holds_pe = (c2["close"] <= c1_mid) and (c2["high"] <= c1["high"]) and c2_touch_pe

    retest_ce = c1_imp_ce and c2_holds_ce and (c2["st_dir"] == -1) and cpr_ce and vwap_ce and adx_ce and ema_ce
    retest_pe = c1_imp_pe and c2_holds_pe and (c2["st_dir"] == 1) and cpr_pe and vwap_pe and adx_pe and ema_pe

    # 2. SMC OB Setup (evaluated on c2 close)
    smc = detect_smc_state(df)
    pd_pass_ce = (not SMC_USE_PD) or (c2["close"] <= smc["pd_eq"])
    pd_pass_pe = (not SMC_USE_PD) or (c2["close"] >= smc["pd_eq"])

    smc_ob_ce = smc["valid_bull_ob"] and (c2["low"] <= smc["bull_ob_top"]) and (c2["close"] > smc["bull_ob_bot"]) and                 (c2["close"] > c2["open"]) and pd_pass_ce and (c2["st_dir"] == -1) and vwap_ce and adx_ce and cpr_ce
    smc_ob_pe = smc["valid_bear_ob"] and (c2["high"] >= smc["bear_ob_bot"]) and (c2["close"] < smc["bear_ob_top"]) and                 (c2["close"] < c2["open"]) and pd_pass_pe and (c2["st_dir"] == 1) and vwap_pe and adx_pe and cpr_pe

    # 3. FLIP50 Setup (Supertrend flip 50% retest within 1..6 bars)
    flip_ce, flip_pe = False, False
    if USE_FLIP_50:
        today_bars = df[df["date"] == today_date].reset_index(drop=True)
        if len(today_bars) >= 3:
            c2_pos = len(today_bars) - 1
            for age in range(FLIP_MIN_BARS, min(FLIP_MAX_BARS + 1, c2_pos + 1)):
                f_idx = c2_pos - age
                f_bar = today_bars.iloc[f_idx]
                prev_dir = today_bars.iloc[f_idx - 1]["st_dir"] if f_idx > 0 else f_bar["st_dir"]
                # Bullish Flip
                if f_bar["st_dir"] == -1 and prev_dir == 1:
                    f_mid = ((f_bar["high"] + f_bar["low"]) / 2.0) if FLIP_BASE == "Full Range" else ((f_bar["open"] + f_bar["close"]) / 2.0)
                    between = today_bars.iloc[f_idx + 1 : c2_pos]
                    if between.empty or (between["close"] >= f_mid).all():
                        adx_dir_ce = (not USE_ADX) or (c2["di_plus"] > c2["di_minus"])
                        if (c2["st_dir"] == -1) and (c2["low"] <= f_mid + c2["atr"] * FLIP_TOUCH_TOL) and (c2["close"] > f_mid) and                            (c2["close"] > c2["open"]) and cpr_ce and vwap_ce and adx_dir_ce and ema_ce:
                            flip_ce = True
                            break
                # Bearish Flip
                if f_bar["st_dir"] == 1 and prev_dir == -1:
                    f_mid = ((f_bar["high"] + f_bar["low"]) / 2.0) if FLIP_BASE == "Full Range" else ((f_bar["open"] + f_bar["close"]) / 2.0)
                    between = today_bars.iloc[f_idx + 1 : c2_pos]
                    if between.empty or (between["close"] <= f_mid).all():
                        adx_dir_pe = (not USE_ADX) or (c2["di_minus"] > c2["di_plus"])
                        if (c2["st_dir"] == 1) and (c2["high"] >= f_mid - c2["atr"] * FLIP_TOUCH_TOL) and (c2["close"] < f_mid) and                            (c2["close"] < c2["open"]) and cpr_pe and vwap_pe and adx_dir_pe and ema_pe:
                            flip_pe = True
                            break

    # Combine According to ENTRY_MODE
    raw_ce, raw_pe = False, False
    tag_ce, tag_pe = "RETEST", "RETEST"

    if ENTRY_MODE == "Supertrend 50% Retest Only":
        raw_ce, raw_pe = retest_ce, retest_pe
    elif ENTRY_MODE == "SMC Order Block Only":
        raw_ce, raw_pe = smc_ob_ce, smc_ob_pe
        tag_ce, tag_pe = "SMC OB", "SMC OB"
    elif ENTRY_MODE == "SMC Confluence Boost (Retest + SMC Bias)":
        raw_ce = retest_ce and (smc["smc_trend"] == 1) and ((not SMC_USE_PD) or (c2["close"] <= smc["pd_eq"]))
        raw_pe = retest_pe and (smc["smc_trend"] == -1) and ((not SMC_USE_PD) or (c2["close"] >= smc["pd_eq"]))
        tag_ce, tag_pe = "RETEST+SMC", "RETEST+SMC"
    else:
        raw_ce = retest_ce or smc_ob_ce
        raw_pe = retest_pe or smc_ob_pe
        tag_ce = "RETEST" if retest_ce else "SMC OB"
        tag_pe = "RETEST" if retest_pe else "SMC OB"

    base_ce = raw_ce and (not bool(c2["is_choppy_market"])) and htf_bull_pass and or_pass_ce
    base_pe = raw_pe and (not bool(c2["is_choppy_market"])) and htf_bear_pass and or_pass_pe

    flip_ok_ce = flip_ce and (not bool(c2["is_choppy_flip"])) and htf_bull_pass and or_pass_ce
    flip_ok_pe = flip_pe and (not bool(c2["is_choppy_flip"])) and htf_bear_pass and or_pass_pe

    if (not base_ce) and flip_ok_ce:
        tag_ce = "FLIP50"
    if (not base_pe) and flip_ok_pe:
        tag_pe = "FLIP50"

    setup_ce = base_ce or flip_ok_ce
    setup_pe = base_pe or flip_ok_pe

    if not (setup_ce or setup_pe):
        return None

    side      = "CE" if setup_ce else "PE"
    setup_tag = tag_ce if setup_ce else tag_pe
    tgt_pct, rec_strike = get_symbol_target_and_strike(symbol)

    entry_est = float(c2["close"])
    atr_ref   = float(c2["atr"])
    buffer    = atr_ref * ATR_SL_MULT

    if side == "CE":
        if setup_tag == "SMC OB":
            sl_price = (float(c2["st_val"]) - buffer) if SL_TYPE == "Supertrend" else (float(smc["bull_ob_bot"]) - buffer)
        else:
            sl_price = (float(c2["st_val"]) - buffer) if SL_TYPE == "Supertrend" else (min(float(c2["low"]), float(c1["low"])) - buffer)
        if sl_price >= entry_est:
            sl_price = entry_est - (atr_ref * 0.75)
        tp_price = entry_est * (1.0 + tgt_pct / 100.0)
        rr = (tp_price - entry_est) / max(entry_est - sl_price, 0.0001)
    else:
        if setup_tag == "SMC OB":
            sl_price = (float(c2["st_val"]) + buffer) if SL_TYPE == "Supertrend" else (float(smc["bear_ob_top"]) + buffer)
        else:
            sl_price = (float(c2["st_val"]) + buffer) if SL_TYPE == "Supertrend" else (max(float(c2["high"]), float(c1["high"])) + buffer)
        if sl_price <= entry_est:
            sl_price = entry_est + (atr_ref * 0.75)
        tp_price = entry_est * (1.0 - tgt_pct / 100.0)
        rr = (entry_est - tp_price) / max(sl_price - entry_est, 0.0001)

    if USE_MIN_RR and rr < MIN_RR:
        return None

    return {
        "symbol": symbol,
        "side": side,
        "setup_tag": setup_tag,
        "rec_strike": rec_strike,
        "tgt_pct": tgt_pct,
        "c2_time": c2["datetime"].strftime("%H:%M"),
        "entry": round(entry_est, 2),
        "sl": round(sl_price, 2),
        "tp": round(tp_price, 2),
        "rr": round(rr, 2),
        "adx": round(float(c2["adx"]), 1),
        "chop": round(float(c2["chop"]), 1),
        "vwap": round(float(c2["vwap"]), 2),
    }


# ==========================================
# 10. ACTIVE TRADE POST-TARGET TRAILING MONITOR
# ==========================================
def evaluate_active_trade_update(sym: str, trade: dict, df: pd.DataFrame, now_ist: datetime) -> tuple:
    """
    Checks an open trade against the latest closed 5m bar to send Telegram updates for:
    - Target Reached -> Post-Target Trailing Activated (locks 50% of target gain + trails 1.0x ATR)
    - Pre-Target ATR Trailing SL update
    - Stop Loss / Extended Trail Exit / EOD Square-Off
    Returns (updated_trade_or_None, telegram_message_or_None).
    """
    current_slot_start = now_ist.replace(minute=(now_ist.minute // 5) * 5, second=0, microsecond=0)
    df_closed = df[df["datetime"] < current_slot_start].reset_index(drop=True)
    if df_closed.empty:
        return trade, None

    prev_close = df_closed["close"].shift(1)
    tr1 = pd.concat([df_closed["high"] - df_closed["low"], (df_closed["high"] - prev_close).abs(), (df_closed["low"] - prev_close).abs()], axis=1).max(axis=1)
    df_closed["atr"] = wilder_rma(tr1, 14)

    bar = df_closed.iloc[-1]
    bar_time_str = bar["datetime"].strftime("%H:%M")
    if trade.get("last_checked_bar") == bar_time_str:
        return trade, None

    trade["last_checked_bar"] = bar_time_str
    side       = trade["side"]
    entry_p    = float(trade["entry"])
    sl_p       = float(trade["sl"])
    tp_p       = float(trade["tp"])
    tgt_pct    = float(trade["tgt_pct"])
    tp_reached = bool(trade.get("tp_reached", False))
    is_trail   = bool(trade.get("is_trailing", False))
    peak_px    = float(trade.get("peak_px", entry_p))
    atr_val    = float(bar["atr"]) if not np.isnan(bar["atr"]) else abs(bar["high"] - bar["low"])
    is_eod     = (now_ist.hour == EOD_HOUR and now_ist.minute >= EOD_MIN) or (now_ist.hour > EOD_HOUR)

    if side == "CE":
        tp_hit = (not tp_reached) and (float(bar["high"]) >= tp_p)
        sl_hit = float(bar["low"]) <= sl_p
        if tp_hit and not sl_hit:
            if TRAIL_AFTER_TGT:
                tp_reached = True
                is_trail   = True
                peak_px    = max(peak_px, float(bar["high"]))
                lock_lvl   = entry_p + (tp_p - entry_p) * POST_TGT_LOCK_FRAC
                sl_p       = max(sl_p, lock_lvl, peak_px - atr_val * POST_TGT_MUL)
                trade.update({"tp_reached": True, "is_trailing": True, "peak_px": peak_px, "sl": round(sl_p, 2)})
                msg = "\n".join([
                    f"🎯 <b>TARGET HIT (+{tgt_pct:.2f}%) — {sym} CE TRAILING!</b>",
                    f"🔒 <b>Locked Trailing SL:</b> {round(sl_p, 2)} (Peak: {round(peak_px, 2)})",
                    f"📈 <i>Riding trend with {POST_TGT_MUL}x ATR trail...</i>",
                ])
                return trade, msg
            else:
                msg = f"★ <b>CE TARGET HIT (+{tgt_pct:.2f}%) — {sym}</b> | Exit: {tp_p}"
                return None, msg

        if sl_hit:
            exit_p = min(float(bar["open"]), sl_p)
            pnl = ((exit_p - entry_p) / entry_p) * 100.0
            tag = "★ CE TRAIL EXIT (After Target)" if tp_reached else ("◈ CE ATR TRAIL EXIT" if is_trail else "✕ CE STOP LOSS")
            msg = f"{tag} — <b>{sym}</b>\n💰 <b>Exit:</b> {round(exit_p, 2)} ({pnl:+.2f}%)"
            return None, msg

        if is_eod:
            exit_p = float(bar["close"])
            pnl = ((exit_p - entry_p) / entry_p) * 100.0
            msg = f"⏹ <b>CE EOD SQUARE-OFF — {sym}</b>\n💰 <b>Exit:</b> {round(exit_p, 2)} ({pnl:+.2f}%)"
            return None, msg

        # Ratchet trailing SL forward for next bar
        if tp_reached:
            peak_px = max(peak_px, float(bar["high"]))
            sl_p = max(sl_p, peak_px - atr_val * POST_TGT_MUL)
            trade.update({"peak_px": peak_px, "sl": round(sl_p, 2)})
        elif DYN_EXIT_MODE == "ATR Trailing Stop":
            gain_pct = ((float(bar["high"]) - entry_p) / entry_p) * 100.0
            if gain_pct >= TRAIL_ACT_PCT:
                lock_sl = (entry_p * (1.0 + BE_LOCK_PCT / 100.0)) if BE_LOCK else sl_p
                sl_p = max(sl_p, float(bar["close"]) - atr_val * ATR_TRAIL_MUL, lock_sl)
                trade.update({"is_trailing": True, "sl": round(sl_p, 2)})

    else:  # PE
        tp_hit = (not tp_reached) and (float(bar["low"]) <= tp_p)
        sl_hit = float(bar["high"]) >= sl_p
        if tp_hit and not sl_hit:
            if TRAIL_AFTER_TGT:
                tp_reached = True
                is_trail   = True
                peak_px    = min(peak_px, float(bar["low"])) if peak_px != entry_p else float(bar["low"])
                lock_lvl   = entry_p - (entry_p - tp_p) * POST_TGT_LOCK_FRAC
                sl_p       = min(sl_p, lock_lvl, peak_px + atr_val * POST_TGT_MUL)
                trade.update({"tp_reached": True, "is_trailing": True, "peak_px": peak_px, "sl": round(sl_p, 2)})
                msg = "\n".join([
                    f"🎯 <b>TARGET HIT (-{tgt_pct:.2f}%) — {sym} PE TRAILING!</b>",
                    f"🔒 <b>Locked Trailing SL:</b> {round(sl_p, 2)} (Low: {round(peak_px, 2)})",
                    f"📉 <i>Riding trend with {POST_TGT_MUL}x ATR trail...</i>",
                ])
                return trade, msg
            else:
                msg = f"★ <b>PE TARGET HIT (-{tgt_pct:.2f}%) — {sym}</b> | Exit: {tp_p}"
                return None, msg

        if sl_hit:
            exit_p = max(float(bar["open"]), sl_p)
            pnl = ((entry_p - exit_p) / entry_p) * 100.0
            tag = "★ PE TRAIL EXIT (After Target)" if tp_reached else ("◈ PE ATR TRAIL EXIT" if is_trail else "✕ PE STOP LOSS")
            msg = f"{tag} — <b>{sym}</b>\n💰 <b>Exit:</b> {round(exit_p, 2)} ({pnl:+.2f}%)"
            return None, msg

        if is_eod:
            exit_p = float(bar["close"])
            pnl = ((entry_p - exit_p) / entry_p) * 100.0
            msg = f"⏹ <b>PE EOD SQUARE-OFF — {sym}</b>\n💰 <b>Exit:</b> {round(exit_p, 2)} ({pnl:+.2f}%)"
            return None, msg

        if tp_reached:
            peak_px = min(peak_px, float(bar["low"]))
            sl_p = min(sl_p, peak_px + atr_val * POST_TGT_MUL)
            trade.update({"peak_px": peak_px, "sl": round(sl_p, 2)})
        elif DYN_EXIT_MODE == "ATR Trailing Stop":
            gain_pct = ((entry_p - float(bar["low"])) / entry_p) * 100.0
            if gain_pct >= TRAIL_ACT_PCT:
                lock_sl = (entry_p * (1.0 - BE_LOCK_PCT / 100.0)) if BE_LOCK else sl_p
                sl_p = min(sl_p, float(bar["close"]) + atr_val * ATR_TRAIL_MUL, lock_sl)
                trade.update({"is_trailing": True, "sl": round(sl_p, 2)})

    return trade, None


# ==========================================
# 11. CONCURRENT SCAN WORKER
# ==========================================
def process_symbol(row_dict: dict, cached_cpr: list, active_trade: dict, can_enter_new: bool, now_ist: datetime) -> dict:
    sym    = row_dict["symbol"]
    sec_id = str(row_dict["security_id"])
    seg    = row_dict["exchange_segment"]
    instr  = row_dict["instrument"]

    if cached_cpr and len(cached_cpr) == 2 and cached_cpr[0] is not None:
        cpr_top, cpr_bot = float(cached_cpr[0]), float(cached_cpr[1])
        new_cpr = None
    else:
        cpr_top, cpr_bot = fetch_prev_day_cpr(sec_id, seg, instr, now_ist)
        new_cpr = [cpr_top, cpr_bot] if not np.isnan(cpr_top) else None

    if np.isnan(cpr_top):
        return {"symbol": sym, "new_cpr": None, "signal": None, "updated_trade": active_trade, "trade_msg": None}

    df_5m = fetch_intraday_5m(sec_id, seg, instr, now_ist)
    if df_5m.empty:
        return {"symbol": sym, "new_cpr": new_cpr, "signal": None, "updated_trade": active_trade, "trade_msg": None}

    # If symbol already has an active trade, manage its Post-Target Trailing SL / Exit
    if active_trade:
        upd_trade, trade_msg = evaluate_active_trade_update(sym, active_trade, df_5m, now_ist)
        return {"symbol": sym, "new_cpr": new_cpr, "signal": None, "updated_trade": upd_trade, "trade_msg": trade_msg}

    # Otherwise check for a new entry if within entry window & under 2 trades/day cap
    sig = evaluate_signal(sym, df_5m, cpr_top, cpr_bot, now_ist) if can_enter_new else None
    return {"symbol": sym, "new_cpr": new_cpr, "signal": sig, "updated_trade": None, "trade_msg": None}


# ==========================================
# 12. TEST DIAGNOSTIC CHECK
# ==========================================
def run_test_check(now_ist: datetime, universe_df: pd.DataFrame):
    print("[TEST MODE] Verifying Telegram, DhanHQ Data API & Trend-Day Filtered v2 Engine...")
    idx_rows = universe_df[universe_df["instrument"] == "INDEX"]
    idx_status = []
    dhan_ok = False

    for _, r in idx_rows.iterrows():
        sym = r["symbol"]
        tgt_pct, strike = get_symbol_target_and_strike(sym)
        cpr_top, cpr_bot = fetch_prev_day_cpr(str(r["security_id"]), r["exchange_segment"], r["instrument"], now_ist)
        df_5m = fetch_intraday_5m(str(r["security_id"]), r["exchange_segment"], r["instrument"], now_ist)
        if not np.isnan(cpr_top) and not df_5m.empty:
            dhan_ok = True
            last_c = round(float(df_5m.iloc[-1]["close"]), 2)
            idx_status.append(f"• <b>{sym}</b>: {last_c} | Auto-Tgt: <b>{tgt_pct}%</b> [{strike}]")
        else:
            idx_status.append(f"• <b>{sym}</b>: ❌ No Data (Check ₹499 Data API / Token)")

    fno_count = len(universe_df[universe_df["instrument"] == "EQUITY"])
    lines = [
        "🧪 <b>TEST ALERT — Trend-Day Filtered v2 (All F&O + 3 Indices)</b>",
        f"🕒 <b>Time:</b> {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}",
        f"📡 <b>DhanHQ Data API:</b> {'✅ Connected' if dhan_ok else '❌ Inactive / Token Expired'}",
        f"📋 <b>Universe:</b> 3 Indices + {fno_count} F&O Stocks",
        *idx_status,
        "🛡️ <b>Filters:</b> CHOP&lt;50 | 15m HTF | RETEST + SMC OB + FLIP50",
        "🎯 <b>Exits:</b> Symbol Auto-Target + Post-Target 1.0x ATR Trailing",
    ]
    send_telegram("\n".join(lines))
    print(f"[TEST MODE] Completed. DhanHQ connected={dhan_ok}, Universe={len(universe_df)}")


# ==========================================
# 13. MAIN SCANNER LOOP
# ==========================================
def main():
    t_start = time.monotonic()
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    print(f"[{now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}] Starting Trend-Day Filtered v2 Scanner...")

    universe_df = build_or_load_fno_universe(today_str)

    if SEND_TEST:
        run_test_check(now_ist, universe_df)
        return

    if now_ist.weekday() >= 5:
        print("Weekend detected. Exiting.")
        return

    mins_midnight = now_ist.hour * 60 + now_ist.minute
    in_entry_window = (9 * 60 + 25) <= mins_midnight <= (LAST_ENTRY_HOUR * 60 + LAST_ENTRY_MIN)
    in_session_window = (9 * 60 + 25) <= mins_midnight <= (EOD_HOUR * 60 + EOD_MIN + 5)

    state = load_state(today_str)
    has_active_trades = len(state.get("active_trades", {})) > 0

    if not in_entry_window and not (in_session_window and has_active_trades):
        print("Outside active entry/trailing window. Exiting.")
        return

    # Build scan list: symbols with active trades OR symbols eligible for new entries
    scan_rows = []
    for _, row in universe_df.iterrows():
        sym = str(row["symbol"]).strip()
        is_active = sym in state["active_trades"]
        can_enter = in_entry_window and (state["counts"].get(sym, 0) < MAX_TRADES_PER_DAY)
        if is_active or can_enter:
            scan_rows.append((row.to_dict(), is_active, can_enter))

    print(f"Scanning {len(scan_rows)} symbols (Active trades: {len(state['active_trades'])})...")

    alerts_sent = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(
                process_symbol,
                r,
                state["cpr_cache"].get(r["symbol"]),
                state["active_trades"].get(r["symbol"]),
                can_enter,
                now_ist
            ): r["symbol"]
            for (r, _, can_enter) in scan_rows
        }
        for future in as_completed(futures):
            sym = futures[future]
            try:
                res = future.result()
                if res["new_cpr"] is not None:
                    state["cpr_cache"][sym] = res["new_cpr"]

                # Handle active trade updates / exits
                if sym in state["active_trades"]:
                    if res["updated_trade"] is None:
                        del state["active_trades"][sym]
                    else:
                        state["active_trades"][sym] = res["updated_trade"]
                    if res["trade_msg"]:
                        send_telegram(res["trade_msg"])
                        alerts_sent += 1

                # Handle new entry signal
                sig = res["signal"]
                if sig:
                    dedup_key = f"{today_str}_{sym}_{sig['side']}_{sig['c2_time']}"
                    if dedup_key in state["sent_keys"]:
                        continue
                    if state["counts"].get(sym, 0) >= MAX_TRADES_PER_DAY:
                        continue

                    trade_num = state["counts"].get(sym, 0) + 1
                    state["counts"][sym] = trade_num
                    state["sent_keys"].append(dedup_key)

                    # Register active trade for Post-Target Trailing monitoring
                    state["active_trades"][sym] = {
                        "side": sig["side"],
                        "entry": sig["entry"],
                        "sl": sig["sl"],
                        "tp": sig["tp"],
                        "tgt_pct": sig["tgt_pct"],
                        "tp_reached": False,
                        "is_trailing": False,
                        "peak_px": sig["entry"],
                        "last_checked_bar": sig["c2_time"],
                    }

                    icon = "🟢" if sig["side"] == "CE" else "🔴"
                    tag  = "INDEX" if sym in ("NIFTY", "BANKNIFTY", "FINNIFTY") else "F&O"
                    sign = "+" if sig["side"] == "CE" else "-"
                    lines = [
                        f"{icon} <b>BUY {sig['side']} — {sym}</b> [{tag}] (#{trade_num}/{MAX_TRADES_PER_DAY})",
                        f"🧩 <b>Setup:</b> {sig['setup_tag']} | <b>Strike:</b> {sig['rec_strike']}",
                        f"⏱ <b>Confirmed:</b> {sig['c2_time']} IST bar",
                        f"🎯 <b>Ref Entry:</b> {sig['entry']}",
                        f"✅ <b>Target ({sign}{sig['tgt_pct']:.2f}%):</b> {sig['tp']} <i>(Trails after hit)</i>",
                        f"🛑 <b>Initial SL:</b> {sig['sl']} <i>(RR: {sig['rr']})</i>",
                        f"📊 <b>ADX(14):</b> {sig['adx']} | <b>CHOP:</b> {sig['chop']} | <b>VWAP:</b> {sig['vwap']}",
                    ]
                    send_telegram("\n".join(lines))
                    alerts_sent += 1
                    print(f"[ALERT SENT] {sym} {sig['side']} [{sig['setup_tag']}] @ {sig['entry']}")

            except Exception as e:
                print(f"[ERROR] {sym}: {e}")

    save_state(state)
    elapsed = round(time.monotonic() - t_start, 1)
    print(f"Scan complete in {elapsed}s. Alerts sent: {alerts_sent}.")


if __name__ == "__main__":
    main()
