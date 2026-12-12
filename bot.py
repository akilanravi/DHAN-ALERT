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

# Strategy Parameters (Matches Strict Backtest + 14:15 Cutoff)
MAX_TRADES_PER_DAY = 2
LAST_ENTRY_HOUR    = 14
LAST_ENTRY_MIN     = 15

ST_PERIOD          = 10
ST_FACTOR          = 2.0
C1_MIN_ATR         = 0.8
C1_BODY_RATIO      = 0.55
RETEST_BASE        = "Full Range"

USE_ADX            = True
ADX_LEN            = 14
ADX_MIN            = 22.0
ADX_RISING         = True

USE_EMA            = True
EMA_LEN            = 20

USE_VOL            = True
VOL_MULT           = 1.1

USE_CPR            = True
TARGET_PCT         = 0.7
SL_TYPE            = "Candle Extreme"
ATR_SL_MULT        = 0.5


# ==========================================
# 2. GLOBAL THREAD-SAFE RATE LIMITER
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
# 3. AUTO-DISCOVER ALL F&O STOCKS + 3 INDICES
# ==========================================
def resolve_index_ids(df_master: pd.DataFrame) -> list:
    """Finds NIFTY, BANKNIFTY, and FINNIFTY security IDs in IDX_I / NSE Index segment."""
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
    """
    Downloads DhanHQ scrip master once per day to extract all active NSE F&O stocks
    (from OPTSTK underlyings mapped to NSE_EQ) + NIFTY, BANKNIFTY, FINNIFTY.
    """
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

    # 1. Extract all unique F&O stock underlying tickers from NSE Derivatives (OPTSTK)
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

    # 2. Map those F&O tickers to NSE Cash Equity (NSE_EQ, series EQ) for clean intraday OHLCV + CPR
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
# 4. STATE MANAGEMENT (ANTI-DUPLICATE, 2/DAY CAP & CPR CACHE)
# ==========================================
def load_state(today_str: str) -> dict:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text())
            if data.get("date") == today_str:
                data.setdefault("cpr_cache", {})
                data.setdefault("counts", {})
                data.setdefault("sent_keys", [])
                return data
        except Exception:
            pass
    return {"date": today_str, "counts": {}, "sent_keys": [], "cpr_cache": {}}


def save_state(state: dict):
    STATE_FILE.write_text(json.dumps(state, indent=2))


# ==========================================
# 5. TELEGRAM ALERT SENDER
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
# 6. DHANHQ V2 DATA FETCHERS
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
# 7. INDICATOR ENGINE (MATCHES PINE & BACKTEST)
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


def evaluate_signal(symbol: str, df: pd.DataFrame, cpr_top: float, cpr_bot: float, now_ist: datetime):
    df["date"] = df["datetime"].dt.date

    # Drop currently forming incomplete 5-min bar so we evaluate ONLY closed Candle 1 & Candle 2
    current_slot_start = now_ist.replace(minute=(now_ist.minute // 5) * 5, second=0, microsecond=0)
    df = df[df["datetime"] < current_slot_start].reset_index(drop=True)
    if len(df) < 30:
        return None

    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    df["atr"] = wilder_rma(tr, 14)
    df["ema"] = df["close"].ewm(span=EMA_LEN, adjust=False).mean()
    df["di_plus"], df["di_minus"], df["adx"] = calc_adx(df["high"], df["low"], df["close"], ADX_LEN)
    df["st_val"], df["st_dir"] = calc_supertrend(df["high"], df["low"], df["close"], ST_PERIOD, ST_FACTOR)

    has_vol = df["volume"].sum() > 0
    if has_vol:
        df["vol_sma"] = df["volume"].rolling(20).mean()
        hlc3 = (df["high"] + df["low"] + df["close"]) / 3.0
        df["vwap"] = (hlc3 * df["volume"]).groupby(df["date"]).cumsum() / df["volume"].groupby(df["date"]).cumsum().replace(0, np.nan)
    else:
        df["vol_sma"] = np.nan
        hlc3 = (df["high"] + df["low"] + df["close"]) / 3.0
        df["vwap"] = hlc3.groupby(df["date"]).expanding().mean().reset_index(level=0, drop=True)

    c1 = df.iloc[-2]
    c2 = df.iloc[-1]

    today_date = now_ist.date()
    if c1["date"] != today_date or c2["date"] != today_date:
        return None

    if np.isnan(c2["atr"]) or np.isnan(c2["st_val"]) or np.isnan(cpr_top):
        return None

    c1_range = c1["high"] - c1["low"]
    c1_body  = abs(c1["close"] - c1["open"])
    c1_mid   = ((c1["high"] + c1["low"]) / 2.0) if RETEST_BASE == "Full Range" else ((c1["open"] + c1["close"]) / 2.0)

    vol_pass = (not USE_VOL) or (not has_vol) or (c1["volume"] >= c1["vol_sma"] * VOL_MULT)

    c1_imp_ce = (c1["close"] > c1["open"]) and (c1["close"] > c1["st_val"]) and (c1_body >= c1["atr"] * C1_MIN_ATR) and (c1_body >= c1_range * C1_BODY_RATIO) and vol_pass
    c1_imp_pe = (c1["close"] < c1["open"]) and (c1["close"] < c1["st_val"]) and (c1_body >= c1["atr"] * C1_MIN_ATR) and (c1_body >= c1_range * C1_BODY_RATIO) and vol_pass

    c2_holds_ce = (c2["close"] >= c1_mid) and (c2["low"] >= c1["low"])
    c2_holds_pe = (c2["close"] <= c1_mid) and (c2["high"] <= c1["high"])

    adx_base = (c2["adx"] >= ADX_MIN) and (not ADX_RISING or c2["adx"] > c1["adx"])
    adx_ce   = (not USE_ADX) or (adx_base and c2["di_plus"] > c2["di_minus"])
    adx_pe   = (not USE_ADX) or (adx_base and c2["di_minus"] > c2["di_plus"])

    ema_ce   = (not USE_EMA) or (c2["close"] > c2["ema"] and c2["ema"] > c1["ema"])
    ema_pe   = (not USE_EMA) or (c2["close"] < c2["ema"] and c2["ema"] < c1["ema"])

    cpr_ce   = (not USE_CPR) or (c2["close"] > cpr_top)
    cpr_pe   = (not USE_CPR) or (c2["close"] < cpr_bot)

    vwap_ce  = c2["close"] > c2["vwap"]
    vwap_pe  = c2["close"] < c2["vwap"]

    setup_ce = c1_imp_ce and c2_holds_ce and (c2["st_dir"] == -1) and cpr_ce and vwap_ce and adx_ce and ema_ce
    setup_pe = c1_imp_pe and c2_holds_pe and (c2["st_dir"] == 1) and cpr_pe and vwap_pe and adx_pe and ema_pe

    if not (setup_ce or setup_pe):
        return None

    side = "CE" if setup_ce else "PE"
    entry_est = float(c2["close"])
    buffer = float(c2["atr"]) * ATR_SL_MULT

    if side == "CE":
        sl_price = (float(c2["st_val"]) - buffer) if SL_TYPE == "Supertrend" else (min(float(c2["low"]), float(c1["low"])) - buffer)
        if sl_price >= entry_est:
            sl_price = entry_est - (float(c2["atr"]) * 0.75)
        tp_price = entry_est * (1.0 + TARGET_PCT / 100.0)
    else:
        sl_price = (float(c2["st_val"]) + buffer) if SL_TYPE == "Supertrend" else (max(float(c2["high"]), float(c1["high"])) + buffer)
        if sl_price <= entry_est:
            sl_price = entry_est + (float(c2["atr"]) * 0.75)
        tp_price = entry_est * (1.0 - TARGET_PCT / 100.0)

    return {
        "symbol": symbol,
        "side": side,
        "c2_time": c2["datetime"].strftime("%H:%M"),
        "entry": round(entry_est, 2),
        "sl": round(sl_price, 2),
        "tp": round(tp_price, 2),
        "adx": round(float(c2["adx"]), 1),
        "vwap": round(float(c2["vwap"]), 2),
    }


# ==========================================
# 8. CONCURRENT SCAN WORKER
# ==========================================
def process_symbol(row_dict: dict, cached_cpr: list, now_ist: datetime) -> dict:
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
        return {"symbol": sym, "new_cpr": None, "signal": None}

    df_5m = fetch_intraday_5m(sec_id, seg, instr, now_ist)
    if df_5m.empty:
        return {"symbol": sym, "new_cpr": new_cpr, "signal": None}

    sig = evaluate_signal(sym, df_5m, cpr_top, cpr_bot, now_ist)
    return {"symbol": sym, "new_cpr": new_cpr, "signal": sig}


# ==========================================
# 9. TEST DIAGNOSTIC CHECK
# ==========================================
def run_test_check(now_ist: datetime, universe_df: pd.DataFrame):
    print("[TEST MODE] Verifying Telegram, DhanHQ Data API & F&O Universe...")
    idx_rows = universe_df[universe_df["instrument"] == "INDEX"]
    idx_status = []
    dhan_ok = False

    for _, r in idx_rows.iterrows():
        sym = r["symbol"]
        cpr_top, cpr_bot = fetch_prev_day_cpr(str(r["security_id"]), r["exchange_segment"], r["instrument"], now_ist)
        df_5m = fetch_intraday_5m(str(r["security_id"]), r["exchange_segment"], r["instrument"], now_ist)
        if not np.isnan(cpr_top) and not df_5m.empty:
            dhan_ok = True
            last_c = round(float(df_5m.iloc[-1]["close"]), 2)
            idx_status.append(f"• <b>{sym}</b>: {last_c} (CPR {round(cpr_bot, 1)}–{round(cpr_top, 1)})")
        else:
            idx_status.append(f"• <b>{sym}</b>: ❌ No Data (Check ₹499 Data API / Token)")

    fno_count = len(universe_df[universe_df["instrument"] == "EQUITY"])
    lines = [
        "🧪 <b>TEST ALERT — All F&O + 3 Indices Scanner</b>",
        f"🕒 <b>Time:</b> {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}",
        f"📡 <b>DhanHQ Data API:</b> {'✅ Connected' if dhan_ok else '❌ Inactive / Token Expired'}",
        f"📋 <b>Universe Loaded:</b> 3 Indices + {fno_count} F&O Stocks",
        *idx_status,
        f"⚙️ <b>Rules:</b> Max {MAX_TRADES_PER_DAY}/stock/day | Cutoff 14:15 IST | Target 0.7%",
    ]
    send_telegram("\n".join(lines))
    print(f"[TEST MODE] Completed. DhanHQ connected={dhan_ok}, Universe={len(universe_df)}")


# ==========================================
# 10. MAIN SCANNER LOOP
# ==========================================
def main():
    t_start = time.monotonic()
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    print(f"[{now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}] Starting Full F&O + 3 Indices Scanner...")

    universe_df = build_or_load_fno_universe(today_str)

    if SEND_TEST:
        run_test_check(now_ist, universe_df)
        return

    if now_ist.weekday() >= 5:
        print("Weekend detected. Exiting.")
        return

    minutes_since_midnight = now_ist.hour * 60 + now_ist.minute
    if minutes_since_midnight < (9 * 60 + 25) or minutes_since_midnight > (LAST_ENTRY_HOUR * 60 + LAST_ENTRY_MIN):
        print("Outside active entry window (09:25 - 14:15 IST). Exiting.")
        return

    state = load_state(today_str)

    # Filter out symbols that already hit 2 alerts today
    active_rows = []
    for _, row in universe_df.iterrows():
        sym = str(row["symbol"]).strip()
        if state["counts"].get(sym, 0) < MAX_TRADES_PER_DAY:
            active_rows.append(row.to_dict())

    print(f"Scanning {len(active_rows)} active symbols (CPR cached for {len(state['cpr_cache'])} symbols)...")

    alerts_sent = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(process_symbol, r, state["cpr_cache"].get(r["symbol"]), now_ist): r["symbol"]
            for r in active_rows
        }
        for future in as_completed(futures):
            sym = futures[future]
            try:
                res = future.result()
                if res["new_cpr"] is not None:
                    state["cpr_cache"][sym] = res["new_cpr"]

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

                    icon = "🟢" if sig["side"] == "CE" else "🔴"
                    tag  = "INDEX" if sym in ("NIFTY", "BANKNIFTY", "FINNIFTY") else "F&O"
                    lines = [
                        f"{icon} <b>BUY {sig['side']} — {sym}</b> [{tag}] (#{trade_num}/{MAX_TRADES_PER_DAY})",
                        f"⏱ <b>Setup Confirmed:</b> {sig['c2_time']} IST bar",
                        f"🎯 <b>Ref Entry:</b> {sig['entry']}",
                        f"✅ <b>Target (0.7%):</b> {sig['tp']}",
                        f"🛑 <b>Stop Loss:</b> {sig['sl']}",
                        f"📊 <b>ADX(14):</b> {sig['adx']} | <b>VWAP:</b> {sig['vwap']}",
                        "⚠️ <i>Square off by 15:15 IST or on Supertrend flip</i>",
                    ]
                    send_telegram("\n".join(lines))
                    alerts_sent += 1
                    print(f"[ALERT SENT] {sym} {sig['side']} @ {sig['entry']}")

            except Exception as e:
                print(f"[ERROR] {sym}: {e}")

    save_state(state)
    elapsed = round(time.monotonic() - t_start, 1)
    print(f"Scan complete in {elapsed}s. Alerts sent: {alerts_sent}.")


if __name__ == "__main__":
    main()
