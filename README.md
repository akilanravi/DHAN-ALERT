# Supertrend 50% Retest + SMC + Auto-Target Scanner (Trend-Day Filtered v2)

Scans **all active NSE F&O stocks + NIFTY, BANKNIFTY, and FINNIFTY** every 5 minutes during NSE market hours (`09:25 – 14:15 IST`) using DhanHQ v2 live data, upgraded to match **Trend-Day Filtered v2** Pine Script logic.

## Upgraded Strategy Features
1. **3 Entry Modes (`Both (Retest OR SMC OB)` + `FLIP50`):**
   - **`RETEST`:** Strict 50% candle retest after impulse (`0.8x ATR`, `0.55` body ratio, volume `>= 1.1x SMA`), CPR boundary, VWAP, `ADX(14) >= 22` rising over 3 bars.
   - **`SMC OB`:** Bullish/Bearish Order Block retest after BOS/CHoCH with ADX + CPR + VWAP confirmation (with automatic far-side OB invalidation).
   - **`FLIP50`:** Early-trend 50% retest of a fresh Supertrend flip candle (within 1–6 bars) with directional DI confirmation.
2. **Anti-Chop & Sideways Shield (Evaluated on Closed Bars):**
   - Choppiness Index (`CHOP < 50`), Supertrend flip cooldown (`>= 6` bars for Retest/OB), 15-minute HTF Supertrend + 20 EMA confirmation, CPR width filter (`<= 0.35%`), and minimum VWAP distance (`>= 0.12%`).
3. **Symbol-Wise Auto-Target & Option Strike Recommendation:**
   - **Tier 1 (`0.45%` Target | `ATM 0.50Δ`):** Indices & defensive large-caps (`NIFTY`, `BANKNIFTY`, `FINNIFTY`, `HDFCBANK`, `INFY`, etc.)
   - **Tier 2 (`0.55%` Target | `ATM 0.50Δ`):** Moderate-beta large-caps (`RELIANCE`, `TCS`, `SBIN`, `M&M`, `MARUTI`, etc.)
   - **Tier 3 (`0.70%` Target | `ITM 0.70Δ / ATM`):** Standard F&O movers (`RECLTD`, `HAL`, `CANBK`, `BANKBARODA`, etc.)
   - **Tier 4 (`0.85%` Target | `ITM 0.70Δ / ATM`):** High-beta movers (`ANGELONE`, `MCX`, `BSE`, `MAZDOCK`, `RVNL`, etc.)
4. **Post-Target Trailing Stop & Active Trade Alerts:**
   - Tracks active positions in `alert_state.json` and sends Telegram updates when **Target Is Reached (Trailing Activated)**, **Extended Trail Exit**, **Stop Loss**, or **15:15 IST EOD Square-Off** triggers.

## GitHub Secrets Required
- `DHAN_CLIENT_ID`
- `DHAN_ACCESS_TOKEN` *(Requires active DhanHQ Data API subscription; refresh daily before 09:15 IST)*
- `TG_BOT_TOKEN`
- `TG_CHAT_ID`
