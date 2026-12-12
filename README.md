# Supertrend 50% Retest Scanner — All NSE F&O Stocks + 3 Indices (DhanHQ Live)

Scans **all active NSE F&O stocks (~210–225 stocks)** plus **NIFTY, BANKNIFTY, and FINNIFTY** every 5 minutes during NSE entry hours (`09:25 – 14:15 IST`) using DhanHQ v2 live data.

## How It Handles All ~220 F&O Stocks Inside a 5-Minute Window
1. **Auto-Updated F&O Universe (`fno_universe.csv`):** Once per day, `bot.py` downloads DhanHQ's official scrip master (`https://images.dhan.co/api-data/api-scrip-master.csv`), extracts every active NSE `OPTSTK` underlying symbol, maps it to its `NSE_EQ` `SEM_SMST_SECURITY_ID`, and appends `NIFTY`, `BANKNIFTY`, and `FINNIFTY`.
2. **Cached Daily CPR:** Previous-day `TC` and `BC` levels are fetched once per day (after `09:15 IST`) and saved inside `alert_state.json` so subsequent 5-minute runs only need 1 API call per stock instead of 2.
3. **Concurrent Rate-Limited Worker Pool:** Uses 4 worker threads throttled to `~4.5 requests/sec` (strictly under DhanHQ's `5 req/sec` Data API limit), scanning the entire F&O universe in **~45–55 seconds**.

## Required GitHub Secrets
Add these under **Settings → Secrets and variables → Actions**:
- `DHAN_CLIENT_ID`
- `DHAN_ACCESS_TOKEN` *(Requires active DhanHQ Data API subscription; refresh daily before 09:15 IST)*
- `TG_BOT_TOKEN`
- `TG_CHAT_ID`
