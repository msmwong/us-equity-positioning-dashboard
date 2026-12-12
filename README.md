# US Equities Market Positioning Monitor

A **zero-dependency, auto-updating** institutional US equity positioning dashboard that tracks live public market & futures positioning data across **7 major Wall Street strategist frameworks**:

1. **Vanda Research (VandaTrack / VxA)** — Retail momentum, leveraged ETF speculation, concentration risk
2. **Citadel Securities (Scott Rubner)** — 10% Volatility-Control allocation, systematic CTA flow grids, options vol plumbing
3. **UBS (Rebecca Cheong — Market Internal Insight)** — Live 2M & 4M Intraday Recovery Score proxy (SPX OHLC), Simultaneous SPX/NDX Death-Cross monitor, Risk Parity equity-vs-bond vol stress
4. **Deutsche Bank (Parag Thatte & Binky Chadha)** — Standardized Composite Equity Positioning (0–100 & Z-score) decomposed 50/50 into Systematic vs. Discretionary
5. **Goldman Sachs (Prime Brokerage & Trading Desk)** — Slow-money vs. fast-money futures divergence, 11-sector crowding & volatility matrix
6. **Morgan Stanley (Prime Brokerage / QDS)** — Rebound quality (organic dip-buying vs. short-covering), Nasdaq/S&P relative drawdown & breadth
7. **Bank of America (Michael Hartnett / Jill Carey Hall / Savita Subramanian)** — Contrarian composite extreme thresholds, credit risk appetite & street consensus tracker

**Live Dashboard:** [https://msmwong.github.io/us-equity-positioning-dashboard/](https://msmwong.github.io/us-equity-positioning-dashboard/)

---

## Live Data Sources (Zero API Keys Required)

- **CFTC Traders in Financial Futures (TFF) Public JSON API** (`publicreporting.cftc.gov/resource/gpe5-46if.json`): ~10.5 years of weekly Institutional Asset Manager, Leveraged Fund (Hedge Fund), Dealer, and Non-Reportable net positioning across **ES** (`13874A`), **NQ** (`209742`), **RTY** (`239742`), and **VIX** (`1170E1`) futures.
- **Yahoo Finance v8 OHLCV API**: 6-year daily OHLCV history for `^GSPC`, `^NDX`, `^VIX`, `^VIX3M`, `^SKEW`, `SPY`, `RSP`, `TQQQ`, `SQQQ`, `SOXL`, `SOXS`, `HYG`, `LQD`, `TLT`, plus 2-year history for `^RUT`, `QQQ`, `IWM`, `NVDA`, and all **11 SPDR GICS Sector ETFs** (`XLK`, `XLC`, `XLF`, `XLP`, `XLV`, `XLI`, `XLE`, `XLY`, `XLU`, `XLRE`, `XLB`).
- **Editable Street Desk Prints (`data/desk_benchmarks.json`)**: Pre-seeded with latest reported Wall Street research prints (BofA Bull & Bear / FMS Cash, GS/MS Prime Leverage, Citadel CTA, VandaTrack, AAII) and editable either in Git or in-browser via **Log Desk Update** (`localStorage`).

---

## Automated Weekly Schedule & Email Briefings

GitHub Actions (`.github/workflows/weekly-update.yml`) runs every **Monday at 00:00 UTC (08:00 AM HKT)** — right after Friday's close and CFTC TFF release:

1. Runs `python3 update_dashboard.py` (pure Python 3 stdlib, no `pip install` required).
2. Rebuilds:
   - `data/positioning_data.json`
   - `data/weekly_email.html` (Gmail-safe inline-CSS briefing)
   - `index.html` and `us_equity_positioning_dashboard.html` (identical **zero-CDN** self-contained offline HTML dashboards)
3. Publishes a Markdown scorecard to `$GITHUB_STEP_SUMMARY`, commits updated files to `main`, and deploys to GitHub Pages.
4. Emails the HTML digest + attached offline `us_equity_positioning_dashboard.html` via `scripts/send_email.py`.

### Configuring Weekly Email Secrets

In GitHub: **Settings → Secrets and variables → Actions → New repository secret**:

| Secret | Required | Description |
|---|---|---|
| `GMAIL_USER` | Yes | Sender Gmail address (or use `SMTP_USER`) |
| `GMAIL_APP_PASSWORD` | Yes | 16-character Gmail App Password (or use `SMTP_PASS`) |
| `EMAIL_TO` | Optional | Recipient(s), comma-separated (defaults to `GMAIL_USER`) |
| `SMTP_HOST` / `SMTP_PORT` | Optional | Defaults to `smtp.gmail.com` / `465` (SSL; `587` uses STARTTLS) |

---

## 4 Ways to Refresh On Demand

1. **In-Browser One-Click Cloud Refresh:** Click **`↻ Refresh Data`** in the top toolbar → save a fine-grained GitHub PAT scoped to `us-equity-positioning-dashboard` (`Actions: Read and write`) → triggers `weekly-update.yml` and hot-reloads the live JSON in ~25–45s.
2. **Pull Latest Published Data (No Token):** Open any emailed offline HTML copy and click **`↻ Pull Latest Published Data`** to fetch the latest committed `data/positioning_data.json` from GitHub.
3. **Interactive Local Server:**
   ```bash
   python3 update_dashboard.py --serve
   # Open http://127.0.0.1:8765/ and click ↻ Refresh Data -> Run Local Live Refresh Now
   ```
4. **CLI Helper:**
   ```bash
   ./scripts/refresh_now.sh                 # Local refresh
   ./scripts/refresh_now.sh --push --email  # Local refresh + git push + email
   ./scripts/refresh_now.sh --remote        # Dispatch GitHub Actions remotely via gh CLI
   ```
