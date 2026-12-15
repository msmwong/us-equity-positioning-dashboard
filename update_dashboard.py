#!/usr/bin/env python3
"""
US Equities Market Positioning Dashboard — Live Data Pipeline & HTML/Email Generator.

Zero external Python dependencies (pure Python 3 stdlib + curl fallback).
Fetches live market & positioning feeds:
  - CFTC Traders in Financial Futures (TFF) JSON API: ES, NQ, RTY, VIX Futures (~10.5Y weekly)
  - Yahoo Finance v8 Chart API (OHLCV): SPX, NDX, RUT, VIX, VIX3M, SKEW, SPY, RSP, QQQ, IWM,
    TQQQ, SQQQ, SOXL, SOXS, HYG, LQD, TLT, all 11 GICS sector ETFs, and NVDA.

Computes quantitative positioning models inspired by 7 Wall Street houses:
  - Composite Positioning Score (0-100 & Z-Score) split into Systematic vs. Discretionary (DB)
  - 10% Volatility-Control Allocation & 20D/60D RV Roll-Off inputs (Citadel / Rubner)
  - Multi-Horizon CTA Trend Signal & Pivot Levels (Citadel / GS / MS)
  - UBS-Style 2M & 4M Intraday Recovery Score + Simultaneous Death Cross + Risk Parity Vol Ratio (UBS / Cheong)
  - CFTC TFF Institutional (Asset Mgr) vs Hedge Fund (Lev Money) vs Retail (Non-Rept) 10Y Percentiles
  - 3x Leveraged ETF Retail Speculation Bull Share (Vanda / Citadel proxy)
  - 11 GICS Sector Rotation, Relative Momentum & Crowding Matrix (GS / MS Prime Brokerage)

Outputs:
  - data/positioning_data.json
  - data/weekly_email.html
  - index.html
  - us_equity_positioning_dashboard.html

Also supports an interactive local server (`--serve`) with `GET /api/status` and `POST /api/refresh`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import html
import json
import math
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent
TEMPLATE_PATH = REPO_ROOT / "templates" / "dashboard.html"
BENCHMARKS_PATH = REPO_ROOT / "data" / "desk_benchmarks.json"

REPO_OWNER = "msmwong"
REPO_NAME = "us-equity-positioning-dashboard"
WORKFLOW_FILE = "weekly-update.yml"
DASHBOARD_URL = f"https://{REPO_OWNER}.github.io/{REPO_NAME}/"

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
    "Accept": "application/json, text/plain, */*",
}

CFTC_CONTRACTS = {
    "ES": ("13874A", "E-Mini S&P 500"),
    "NQ": ("209742", "Nasdaq-100 Mini"),
    "RTY": ("239742", "Russell 2000 E-Mini"),
    "VIX": ("1170E1", "CBOE VIX Futures"),
}

YF_SYMBOLS_6Y = [
    "^GSPC", "^NDX", "^VIX", "^VIX3M", "^SKEW",
    "SPY", "QQQ", "RSP", "TQQQ", "SQQQ", "SOXL", "SOXS",
    "HYG", "LQD", "TLT",
]

YF_SYMBOLS_2Y = [
    "^RUT", "IWM",
    "^OVX", "^GVZ", "^MOVE", "FXE",
    "XLK", "XLC", "XLF", "XLP", "XLV", "XLI", "XLE", "XLY", "XLU", "XLRE", "XLB",
    "NVDA",
]

SECTOR_META = [
    ("XLK", "Information Technology"),
    ("XLC", "Communication Services"),
    ("XLF", "Financials"),
    ("XLP", "Consumer Staples"),
    ("XLV", "Health Care"),
    ("XLI", "Industrials"),
    ("XLE", "Energy"),
    ("XLY", "Consumer Discretionary"),
    ("XLU", "Utilities"),
    ("XLRE", "Real Estate"),
    ("XLB", "Materials"),
]

DEFAULT_DESK_BENCHMARKS: dict[str, dict[str, Any]] = {
    "bofa_bb": {
        "label": "BofA Bull & Bear (0–10)",
        "val": 6.5,
        "unit": "/10",
        "date": "Dec 4, 2026",
        "norm": 65,
        "note": "Down from 7.1; Neutral (Buy <=2.0 / Sell >=8.0)",
    },
    "bofa_cash": {
        "label": "BofA FMS Cash Level (%)",
        "val": 3.6,
        "unit": "%",
        "date": "Nov 18, 2026",
        "norm": 82,
        "note": "Below 4.0% contrarian Sell threshold (41% net OW equities)",
    },
    "citadel_cta": {
        "label": "Citadel CTA Positioning (Z)",
        "val": -2.9,
        "unit": "σ",
        "date": "Dec 2, 2026",
        "norm": 10,
        "note": "10th pct 1Y; 10% Vol-Target cut 96%→35%; Pulse 3.5/10",
    },
    "ubs_irs": {
        "label": "UBS SPY 4M Intraday Recovery (%)",
        "val": -9.0,
        "unit": "%",
        "date": "Nov 25 / Live Proxy",
        "norm": 22,
        "note": "UBS Nov 25: SPY 4M -9% (Bearish), SPY 2M +2% & QQQ 4M -2% (Not Bearish)",
    },
    "ubs_rc": {
        "label": "UBS Risk Control & CTA (%)",
        "val": 53.0,
        "unit": "%",
        "date": "Dec 7, 2026",
        "norm": 17,
        "note": "5th pct 1Y / 21st pct 5Y (BE 1.12%; +$90-100B 1M buy); CTA -13% (3rd pct 1Y)",
    },
    "gs_pb_net": {
        "label": "Goldman PB Net Leverage (%)",
        "val": 71.4,
        "unit": "%",
        "date": "Dec 3, 2026",
        "norm": 8,
        "note": "8th pct 1Y (Global Fund L/S 45.0% = 5th pct; SI 36th pct)",
    },
    "ms_pb_net": {
        "label": "Morgan Stanley US L/S Net (%)",
        "val": 46.0,
        "unit": "%",
        "date": "Dec 7, 2026",
        "norm": 14,
        "note": "7th pct 1Y / 20th pct since 2010; passive bounce, no chase",
    },
    "db_cons": {
        "label": "Deutsche Bank Equity Pos (Pct)",
        "val": 18,
        "unit": "th pct",
        "date": "Nov–Dec 2026",
        "norm": 18,
        "note": "Near bottom of 16Y range Nov 20; Mega-Cap Tech 3.5Y low",
    },
    "vanda_ret": {
        "label": "VandaTrack Retail ex-AI ($B/mo)",
        "val": -1.53,
        "unit": "B",
        "date": "Nov–Dec 2026",
        "norm": 34,
        "note": "3rd-worst ex-AI month since 2012; NVDA +$4.38B; early Dec +$82M",
    },
    "aaii_spread": {
        "label": "AAII Bull−Bear Spread (pp)",
        "val": 8.0,
        "unit": "pp",
        "date": "Dec 3–10, 2026",
        "norm": 56,
        "note": "41.5% Bullish Dec 10; modestly above +6.5pp hist avg",
    },
}

DEFAULT_SECTOR_TAGS: dict[str, dict[str, str]] = {
    "XLK": {"gs_flow": "+1.4σ Rebound (TMT)", "desk_tag": "Buy-Dip / Short Cover"},
    "XLC": {"gs_flow": "+1.4σ Rebound (TMT)", "desk_tag": "Long Adds & Short Cover"},
    "XLF": {"gs_flow": "-1.5σ (99th Pct Sell)", "desk_tag": "Extreme Shorting (5:1)"},
    "XLP": {"gs_flow": "6-Wk Short Streak", "desk_tag": "Crowded Valuation Short"},
    "XLV": {"gs_flow": "Net Sold (Global)", "desk_tag": "Defensive Underweight"},
    "XLI": {"gs_flow": "AI Infra Pullback", "desk_tag": "Light Re-Risking"},
    "XLE": {"gs_flow": "Modest Overweight", "desk_tag": "Inflation / Macro Hedge"},
    "XLY": {"gs_flow": "Net Sold", "desk_tag": "Selective / TSLA Outflow"},
    "XLU": {"gs_flow": "Neutral / Power AI", "desk_tag": "Rate-Sensitive"},
    "XLRE": {"gs_flow": "Net Bought (Rebound)", "desk_tag": "Rate-Sensitive Bounce"},
    "XLB": {"gs_flow": "Schwab Top Net Buy", "desk_tag": "Cyclical Rotation"},
}

STRATEGISTS = [
    {
        "id": "VANDA",
        "firm": "Vanda Research",
        "leads": "Viraj Patel & VandaTrack / VxA Team",
        "flagship": "VandaTrack Daily Retail Flow & VandaXasset (VxA)",
        "cadence": "Daily (T+1)",
        "edge": "Proprietary retail turnover & net-purchase estimation across US single stocks & ETFs since 2012.",
        "metrics": [
            "Daily Net Retail Purchases ($M/$B) & 5D / 21D Moving Averages",
            "Single-Stock vs. Broad ETF vs. 2x/3x Leveraged ETF split",
            "Retail Breadth (% of top 500 actively traded US stocks net bought)",
            "Concentration Stress (Headline flow vs. ex-NVDA / ex-top-2 AI names)",
            "Cross-Asset VxA Positioning (CTA, Mutual Funds, Hedge Funds, Retail)",
        ],
        "threshold": "Divergence alert when top-2 stocks absorb >50% of inflows while broad breadth drops <40%.",
        "latest": "Ex-NVDA & Anthropic retail net sold -$1.53B in Nov (3rd-worst since 2012), masked by +$4.38B NVDA & +$712M ANT. Early Dec ex-AI turned +$82M; breadth improved 36% → 46%.",
        "proxy": "3x Leveraged ETF Bull Dollar-Volume Share (TQQQ+SOXL vs SQQQ+SOXS) + CFTC Non-Reportables.",
    },
    {
        "id": "CITADEL",
        "firm": "Citadel Securities",
        "leads": "Scott Rubner (Head of Equity & Equity Derivatives Strategy)",
        "flagship": "Global Market Intelligence (Flow of Funds & Citadel Pulse Index)",
        "cadence": "Weekly / Monthly Tactical Notes",
        "edge": "Market-maker visibility into US retail cash/ETF & options order flow, combined with mechanical CTA, Vol-Control, Dealer Gamma & Corporate Buyback plumbing.",
        "metrics": [
            "Systematic CTA Positioning (σ & 1Y pct) + 1W/1M Up/Flat/Down $B Flow Grid",
            "10% Volatility-Control Equity Allocation (%) & Realized Vol Lookback Roll-Off",
            "SPX Dealer Gamma ($B per 1% move) & Long/Short Gamma Flip Zone",
            "Corporate Buyback Open Window (% of S&P 500 weight outside blackout)",
            "Retail Cash/ETF Net Notional, Opening Put Premium, & Citadel Pulse Index (0–10)",
        ],
        "threshold": "Mechanical re-leveraging unlocks when extreme daily moves exit 20D/60D RV windows & SPX reclaims long-gamma zone.",
        "latest": "CTA at -2.9σ (10th pct, $18.1B covered); 10% Vol-Target cut 96%→35%; Buybacks 93%→97% peak Dec 14 (collapsing to 23% Jan 27); Pulse 1.6→3.5/10; Record $38B retail ETFs.",
        "proxy": "Live 10% Vol-Control Model, Multi-Horizon CTA Model, & IV−RV20 Spread.",
    },
    {
        "id": "UBS",
        "firm": "UBS",
        "leads": "Rebecca Cheong, Megan Pemati & Stella Hao (US Equity Derivative Strategy)",
        "flagship": "UBS Market Internal Insight (SPY/QQQ Intraday Recovery, VIX Cross-Asset Rank, Excess Flow, RMM & TDFs)",
        "cadence": "Weekly / Tactical Alerts",
        "edge": "4-pillar Market Internal Dynamic Model diagnosing inflection points via SPY/QQQ Intraday Recovery Scores, 15-min Excess Flow, VIX Cross-Asset Rank, Foreign-Listed US ETFs, UBS RMM Flow, Target Date Funds & Leveraged ETP rebalances.",
        "metrics": [
            "SPY 2M & 4M + QQQ 4M Intraday Recovery Scores (organic dip-buying vs. bearish fade)",
            "VIX Cross-Asset Rank (VIX vs. Rates, EUR, Oil OVX, Gold GVZ, HY Credit vol — >=90% capitulation)",
            "15-Min SPY & QQQ Excess Flow ($B) + Leveraged/Inverse ETP End-of-Day Rebalance ($B)",
            "Real-Money Demand: Foreign-Listed US ETFs (Z-score & buy streak), UBS RMM Flow & Target Date Funds ($B)",
            "Systematic & Hedge Positioning: Risk Control (daily BE), CTA Tracker (NH/NL, BB, MA), SPX Short Interest % & SPY P/C",
        ],
        "threshold": "SPY/QQQ Recovery Score <-5% = Bearish, >+5% = Bullish; VIX Cross-Asset Rank >=90% = Over-Hedged Capitulation (85%+ Elevated).",
        "latest": "Constructive recovery bias (Nov 27 & Dec 7): NOT a 2018Q4 setup — only SPY 4M (-9%) bearish while SPY 2M (+2%) & QQQ 4M (-2%) not bearish; VIX X-Asset Rank 87% (was 92%); Risk Control 53% (+$90-100B 1M buy); CTA -13%; Foreign ETFs 39d buy streak (+3.7x); TDF +$56B Nov / +$12B early Dec; SPX SI 2.36% (10Y high); Excess Flow improved -$63B→-$4B (SPX) & -$33B→+$3B (NDX). Expects systematic + real-money rally into year-end & HF re-risking in Jan 2027.",
        "proxy": "Dedicated UBS Internals Tab: Live SPY 2M/4M & QQQ 4M Recovery Score Proxy, Live VIX Cross-Asset Rank (VIX/MOVE/OVX/GVZ/FXE/HYG), Leveraged ETP Rebal & Death-Cross Monitor.",
    },
    {
        "id": "DB",
        "firm": "Deutsche Bank",
        "leads": "Parag Thatte & Binky Chadha (Global Equity Strategy)",
        "flagship": "Consolidated Equity Positioning (Z-Score) & Systematic vs. Discretionary Split",
        "cadence": "Weekly (Fridays)",
        "edge": "Industry-standard standardized Z-score composite decomposing aggregate equity positioning cleanly into Rules-Based Systematic vs. Fundamental Discretionary buckets.",
        "metrics": [
            "Consolidated Equity Positioning Z-Score & 16-Year Historical Percentile",
            "Systematic Strategies Sleeve: Vol-Control Funds, CTAs, Risk Parity",
            "Discretionary Investors Sleeve: CFTC Futures, Mutual Fund Beta, Surveys, Sector Weights",
            "Options Sentiment: 5D MA Net Call Volume (Calls minus Puts) & 3M Skew",
            "EPFR Weekly Global Cross-Asset Fund Flows (Equities, Bonds, MMFs, Tech)",
        ],
        "threshold": "Top/Bottom of historical band (±1.0σ / 10th & 90th pct) marks tactical inflection & asymmetric rebound/pullback risk.",
        "latest": "Dropped to sizeable underweight near bottom of 16-year range on Nov 20; Mega-Cap Growth & Tech hit 3.5-year underweight trough; strategists see washed-out positioning fueling 2027 recovery.",
        "proxy": "Live Composite Positioning Engine (50% Systematic Z / 50% Discretionary Z).",
    },
    {
        "id": "GS",
        "firm": "Goldman Sachs",
        "leads": "Prime Brokerage (Vincent Lin), Trading Desk (John Flood, Lee Coppersmith), Strategy (Ben Snider)",
        "flagship": "GS Prime Brokerage Book, US Equity Sentiment Indicator (SI) & Panic Index",
        "cadence": "Daily Desk / Weekly PB Monitor",
        "edge": "Deepest institutional hedge fund Prime Brokerage dataset (Gross/Net Leverage, L/S ratio, single-stock vs macro flows, 11-sector Z-scores) plus CTA flow desk models.",
        "metrics": [
            "Prime Book Gross (311.9%) & Net Leverage (71.4%) + 1Y/5Y Percentiles",
            "Fundamental L/S Net Leverage (45.0% Global / 49.7% US) & Beta-Adjusted Net",
            "US Equity Sentiment Indicator (SI: CFTC futures, HF/MF/Retail positioning)",
            "GS Panic Index (0–10 stress gauge: peaked 9.0–9.8 on Nov 20)",
            "Sector Flow Extremes & Short-Crowding Velocity (10Y trailing 4-week pct)",
        ],
        "threshold": "SI < -1.0 (stretched light) = bullish forward 6W return; SI > +1.0 = tactical headwind; Fast-money light vs. Slow-money full divergence.",
        "latest": "Overall Net Leverage 8th pct (Global Fund L/S 5th pct); SI fell to 36th pct. Sharpest rotation: TMT +1.4σ buying vs. Financials -1.5σ (99th pct 10Y selling, 5:1 shorts) & Staples 6-wk short streak.",
        "proxy": "CFTC Leveraged Funds vs. Asset Managers + 11 GICS Sector Volatility/Momentum Matrix.",
    },
    {
        "id": "MS",
        "firm": "Morgan Stanley",
        "leads": "Prime Brokerage / QDS (Nick Savone), Cross-Asset (Serena Tang), US Equity (Mike Wilson)",
        "flagship": "MS Prime Brokerage Global & US L/S Leverage + Flow Attribution (Active vs. Passive)",
        "cadence": "Weekly (Global Reflections / PB)",
        "edge": "Decomposes leverage changes into active risk-taking (fresh longs) vs. passive mark-to-market appreciation & short covering, plus factor crowding (Momentum, Mag7, Hyperscalers).",
        "metrics": [
            "US & Global L/S Equity Net Leverage & Gross Leverage (1Y & Since-2010 Percentiles)",
            "Rebound Quality Attribution (Active Long Buying vs. Passive MTM + Short Covering)",
            "Thematic Basket Flows (Hyperscalers, Mag 7, AI Adopters)",
            "Factor Positioning Percentiles (Momentum, Quality, Growth/Value)",
            "Cross-Asset Risk Appetite & Systematic De-risking Velocity",
        ],
        "threshold": "US L/S Net Leverage in bottom decile since 2010 (<40–42%) historically precedes positive 3M–12M SPX returns.",
        "latest": "US L/S Net Leverage bounced 39%→46% (7th pct 1Y / 20th pct since 2010), strictly passive/short-cover ('Still No Chase'). Funds sold $0.81 of Hyperscalers per $1 during rebound; Momentum net short (1st pct).",
        "proxy": "CFTC Leveraged Money % OI + Nasdaq-100 / S&P 500 Relative Drawdown & RSP/SPY Breadth.",
    },
    {
        "id": "BOFA",
        "firm": "Bank of America",
        "leads": "Michael Hartnett (The Flow Show), Jill Carey Hall (Client Flows), Savita Subramanian (SSI)",
        "flagship": "Bull & Bear Indicator (0–10), Global FMS Cash Rule, Sell Side Indicator (SSI), Client Flow Trends",
        "cadence": "Weekly (Bull & Bear / Client Flows) & Monthly (FMS / SSI)",
        "edge": "Longest-running contrarian sentiment & institutional survey franchise (200+ global CIOs), plus granular client-cohort equity flow split (Institutions, Hedge Funds, Private Clients, Buybacks).",
        "metrics": [
            "BofA Bull & Bear Indicator (0–10: 6 components — HF, Credit, Equity Flows, Breadth, FMS Cash, FMS Equity)",
            "Global FMS Cash Rule (Average cash % among ~200 global fund managers)",
            "Sell Side Indicator (SSI: Wall Street strategists' average recommended equity allocation)",
            "Weekly US Equity Client Flows: Institutional vs. Hedge Fund vs. Retail vs. Corporate Buybacks",
            "EPFR Global Fund Flows & Bear-Market Signposts (% triggered)",
        ],
        "threshold": "Bull & Bear <=2.0 = Contrarian Buy, >=8.0 = Contrarian Sell. FMS Cash <4.0% = Sell (<3.7% Hard Sell), >4.5% = Buy. SSI >58% = Sell.",
        "latest": "Bull & Bear eased to 6.5 (from 7.1, Neutral-Elevated). Nov FMS Cash fell to 3.6% (Sell rule active) with 41% net OW equities despite a record -25pp Tech cut. SSI ~57% (~1pp from Sell).",
        "proxy": "Composite Positioning Score (0–100) + HYG/LQD Credit Appetite + ICI Money Market Assets.",
    },
]


# ---------------------------------------------------------------------------
# HTTP fetching with urllib + curl fallback
# ---------------------------------------------------------------------------

def http_get_json(url: str, timeout: int = 25, retries: int = 2) -> tuple[Any, str]:
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=HTTP_HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw), "urllib"
        except Exception as exc:
            last_err = exc
            # Fallback to curl --http1.1 (matches us-recession-indicator-dashboard reliability)
            try:
                proc = subprocess.run(
                    [
                        "curl", "-fsSL", "--http1.1",
                        "--max-time", str(timeout),
                        "-A", HTTP_HEADERS["User-Agent"],
                        url,
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                return json.loads(proc.stdout), "curl/http1.1"
            except Exception as curl_exc:
                last_err = curl_exc
                if attempt < retries:
                    time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"Failed to fetch {url}: {last_err}")


def fetch_yf_ohlcv(symbol: str, range_str: str = "6y", timeout: int = 25, host_idx: int = 0) -> tuple[list[list[Any]], str]:
    """Return sorted deduplicated rows: [date, close, volume, open, high, low]."""
    enc = urllib.parse.quote(symbol)
    hosts = ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]
    last_err: Exception | None = None
    data: Any = None
    transport = "urllib"
    for attempt in range(4):
        host = hosts[(host_idx + attempt) % 2]
        url = f"https://{host}/v8/finance/chart/{enc}?range={range_str}&interval=1d"
        try:
            data, transport = http_get_json(url, timeout=timeout, retries=1)
            break
        except Exception as exc:
            last_err = exc
            time.sleep(1.0 * (attempt + 1))
    if data is None:
        raise RuntimeError(f"Yahoo Finance failed for {symbol}: {last_err}")

    results = (data.get("chart") or {}).get("result") or []
    if not results:
        raise RuntimeError(f"Yahoo Finance returned empty chart for {symbol}")
    res = results[0]
    ts = res.get("timestamp") or []
    q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    closes = q.get("close") or []
    vols = q.get("volume") or [None] * len(ts)
    opens = q.get("open") or [None] * len(ts)
    highs = q.get("high") or [None] * len(ts)
    lows = q.get("low") or [None] * len(ts)

    dedup: dict[str, list[Any]] = {}
    for t, c, v, o, h, l in zip(ts, closes, vols, opens, highs, lows):
        if c is None:
            continue
        d = datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")
        cf = round(float(c), 4)
        of = round(float(o), 4) if o is not None else cf
        hf = round(float(h), 4) if h is not None else cf
        lf = round(float(l), 4) if l is not None else cf
        vi = int(v) if v is not None else 0
        dedup[d] = [d, cf, vi, of, hf, lf]

    out = [dedup[d] for d in sorted(dedup.keys())]
    if not out:
        raise RuntimeError(f"No valid observations for {symbol}")
    return out, transport


def fetch_cftc_contract(code: str, limit: int = 560, timeout: int = 25) -> tuple[list[dict[str, Any]], str]:
    where = urllib.parse.quote(f"cftc_contract_market_code='{code}'")
    url = (
        f"https://publicreporting.cftc.gov/resource/gpe5-46if.json"
        f"?$where={where}&$order=report_date_as_yyyy_mm_dd%20DESC&$limit={limit}"
    )
    rows, transport = http_get_json(url, timeout=timeout)
    dedup: dict[str, dict[str, Any]] = {}
    for r in rows:
        dt = (r.get("report_date_as_yyyy_mm_dd") or "")[:10]
        if not dt:
            continue
        oi = float(r.get("open_interest_all", 0) or 0)
        if oi <= 0:
            continue
        am_l = float(r.get("asset_mgr_positions_long", 0) or 0)
        am_s = float(r.get("asset_mgr_positions_short", 0) or 0)
        lm_l = float(r.get("lev_money_positions_long", 0) or 0)
        lm_s = float(r.get("lev_money_positions_short", 0) or 0)
        dl_l = float(r.get("dealer_positions_long_all", 0) or 0)
        dl_s = float(r.get("dealer_positions_short_all", 0) or 0)
        nr_l = float(r.get("nonrept_positions_long_all", 0) or 0)
        nr_s = float(r.get("nonrept_positions_short_all", 0) or 0)
        dedup[dt] = {
            "date": dt,
            "oi": int(oi),
            "am_net": int(am_l - am_s),
            "am_pct": round((am_l - am_s) / oi * 100.0, 2),
            "lm_net": int(lm_l - lm_s),
            "lm_pct": round((lm_l - lm_s) / oi * 100.0, 2),
            "dl_net": int(dl_l - dl_s),
            "dl_pct": round((dl_l - dl_s) / oi * 100.0, 2),
            "nr_net": int(nr_l - nr_s),
            "nr_pct": round((nr_l - nr_s) / oi * 100.0, 2),
        }
    parsed = [dedup[d] for d in sorted(dedup.keys())]
    if not parsed:
        raise RuntimeError(f"CFTC returned 0 rows for contract {code}")
    return parsed, transport


# ---------------------------------------------------------------------------
# Fast Math & Quantitative Helpers (O(N))
# ---------------------------------------------------------------------------

def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def sma(vals: list[float | None], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    s = 0.0
    cnt = 0
    for i, v in enumerate(vals):
        if v is not None:
            s += v
            cnt += 1
        if i >= n:
            old = vals[i - n]
            if old is not None:
                s -= old
                cnt -= 1
        if i >= n - 1 and cnt == n:
            out[i] = s / n
    return out


def ema(vals: list[float | None], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(vals)
    k = 2.0 / (n + 1.0)
    seed: list[float] = []
    prev: float | None = None
    for i, v in enumerate(vals):
        if v is None:
            continue
        if prev is None:
            seed.append(v)
            if len(seed) == n:
                prev = sum(seed) / n
                out[i] = prev
        else:
            prev = v * k + prev * (1.0 - k)
            out[i] = prev
    return out


def realized_vol(closes: list[float | None], window: int) -> list[float | None]:
    rets: list[float | None] = [None] * len(closes)
    for i in range(1, len(closes)):
        c0, c1 = closes[i - 1], closes[i]
        if c0 is not None and c1 is not None and c0 > 0 and c1 > 0:
            rets[i] = math.log(c1 / c0)
    out: list[float | None] = [None] * len(closes)
    s = 0.0
    s2 = 0.0
    cnt = 0
    min_req = max(5, window - 2)
    for i in range(len(closes)):
        r = rets[i]
        if r is not None:
            s += r
            s2 += r * r
            cnt += 1
        if i >= window:
            old = rets[i - window]
            if old is not None:
                s -= old
                s2 -= old * old
                cnt -= 1
        if i >= window and cnt >= min_req:
            var = max(0.0, (s2 - (s * s) / cnt) / (cnt - 1))
            out[i] = math.sqrt(var) * math.sqrt(252.0) * 100.0
    return out


def rolling_z(series: list[float | None], window: int = 756) -> list[float | None]:
    """O(N) rolling Z-score with graceful None handling."""
    out: list[float | None] = [None] * len(series)
    s = 0.0
    s2 = 0.0
    cnt = 0
    min_req = min(60, max(10, window // 3))
    for i, v in enumerate(series):
        if v is not None:
            s += v
            s2 += v * v
            cnt += 1
        if i >= window:
            old = series[i - window]
            if old is not None:
                s -= old
                s2 -= old * old
                cnt -= 1
        if v is not None and cnt >= min_req:
            mu = s / cnt
            var = max(0.0, (s2 - (s * s) / cnt) / (cnt - 1))
            sd = math.sqrt(var)
            out[i] = round((v - mu) / sd, 3) if sd > 1e-9 else 0.0
    return out


def pct_rank(val: float | None, arr: list[float | None]) -> float:
    valid = [x for x in arr if x is not None]
    if not valid or val is None:
        return 50.0
    below = sum(1 for x in valid if x <= val)
    return round(below / len(valid) * 100.0, 1)


def zscore(val: float | None, arr: list[float | None]) -> float:
    valid = [x for x in arr if x is not None]
    if len(valid) < 5 or val is None:
        return 0.0
    mu = statistics.mean(valid)
    sd = statistics.stdev(valid)
    if sd <= 1e-12:
        return 0.0
    return round((val - mu) / sd, 2)


def classify_positioning_regime(score: float) -> dict[str, str]:
    if score < 25.0:
        return {"code": "washed", "label": "Washed-Out / Contrarian Buy", "pill": "pill-ok"}
    if score < 40.0:
        return {"code": "underweight", "label": "Underweight / Defensive", "pill": "pill-cool"}
    if score <= 60.0:
        return {"code": "neutral", "label": "Neutral / Balanced", "pill": "pill-neutral"}
    if score <= 75.0:
        return {"code": "overweight", "label": "Overweight / Constructive", "pill": "pill-warn"}
    return {"code": "stretched", "label": "Stretched / Crowded Risk", "pill": "pill-alert"}


def load_desk_benchmarks() -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, str]]]:
    desk = json.loads(json.dumps(DEFAULT_DESK_BENCHMARKS))
    sector_tags = json.loads(json.dumps(DEFAULT_SECTOR_TAGS))
    if BENCHMARKS_PATH.exists():
        try:
            raw = json.loads(BENCHMARKS_PATH.read_text(encoding="utf-8"))
            for k, v in (raw.get("desk_benchmarks") or {}).items():
                if k in desk and isinstance(v, dict):
                    desk[k].update(v)
            for k, v in (raw.get("sector_desk_tags") or {}).items():
                if isinstance(v, dict):
                    sector_tags[k] = {**sector_tags.get(k, {}), **v}
        except Exception as exc:
            print(f"[warn] Could not parse {BENCHMARKS_PATH}: {exc}", file=sys.stderr)
    return desk, sector_tags


def downsample_daily(rows: list[list[Any]], tail_daily: int = 70, step_early: int = 5) -> list[list[Any]]:
    """Keep full daily granularity for recent ~3M+ and weekly stride for older 5Y history to keep HTML compact."""
    if len(rows) <= tail_daily + 30:
        return rows
    head = rows[:-tail_daily:step_early]
    tail = rows[-tail_daily:]
    if head and tail and head[-1][0] == tail[0][0]:
        head = head[:-1]
    return head + tail


def downsample_weekly(rows: list[list[Any]], tail_weekly: int = 24, step_early: int = 3) -> list[list[Any]]:
    if len(rows) <= tail_weekly + 15:
        return rows
    head = rows[:-tail_weekly:step_early]
    tail = rows[-tail_weekly:]
    if head and tail and head[-1][0] == tail[0][0]:
        head = head[:-1]
    return head + tail


# ---------------------------------------------------------------------------
# Core Pipeline
# ---------------------------------------------------------------------------

def build_dataset(timeout: int = 25) -> dict[str, Any]:
    t0 = time.time()
    transports: dict[str, str] = {}
    cftc_data: dict[str, list[dict[str, Any]]] = {}
    yf_data: dict[str, list[list[Any]]] = {}

    yf_tasks: list[tuple[str, str]] = [(s, "6y") for s in YF_SYMBOLS_6Y] + [(s, "2y") for s in YF_SYMBOLS_2Y]
    print(f"Fetching {len(CFTC_CONTRACTS)} CFTC TFF contracts & {len(yf_tasks)} Yahoo Finance series...")
    errors: list[str] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        cftc_futs = {
            pool.submit(fetch_cftc_contract, code, 560, timeout): key
            for key, (code, _label) in CFTC_CONTRACTS.items()
        }
        for fut in concurrent.futures.as_completed(cftc_futs):
            key = cftc_futs[fut]
            try:
                rows, tr = fut.result()
                transports[f"CFTC:{key}"] = tr
                cftc_data[key] = rows
            except Exception as exc:
                errors.append(f"CFTC {key}: {exc}")

    for idx, (sym, rng) in enumerate(yf_tasks):
        try:
            rows, tr = fetch_yf_ohlcv(sym, range_str=rng, timeout=timeout, host_idx=idx)
            transports[f"YF:{sym}"] = tr
            yf_data[sym] = rows
        except Exception as exc:
            errors.append(f"YF {sym}: {exc}")
        time.sleep(0.12)

    for req_sym in ("^GSPC", "^NDX", "^VIX", "^VIX3M", "SPY", "RSP", "HYG", "LQD", "TLT"):
        if req_sym not in yf_data:
            raise RuntimeError(f"Required market feed {req_sym} failed: {errors}")
    for req_cftc in ("ES", "NQ", "RTY", "VIX"):
        if req_cftc not in cftc_data:
            raise RuntimeError(f"Required CFTC TFF contract {req_cftc} failed: {errors}")

    print(f"Fetched {len(cftc_data)} CFTC contracts & {len(yf_data)} Yahoo Finance series in {time.time() - t0:.1f}s")

    # Align daily series on ^GSPC calendar
    spx_rows = yf_data["^GSPC"]
    dates = [r[0] for r in spx_rows]
    spx = [float(r[1]) for r in spx_rows]
    spx_o = [float(r[3]) for r in spx_rows]
    spx_h = [float(r[4]) for r in spx_rows]
    spx_l = [float(r[5]) for r in spx_rows]

    def align(sym: str, col: int = 1) -> list[float | None]:
        mp = {r[0]: r[col] for r in yf_data.get(sym, [])}
        res: list[float | None] = []
        last: float | None = None
        for d in dates:
            if d in mp and mp[d] is not None:
                last = float(mp[d])
            res.append(last)
        return res

    ndx = align("^NDX", 1)
    vix = align("^VIX", 1)
    vix3m = align("^VIX3M", 1)
    skew = align("^SKEW", 1)
    spy = align("SPY", 1)
    spy_o, spy_h, spy_l = align("SPY", 3), align("SPY", 4), align("SPY", 5)
    qqq = align("QQQ", 1)
    qqq_o, qqq_h, qqq_l = align("QQQ", 3), align("QQQ", 4), align("QQQ", 5)
    rsp = align("RSP", 1)
    hyg = align("HYG", 1)
    lqd = align("LQD", 1)
    tlt = align("TLT", 1)
    ovx = align("^OVX", 1)
    gvz = align("^GVZ", 1)
    move = align("^MOVE", 1)
    fxe = align("FXE", 1)

    tqqq_c, tqqq_v = align("TQQQ", 1), align("TQQQ", 2)
    sqqq_c, sqqq_v = align("SQQQ", 1), align("SQQQ", 2)
    soxl_c, soxl_v = align("SOXL", 1), align("SOXL", 2)
    soxs_c, soxs_v = align("SOXS", 1), align("SOXS", 2)

    # 1. Realized Volatility & 10% Vol-Control Model
    rv20 = realized_vol(spx, 20)
    rv60 = realized_vol(spx, 60)
    tlt_rv20 = realized_vol(tlt, 20)
    fxe_rv20 = realized_vol(fxe, 20)
    hyg_rv20 = realized_vol(hyg, 20)

    vol_ctrl_alloc: list[float | None] = []
    for r20, r60 in zip(rv20, rv60):
        if r20 is None or r60 is None:
            vol_ctrl_alloc.append(None)
        else:
            eff_vol = max(r20, r60)
            vol_ctrl_alloc.append(round(clamp(10.0 / eff_vol * 100.0, 15.0, 150.0), 1))

    # 2. Systematic CTA Trend-Following Model (SPX & NDX)
    ema20 = ema(spx, 20)
    ema50 = ema(spx, 50)
    ema100 = ema(spx, 100)
    sma50 = sma(spx, 50)
    sma200 = sma(spx, 200)

    ndx_ema20 = ema(ndx, 20)
    ndx_ema50 = ema(ndx, 50)
    ndx_sma50 = sma(ndx, 50)
    ndx_sma200 = sma(ndx, 200)

    cta_signal: list[float | None] = []
    for i in range(len(spx)):
        if sma200[i] is None or rv20[i] is None or ema20[i] is None or ema50[i] is None or ema100[i] is None:
            cta_signal.append(None)
            continue
        p = spx[i]
        v_scale = max(rv60[i] or 15.0, 10.0) / 100.0
        s20 = math.tanh(((p / ema20[i]) - 1.0) / (v_scale * 0.25))
        s50 = math.tanh(((p / ema50[i]) - 1.0) / (v_scale * 0.40))
        s100 = math.tanh(((p / ema100[i]) - 1.0) / (v_scale * 0.55))
        s200 = math.tanh(((p / sma200[i]) - 1.0) / (v_scale * 0.70))
        cta_signal.append(round((0.30 * s20 + 0.30 * s50 + 0.20 * s100 + 0.20 * s200) * 100.0, 1))

    # 3. Options Vol Term Structure & IV - RV20
    vix_ratio: list[float | None] = []
    iv_rv_spread: list[float | None] = []
    for v, v3, r20 in zip(vix, vix3m, rv20):
        vix_ratio.append(round(v / v3, 3) if (v and v3) else None)
        iv_rv_spread.append(round(v - r20, 2) if (v is not None and r20 is not None) else None)

    # 4. Retail Speculation Proxy (3x Leveraged ETF Bull Dollar-Volume Share, 10D MA)
    bull_share_raw: list[float | None] = []
    for tc, tv, sc, sv, lc, lv, xc, xv in zip(
        tqqq_c, tqqq_v, sqqq_c, sqqq_v, soxl_c, soxl_v, soxs_c, soxs_v
    ):
        if None in (tc, tv, sc, sv, lc, lv, xc, xv):
            bull_share_raw.append(None)
            continue
        bull_dv = tc * tv + lc * lv
        bear_dv = sc * sv + xc * xv
        tot = bull_dv + bear_dv
        bull_share_raw.append((bull_dv / tot * 100.0) if tot > 0 else 50.0)

    bull_share_10d: list[float | None] = []
    for i in range(len(bull_share_raw)):
        w = [x for x in bull_share_raw[max(0, i - 9) : i + 1] if x is not None]
        bull_share_10d.append(round(sum(w) / len(w), 2) if len(w) >= 5 else None)

    # 5. Breadth (RSP/SPY) & Credit Appetite (HYG/LQD)
    rsp_spy = [round(r / s * 100.0, 3) if (r and s) else None for r, s in zip(rsp, spy)]
    hyg_lqd = [round(h / l * 100.0, 3) if (h and l) else None for h, l in zip(hyg, lqd)]

    # 6. UBS Market Internals (Rebecca Cheong Framework — Nov 27 & Dec 7, 2026):
    #    (a) SPY 2M (42D) & 4M (84D) + QQQ 4M (84D) Intraday Recovery Score Proxy
    def compute_irs_daily(
        opens: list[float | None],
        highs: list[float | None],
        lows: list[float | None],
        closes: list[float | None],
    ) -> list[float | None]:
        out: list[float | None] = []
        for o, h, l, c in zip(opens, highs, lows, closes):
            if None in (o, h, l, c):
                out.append(None)
                continue
            rng = h - l
            if rng > 1e-6:
                ibs = (2.0 * c - h - l) / rng  # [-1, +1] close location in day's range
                oc = (c - o) / rng             # [-1, +1] open-to-close direction
                out.append((0.60 * ibs + 0.40 * oc) * 100.0)
            else:
                out.append(0.0)
        return out

    spy_irs_daily = compute_irs_daily(spy_o, spy_h, spy_l, spy)
    qqq_irs_daily = compute_irs_daily(qqq_o, qqq_h, qqq_l, qqq)
    irs_2m = [round(x, 1) if x is not None else None for x in sma(spy_irs_daily, 42)]
    irs_4m = [round(x, 1) if x is not None else None for x in sma(spy_irs_daily, 84)]
    qqq_irs_4m = [round(x, 1) if x is not None else None for x in sma(qqq_irs_daily, 84)]

    recent_20_imp = [x for x in spy_irs_daily[-20:] if x is not None]
    dip_buys_20d = sum(1 for x in recent_20_imp if x > 25.0)
    rally_fades_20d = sum(1 for x in recent_20_imp if x < -25.0)

    i_last = len(dates) - 1
    i_5d = max(0, i_last - 5)
    i_20d = max(0, i_last - 20)

    #    (b) Live VIX Cross-Asset Rank (UBS Charts 6 & 7: VIX vs 10Y MOVE, EUR FXE, Oil OVX, Gold GVZ, HY Credit)
    def rolling_pct_1y(series: list[float | None], window: int = 252) -> list[float | None]:
        out: list[float | None] = [None] * len(series)
        for idx in range(len(series)):
            v = series[idx]
            if v is None:
                continue
            w = [x for x in series[max(0, idx - window + 1) : idx + 1] if x is not None]
            if len(w) >= 40:
                below = sum(1 for x in w if x <= v)
                out[idx] = round(below / len(w) * 100.0, 1)
        return out

    vix_p1y = rolling_pct_1y(vix, 252)
    move_p1y = rolling_pct_1y(move, 252)
    fxe_p1y = rolling_pct_1y(fxe_rv20, 252)
    ovx_p1y = rolling_pct_1y(ovx, 252)
    gvz_p1y = rolling_pct_1y(gvz, 252)
    hyg_p1y = rolling_pct_1y(hyg_rv20, 252)

    # Cross-asset relative VIX spread: VIX 1Y pct minus avg of non-equity vol 1Y pcts, ranked over 1Y
    vix_xasset_spread: list[float | None] = []
    for i in range(len(dates)):
        vp = vix_p1y[i]
        others = [p[i] for p in (move_p1y, fxe_p1y, ovx_p1y, gvz_p1y, hyg_p1y) if p[i] is not None]
        if vp is not None and len(others) >= 2:
            vix_xasset_spread.append(vp - (sum(others) / len(others)))
        else:
            vix_xasset_spread.append(None)

    vix_xasset_rank_series = rolling_pct_1y(vix_xasset_spread, 252)
    # Blend raw VIX 1Y pct (40%) + relative cross-asset rank (60%) so extreme VIX stress + cross-asset lead tracks UBS 85-95% capitulation
    vix_xasset_composite: list[float | None] = []
    for vp, xr in zip(vix_p1y, vix_xasset_rank_series):
        if vp is not None and xr is not None:
            vix_xasset_composite.append(round(0.40 * vp + 0.60 * xr, 1))
        elif vp is not None:
            vix_xasset_composite.append(vp)
        else:
            vix_xasset_composite.append(None)

    vix_xasset_now = vix_xasset_composite[i_last] if vix_xasset_composite[i_last] is not None else 50.0
    vix_xasset_table = [
        {"asset": "SPX Equity (VIX)", "level": round(vix[i_last] or 0.0, 1), "pct1y": vix_p1y[i_last] or 50.0},
        {"asset": "10Y Rates (MOVE)", "level": round(move[i_last] or 0.0, 1), "pct1y": move_p1y[i_last] or 50.0},
        {"asset": "EUR FX (FXE 20D RV)", "level": round(fxe_rv20[i_last] or 0.0, 1), "pct1y": fxe_p1y[i_last] or 50.0},
        {"asset": "Crude Oil (OVX)", "level": round(ovx[i_last] or 0.0, 1), "pct1y": ovx_p1y[i_last] or 50.0},
        {"asset": "Gold (GVZ)", "level": round(gvz[i_last] or 0.0, 1), "pct1y": gvz_p1y[i_last] or 50.0},
        {"asset": "HY Credit (HYG 20D RV)", "level": round(hyg_rv20[i_last] or 0.0, 1), "pct1y": hyg_p1y[i_last] or 50.0},
    ]
    vix_xasset_1y = [
        [dates[i], round(vix[i], 1), vix_xasset_composite[i]]
        for i in range(max(0, len(dates) - 252), len(dates))
        if vix[i] is not None and vix_xasset_composite[i] is not None
    ]

    #    (c) Indicative Leveraged/Inverse ETP Daily Rebalance Flow (UBS Chart 14 proxy, $B)
    spy_1d = ((spy[i_last] / spy[i_last - 1]) - 1.0) if (spy[i_last] and spy[i_last - 1]) else 0.0
    qqq_1d = ((qqq[i_last] / qqq[i_last - 1]) - 1.0) if (qqq[i_last] and qqq[i_last - 1]) else spy_1d
    soxl_1d = ((soxl_c[i_last] / soxl_c[i_last - 1]) - 1.0) / 3.0 if (soxl_c[i_last] and soxl_c[i_last - 1]) else qqq_1d
    # Effective L*(L-1) ~ 5.2x on blended 2x/3x ETP buckets matching UBS Chart 14 AUM ($23.9B Index, $60B QQQ/Tech, $18.8B Semis, $9.2B Sectors)
    etp_rebal_idx = round(23.9 * 5.2 * spy_1d, 2)
    etp_rebal_qqq = round(60.0 * 5.2 * qqq_1d, 2)
    etp_rebal_semi = round(18.8 * 6.0 * soxl_1d, 2)
    etp_rebal_sec = round(9.2 * 4.0 * spy_1d, 2)
    etp_rebal_total = round(etp_rebal_idx + etp_rebal_qqq + etp_rebal_semi + etp_rebal_sec, 2)

    #    (d) Simultaneous Death Cross & Risk Parity Equity/Bond Vol Ratio
    def death_cross_stats(px: list[float | None], ma50: list[float | None], ma200: list[float | None]) -> list[float]:
        spot = px[i_last] or 0.0
        m50 = ma50[i_last] or spot
        m200 = ma200[i_last] or spot
        sp_now = ((m50 / m200) - 1.0) * 100.0 if m200 else 0.0
        m50_prev = ma50[i_20d] or m50
        m200_prev = ma200[i_20d] or m200
        sp_prev = ((m50_prev / m200_prev) - 1.0) * 100.0 if m200_prev else sp_now
        return [round(spot, 1), round(m50, 1), round(m200, 1), round(sp_now, 2), round(sp_prev, 2)]

    spx_dc = death_cross_stats(spx, sma50, sma200)
    ndx_dc = death_cross_stats(ndx, ndx_sma50, ndx_sma200)
    tlt_rv_now = round(tlt_rv20[i_last], 1) if tlt_rv20[i_last] is not None else 12.0
    spx_rv_now = round(rv20[i_last], 2) if rv20[i_last] is not None else 15.0
    rp_vol_ratio = round(spx_rv_now / tlt_rv_now, 2) if tlt_rv_now > 0 else 1.5

    # 7. CFTC TFF Weekly Analytics
    cftc_summary: dict[str, dict[str, Any]] = {}
    cftc_weekly_compact: dict[str, list[list[Any]]] = {}
    for key in ("ES", "NQ", "RTY", "VIX"):
        rows = cftc_data[key]
        am_pcts = [r["am_pct"] for r in rows]
        lm_pcts = [r["lm_pct"] for r in rows]
        nr_pcts = [r["nr_pct"] for r in rows]
        latest = rows[-1]
        prev = rows[-2] if len(rows) > 1 else latest
        cftc_summary[key] = {
            "date": latest["date"],
            "oi": latest["oi"],
            "am_net": latest["am_net"],
            "am_pct": latest["am_pct"],
            "am_1w_chg": round(latest["am_pct"] - prev["am_pct"], 2),
            "am_z5y": zscore(latest["am_pct"], am_pcts[-260:]),
            "am_pct10y": pct_rank(latest["am_pct"], am_pcts),
            "am_pct1y": pct_rank(latest["am_pct"], am_pcts[-52:]),
            "lm_net": latest["lm_net"],
            "lm_pct": latest["lm_pct"],
            "lm_1w_chg": round(latest["lm_pct"] - prev["lm_pct"], 2),
            "lm_z5y": zscore(latest["lm_pct"], lm_pcts[-260:]),
            "lm_pct10y": pct_rank(latest["lm_pct"], lm_pcts),
            "lm_pct1y": pct_rank(latest["lm_pct"], lm_pcts[-52:]),
            "nr_net": latest["nr_net"],
            "nr_pct": latest["nr_pct"],
            "nr_pct10y": pct_rank(latest["nr_pct"], nr_pcts),
        }
        full_5y = [[r["date"], round(r["am_pct"], 1), round(r["lm_pct"], 1), round(r["nr_pct"], 1)] for r in rows[-265:]]
        cftc_weekly_compact[key] = downsample_weekly(full_5y, tail_weekly=24, step_early=3)

    # Forward-fill CFTC weekly into daily dates
    def ffill_cftc(key: str, field: str) -> list[float | None]:
        rows = cftc_data[key]
        idx = 0
        out: list[float | None] = []
        cur: float | None = None
        for d in dates:
            while idx < len(rows) and rows[idx]["date"] <= d:
                cur = rows[idx][field]
                idx += 1
            out.append(cur)
        return out

    es_am_d = ffill_cftc("ES", "am_pct")
    es_lm_d = ffill_cftc("ES", "lm_pct")
    nq_am_d = ffill_cftc("NQ", "am_pct")
    nq_lm_d = ffill_cftc("NQ", "lm_pct")
    vx_lm_d = ffill_cftc("VIX", "lm_pct")

    am_comb = [round((a + b) / 2.0, 2) if (a is not None and b is not None) else None for a, b in zip(es_am_d, nq_am_d)]
    lm_comb = [round((a + b) / 2.0, 2) if (a is not None and b is not None) else None for a, b in zip(es_lm_d, nq_lm_d)]
    vx_risk_on = [-x if x is not None else None for x in vx_lm_d]
    vix_term_bull = [round(1.0 / r, 4) if (r and r > 0) else None for r in vix_ratio]

    # 8. Composite US Equity Positioning Engine (50% Systematic / 50% Discretionary)
    z_cta = rolling_z(cta_signal, 756)
    z_volctrl = rolling_z(vol_ctrl_alloc, 756)
    z_vixterm = rolling_z(vix_term_bull, 756)
    z_vxcarry = rolling_z(vx_risk_on, 756)
    z_am = rolling_z(am_comb, 756)
    z_lm = rolling_z(lm_comb, 756)
    z_retail = rolling_z(bull_share_10d, 756)
    z_credit = rolling_z(hyg_lqd, 756)

    sys_z: list[float | None] = []
    disc_z: list[float | None] = []
    comp_z: list[float | None] = []
    comp_score: list[float | None] = []

    for i in range(len(dates)):
        s_parts = [(z_cta[i], 0.40), (z_volctrl[i], 0.35), (z_vixterm[i], 0.15), (z_vxcarry[i], 0.10)]
        s_valid = [(v, w) for v, w in s_parts if v is not None]
        sz = sum(v * w for v, w in s_valid) / sum(w for _, w in s_valid) if s_valid else None

        d_parts = [(z_lm[i], 0.30), (z_am[i], 0.25), (z_retail[i], 0.25), (z_credit[i], 0.20)]
        d_valid = [(v, w) for v, w in d_parts if v is not None]
        dz = sum(v * w for v, w in d_valid) / sum(w for _, w in d_valid) if d_valid else None

        if sz is not None and dz is not None:
            cz = 0.50 * sz + 0.50 * dz
            sc = 50.0 * (1.0 + math.erf(cz / (math.sqrt(2.0) * 1.15)))
            sys_z.append(round(sz, 2))
            disc_z.append(round(dz, 2))
            comp_z.append(round(cz, 2))
            comp_score.append(round(clamp(sc, 1.0, 99.0), 1))
        else:
            sys_z.append(None)
            disc_z.append(None)
            comp_z.append(None)
            comp_score.append(None)

    # 9. Sector Rotation & Crowding (11 GICS ETFs)
    desk_benchmarks, sector_tags = load_desk_benchmarks()
    spy_map = {r[0]: float(r[1]) for r in yf_data["SPY"]}
    sectors: list[dict[str, Any]] = []
    for sym, name in SECTOR_META:
        rows = yf_data.get(sym, [])
        if len(rows) < 65:
            continue
        c = [float(r[1]) for r in rows]
        r1w = (c[-1] / c[-6] - 1.0) * 100.0
        r1m = (c[-1] / c[-22] - 1.0) * 100.0
        r3m = (c[-1] / c[-64] - 1.0) * 100.0
        spy_now = spy_map.get(rows[-1][0], spy[i_last] or 1.0)
        spy_1m = spy_map.get(rows[-22][0], spy[max(0, i_last - 21)] or spy_now)
        rel_1m = r1m - ((spy_now / spy_1m - 1.0) * 100.0)
        rv_20_val = realized_vol(c, 20)[-1]
        hi52 = max(c[-252:])
        lo52 = min(c[-252:])
        pos52 = ((c[-1] - lo52) / (hi52 - lo52) * 100.0) if hi52 > lo52 else 50.0
        tags = sector_tags.get(sym, {})
        sectors.append({
            "ticker": sym,
            "name": name,
            "price": round(c[-1], 2),
            "r1w": round(r1w, 2),
            "r1m": round(r1m, 2),
            "r3m": round(r3m, 2),
            "rel1m": round(rel_1m, 2),
            "rv20": round(rv_20_val, 1) if rv_20_val is not None else None,
            "pos52": round(pos52, 1),
            "gs_flow": tags.get("gs_flow", "Neutral"),
            "desk_tag": tags.get("desk_tag", "Market Weight"),
        })

    # 10. Compact 5Y daily series & UBS IRS series
    n_5y = min(1260, len(dates))
    start_idx = len(dates) - n_5y
    daily_full: list[list[Any]] = []
    ubs_irs_full: list[list[Any]] = []
    for i in range(start_idx, len(dates)):
        daily_full.append([
            dates[i],
            round(spx[i], 1),
            round(vix[i], 1) if vix[i] is not None else None,
            round(vix3m[i], 1) if vix3m[i] is not None else None,
            round(skew[i], 1) if skew[i] is not None else None,
            round(rv20[i], 1) if rv20[i] is not None else None,
            round(rv60[i], 1) if rv60[i] is not None else None,
            vol_ctrl_alloc[i],
            cta_signal[i],
            bull_share_10d[i],
            round(rsp_spy[i], 2) if rsp_spy[i] is not None else None,
            comp_score[i],
            comp_z[i],
            sys_z[i],
            disc_z[i],
        ])
        if irs_2m[i] is not None and irs_4m[i] is not None:
            ubs_irs_full.append([dates[i], round(spx[i], 1), irs_2m[i], irs_4m[i], qqq_irs_4m[i]])

    daily_compact = downsample_daily(daily_full, tail_daily=75, step_early=5)
    ubs_irs_compact = downsample_daily(ubs_irs_full, tail_daily=75, step_early=5)
    vix_xasset_compact = downsample_daily(vix_xasset_1y, tail_daily=60, step_early=2)

    # 65-day SPX log returns for Vol-Control Roll-Off Simulator
    spx_rets_65 = [
        round(math.log(spx[i] / spx[i - 1]) * 100.0, 2)
        for i in range(max(1, len(spx) - 65), len(spx))
    ]
    spx_dates_65 = dates[max(1, len(spx) - 65) :]

    # Summary KPIs & Regime
    spx_52w_hi = max(spx[-252:])
    spx_dd = round((spx[i_last] / spx_52w_hi - 1.0) * 100.0, 2)
    ndx_52w_hi = max([x for x in ndx[-252:] if x is not None])
    ndx_dd = round(((ndx[i_last] or ndx_52w_hi) / ndx_52w_hi - 1.0) * 100.0, 2)

    comp_valid = [x for x in comp_score[-1260:] if x is not None]
    vc_valid = [x for x in vol_ctrl_alloc[-1260:] if x is not None]
    cta_valid = [x for x in cta_signal[-1260:] if x is not None]
    ret_valid = [x for x in bull_share_10d[-1260:] if x is not None]

    comp_now = comp_score[i_last] if comp_score[i_last] is not None else 50.0
    comp_prev_1w = comp_score[i_5d] if comp_score[i_5d] is not None else comp_now
    regime = classify_positioning_regime(comp_now)

    # Sync live UBS SPY 4M/2M & QQQ 4M IRS into desk_benchmarks default (Rebecca Cheong Chart 2 bands: >+5% Bullish, <-5% Bearish)
    irs_4m_now = irs_4m[i_last] if irs_4m[i_last] is not None else 0.0
    irs_2m_now = irs_2m[i_last] if irs_2m[i_last] is not None else 0.0
    qqq_4m_now = qqq_irs_4m[i_last] if qqq_irs_4m[i_last] is not None else 0.0
    if "ubs_irs" in desk_benchmarks:
        desk_benchmarks["ubs_irs"]["val"] = irs_4m_now
        desk_benchmarks["ubs_irs"]["date"] = f"{dates[i_last]} (Live SPY)"
        desk_benchmarks["ubs_irs"]["norm"] = round(clamp((irs_4m_now + 15.0) / 30.0 * 100.0, 5.0, 95.0), 0)
        ubs_state_txt = "Bullish (>+5%)" if irs_4m_now >= 5.0 else ("Not Bearish (-5% to +5%)" if irs_4m_now >= -5.0 else "Bearish (<-5%)")
        desk_benchmarks["ubs_irs"]["note"] = (
            f"{ubs_state_txt}; SPY 2M {irs_2m_now:+.1f}% · QQQ 4M {qqq_4m_now:+.1f}% · VIX X-Asset {vix_xasset_now:.0f}%"
        )

    summary = {
        "as_of": dates[i_last],
        "cftc_as_of": cftc_summary["ES"]["date"],
        "spx": round(spx[i_last], 2),
        "spx_1d_pct": round((spx[i_last] / spx[i_last - 1] - 1.0) * 100.0, 2),
        "spx_1w_pct": round((spx[i_last] / spx[i_5d] - 1.0) * 100.0, 2),
        "spx_dd_52w": spx_dd,
        "spx_52w_hi": round(spx_52w_hi, 2),
        "ndx": round(ndx[i_last] or 0.0, 2),
        "ndx_dd_52w": ndx_dd,
        "vix": round(vix[i_last] or 0.0, 2),
        "vix3m": round(vix3m[i_last] or 0.0, 2),
        "vix_ratio": vix_ratio[i_last],
        "skew": round(skew[i_last] or 0.0, 1),
        "rv20": round(rv20[i_last] or 0.0, 2),
        "rv60": round(rv60[i_last] or 0.0, 2),
        "iv_rv_spread": iv_rv_spread[i_last],
        "vol_ctrl_alloc": vol_ctrl_alloc[i_last],
        "vol_ctrl_1w_ago": vol_ctrl_alloc[i_5d],
        "vol_ctrl_pct5y": pct_rank(vol_ctrl_alloc[i_last], vc_valid),
        "cta_signal": cta_signal[i_last],
        "cta_1w_ago": cta_signal[i_5d],
        "cta_pct5y": pct_rank(cta_signal[i_last], cta_valid),
        "retail_bull_share": bull_share_10d[i_last],
        "retail_bull_pct5y": pct_rank(bull_share_10d[i_last], ret_valid),
        "rsp_spy": round(rsp_spy[i_last] or 0.0, 2),
        "hyg_lqd": round(hyg_lqd[i_last] or 0.0, 2),
        "comp_score": comp_now,
        "comp_score_1w_chg": round(comp_now - comp_prev_1w, 1),
        "comp_z": comp_z[i_last],
        "sys_z": sys_z[i_last],
        "disc_z": disc_z[i_last],
        "comp_pct5y": pct_rank(comp_now, comp_valid),
        "regime": regime,
        "cta_pivots": {
            "spx_short_20d": round(ema20[i_last] or spx[i_last], 1),
            "spx_med_50d": round(ema50[i_last] or spx[i_last], 1),
            "spx_med_100d": round(ema100[i_last] or spx[i_last], 1),
            "spx_long_200d": round(sma200[i_last] or spx[i_last], 1),
            "ndx_short_20d": round(ndx_ema20[i_last] or (ndx[i_last] or 0.0), 1),
            "ndx_med_50d": round(ndx_ema50[i_last] or (ndx[i_last] or 0.0), 1),
            "ndx_long_200d": round(ndx_sma200[i_last] or (ndx[i_last] or 0.0), 1),
        },
        "pillar_z": {
            "cta": round(z_cta[i_last] or 0.0, 2),
            "vol_ctrl": round(z_volctrl[i_last] or 0.0, 2),
            "vix_term": round(z_vixterm[i_last] or 0.0, 2),
            "vix_carry": round(z_vxcarry[i_last] or 0.0, 2),
            "cftc_lm": round(z_lm[i_last] or 0.0, 2),
            "cftc_am": round(z_am[i_last] or 0.0, 2),
            "retail_lev": round(z_retail[i_last] or 0.0, 2),
            "credit": round(z_credit[i_last] or 0.0, 2),
        },
    }

    ubs_payload = {
        "as_of": dates[i_last],
        "irs_2m": irs_2m_now,
        "irs_4m": irs_4m_now,
        "qqq_irs_4m": qqq_4m_now,
        "irs_2m_1w_ago": irs_2m[i_5d] if irs_2m[i_5d] is not None else irs_2m_now,
        "irs_4m_1w_ago": irs_4m[i_5d] if irs_4m[i_5d] is not None else irs_4m_now,
        "dip_buys_20d": dip_buys_20d,
        "rally_fades_20d": rally_fades_20d,
        "vix_xasset_rank": vix_xasset_now,
        "vix_xasset_table": vix_xasset_table,
        "vix_xasset_series": vix_xasset_compact,
        "etp_rebal": {
            "total_bn": etp_rebal_total,
            "index_bn": etp_rebal_idx,
            "qqq_tech_bn": round(etp_rebal_qqq + etp_rebal_semi, 2),
            "semis_bn": etp_rebal_semi,
            "sectors_bn": etp_rebal_sec,
            "spy_1d_pct": round(spy_1d * 100.0, 2),
            "qqq_1d_pct": round(qqq_1d * 100.0, 2),
        },
        "spx_dc": spx_dc,
        "ndx_dc": ndx_dc,
        "tlt_rv20": tlt_rv_now,
        "rp_vol_ratio": rp_vol_ratio,
        "irs_series": ubs_irs_compact,
        "desk_highlights": {
            "as_of": "Nov 27 & Dec 7, 2026",
            "stance": "Constructive / Recovery Bias (Not 2018Q4)",
            "risk_control": "53% (5th pct 1Y; BE 1.12%; +$90-100B 1M buy on 50bps/d)",
            "cta": "-13% (3rd pct 1Y; asymmetric to buy; ES1 buys 7595-7636)",
            "vix_xasset_ubs": "87% Dec 7 (hit 92% capitulation Nov 25)",
            "foreign_etfs": "39 consecutive buy days (+3.7x Z-score; Europe +4.3x)",
            "tdf_flows": "+$56B Nov + $12B first 4d Dec (2.5x 2018 SPX ratio)",
            "spx_si_pc": "SPX Short Int 2.36% (10Y High) · SPY P/C 1.52x",
            "excess_flow": "SPX improved -$63B → -$4B; Nasdaq flipped -$33B → +$3B (Dec 7)",
            "rmm_flow": "71% buy-the-dip freq (Nov); modest 2d dip-sell (34%-tile Dec 7)",
        },
    }

    # Build clean 10-row Scorecard (used by Email Digest, GitHub Step Summary & Overview)
    def sig_by_val(val: float, low_ok: float, high_alert: float, invert: bool = False) -> dict[str, str]:
        if not invert:
            if val <= low_ok:
                return {"code": "washed", "label": "Light / Reset", "pill": "pill-ok"}
            if val >= high_alert:
                return {"code": "stretched", "label": "Stretched", "pill": "pill-alert"}
            return {"code": "neutral", "label": "Neutral", "pill": "pill-neutral"}
        else:
            if val <= low_ok:
                return {"code": "alert", "label": "Bearish / Stress", "pill": "pill-alert"}
            if val >= high_alert:
                return {"code": "ok", "label": "Supportive", "pill": "pill-ok"}
            return {"code": "warn", "label": "Not Bearish / Watch", "pill": "pill-warn"}

    scorecard = [
        {
            "key": "composite",
            "pillar": "Composite",
            "label": "US Equity Positioning Score (DB Style)",
            "display_val": f"{summary['comp_score']:.1f} / 100 ({summary['comp_z']:+.2f}σ)",
            "detail": f"{summary['comp_pct5y']:.1f}th pct 5Y · Sys {summary['sys_z']:+.2f}σ vs Disc {summary['disc_z']:+.2f}σ",
            "signal": regime,
        },
        {
            "key": "vol_ctrl",
            "pillar": "Systematic",
            "label": "10% Vol-Control Equity Allocation",
            "display_val": f"{summary['vol_ctrl_alloc']:.1f}% ({summary['vol_ctrl_pct5y']:.0f}th pct 5Y)",
            "detail": f"SPX RV20 {summary['rv20']:.1f}% · RV60 {summary['rv60']:.1f}% (1W ago {summary['vol_ctrl_1w_ago']:.1f}%)",
            "signal": sig_by_val(summary["vol_ctrl_alloc"], 45.0, 90.0),
        },
        {
            "key": "cta",
            "pillar": "Systematic",
            "label": "Multi-Horizon CTA Trend Signal",
            "display_val": f"{summary['cta_signal']:+.1f}% ({summary['cta_pct5y']:.0f}th pct 5Y)",
            "detail": f"SPX {summary['spx']:,.0f} vs 20D {summary['cta_pivots']['spx_short_20d']:,.0f} / 200D {summary['cta_pivots']['spx_long_200d']:,.0f}",
            "signal": sig_by_val(summary["cta_signal"], -25.0, 55.0),
        },
        {
            "key": "vix_plumbing",
            "pillar": "Options / Vol",
            "label": "VIX Term Structure & IV−RV20",
            "display_val": f"VIX {summary['vix']:.1f} · Ratio {summary['vix_ratio']:.2f}x",
            "detail": f"VIX3M {summary['vix3m']:.1f} · IV−RV20 {summary['iv_rv_spread']:+.1f} pts · SKEW {summary['skew']:.0f}",
            "signal": sig_by_val(summary["vix_ratio"] or 0.9, 0.85, 1.00, invert=False),
        },
        {
            "key": "ubs_irs",
            "pillar": "UBS Internals",
            "label": "UBS SPY 4M/2M & QQQ 4M Recovery Score",
            "display_val": f"SPY {ubs_payload['irs_4m']:+.1f}% / {ubs_payload['irs_2m']:+.1f}% · QQQ {qqq_4m_now:+.1f}%",
            "detail": f"UBS scale: >+5% Bullish · -5%..+5% Not Bearish · <-5% Bearish (20D: {dip_buys_20d} dip-buys vs {rally_fades_20d} fades)",
            "signal": sig_by_val(ubs_payload["irs_4m"], -5.0, 5.0, invert=True),
        },
        {
            "key": "ubs_xasset",
            "pillar": "UBS Internals",
            "label": "UBS VIX Cross-Asset Rank & Death Cross",
            "display_val": f"VIX Rank {vix_xasset_now:.0f}% · NDX DC {ndx_dc[3]:+.2f}%",
            "detail": f"VIX vs MOVE/OVX/GVZ/FXE/HYG (>=90% Capitulation / Over-Hedged) · Est ETP Rebal {etp_rebal_total:+.1f}B",
            "signal": {"code": "ok", "label": "Over-Hedged / Cap", "pill": "pill-ok"} if vix_xasset_now >= 85.0 else ({"code": "warn", "label": "Elevated Vol", "pill": "pill-warn"} if vix_xasset_now >= 70.0 else {"code": "neutral", "label": "Normal", "pill": "pill-neutral"}),
        },
        {
            "key": "cftc_es_am",
            "pillar": "CFTC Slow Money",
            "label": "CFTC ES Asset Managers Net % OI",
            "display_val": f"{cftc_summary['ES']['am_pct']:+.1f}% OI ({cftc_summary['ES']['am_pct10y']:.0f}th pct 10Y)",
            "detail": f"{cftc_summary['ES']['am_net']:+,} contracts · 1W {cftc_summary['ES']['am_1w_chg']:+.2f}pp (as of {cftc_summary['ES']['date']})",
            "signal": sig_by_val(cftc_summary["ES"]["am_pct10y"], 25.0, 75.0),
        },
        {
            "key": "cftc_es_lm",
            "pillar": "CFTC Fast Money",
            "label": "CFTC ES Leveraged Funds Net % OI",
            "display_val": f"{cftc_summary['ES']['lm_pct']:+.1f}% OI ({cftc_summary['ES']['lm_pct10y']:.0f}th pct 10Y)",
            "detail": f"NQ Lev Funds {cftc_summary['NQ']['lm_pct']:+.1f}% ({cftc_summary['NQ']['lm_pct10y']:.0f}th pct 10Y)",
            "signal": sig_by_val(cftc_summary["ES"]["lm_pct10y"], 25.0, 75.0),
        },
        {
            "key": "retail_lev",
            "pillar": "Retail / Flows",
            "label": "3x Leveraged ETF Bull Share (10D MA)",
            "display_val": f"{summary['retail_bull_share']:.1f}% ({summary['retail_bull_pct5y']:.0f}th pct 5Y)",
            "detail": "TQQQ+SOXL vs SQQQ+SOXS dollar-volume bull share · CFTC ES Non-Rept "
            f"{cftc_summary['ES']['nr_pct']:+.1f}% OI",
            "signal": sig_by_val(summary["retail_bull_pct5y"], 25.0, 75.0),
        },
        {
            "key": "breadth_credit",
            "pillar": "Breadth & Credit",
            "label": "RSP/SPY Breadth & HYG/LQD Credit",
            "display_val": f"RSP/SPY {summary['rsp_spy']:.2f} · HYG/LQD {summary['hyg_lqd']:.2f}",
            "detail": f"SPX 52W DD {summary['spx_dd_52w']:+.1f}% · NDX 52W DD {summary['ndx_dd_52w']:+.1f}%",
            "signal": sig_by_val(summary["spx_dd_52w"], -10.0, -3.0, invert=True),
        },
    ]

    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc + timedelta(hours=8)

    return {
        "meta": {
            "title": "US Equities Market Positioning Monitor",
            "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "generated_at_hkt": now_hkt.strftime("%Y-%m-%d %H:%M HKT"),
            "repo_owner": REPO_OWNER,
            "repo_name": REPO_NAME,
            "workflow_file": WORKFLOW_FILE,
            "dashboard_url": DASHBOARD_URL,
            "series_count": len(cftc_data) + len(yf_data),
            "transports": transports,
        },
        "summary": summary,
        "ubs": ubs_payload,
        "cftc_summary": cftc_summary,
        "cftc_weekly": cftc_weekly_compact,
        "daily_cols": [
            "date", "spx", "vix", "vix3m", "skew", "rv20", "rv60",
            "vol_ctrl", "cta", "retail_bull", "rsp_spy",
            "comp_score", "comp_z", "sys_z", "disc_z",
        ],
        "daily": daily_compact,
        "sectors": sectors,
        "spx_rets_65": spx_rets_65,
        "spx_dates_65": spx_dates_65,
        "scorecard": scorecard,
        "desk_benchmarks": desk_benchmarks,
        "strategists": STRATEGISTS,
    }


# ---------------------------------------------------------------------------
# Email HTML Renderer (Gmail-safe inline styles)
# ---------------------------------------------------------------------------

def render_weekly_email_html(dataset: dict[str, Any]) -> str:
    meta = dataset["meta"]
    s = dataset["summary"]
    u = dataset["ubs"]
    cftc = dataset["cftc_summary"]
    regime = s["regime"]

    pill_styles = {
        "pill-ok": ("#064e3b", "#6ee7b7", "#10b981"),
        "pill-cool": ("#1e3a5f", "#7dd3fc", "#38bdf8"),
        "pill-neutral": ("#334155", "#e2e8f0", "#94a3b8"),
        "pill-warn": ("#78350f", "#fcd34d", "#f59e0b"),
        "pill-alert": ("#7f1d1d", "#fca5a5", "#f43f5e"),
    }

    def badge_html(sig: dict[str, str]) -> str:
        bg, fg, bd = pill_styles.get(sig.get("pill", "pill-neutral"), ("#334155", "#e2e8f0", "#94a3b8"))
        return (
            f'<span style="display:inline-block;padding:2px 8px;border-radius:999px;'
            f'background:{bg};color:{fg};border:1px solid {bd};font-size:11px;font-weight:700;'
            f'white-space:nowrap;">{html.escape(sig["label"])}</span>'
        )

    scorecard_rows = []
    for row in dataset["scorecard"]:
        scorecard_rows.append(
            f'<tr>'
            f'<td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#475569;font-weight:600;">{html.escape(row["pillar"])}</td>'
            f'<td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#0f172a;font-weight:700;">{html.escape(row["label"])}'
            f'<div style="font-size:11px;font-weight:400;color:#64748b;margin-top:2px;">{html.escape(row["detail"])}</div></td>'
            f'<td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#0f172a;font-family:monospace;font-weight:700;text-align:right;white-space:nowrap;">{html.escape(row["display_val"])}</td>'
            f'<td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;text-align:center;">{badge_html(row["signal"])}</td>'
            f'</tr>'
        )

    # Top 3 & Bottom 3 GICS sectors by 1M relative return vs SPY
    sorted_sec = sorted(dataset["sectors"], key=lambda x: x["rel1m"], reverse=True)
    sec_highlights = sorted_sec[:3] + sorted_sec[-3:]
    sec_rows = []
    for sec in sec_highlights:
        color = "#059669" if sec["rel1m"] >= 0 else "#dc2626"
        sec_rows.append(
            f'<tr>'
            f'<td style="padding:6px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;font-weight:700;color:#0f172a;">{sec["ticker"]} <span style="font-weight:400;color:#64748b;">{html.escape(sec["name"])}</span></td>'
            f'<td style="padding:6px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;font-family:monospace;text-align:right;color:#0f172a;">{sec["r1w"]:+.1f}%</td>'
            f'<td style="padding:6px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;font-family:monospace;text-align:right;font-weight:700;color:{color};">{sec["rel1m"]:+.1f}%</td>'
            f'<td style="padding:6px 10px;border-bottom:1px solid #e2e8f0;font-size:11px;color:#475569;">{html.escape(sec["gs_flow"])}</td>'
            f'</tr>'
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>US Equity Positioning Weekly Briefing</title></head>
<body style="margin:0;padding:0;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#0f172a;">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f1f5f9;padding:20px 10px;">
<tr><td align="center">
<table role="presentation" width="680" cellspacing="0" cellpadding="0" style="max-width:680px;width:100%;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #cbd5e1;">
  <tr>
    <td style="background:#0f172a;padding:22px 24px;color:#f8fafc;">
      <div style="font-size:11px;letter-spacing:1.1px;text-transform:uppercase;color:#38bdf8;font-weight:700;">Weekly Institutional Positioning Digest</div>
      <h1 style="margin:6px 0 4px 0;font-size:21px;line-height:1.25;color:#ffffff;">US Equities Market Positioning Monitor</h1>
      <div style="font-size:12px;color:#94a3b8;">
        Market close: <strong style="color:#e2e8f0;">{html.escape(s["as_of"])}</strong> &middot;
        CFTC TFF: <strong style="color:#e2e8f0;">{html.escape(s["cftc_as_of"])}</strong> &middot;
        Generated: {html.escape(meta["generated_at_hkt"])}
      </div>
      <div style="margin-top:12px;">
        {badge_html(regime)}
        <span style="margin-left:8px;font-size:12px;color:#cbd5e1;">Composite: <strong style="color:#ffffff;">{s["comp_score"]:.1f}/100</strong> ({s["comp_z"]:+.2f}&sigma;, {s["comp_score_1w_chg"]:+.1f} WoW)</span>
      </div>
    </td>
  </tr>

  <tr>
    <td style="padding:18px 20px 8px 20px;">
      <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
        <tr>
          <td width="25%" style="padding:4px;">
            <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:10px;">
              <div style="font-size:10px;text-transform:uppercase;color:#64748b;font-weight:700;">Composite (DB)</div>
              <div style="font-size:19px;font-weight:800;color:#0f172a;margin-top:3px;">{s["comp_score"]:.1f}<span style="font-size:11px;color:#64748b;">/100</span></div>
              <div style="font-size:11px;color:#475569;margin-top:2px;">Sys {s["sys_z"]:+.2f}&sigma; / Disc {s["disc_z"]:+.2f}&sigma;</div>
            </div>
          </td>
          <td width="25%" style="padding:4px;">
            <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:10px;">
              <div style="font-size:10px;text-transform:uppercase;color:#64748b;font-weight:700;">10% Vol-Control</div>
              <div style="font-size:19px;font-weight:800;color:#0f172a;margin-top:3px;">{s["vol_ctrl_alloc"]:.1f}%</div>
              <div style="font-size:11px;color:#475569;margin-top:2px;">RV20 {s["rv20"]:.1f}% &middot; CTA {s["cta_signal"]:+.0f}%</div>
            </div>
          </td>
          <td width="25%" style="padding:4px;">
            <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:10px;">
              <div style="font-size:10px;text-transform:uppercase;color:#64748b;font-weight:700;">UBS SPY/QQQ 4M</div>
              <div style="font-size:19px;font-weight:800;color:{'#059669' if u['irs_4m'] >= 5 else ('#dc2626' if u['irs_4m'] < -5 else '#d97706')};margin-top:3px;">{u["irs_4m"]:+.1f}% <span style="font-size:12px;color:#64748b;">/ {u["qqq_irs_4m"]:+.1f}%</span></div>
              <div style="font-size:11px;color:#475569;margin-top:2px;">SPY 2M {u["irs_2m"]:+.1f}% &middot; VIX Rank {u["vix_xasset_rank"]:.0f}%</div>
            </div>
          </td>
          <td width="25%" style="padding:4px;">
            <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:10px;">
              <div style="font-size:10px;text-transform:uppercase;color:#64748b;font-weight:700;">S&amp;P 500 &amp; VIX</div>
              <div style="font-size:19px;font-weight:800;color:#0f172a;margin-top:3px;">{s["spx"]:,.0f}</div>
              <div style="font-size:11px;color:#475569;margin-top:2px;">1W {s["spx_1w_pct"]:+.1f}% &middot; VIX {s["vix"]:.1f}</div>
            </div>
          </td>
        </tr>
      </table>
    </td>
  </tr>

  <tr>
    <td style="padding:12px 24px;">
      <h2 style="margin:0 0 8px 0;font-size:14px;color:#0f172a;border-bottom:2px solid #0f172a;padding-bottom:4px;">10-Pillar Live Positioning Scorecard</h2>
      <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;">
        <thead>
          <tr style="background:#f8fafc;">
            <th align="left" style="padding:7px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Pillar</th>
            <th align="left" style="padding:7px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Indicator</th>
            <th align="right" style="padding:7px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Latest</th>
            <th align="center" style="padding:7px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Regime</th>
          </tr>
        </thead>
        <tbody>{"".join(scorecard_rows)}</tbody>
      </table>
    </td>
  </tr>

  <tr>
    <td style="padding:8px 24px 14px 24px;">
      <h2 style="margin:0 0 8px 0;font-size:14px;color:#0f172a;border-bottom:2px solid #0f172a;padding-bottom:4px;">Sector Rotation Extremes (Top 3 &amp; Bottom 3 vs. SPY, 1M)</h2>
      <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;">
        <thead>
          <tr style="background:#f8fafc;">
            <th align="left" style="padding:6px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Sector</th>
            <th align="right" style="padding:6px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">1W</th>
            <th align="right" style="padding:6px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">Rel 1M</th>
            <th align="left" style="padding:6px 10px;font-size:11px;color:#64748b;border-bottom:1px solid #cbd5e1;">PB / Desk Note</th>
          </tr>
        </thead>
        <tbody>{"".join(sec_rows)}</tbody>
      </table>
    </td>
  </tr>

  <tr>
    <td style="padding:14px 24px 22px 24px;background:#f8fafc;border-top:1px solid #e2e8f0;text-align:center;">
      <a href="{html.escape(meta["dashboard_url"])}" style="display:inline-block;padding:10px 18px;margin:4px;background:#0284c7;color:#ffffff;text-decoration:none;border-radius:8px;font-size:13px;font-weight:700;">Open Interactive Dashboard &#8599;</a>
      <a href="https://github.com/{html.escape(meta["repo_owner"])}/{html.escape(meta["repo_name"])}/actions/workflows/{html.escape(meta["workflow_file"])}" style="display:inline-block;padding:10px 16px;margin:4px;background:#0f172a;color:#38bdf8;border:1px solid #334155;text-decoration:none;border-radius:8px;font-size:13px;font-weight:700;">&#8635; Trigger On-Demand Refresh &#8599;</a>
      <div style="margin-top:10px;font-size:11px;color:#64748b;">
        Covers VandaTrack, Citadel (Scott Rubner), UBS Internals (Rebecca Cheong), Deutsche Bank, Goldman Sachs, Morgan Stanley &amp; BofA frameworks.<br>
        Offline HTML copy attached &middot; Automated via GitHub Actions ({html.escape(meta["repo_owner"])}/{html.escape(meta["repo_name"])}).
      </div>
    </td>
  </tr>
</table>
</td></tr>
</table>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# HTML Rendering & Persistence
# ---------------------------------------------------------------------------

def render_dashboard_html(dataset: dict[str, Any]) -> str:
    if not TEMPLATE_PATH.exists():
        raise FileNotFoundError(f"Dashboard template missing: {TEMPLATE_PATH}")
    template = TEMPLATE_PATH.read_text(encoding="utf-8")
    payload_json = json.dumps(dataset, separators=(",", ":"), ensure_ascii=False)
    # Guard against closing script tags inside embedded JSON
    payload_json = payload_json.replace("</", "<\\/")
    if "__DATA_JSON__" not in template:
        raise ValueError("Template is missing __DATA_JSON__ placeholder")
    return template.replace("__DATA_JSON__", payload_json, 1)


def run_pipeline(out_dir: Path, timeout: int = 25) -> dict[str, Any]:
    dataset = build_dataset(timeout=timeout)
    data_dir = out_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    json_path = data_dir / "positioning_data.json"
    email_path = data_dir / "weekly_email.html"
    index_path = out_dir / "index.html"
    mirror_path = out_dir / "us_equity_positioning_dashboard.html"

    json_path.write_text(json.dumps(dataset, indent=2, ensure_ascii=False), encoding="utf-8")
    email_html = render_weekly_email_html(dataset)
    email_path.write_text(email_html, encoding="utf-8")
    dash_html = render_dashboard_html(dataset)
    index_path.write_text(dash_html, encoding="utf-8")
    mirror_path.write_text(dash_html, encoding="utf-8")

    s = dataset["summary"]
    u = dataset["ubs"]
    print(
        f"Updated dashboard ({dataset['meta']['generated_at_hkt']}): "
        f"Composite={s['comp_score']:.1f}/100 ({s['comp_z']:+.2f}σ, {s['regime']['label']}), "
        f"VolCtrl={s['vol_ctrl_alloc']:.1f}%, CTA={s['cta_signal']:+.1f}%, "
        f"UBS 4M IRS={u['irs_4m']:+.1f}%"
    )
    print(f"Wrote: {json_path}, {email_path}, {index_path}, {mirror_path}")
    return dataset


# ---------------------------------------------------------------------------
# Local Interactive Server (`--serve`)
# ---------------------------------------------------------------------------

def serve_dashboard(out_dir: Path, host: str, port: int, timeout: int) -> None:
    lock = threading.Lock()
    state: dict[str, Any] = {"running": False, "last_refresh": None}

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(out_dir), **kwargs)

        def _send_json(self, payload: dict[str, Any], code: int = 200) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/api/status":
                self._send_json({
                    "ok": True,
                    "local_refresh_server": True,
                    "running": state["running"],
                    "last_refresh": state["last_refresh"],
                })
                return
            super().do_GET()

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/api/refresh":
                self._send_json({"ok": False, "error": "Not found"}, code=HTTPStatus.NOT_FOUND)
                return
            if not lock.acquire(blocking=False):
                self._send_json({"ok": False, "error": "Refresh already in progress"}, code=HTTPStatus.CONFLICT)
                return
            state["running"] = True
            try:
                dataset = run_pipeline(out_dir, timeout=timeout)
                state["last_refresh"] = dataset["meta"]["generated_at_utc"]
                self._send_json({"ok": True, "dataset": dataset})
            except Exception as exc:
                self._send_json({"ok": False, "error": str(exc)}, code=HTTPStatus.INTERNAL_SERVER_ERROR)
            finally:
                state["running"] = False
                lock.release()

    server = ThreadingHTTPServer((host, port), Handler)
    print(f"Serving US Equity Positioning Dashboard at http://{host}:{port}/ (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server.")
    finally:
        server.server_close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Build & optionally serve US Equities Market Positioning Dashboard.")
    parser.add_argument("--out-dir", default=str(REPO_ROOT), help="Output repository directory")
    parser.add_argument("--timeout", type=int, default=25, help="HTTP timeout in seconds")
    parser.add_argument("--serve", action="store_true", help="Run local HTTP server with /api/refresh endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for --serve")
    parser.add_argument("--port", type=int, default=8765, help="Bind port for --serve")
    parser.add_argument("--skip-initial-fetch", action="store_true", help="With --serve, serve existing files without fetching first")
    args = parser.parse_args()

    out_dir = Path(args.out_dir).resolve()
    if not (args.serve and args.skip_initial_fetch and (out_dir / "index.html").exists()):
        run_pipeline(out_dir, timeout=args.timeout)

    if args.serve:
        serve_dashboard(out_dir, host=args.host, port=args.port, timeout=args.timeout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
