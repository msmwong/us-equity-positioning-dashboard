#!/usr/bin/env python3
"""
Zero-dependency SMTP emailer for the US Equities Market Positioning Weekly Briefing.

Environment variables supported:
  - GMAIL_USER + GMAIL_APP_PASSWORD   (or SMTP_USER + SMTP_PASS)
  - EMAIL_TO                          (comma-separated recipients; defaults to sender or msmwongai@gmail.com)
  - SMTP_HOST                         (default: smtp.gmail.com)
  - SMTP_PORT                         (default: 465 for SSL; 587 uses STARTTLS)
"""

from __future__ import annotations

import argparse
import json
import os
import smtplib
import ssl
import sys
from email.message import EmailMessage
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA = REPO_ROOT / "data" / "positioning_data.json"
DEFAULT_HTML = REPO_ROOT / "data" / "weekly_email.html"
DEFAULT_FALLBACK_TO = "msmwongai@gmail.com"


def build_subject_and_text(data_path: Path) -> tuple[str, str]:
    d = json.loads(data_path.read_text(encoding="utf-8"))
    s = d["summary"]
    u = d["ubs"]
    m = d["meta"]
    subject = (
        f"[US Equity Positioning] {s['comp_score']:.1f}/100 ({s['regime']['label']}) · "
        f"UBS 4M {u['irs_4m']:+.1f}% · {s['as_of']}"
    )
    lines = [
        "US Equities Market Positioning Monitor — Weekly Briefing",
        f"Market Close: {s['as_of']} | CFTC TFF: {s['cftc_as_of']} | Generated: {m['generated_at_hkt']}",
        "",
        f"Composite Score : {s['comp_score']:.1f}/100 ({s['comp_z']:+.2f}σ) — {s['regime']['label']}",
        f"Sys vs Disc Z   : Systematic {s['sys_z']:+.2f}σ vs Discretionary {s['disc_z']:+.2f}σ",
        f"10% Vol-Control : {s['vol_ctrl_alloc']:.1f}% (SPX RV20 {s['rv20']:.1f}%, RV60 {s['rv60']:.1f}%)",
        f"CTA Trend Signal: {s['cta_signal']:+.1f}% ({s['cta_pct5y']:.0f}th pct 5Y)",
        f"UBS Internals   : 4M Recovery {u['irs_4m']:+.1f}% | 2M {u['irs_2m']:+.1f}% | NDX 50D-200D {u['ndx_dc'][3]:+.2f}%",
        f"S&P 500 & VIX   : SPX {s['spx']:,.2f} (1W {s['spx_1w_pct']:+.2f}%) | VIX {s['vix']:.2f}",
        "",
        "Scorecard:",
    ]
    for row in d.get("scorecard", []):
        lines.append(f"  - [{row['pillar']}] {row['label']}: {row['display_val']} ({row['signal']['label']})")
    lines.extend(["", f"Interactive Dashboard: {m['dashboard_url']}"])
    return subject, "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Send weekly US equity positioning briefing email.")
    parser.add_argument("--data", default=str(DEFAULT_DATA), help="Path to positioning_data.json")
    parser.add_argument("--html", default=str(DEFAULT_HTML), help="Path to weekly_email.html")
    parser.add_argument("--attach", default="", help="Optional HTML/file attachment path")
    parser.add_argument("--no-attach", action="store_true", help="Disable attachment even if --attach is set")
    parser.add_argument("--dry-run", action="store_true", help="Print email metadata without sending")
    parser.add_argument("--require-creds", action="store_true", help="Exit non-zero if SMTP credentials are missing")
    args = parser.parse_args()

    data_path = Path(args.data)
    html_path = Path(args.html)
    if not data_path.exists() or not html_path.exists():
        print(f"Missing generated data/email files ({data_path}, {html_path}). Run update_dashboard.py first.", file=sys.stderr)
        return 1

    subject, plain_text = build_subject_and_text(data_path)
    html_body = html_path.read_text(encoding="utf-8")

    smtp_user = (os.environ.get("GMAIL_USER") or os.environ.get("SMTP_USER") or "").strip()
    smtp_pass = (os.environ.get("GMAIL_APP_PASSWORD") or os.environ.get("SMTP_PASS") or "").strip()
    smtp_host = (os.environ.get("SMTP_HOST") or "smtp.gmail.com").strip()
    smtp_port = int((os.environ.get("SMTP_PORT") or "465").strip())
    email_to_raw = (os.environ.get("EMAIL_TO") or smtp_user or DEFAULT_FALLBACK_TO).strip()
    recipients = [r.strip() for r in email_to_raw.split(",") if r.strip()]

    attach_path: Path | None = None
    if args.attach and not args.no_attach:
        cand = Path(args.attach)
        if not cand.is_absolute():
            cand = REPO_ROOT / cand
        if cand.exists():
            attach_path = cand
        else:
            print(f"[warn] Attachment not found, skipping: {cand}", file=sys.stderr)

    if args.dry_run:
        print("=== DRY RUN EMAIL ===")
        print(f"From       : {smtp_user or '(unset)'}")
        print(f"To         : {', '.join(recipients)}")
        print(f"SMTP       : {smtp_host}:{smtp_port}")
        print(f"Subject    : {subject}")
        print(f"HTML bytes : {len(html_body):,}")
        print(f"Attachment : {attach_path if attach_path else 'None'}")
        print("\n--- Plain Text Preview ---")
        print(plain_text)
        return 0

    if not smtp_user or not smtp_pass:
        msg = "SMTP credentials (GMAIL_USER/GMAIL_APP_PASSWORD or SMTP_USER/SMTP_PASS) not configured; skipping email send."
        if args.require_creds:
            print(f"ERROR: {msg}", file=sys.stderr)
            return 2
        print(f"[info] {msg}")
        return 0

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = f"US Equity Positioning Monitor <{smtp_user}>"
    msg["To"] = ", ".join(recipients)
    msg.set_content(plain_text)
    msg.add_alternative(html_body, subtype="html")

    if attach_path is not None:
        raw = attach_path.read_bytes()
        msg.add_attachment(
            raw,
            maintype="text",
            subtype="html",
            filename=attach_path.name,
        )

    context = ssl.create_default_context()
    if smtp_port == 465:
        with smtplib.SMTP_SSL(smtp_host, smtp_port, context=context, timeout=30) as srv:
            srv.login(smtp_user, smtp_pass)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as srv:
            srv.ehlo()
            srv.starttls(context=context)
            srv.ehlo()
            srv.login(smtp_user, smtp_pass)
            srv.send_message(msg)

    print(f"Sent weekly positioning briefing to {', '.join(recipients)} (subject: {subject})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
