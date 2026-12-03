#!/usr/bin/env python3
"""
Automated Dividend Data Pipeline
--------------------------------
Fetches regular annualized dividend data via the Google GenAI SDK with
Grounding with Google Search and Structured Outputs, updates `dividends.csv`
for routine changes, and stages flagged anomalies for GitHub Pull Request review.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import random
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from google import genai
from google.genai import types
from google.genai.errors import APIError
from pydantic import BaseModel, Field, field_validator

# =============================================================================
# Top-Level Configuration Constants (overridable via ENV vars or CLI flags)
# =============================================================================
MODEL_NAME: str = "gemini-3.5-flash-lite"
REFRESH_DAYS: int = 7
DEFAULT_LIMIT: int = 35  # Max tickers per run (0 = unlimited)
ANOMALY_THRESHOLD: float = 0.50  # Flag changes strictly greater than ±50%
DEFAULT_REQUEST_DELAY_SEC: float = 2.0  # Polite spacing between API calls
MAX_RETRIES: int = 4
BASE_BACKOFF_SEC: float = 5.0

CSV_COLUMNS: list[str] = [
    "exchange_ticker",
    "ticker",
    "exchange",
    "dividend_currency",
    "annual_dividend_per_share",
    "dividend_yield",
    "last_updated",
]

# Google Finance exchange prefix -> standard financial-site (e.g., Yahoo Finance) suffix
EXCHANGE_SUFFIX_MAP: dict[str, str] = {
    "TSE": ".TO",   # Toronto Stock Exchange
    "CVE": ".V",    # TSX Venture Exchange
    "NEO": ".NE",   # Cboe Canada (NEO)
    "LON": ".L",    # London Stock Exchange
    "EPA": ".PA",   # Euronext Paris
    "ETR": ".DE",   # Deutsche Börse XETRA
    "AMS": ".AS",   # Euronext Amsterdam
    "SWX": ".SW",   # SIX Swiss Exchange
    "ASX": ".AX",   # Australian Securities Exchange
    "HKG": ".HK",   # Hong Kong Stock Exchange
    "TYO": ".T",    # Tokyo Stock Exchange
    "BIT": ".MI",   # Borsa Italiana
    "BME": ".MC",   # Bolsa de Madrid
    "STO": ".ST",   # Nasdaq Stockholm
    "CPH": ".CO",   # Nasdaq Copenhagen
}

US_EXCHANGES: set[str] = {"NASDAQ", "NYSE", "NYSEARCA", "NYSEAMERICAN", "BATS"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("dividend_pipeline")


# =============================================================================
# Structured Output Schema (Pydantic)
# =============================================================================
class DividendQuote(BaseModel):
    """Strictly typed JSON response returned by Gemini with Google Search grounding."""

    dividend_currency: str = Field(
        description=(
            "3-letter ISO currency code in which the regular dividend is declared/paid "
            "(e.g., 'USD', 'CAD', 'GBP', 'EUR'), or 'GBX' if quoted in UK pence. "
            "Must reflect the actual dividend payment currency (NOT necessarily the trading currency). "
            "For US-listed ADRs, must be 'USD'. For non-dividend payers, return the stock's trading currency."
        )
    )
    annual_dividend_per_share: float = Field(
        ge=0.0,
        description=(
            "Current regular annualized dividend per share in `dividend_currency`, "
            "computed from the most recent regular dividend declaration multiplied by its "
            "regular annual payment frequency (quarterly x 4, monthly x 12, semi-annual x 2, annual x 1). "
            "Exclude one-time special or irregular dividends. Return 0.0 if no regular dividend is paid."
        ),
    )
    dividend_yield: float = Field(
        ge=0.0,
        description=(
            "Current forward regular dividend yield expressed as a decimal proportion, "
            "NOT a percentage (e.g., return 0.0052 for 0.52%, or 0.0415 for 4.15%). "
            "Return 0.0 if no regular dividend is paid."
        ),
    )
    payment_frequency: str = Field(
        description=(
            "Regular dividend cadence: one of 'monthly', 'quarterly', 'semi-annual', "
            "'annual', or 'none'."
        )
    )
    notes: str = Field(
        description=(
            "Concise 1-sentence justification citing the latest regular dividend amount, "
            "frequency, currency, and any ADR or UK GBP/GBX handling."
        )
    )

    @field_validator("dividend_currency")
    @classmethod
    def normalize_currency_code(cls, v: str) -> str:
        code = v.strip().upper()
        if code in {"GBP", "GBX", "USD", "CAD", "EUR", "CHF", "AUD", "JPY", "HKD", "SEK", "DKK", "NOK"}:
            return code
        if len(code) == 3 and code.isalpha():
            return code
        return code[:3]


@dataclass
class AnomalyRecord:
    exchange_ticker: str
    old_value: float
    new_value: float
    old_currency: str
    new_currency: str
    pct_change_display: str
    reason: str
    model_notes: str


# =============================================================================
# Helper Functions
# =============================================================================
def parse_exchange_ticker(row: dict[str, str]) -> tuple[str, str, str]:
    """Ensure exchange_ticker, exchange, and ticker are cleanly populated."""
    exchange_ticker = row.get("exchange_ticker", "").strip().upper()
    exchange = row.get("exchange", "").strip().upper()
    ticker = row.get("ticker", "").strip().upper()

    if ":" in exchange_ticker:
        parsed_exch, parsed_tick = exchange_ticker.split(":", 1)
        exchange = exchange or parsed_exch
        ticker = ticker or parsed_tick
    elif exchange and ticker:
        exchange_ticker = f"{exchange}:{ticker}"

    return exchange_ticker, exchange, ticker


def map_to_web_ticker(exchange: str, ticker: str) -> str:
    """
    Map Google Finance exchange:ticker syntax to standard financial-site format
    for web search queries while keeping `exchange_ticker` untouched in CSV.
    Examples:
        TSE:CSU     -> CSU.TO
        TSE:BIP.UN  -> BIP-UN.TO
        CVE:FOO     -> FOO.V
        LON:ULVR    -> ULVR.L
        NYSE:BRK.B  -> BRK-B
        NASDAQ:AAPL -> AAPL
    """
    web_symbol = ticker.replace(".", "-")
    suffix = EXCHANGE_SUFFIX_MAP.get(exchange, "")
    return f"{web_symbol}{suffix}"


def parse_iso_date(value: str) -> Optional[date]:
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def parse_float(value: str) -> Optional[float]:
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def load_csv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        raise FileNotFoundError(f"Dividend CSV not found at: {path}")
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = []
        for raw_row in reader:
            row = {col: (raw_row.get(col) or "").strip() for col in CSV_COLUMNS}
            exch_tick, exch, tick = parse_exchange_ticker(row)
            if not exch_tick:
                continue
            row["exchange_ticker"] = exch_tick
            row["exchange"] = exch
            row["ticker"] = tick
            rows.append(row)
    return rows


def write_csv_atomic(path: Path, rows: list[dict[str, str]]) -> None:
    """Write CSV atomically to avoid corrupting the file on interruption."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".dividends_", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as tmp_file:
            writer = csv.DictWriter(tmp_file, fieldnames=CSV_COLUMNS)
            writer.writeheader()
            for row in rows:
                writer.writerow({col: row.get(col, "") for col in CSV_COLUMNS})
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def load_ignored_alerts(path: Path) -> dict[str, dict]:
    if not path.exists():
        return {}
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            logger.warning("ignored_alerts.json is not a JSON object; ignoring.")
            return {}
        return {k.strip().upper(): v for k, v in data.items() if isinstance(v, dict)}
    except json.JSONDecodeError as exc:
        logger.warning("Failed to parse %s (%s); continuing without suppressions.", path, exc)
        return {}


def is_alert_suppressed(
    exchange_ticker: str,
    new_value: float,
    today: date,
    ignored_alerts: dict[str, dict],
) -> tuple[bool, str]:
    """
    Check whether an anomaly for `exchange_ticker` is suppressed by `ignored_alerts.json`
    via an active `override_until` date.
    """
    entry = ignored_alerts.get(exchange_ticker.upper())
    if not entry:
        return False, ""

    override_until = parse_iso_date(str(entry.get("override_until", "")))
    if not override_until or today > override_until:
        return False, ""

    ignored_val = entry.get("ignored_value")
    tolerance_pct = float(entry.get("tolerance_pct", 0.15))
    reason = str(entry.get("reason", "Suppressed in ignored_alerts.json"))

    # If no specific ignored_value is configured, suppress any anomaly until override_until
    if ignored_val is None:
        return True, f"Suppressed until {override_until.isoformat()} ({reason})"

    ignored_float = float(ignored_val)
    if ignored_float == 0.0:
        if new_value == 0.0:
            return True, f"Suppressed $0 alert until {override_until.isoformat()} ({reason})"
        return False, ""

    relative_diff = abs(new_value - ignored_float) / abs(ignored_float)
    if relative_diff <= tolerance_pct:
        return (
            True,
            f"Suppressed value ~{ignored_float} (±{tolerance_pct:.0%}) until "
            f"{override_until.isoformat()} ({reason})",
        )
    return False, ""


# =============================================================================
# Gemini Prompt & API Execution
# =============================================================================
SYSTEM_INSTRUCTION = """You are a precise institutional financial data analyst specializing in equity dividends.
You MUST use Google Search to verify the latest official dividend declarations and current dividend yield.
Never guess or rely solely on outdated memory.

Follow these strict extraction rules:
1. REGULAR ANNUALIZED DIVIDENDS ONLY:
   - Compute `annual_dividend_per_share` from the MOST RECENT regular dividend declaration multiplied by its regular payment frequency:
     quarterly × 4, monthly × 12, semi-annual × 2, annual × 1.
   - STRICTLY EXCLUDE one-time special dividends, return-of-capital windfalls, or irregular supplemental payouts.
   - If the company does not pay a regular dividend, return 0.0 for both `annual_dividend_per_share` and `dividend_yield`, and "none" for `payment_frequency`.

2. EXACT DIVIDEND PAYMENT CURRENCY:
   - Return the exact currency in which the dividend is actually DECLARED/PAID — NOT necessarily the stock's trading currency.
   - Canadian TSX / TSXV stocks (e.g., TSE:CSU, TSE:CNQ, TSE:BAM, TSE:BIP.UN, TSE:NTR, TSE:AEM) frequently pay dividends in USD even though they trade in CAD. If a Canadian-listed stock declares/pays its dividend in USD, you MUST set `dividend_currency` = "USD" and report the USD amount.
   - UK stocks (LON:): If a UK stock pays dividends in pence (GBX / GBp), CONVERT pence to British Pounds (GBP) by dividing by 100 and set `dividend_currency` = "GBP" (e.g., 148.5p -> 1.485 GBP). If a UK stock declares dividends in USD or EUR (e.g., Shell, AstraZeneca), report the exact declared currency ("USD" or "EUR") unless paid strictly in GBP.

3. US-LISTED ADRs:
   - For US-listed American Depositary Receipts (e.g., NYSE:TSM, NYSE:NVO, NASDAQ:ASML), ALWAYS return `dividend_currency` = "USD" and the annualized USD dividend paid PER ADR SHARE (accounting for the ADR-to-ordinary share ratio), NOT the underlying foreign share's local-currency dividend.

4. DIVIDEND YIELD FORMAT:
   - Return `dividend_yield` as a decimal fraction for spreadsheet percentage formatting (e.g., 0.0052 for 0.52%, 0.0385 for 3.85%). Never return 3.85 when you mean 3.85%.
"""


def build_ticker_prompt(exchange_ticker: str, exchange: str, ticker: str, web_ticker: str, today: date) -> str:
    adr_hint = (
        "Note: If this US-listed security is an ADR, report the USD dividend per ADR share."
        if exchange in US_EXCHANGES
        else ""
    )
    tsx_hint = (
        "Note: Verify carefully whether this Canadian-listed security declares its dividend in CAD or USD."
        if exchange in {"TSE", "CVE", "NEO"}
        else ""
    )
    uk_hint = (
        "Note: For London-listed stocks, if the dividend is quoted in pence (GBX/p), divide by 100 and report in GBP."
        if exchange == "LON"
        else ""
    )

    return (
        f"As of {today.isoformat()}, search live financial sources for the current REGULAR annualized "
        f"dividend per share, dividend currency, and forward dividend yield for:\n"
        f"- Google Finance Ticker: {exchange_ticker}\n"
        f"- Standard Web / Yahoo Finance Ticker: {web_ticker}\n"
        f"- Exchange: {exchange} | Symbol: {ticker}\n\n"
        f"{adr_hint}\n{tsx_hint}\n{uk_hint}\n"
        f"Return only the verified JSON matching the required schema."
    ).strip()


def normalize_quote(quote: DividendQuote, exchange_ticker: str) -> DividendQuote:
    """Apply deterministic post-processing guardrails to Gemini's structured output."""
    currency = quote.dividend_currency.upper().strip()
    annual_div = quote.annual_dividend_per_share
    div_yield = quote.dividend_yield

    # Convention guardrail: convert GBX (pence) -> GBP (pounds)
    if currency == "GBX":
        logger.info("%s: Normalizing GBX %.4f -> GBP %.4f", exchange_ticker, annual_div, annual_div / 100.0)
        annual_div = annual_div / 100.0
        currency = "GBP"

    # Defensive check: if model returned percentage (e.g. 3.45) instead of decimal (0.0345)
    if div_yield > 1.0:
        logger.warning(
            "%s: dividend_yield=%.4f exceeded 1.0; normalizing percentage -> decimal %.6f",
            exchange_ticker,
            div_yield,
            div_yield / 100.0,
        )
        div_yield = div_yield / 100.0

    # Consistency check for non-dividend payers
    if annual_div <= 0.0:
        annual_div = 0.0
        div_yield = 0.0

    return DividendQuote(
        dividend_currency=currency,
        annual_dividend_per_share=round(annual_div, 6),
        dividend_yield=round(div_yield, 6),
        payment_frequency=quote.payment_frequency,
        notes=quote.notes,
    )


def fetch_dividend_with_retry(
    client: genai.Client,
    model_name: str,
    exchange_ticker: str,
    exchange: str,
    ticker: str,
    today: date,
) -> DividendQuote:
    """Query Gemini with Google Search grounding + Structured Outputs, retrying on 429/5xx."""
    web_ticker = map_to_web_ticker(exchange, ticker)
    prompt = build_ticker_prompt(exchange_ticker, exchange, ticker, web_ticker, today)

    config = types.GenerateContentConfig(
        system_instruction=SYSTEM_INSTRUCTION,
        tools=[types.Tool(google_search=types.GoogleSearch())],
        response_mime_type="application/json",
        response_schema=DividendQuote,
        temperature=0.0,
    )

    last_exc: Optional[Exception] = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=config,
            )

            # Prefer SDK's native parsed object; fall back to JSON validation of text
            parsed = getattr(response, "parsed", None)
            if isinstance(parsed, DividendQuote):
                quote = parsed
            elif response.text:
                quote = DividendQuote.model_validate_json(response.text)
            else:
                raise ValueError("Empty response received from Gemini API.")

            return normalize_quote(quote, exchange_ticker)

        except APIError as exc:
            last_exc = exc
            status_code = getattr(exc, "code", None)
            is_retryable = status_code in {429, 500, 502, 503, 504} or "429" in str(exc) or "RESOURCE_EXHAUSTED" in str(exc)
            if not is_retryable or attempt == MAX_RETRIES:
                raise
            wait_sec = BASE_BACKOFF_SEC * (2 ** (attempt - 1)) + random.uniform(0.5, 2.5)
            logger.warning(
                "%s: Retryable APIError (code=%s, attempt %d/%d). Sleeping %.1fs...",
                exchange_ticker,
                status_code,
                attempt,
                MAX_RETRIES,
                wait_sec,
            )
            time.sleep(wait_sec)

        except Exception as exc:
            last_exc = exc
            if attempt == MAX_RETRIES:
                raise
            wait_sec = BASE_BACKOFF_SEC * attempt
            logger.warning(
                "%s: Parse/network error (%s, attempt %d/%d). Retrying in %.1fs...",
                exchange_ticker,
                exc,
                attempt,
                MAX_RETRIES,
                wait_sec,
            )
            time.sleep(wait_sec)

    raise RuntimeError(f"Exhausted retries for {exchange_ticker}: {last_exc}")


# =============================================================================
# Anomaly Evaluation & PR Body Generation
# =============================================================================
def evaluate_change(
    old_row: dict[str, str],
    quote: DividendQuote,
    threshold: float = ANOMALY_THRESHOLD,
) -> tuple[bool, Optional[AnomalyRecord]]:
    """
    Classify a fetched quote as Routine (False, None) or Flagged Anomaly (True, AnomalyRecord).

    Rules:
    - First-time initialization (missing `last_updated` or blank old dividend): Routine.
    - Old > 0 and New == 0.0: Flagged Anomaly (sudden $0 drop).
    - Old > 0 and |New - Old| / Old > threshold (50%): Flagged Anomaly.
    - Old == 0 (already initialized) and New > 0: Flagged Anomaly (unexpected initiation / potential hallucination).
    - Old > 0 and currency changed (e.g., USD <-> CAD): Flagged Anomaly.
    - Otherwise: Routine update.
    """
    exchange_ticker = old_row["exchange_ticker"]
    old_div = parse_float(old_row.get("annual_dividend_per_share", ""))
    old_date = parse_iso_date(old_row.get("last_updated", ""))
    old_curr = old_row.get("dividend_currency", "").strip().upper()
    new_div = quote.annual_dividend_per_share
    new_curr = quote.dividend_currency.upper()

    # Newly added row with no prior baseline -> populate routinely
    if old_div is None or old_date is None:
        return False, None

    # Sudden drop to $0 from a paying stock
    if old_div > 0.0 and new_div == 0.0:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display="-100.0%",
            reason="Sudden drop to $0.00",
            model_notes=quote.notes,
        )

    # Unexpected dividend initiation on a previously verified non-payer
    if old_div == 0.0 and new_div > 0.0:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display="N/A (from $0)",
            reason="Dividend initiated from $0.00",
            model_notes=quote.notes,
        )

    # Both 0.0 -> routine refresh
    if old_div == 0.0 and new_div == 0.0:
        return False, None

    pct_change = (new_div - old_div) / old_div
    pct_str = f"{pct_change:+.1%}"

    # Unexpected currency switch on an existing dividend payer
    if old_curr and new_curr and old_curr != new_curr:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display=pct_str,
            reason=f"Currency changed ({old_curr} -> {new_curr})",
            model_notes=quote.notes,
        )

    # > 50% jump or drop
    if abs(pct_change) > threshold:
        direction = "Spike" if pct_change > 0 else "Drop"
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display=pct_str,
            reason=f"{direction} exceeds ±{threshold:.0%} threshold",
            model_notes=quote.notes,
        )

    return False, None


def build_pr_markdown(anomalies: list[AnomalyRecord], today: date, model_name: str) -> str:
    override_default = (today + timedelta(days=90)).isoformat()
    lines = [
        "## ⚠️ Dividend Anomaly Review Required",
        "",
        f"Automated dividend check (`{today.isoformat()}`, model: `{model_name}`) detected "
        f"**{len(anomalies)}** change(s) exceeding the safety threshold (sudden drop to `$0`, "
        f"change `> ±{ANOMALY_THRESHOLD:.0%}`, currency change, or unexpected initiation).",
        "",
        "Routine updates (if any) have already been committed directly to `main`. "
        "The anomalies below were **withheld from `main`** for your review:",
        "",
        "| Ticker | Old Value | New Value | % Change | Currency | Flag Reason | Model Notes |",
        "| :--- | ---: | ---: | ---: | :---: | :--- | :--- |",
    ]

    for a in anomalies:
        curr_display = a.new_currency if (not a.old_currency or a.old_currency == a.new_currency) else f"{a.old_currency} → {a.new_currency}"
        safe_notes = a.model_notes.replace("|", "/").replace("\n", " ").strip()
        lines.append(
            f"| `{a.exchange_ticker}` | `{a.old_value:.4f}` | `{a.new_value:.4f}` | "
            f"**{a.pct_change_display}** | `{curr_display}` | {a.reason} | {safe_notes} |"
        )

    # Generate ready-to-paste suppression JSON for rejected false alarms
    snippet_obj = {
        a.exchange_ticker: {
            "override_until": override_default,
            "ignored_value": round(a.new_value, 4),
            "tolerance_pct": 0.15,
            "reason": f"Rejected false alarm ({a.reason})",
        }
        for a in anomalies
    }

    lines.extend(
        [
            "",
            "### How to Respond",
            "- **Accept changes (real dividend cut/hike/initiation):** Click **Merge pull request** to apply these values to `dividends.csv` on `main`.",
            "- **Reject false alarm (e.g., special dividend or data glitch):** Click **Close pull request**, then add the relevant entry below to `ignored_alerts.json` on `main` so it is not re-flagged until `override_until` expires:",
            "",
            "```json",
            json.dumps(snippet_obj, indent=2),
            "```",
        ]
    )
    return "\n".join(lines) + "\n"


# =============================================================================
# Selection & Orchestration
# =============================================================================
def select_due_indices(
    rows: list[dict[str, str]],
    today: date,
    refresh_days: int,
    force: bool,
    limit: int,
) -> list[int]:
    """Return row indices eligible for refresh, sorted oldest-first (missing dates first)."""
    cutoff = today - timedelta(days=refresh_days)
    candidates: list[tuple[date, int]] = []

    for idx, row in enumerate(rows):
        last_dt = parse_iso_date(row.get("last_updated", ""))
        if force or last_dt is None or last_dt <= cutoff:
            sort_key = last_dt if last_dt is not None else date.min
            candidates.append((sort_key, idx))

    candidates.sort(key=lambda item: (item[0], item[1]))
    selected = [idx for _, idx in candidates]

    if limit > 0:
        selected = selected[:limit]
    return selected


def apply_quote_to_row(row: dict[str, str], quote: DividendQuote, today: date) -> dict[str, str]:
    updated = dict(row)
    updated["dividend_currency"] = quote.dividend_currency
    updated["annual_dividend_per_share"] = f"{quote.annual_dividend_per_share:.4f}"
    updated["dividend_yield"] = f"{quote.dividend_yield:.6f}"
    updated["last_updated"] = today.isoformat()
    return updated


def parse_args() -> argparse.Namespace:
    env_model = os.getenv("GEMINI_MODEL", "").strip() or MODEL_NAME
    env_refresh_raw = os.getenv("REFRESH_DAYS", "").strip()
    env_refresh = int(env_refresh_raw) if env_refresh_raw.isdigit() else REFRESH_DAYS

    parser = argparse.ArgumentParser(
        description="Automated dividend data updater powered by Gemini + Google Search Grounding."
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path("dividends.csv"),
        help="Path to dividends.csv (default: dividends.csv)",
    )
    parser.add_argument(
        "--proposed-csv",
        type=Path,
        default=Path("proposed_dividends.csv"),
        help="Output path for anomaly-proposed CSV (default: proposed_dividends.csv)",
    )
    parser.add_argument(
        "--pr-body",
        type=Path,
        default=Path("anomaly_pr_body.md"),
        help="Output path for anomaly PR Markdown summary (default: anomaly_pr_body.md)",
    )
    parser.add_argument(
        "--ignored-alerts",
        type=Path,
        default=Path("ignored_alerts.json"),
        help="Path to ignored_alerts.json suppression config (default: ignored_alerts.json)",
    )
    parser.add_argument(
        "--model",
        type=str,
        default=env_model,
        help=f"Gemini model name (default: {env_model}; env: GEMINI_MODEL)",
    )
    parser.add_argument(
        "--refresh-days",
        type=int,
        default=env_refresh,
        help=f"Days before a ticker is eligible for refresh (default: {env_refresh}; env: REFRESH_DAYS)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_LIMIT,
        help=f"Max tickers to query in a single run; 0 = unlimited (default: {DEFAULT_LIMIT})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignore --refresh-days and refresh all tickers (still respects --limit).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_REQUEST_DELAY_SEC,
        help=f"Seconds to pause between API requests (default: {DEFAULT_REQUEST_DELAY_SEC})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and log results without modifying CSV or PR artifact files.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    today = datetime.utcnow().date()

    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        logger.error("GEMINI_API_KEY environment variable is missing.")
        return 1

    # Clean up any stale anomaly artifacts from previous local runs
    if not args.dry_run:
        for artifact in (args.proposed_csv, args.pr_body):
            if artifact.exists():
                artifact.unlink()

    rows = load_csv(args.csv)
    ignored_alerts = load_ignored_alerts(args.ignored_alerts)
    due_indices = select_due_indices(
        rows=rows,
        today=today,
        refresh_days=args.refresh_days,
        force=args.force,
        limit=args.limit,
    )

    logger.info(
        "Loaded %d tickers | Model: %s | Refresh period: %d days | Due this run: %d (limit=%d, force=%s)",
        len(rows),
        args.model,
        args.refresh_days,
        len(due_indices),
        args.limit,
        args.force,
    )

    if not due_indices:
        logger.info("All tickers are up to date. Nothing to do.")
        return 0

    client = genai.Client(api_key=api_key)

    routine_rows = [dict(r) for r in rows]
    anomaly_updates: dict[int, dict[str, str]] = {}
    anomalies: list[AnomalyRecord] = []

    routine_count = 0
    suppressed_count = 0
    failed_count = 0

    for step, idx in enumerate(due_indices, start=1):
        row = rows[idx]
        exchange_ticker = row["exchange_ticker"]
        exchange = row["exchange"]
        ticker = row["ticker"]

        logger.info("[%d/%d] Querying %s ...", step, len(due_indices), exchange_ticker)
        try:
            quote = fetch_dividend_with_retry(
                client=client,
                model_name=args.model,
                exchange_ticker=exchange_ticker,
                exchange=exchange,
                ticker=ticker,
                today=today,
            )

            is_anomaly, record = evaluate_change(row, quote)

            if is_anomaly and record is not None:
                suppressed, suppress_msg = is_alert_suppressed(
                    exchange_ticker=exchange_ticker,
                    new_value=quote.annual_dividend_per_share,
                    today=today,
                    ignored_alerts=ignored_alerts,
                )
                if suppressed:
                    suppressed_count += 1
                    logger.info(
                        "  -> SUPPRESSED ANOMALY for %s: %.4f %s | %s",
                        exchange_ticker,
                        quote.annual_dividend_per_share,
                        quote.dividend_currency,
                        suppress_msg,
                    )
                else:
                    anomalies.append(record)
                    anomaly_updates[idx] = apply_quote_to_row(row, quote, today)
                    logger.warning(
                        "  -> FLAGGED ANOMALY for %s: %.4f %s -> %.4f %s (%s | %s)",
                        exchange_ticker,
                        record.old_value,
                        record.old_currency or "N/A",
                        record.new_value,
                        record.new_currency,
                        record.pct_change_display,
                        record.reason,
                    )
            else:
                routine_rows[idx] = apply_quote_to_row(row, quote, today)
                routine_count += 1
                logger.info(
                    "  -> ROUTINE UPDATE for %s: %.4f %s (yield: %.2f%%) | %s",
                    exchange_ticker,
                    quote.annual_dividend_per_share,
                    quote.dividend_currency,
                    quote.dividend_yield * 100.0,
                    quote.notes,
                )

        except Exception as exc:
            failed_count += 1
            logger.error("  -> FAILED %s: %s (skipping without aborting run)", exchange_ticker, exc)

        if step < len(due_indices) and args.delay > 0:
            time.sleep(args.delay)

    # Persist updates
    if args.dry_run:
        logger.info("Dry-run enabled; no files were modified.")
    else:
        if routine_count > 0:
            write_csv_atomic(args.csv, routine_rows)
            logger.info("Wrote %d routine update(s) to %s.", routine_count, args.csv)

        if anomalies:
            # Build proposed CSV on top of the ALREADY routine-updated rows so the PR merges conflict-free
            proposed_rows = [dict(r) for r in routine_rows]
            for idx, updated_row in anomaly_updates.items():
                proposed_rows[idx] = updated_row

            write_csv_atomic(args.proposed_csv, proposed_rows)
            pr_body = build_pr_markdown(anomalies, today, args.model)
            args.pr_body.write_text(pr_body, encoding="utf-8")
            logger.info(
                "Staged %d flagged anomaly update(s) into %s and %s.",
                len(anomalies),
                args.proposed_csv,
                args.pr_body,
            )

    logger.info(
        "Run complete | Routine: %d | Flagged Anomalies: %d | Suppressed: %d | Failed: %d",
        routine_count,
        len(anomalies),
        suppressed_count,
        failed_count,
    )

    # Exit non-zero only if EVERY attempted ticker failed
    if failed_count == len(due_indices) and len(due_indices) > 0:
        logger.error("All %d ticker lookups failed.", failed_count)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
