#!/usr/bin/env python3
"""
Automated Dividend Data Pipeline (Tiered Model Routing + Auto-Escalation)
-------------------------------------------------------------------------
- Routes straightforward US tickers to SIMPLE_MODEL_NAME (gemini-2.5-flash-lite)
- Routes Canadian, UK, international, OTC, and known US ADR/special-dividend
  tickers to COMPLEX_MODEL_NAME (gemini-3.5-flash-lite)
- Automatically escalates any Simple-tier anomaly, non-USD US-exchange response,
  or parse failure to COMPLEX_MODEL_NAME for a second opinion before opening a PR
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import random
import re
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
SIMPLE_MODEL_NAME: str = "gemini-2.5-flash-lite"
COMPLEX_MODEL_NAME: str = "gemini-3.5-flash-lite"
REFRESH_DAYS: int = 7
DEFAULT_LIMIT: int = 45  # Max tickers per run (0 = unlimited)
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

# Exchanges eligible for the Simple tier (all other exchanges default to Complex)
SIMPLE_US_EXCHANGES: set[str] = {"NASDAQ", "NYSE", "NYSEARCA", "NYSEAMERICAN", "BATS"}

# Exchanges that should receive the US-ADR prompt hint
US_ADR_HINT_EXCHANGES: set[str] = SIMPLE_US_EXCHANGES | {"OTCMKTS", "OTCBB"}

# US-listed ADRs, LPs/MLPs, or frequent special-dividend payers routed directly to Complex.
# (Even if you forget to add a new US ADR here, automatic escalation catches issues!)
COMPLEX_TICKERS: set[str] = {
    # Currently in your CSV
    "NYSE:TSM",
    "NYSE:NVO",
    "NYSE:BTI",
    "NASDAQ:OMAB",
    "NYSE:HESM",
    "NASDAQ:COST",
    "NYSE:PGR",
    "NASDAQ:CME",
    # Common US-listed ADRs & special-dividend stocks you might add later
    "NASDAQ:ASML",
    "NASDAQ:AZN",
    "NASDAQ:SNY",
    "NASDAQ:VOD",
    "NYSE:BABA",
    "NYSE:BHP",
    "NYSE:BP",
    "NYSE:DEO",
    "NYSE:EC",
    "NYSE:GSK",
    "NYSE:HSBC",
    "NYSE:INFY",
    "NYSE:MAIN",
    "NYSE:PBR",
    "NYSE:RIO",
    "NYSE:SAP",
    "NYSE:SHEL",
    "NYSE:SONY",
    "NYSE:TM",
    "NYSE:TTE",
    "NYSE:UL",
    "NYSE:VALE",
}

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
    model_used: str
    model_notes: str


# =============================================================================
# Helper & Routing Functions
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


def classify_ticker_tier(exchange_ticker: str, exchange: str) -> str:
    """
    Classify a ticker into 'simple' or 'complex':
    - Non-US exchanges (TSE, CVE, LON, etc.) & OTC -> 'complex'
    - Tickers in COMPLEX_TICKERS -> 'complex'
    - Standard US exchanges (NYSE, NASDAQ, NYSEARCA, BATS) -> 'simple'
    """
    if exchange_ticker.upper() in COMPLEX_TICKERS:
        return "complex"
    if exchange.upper() in SIMPLE_US_EXCHANGES:
        return "simple"
    return "complex"


def supports_native_json_with_search(model_name: str) -> bool:
    """
    Gemini 3+ models natively support combining `google_search` with
    `response_mime_type='application/json'` and `response_schema`.
    Gemini 2.5 models return HTTP 400 when both are combined, so they use
    grounded JSON-prompting + strict Pydantic validation instead.
    """
    lowered = model_name.lower()
    return not ("gemini-2.5" in lowered or "gemini-2.0" in lowered)


def extract_json_object(raw_text: str) -> str:
    """Extract a clean JSON object string from text that may include markdown fences."""
    text = raw_text.strip()
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, flags=re.DOTALL | re.IGNORECASE)
    if fence_match:
        return fence_match.group(1).strip()
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        return text[start : end + 1].strip()
    return text


def map_to_web_ticker(exchange: str, ticker: str) -> str:
    """
    Map Google Finance exchange:ticker syntax to standard financial-site format
    for web search queries while keeping `exchange_ticker` untouched in CSV.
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
    """Check whether an anomaly is suppressed by `ignored_alerts.json` until `override_until`."""
    entry = ignored_alerts.get(exchange_ticker.upper())
    if not entry:
        return False, ""

    override_until = parse_iso_date(str(entry.get("override_until", "")))
    if not override_until or today > override_until:
        return False, ""

    ignored_val = entry.get("ignored_value")
    tolerance_pct = float(entry.get("tolerance_pct", 0.15))
    reason = str(entry.get("reason", "Suppressed in ignored_alerts.json"))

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
SYSTEM_INSTRUCTION = """You are a precise institutional financial data analyst specializing in equity, REIT, and ETF dividends.
You MUST use Google Search to verify the latest official dividend/distribution declarations and current dividend yield.
Never guess or rely solely on outdated memory.

Follow these strict extraction rules:
1. REGULAR ANNUALIZED DIVIDENDS ONLY:
   - Compute `annual_dividend_per_share` from the MOST RECENT regular dividend declaration multiplied by its regular payment frequency:
     quarterly × 4, monthly × 12, semi-annual × 2, annual × 1.
   - For ETFs with variable distributions (e.g., VOO, SCHD, XEQT), use the trailing 12-month regular distributions per share (excluding year-end capital gains distributions) or current regular annualized run-rate.
   - STRICTLY EXCLUDE one-time special dividends, return-of-capital windfalls, or irregular supplemental payouts.
   - If the security does not pay a regular dividend, return 0.0 for both `annual_dividend_per_share` and `dividend_yield`, and "none" for `payment_frequency`.

2. EXACT DIVIDEND PAYMENT CURRENCY:
   - Return the exact currency in which the dividend is actually DECLARED/PAID — NOT necessarily the stock's trading currency.
   - Canadian TSX / TSXV stocks (e.g., TSE:CSU, TSE:CNQ, TSE:BAM, TSE:BIP.UN, TSE:NTR, TSE:AEM) frequently pay dividends in USD even though they trade in CAD. If a Canadian-listed stock declares/pays its dividend in USD, you MUST set `dividend_currency` = "USD" and report the USD amount.
   - UK stocks (LON:): If a UK stock pays dividends in pence (GBX / GBp), CONVERT pence to British Pounds (GBP) by dividing by 100 and set `dividend_currency` = "GBP" (e.g., 148.5p -> 1.485 GBP). If a UK stock declares dividends in USD or EUR, report the exact declared currency unless paid strictly in GBP.

3. US-LISTED ADRs:
   - For US-listed American Depositary Receipts (e.g., NYSE:TSM, NYSE:NVO, NYSE:BTI, NASDAQ:OMAB, OTCMKTS:NTDOY), ALWAYS return `dividend_currency` = "USD" and the annualized USD dividend paid PER ADR SHARE (accounting for the ADR-to-ordinary share ratio), NOT the underlying foreign share's local-currency dividend.

4. DIVIDEND YIELD FORMAT:
   - Return `dividend_yield` as a decimal fraction for spreadsheet percentage formatting (e.g., 0.0052 for 0.52%, 0.0385 for 3.85%). Never return 3.85 when you mean 3.85%.
"""

JSON_FALLBACK_INSTRUCTION = (
    "\n\nReturn ONLY a single valid JSON object (no markdown fences, no prose) with these exact keys:\n"
    '{"dividend_currency": "USD", "annual_dividend_per_share": 1.04, '
    '"dividend_yield": 0.0044, "payment_frequency": "quarterly", "notes": "1-sentence source note"}'
)


def build_ticker_prompt(
    exchange_ticker: str,
    exchange: str,
    ticker: str,
    web_ticker: str,
    today: date,
    include_json_format_hint: bool = False,
) -> str:
    adr_hint = (
        "Note: If this US-listed security is an ADR, report the USD dividend per ADR share."
        if exchange in US_ADR_HINT_EXCHANGES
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

    extra = JSON_FALLBACK_INSTRUCTION if include_json_format_hint else "Return only the verified JSON matching the required schema."
    return (
        f"As of {today.isoformat()}, search live financial sources for the current REGULAR annualized "
        f"dividend per share, dividend currency, and forward dividend yield for:\n"
        f"- Google Finance Ticker: {exchange_ticker}\n"
        f"- Standard Web / Yahoo Finance Ticker: {web_ticker}\n"
        f"- Exchange: {exchange} | Symbol: {ticker}\n\n"
        f"{adr_hint}\n{tsx_hint}\n{uk_hint}\n"
        f"{extra}"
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

    # Defensive check: if model returned percentage (e.g., 3.45) instead of decimal (0.0345)
    if div_yield > 1.0:
        logger.warning(
            "%s: dividend_yield=%.4f exceeded 1.0; normalizing percentage -> decimal %.6f",
            exchange_ticker,
            div_yield,
            div_yield / 100.0,
        )
        div_yield = div_yield / 100.0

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
    """Query Gemini with Google Search grounding + Structured Outputs (with 2.5 compatibility)."""
    web_ticker = map_to_web_ticker(exchange, ticker)
    use_native_json = supports_native_json_with_search(model_name)

    last_exc: Optional[Exception] = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            prompt = build_ticker_prompt(
                exchange_ticker=exchange_ticker,
                exchange=exchange,
                ticker=ticker,
                web_ticker=web_ticker,
                today=today,
                include_json_format_hint=not use_native_json,
            )

            config_kwargs: dict = {
                "system_instruction": SYSTEM_INSTRUCTION,
                "tools": [types.Tool(google_search=types.GoogleSearch())],
                "temperature": 0.0,
            }
            if use_native_json:
                config_kwargs["response_mime_type"] = "application/json"
                config_kwargs["response_schema"] = DividendQuote

            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(**config_kwargs),
            )

            parsed = getattr(response, "parsed", None) if use_native_json else None
            if isinstance(parsed, DividendQuote):
                quote = parsed
            elif response.text:
                cleaned = extract_json_object(response.text)
                quote = DividendQuote.model_validate_json(cleaned)
            else:
                raise ValueError("Empty response received from Gemini API.")

            return normalize_quote(quote, exchange_ticker)

        except APIError as exc:
            last_exc = exc
            err_str = str(exc)
            # Automatic fallback if any model rejects response_mime_type with tools
            if use_native_json and "response mime type" in err_str.lower():
                logger.warning(
                    "%s: %s rejected native JSON + google_search; retrying with grounded JSON prompt.",
                    exchange_ticker,
                    model_name,
                )
                use_native_json = False
                continue

            status_code = getattr(exc, "code", None)
            is_retryable = status_code in {429, 500, 502, 503, 504} or "429" in err_str or "RESOURCE_EXHAUSTED" in err_str
            if not is_retryable or attempt == MAX_RETRIES:
                raise
            wait_sec = BASE_BACKOFF_SEC * (2 ** (attempt - 1)) + random.uniform(0.5, 2.5)
            logger.warning(
                "%s (%s): Retryable APIError (code=%s, attempt %d/%d). Sleeping %.1fs...",
                exchange_ticker,
                model_name,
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
                "%s (%s): Parse/network error (%s, attempt %d/%d). Retrying in %.1fs...",
                exchange_ticker,
                model_name,
                exc,
                attempt,
                MAX_RETRIES,
                wait_sec,
            )
            time.sleep(wait_sec)

    raise RuntimeError(f"Exhausted retries for {exchange_ticker} on {model_name}: {last_exc}")


# =============================================================================
# Anomaly Evaluation & PR Body Generation
# =============================================================================
def evaluate_change(
    old_row: dict[str, str],
    quote: DividendQuote,
    model_used: str,
    threshold: float = ANOMALY_THRESHOLD,
) -> tuple[bool, Optional[AnomalyRecord]]:
    """Classify a fetched quote as Routine (False, None) or Flagged Anomaly (True, AnomalyRecord)."""
    exchange_ticker = old_row["exchange_ticker"]
    old_div = parse_float(old_row.get("annual_dividend_per_share", ""))
    old_date = parse_iso_date(old_row.get("last_updated", ""))
    old_curr = old_row.get("dividend_currency", "").strip().upper()
    new_div = quote.annual_dividend_per_share
    new_curr = quote.dividend_currency.upper()

    # Newly added row with no prior baseline -> populate routinely
    if old_div is None or old_date is None:
        return False, None

    if old_div > 0.0 and new_div == 0.0:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display="-100.0%",
            reason="Sudden drop to $0.00",
            model_used=model_used,
            model_notes=quote.notes,
        )

    if old_div == 0.0 and new_div > 0.0:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display="N/A (from $0)",
            reason="Dividend initiated from $0.00",
            model_used=model_used,
            model_notes=quote.notes,
        )

    if old_div == 0.0 and new_div == 0.0:
        return False, None

    pct_change = (new_div - old_div) / old_div
    pct_str = f"{pct_change:+.1%}"

    if old_curr and new_curr and old_curr != new_curr:
        return True, AnomalyRecord(
            exchange_ticker=exchange_ticker,
            old_value=old_div,
            new_value=new_div,
            old_currency=old_curr,
            new_currency=new_curr,
            pct_change_display=pct_str,
            reason=f"Currency changed ({old_curr} -> {new_curr})",
            model_used=model_used,
            model_notes=quote.notes,
        )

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
            model_used=model_used,
            model_notes=quote.notes,
        )

    return False, None


def build_pr_markdown(anomalies: list[AnomalyRecord], today: date) -> str:
    override_default = (today + timedelta(days=90)).isoformat()
    lines = [
        "## ⚠️ Dividend Anomaly Review Required",
        "",
        f"Automated dividend check (`{today.isoformat()}`) detected **{len(anomalies)}** change(s) "
        f"exceeding the safety threshold (sudden drop to `$0`, change `> ±{ANOMALY_THRESHOLD:.0%}`, "
        f"currency change, or unexpected initiation). All Simple-tier anomalies were automatically "
        f"re-verified by `{COMPLEX_MODEL_NAME}` before openi
