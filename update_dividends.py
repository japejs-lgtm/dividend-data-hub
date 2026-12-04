#!/usr/bin/env python3
"""
Automated Dividend Data Pipeline
--------------------------------
- Schema: exchange_ticker,ticker,exchange,dividend_currency,annual_dividend_per_share,
          ex_dividend_date,last_updated
- Free yfinance pre-pass for Simple US tickers.
- Thread-safe Circuit Breaker caps Gemini fallbacks to MAX_YFINANCE_FALLBACKS per run.
- Complex tickers (TSE, CVE, LON, OTCMKTS, US ADRs) route to COMPLEX_MODEL_NAME.
- Simple-tier anomalies auto-escalate to COMPLEX_MODEL_NAME before opening a PR.
- Runs concurrently via ThreadPoolExecutor (--workers 6).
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
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from google import genai
from google.genai import types
from google.genai.errors import APIError
from pydantic import BaseModel, Field, field_validator

try:
    import yfinance as yf
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    YFINANCE_AVAILABLE = True
except ImportError:
    yf = None  # type: ignore[assignment]
    YFINANCE_AVAILABLE = False

# =============================================================================
# Top-Level Configuration Constants
# =============================================================================
SIMPLE_MODEL_NAME: str = "gemini-2.5-flash-lite"
COMPLEX_MODEL_NAME: str = "gemini-3.5-flash-lite"
REFRESH_DAYS: int = 30
DEFAULT_LIMIT: int = 100
DEFAULT_WORKERS: int = 6
ANOMALY_THRESHOLD: float = 0.50
YFINANCE_VERIFY_THRESHOLD: float = 0.15
MAX_YFINANCE_FALLBACKS: int = 15  # Safety circuit breaker cap per run
MAX_RETRIES: int = 4
BASE_BACKOFF_SEC: float = 5.0

CSV_COLUMNS: list[str] = [
    "exchange_ticker",
    "ticker",
    "exchange",
    "dividend_currency",
    "annual_dividend_per_share",
    "ex_dividend_date",
    "last_updated",
]

EXCHANGE_SUFFIX_MAP: dict[str, str] = {
    "TSE": ".TO",
    "CVE": ".V",
    "NEO": ".NE",
    "LON": ".L",
    "EPA": ".PA",
    "ETR": ".DE",
    "AMS": ".AS",
    "SWX": ".SW",
    "ASX": ".AX",
    "HKG": ".HK",
    "TYO": ".T",
    "BIT": ".MI",
    "BME": ".MC",
    "STO": ".ST",
    "CPH": ".CO",
}

SIMPLE_US_EXCHANGES: set[str] = {"NASDAQ", "NYSE", "NYSEARCA", "NYSEAMERICAN", "BATS"}
US_ADR_HINT_EXCHANGES: set[str] = SIMPLE_US_EXCHANGES | {"OTCMKTS", "OTCBB"}

COMPLEX_TICKERS: set[str] = {
    "NYSE:TSM", "NYSE:NVO", "NYSE:BTI", "NASDAQ:OMAB", "NYSE:HESM", "NASDAQ:COST",
    "NYSE:PGR", "NASDAQ:CME", "NASDAQ:ASML", "NASDAQ:AZN", "NASDAQ:SNY", "NASDAQ:VOD",
    "NYSE:BABA", "NYSE:BHP", "NYSE:BP", "NYSE:DEO", "NYSE:EC", "NYSE:GSK",
    "NYSE:HSBC", "NYSE:INFY", "NYSE:MAIN", "NYSE:PBR", "NYSE:RIO", "NYSE:SAP",
    "NYSE:SHEL", "NYSE:SONY", "NYSE:TM", "NYSE:TTE", "NYSE:UL", "NYSE:VALE",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("dividend_pipeline")


# =============================================================================
# Structured Output Schema & Data Models
# =============================================================================
class DividendQuote(BaseModel):
    dividend_currency: str = Field(
        description="3-letter ISO currency code (USD, CAD, GBP, EUR) or GBX. For US ADRs, must be USD."
    )
    annual_dividend_per_share: float = Field(
        ge=0.0,
        description="Current regular annualized dividend per share in dividend_currency. Exclude specials. 0.0 if none.",
    )
    ex_dividend_date: Optional[str] = Field(
        None,
        description="Most recent or upcoming ex-dividend date in YYYY-MM-DD ISO format, or null if non-payer/unknown.",
    )
    payment_frequency: str = Field(
        description="One of 'monthly', 'quarterly', 'semi-annual', 'annual', or 'none'."
    )
    notes: str = Field(
        description="Ultra-terse note, max 8 words (e.g., '$0.26/qtr USD x 4')."
    )

    @field_validator("dividend_currency")
    @classmethod
    def normalize_currency_code(cls, v: str) -> str:
        code = v.strip().upper()
        if len(code) >= 3 and code[:3].isalpha():
            return code[:3]
        return code

    @field_validator("ex_dividend_date")
    @classmethod
    def validate_iso_date(cls, v: Optional[str]) -> Optional[str]:
        if not v:
            return None
        clean = v.strip()[:10]
        try:
            date.fromisoformat(clean)
            return clean
        except ValueError:
            return None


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


@dataclass
class TickerOutcome:
    idx: int
    status: str  # "routine", "anomaly", "suppressed", "skipped", "failed"
    source: str
    escalated: bool = False
    updated_row: Optional[dict[str, str]] = None
    anomaly: Optional[AnomalyRecord] = None


class CircuitBreaker:
    """Thread-safe circuit breaker limiting Gemini fallbacks when yfinance is rejected."""

    def __init__(self, max_fallbacks: int):
        self.max_fallbacks = max_fallbacks
        self.count = 0
        self._lock = threading.Lock()

    def try_acquire(self) -> bool:
        with self._lock:
            if self.count < self.max_fallbacks:
                self.count += 1
                return True
            return False


# =============================================================================
# Helper Functions
# =============================================================================
def parse_exchange_ticker(row: dict[str, str]) -> tuple[str, str, str]:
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
    if exchange_ticker.upper() in COMPLEX_TICKERS:
        return "complex"
    if exchange.upper() in SIMPLE_US_EXCHANGES:
        return "simple"
    return "complex"


def supports_native_json_with_search(model_name: str) -> bool:
    lowered = model_name.lower()
    return not ("gemini-2.5" in lowered or "gemini-2.0" in lowered)


def extract_json_object(raw_text: str) -> str:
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
        rows = []
        for raw_row in csv.DictReader(f):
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
            return {}
        return {k.strip().upper(): v for k, v in data.items() if isinstance(v, dict)}
    except json.JSONDecodeError:
        return {}


def is_alert_suppressed(
    exchange_ticker: str,
    new_value: float,
    today: date,
    ignored_alerts: dict[str, dict],
) -> tuple[bool, str]:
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

    if abs(new_value - ignored_float) / abs(ignored_float) <= tolerance_pct:
        return True, f"Suppressed ~{ignored_float} until {override_until.isoformat()} ({reason})"
    return False, ""


# =============================================================================
# Free yfinance Pre-Pass (Simple US Tickers Only)
# =============================================================================
def try_yfinance_simple_us(row: dict[str, str], web_ticker: str) -> Optional[DividendQuote]:
    if not YFINANCE_AVAILABLE or yf is None:
        return None

    try:
        info = yf.Ticker(web_ticker).info or {}
        if not info:
            return None

        currency = str(info.get("currency") or "").strip().upper()
        if currency != "USD":
            return None

        quote_type = str(info.get("quoteType") or "").upper()
        price = info.get("regularMarketPrice") or info.get("currentPrice") or info.get("previousClose") or info.get("navPrice")

        if quote_type == "ETF":
            annual_div = info.get("trailingAnnualDividendRate") or info.get("dividendRate")
        else:
            annual_div = info.get("dividendRate")

        if annual_div is None or price is None:
            return None

        annual_div = float(annual_div)
        price = float(price)

        if annual_div <= 0.0 or price <= 0.0:
            return None

        # Sanity check: verify with Gemini if annual payout exceeds 35% of stock price
        if (annual_div / price) > 0.35:
            return None

        old_div = parse_float(row.get("annual_dividend_per_share", ""))
        old_date = parse_iso_date(row.get("last_updated", ""))
        if old_div is not None and old_date is not None:
            if old_div <= 0.0:
                return None
            if abs(annual_div - old_div) / old_div > YFINANCE_VERIFY_THRESHOLD:
                return None

        # Parse Yahoo exDividendDate (Unix timestamp integer or string)
        ex_date_str: Optional[str] = None
        raw_ex = info.get("exDividendDate")
        if raw_ex:
            try:
                if isinstance(raw_ex, (int, float)) and raw_ex > 0:
                    ex_date_str = datetime.fromtimestamp(raw_ex, tz=timezone.utc).strftime("%Y-%m-%d")
                elif isinstance(raw_ex, str):
                    ex_date_str = date.fromisoformat(raw_ex.strip()[:10]).isoformat()
            except Exception:
                ex_date_str = None

        return DividendQuote(
            dividend_currency="USD",
            annual_dividend_per_share=round(annual_div, 6),
            ex_dividend_date=ex_date_str,
            payment_frequency="regular",
            notes="yfinance USD verified",
        )
    except Exception:
        return None


# =============================================================================
# Gemini Prompt & API Execution
# =============================================================================
SYSTEM_INSTRUCTION = """You are a precise institutional financial data analyst specializing in equity, REIT, and ETF dividends.
You MUST use Google Search to verify the latest official dividend declarations and ex-dividend date.

Strict rules:
1. REGULAR ANNUALIZED DIVIDENDS ONLY:
   - Compute `annual_dividend_per_share` from MOST RECENT regular dividend x frequency (quarterly x 4, monthly x 12, semi-annual x 2, annual x 1).
   - For ETFs with variable distributions, use trailing 12-month regular distributions (excluding capital gains) or current regular annualized run-rate.
   - EXCLUDE one-time special or irregular dividends. Return 0.0 if none.
2. EX-DIVIDEND DATE:
   - Return the most recent (or upcoming confirmed) regular ex-dividend date in ISO YYYY-MM-DD format. Return null if non-payer or unknown.
3. EXACT DIVIDEND CURRENCY:
   - Return the currency in which the dividend is DECLARED/PAID.
   - Canadian TSX/TSXV stocks (TSE:CSU, TSE:CNQ, TSE:BAM, TSE:BIP.UN) often pay in USD -> set `dividend_currency`="USD".
   - UK stocks (LON:): If paid in pence (GBX/p), DIVIDE by 100 and set `dividend_currency`="GBP".
4. US-LISTED ADRs:
   - For US ADRs (NYSE:TSM, NYSE:NVO, NYSE:BTI, NASDAQ:OMAB, OTCMKTS:NTDOY), ALWAYS return `dividend_currency`="USD" and the annualized USD dividend PER ADR SHARE.
5. NOTES:
   - Keep `notes` ultra-terse (max 8 words, e.g., '$0.26/qtr USD x 4').
"""

JSON_FALLBACK_INSTRUCTION = (
    "\n\nReturn ONLY raw JSON with keys: "
    '{"dividend_currency":"USD","annual_dividend_per_share":1.04,'
    '"ex_dividend_date":"2026-02-12","payment_frequency":"quarterly","notes":"$0.26/qtr USD x 4"}'
)


def build_ticker_prompt(
    exchange_ticker: str,
    exchange: str,
    ticker: str,
    web_ticker: str,
    today: date,
    include_json_format_hint: bool = False,
) -> str:
    hints: list[str] = []
    if exchange in US_ADR_HINT_EXCHANGES:
        hints.append("If ADR, report USD dividend per ADR share.")
    if exchange in {"TSE", "CVE", "NEO"}:
        hints.append("Verify whether dividend is declared in CAD or USD.")
    if exchange == "LON":
        hints.append("If quoted in pence (GBX/p), divide by 100 and report GBP.")

    extra = JSON_FALLBACK_INSTRUCTION if include_json_format_hint else "Return only valid JSON matching the schema."
    hint_line = (" ".join(hints) + "\n") if hints else ""
    return (
        f"As of {today.isoformat()}, search live sources for the current REGULAR annualized dividend/share, "
        f"dividend currency, and most recent ex-dividend date (YYYY-MM-DD) for {exchange_ticker} "
        f"(web ticker: {web_ticker}).\n"
        f"{hint_line}{extra}"
    ).strip()


def normalize_quote(quote: DividendQuote, exchange_ticker: str) -> DividendQuote:
    currency = quote.dividend_currency.upper().strip()
    annual_div = quote.annual_dividend_per_share

    if currency == "GBX":
        annual_div = annual_div / 100.0
        currency = "GBP"

    if annual_div <= 0.0:
        annual_div = 0.0

    return DividendQuote(
        dividend_currency=currency,
        annual_dividend_per_share=round(annual_div, 6),
        ex_dividend_date=quote.ex_dividend_date,
        payment_frequency=quote.payment_frequency,
        notes=quote.notes.strip()[:120],
    )


def fetch_dividend_with_retry(
    client: genai.Client,
    model_name: str,
    exchange_ticker: str,
    exchange: str,
    ticker: str,
    today: date,
) -> DividendQuote:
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
                quote = DividendQuote.model_validate_json(extract_json_object(response.text))
            else:
                raise ValueError("Empty response from Gemini API.")

            return normalize_quote(quote, exchange_ticker)

        except APIError as exc:
            last_exc = exc
            err_str = str(exc)
            if use_native_json and "response mime type" in err_str.lower():
                use_native_json = False
                continue
            status_code = getattr(exc, "code", None)
            is_retryable = status_code in {429, 500, 502, 503, 504} or "429" in err_str or "RESOURCE_EXHAUSTED" in err_str
            if not is_retryable or attempt == MAX_RETRIES:
                raise
            wait_sec = BASE_BACKOFF_SEC * (2 ** (attempt - 1)) + random.uniform(0.5, 2.5)
            logger.warning("%s (%s): Retryable APIError (%s). Sleeping %.1fs...", exchange_ticker, model_name, status_code, wait_sec)
            time.sleep(wait_sec)

        except Exception as exc:
            last_exc = exc
            if attempt == MAX_RETRIES:
                raise
            time.sleep(BASE_BACKOFF_SEC * attempt)

    raise RuntimeError(f"Exhausted retries for {exchange_ticker} on {model_name}: {last_exc}")


# =============================================================================
# Anomaly Evaluation & Per-Ticker Worker
# =============================================================================
def evaluate_change(
    old_row: dict[str, str],
    quote: DividendQuote,
    model_used: str,
    threshold: float = ANOMALY_THRESHOLD,
) -> tuple[bool, Optional[AnomalyRecord]]:
    exchange_ticker = old_row["exchange_ticker"]
    old_div = parse_float(old_row.get("annual_dividend_per_share", ""))
    old_date = parse_iso_date(old_row.get("last_updated", ""))
    old_curr = old_row.get("dividend_currency", "").strip().upper()
    new_div = quote.annual_dividend_per_share
    new_curr = quote.dividend_currency.upper()

    if old_div is None or old_date is None:
        return False, None

    if old_div > 0.0 and new_div == 0.0:
        return True, AnomalyRecord(exchange_ticker, old_div, new_div, old_curr, new_curr, "-100.0%", "Sudden drop to $0.00", model_used, quote.notes)

    if old_div == 0.0 and new_div > 0.0:
        return True, AnomalyRecord(exchange_ticker, old_div, new_div, old_curr, new_curr, "N/A (from $0)", "Dividend initiated from $0.00", model_used, quote.notes)

    if old_div == 0.0 and new_div == 0.0:
        return False, None

    pct_change = (new_div - old_div) / old_div
    pct_str = f"{pct_change:+.1%}"

    if old_curr and new_curr and old_curr != new_curr:
        return True, AnomalyRecord(exchange_ticker, old_div, new_div, old_curr, new_curr, pct_str, f"Currency changed ({old_curr} -> {new_curr})", model_used, quote.notes)

    if abs(pct_change) > threshold:
        direction = "Spike" if pct_change > 0 else "Drop"
        return True, AnomalyRecord(exchange_ticker, old_div, new_div, old_curr, new_curr, pct_str, f"{direction} exceeds ±{threshold:.0%} threshold", model_used, quote.notes)

    return False, None


def apply_quote_to_row(row: dict[str, str], quote: DividendQuote, today: date) -> dict[str, str]:
    updated = dict(row)
    updated["dividend_currency"] = quote.dividend_currency
    updated["annual_dividend_per_share"] = f"{quote.annual_dividend_per_share:.4f}"
    updated["ex_dividend_date"] = quote.ex_dividend_date or row.get("ex_dividend_date", "")
    updated["last_updated"] = today.isoformat()
    return updated


def process_single_ticker(
    idx: int,
    row: dict[str, str],
    client: genai.Client,
    simple_model: str,
    complex_model: str,
    use_yfinance: bool,
    today: date,
    ignored_alerts: dict[str, dict],
    circuit_breaker: CircuitBreaker,
) -> TickerOutcome:
    exchange_ticker = row["exchange_ticker"]
    exchange = row["exchange"]
    ticker = row["ticker"]
    tier = classify_ticker_tier(exchange_ticker, exchange)

    # 1. Free yfinance pre-pass for Simple US tickers
    if use_yfinance and tier == "simple":
        web_ticker = map_to_web_ticker(exchange, ticker)
        yf_quote = try_yfinance_simple_us(row, web_ticker)
        if yf_quote is not None:
            logger.info(
                "ROUTINE  | %-15s | [yfinance] %.4f %s (ex: %s)",
                exchange_ticker,
                yf_quote.annual_dividend_per_share,
                yf_quote.dividend_currency,
                yf_quote.ex_dividend_date or "N/A",
            )
            return TickerOutcome(
                idx=idx,
                status="routine",
                source="yfinance",
                updated_row=apply_quote_to_row(row, yf_quote, today),
            )

        # Thread-safe Circuit Breaker check before consuming a Gemini fallback call
        if not circuit_breaker.try_acquire():
            logger.warning("SKIP     | %-15s | yfinance unverified; Gemini fallback cap reached (circuit breaker)", exchange_ticker)
            return TickerOutcome(idx=idx, status="skipped", source="circuit_breaker")

    # 2. Gemini lookup (Simple or Complex tier)
    primary_model = simple_model if tier == "simple" else complex_model
    model_used = primary_model
    escalated = False

    try:
        try:
            quote = fetch_dividend_with_retry(client, primary_model, exchange_ticker, exchange, ticker, today)
        except Exception as primary_exc:
            if primary_model != complex_model:
                logger.warning("ESCALATE | %-15s | %s failed (%s) -> %s", exchange_ticker, primary_model, primary_exc, complex_model)
                escalated = True
                model_used = f"escalated -> {complex_model}"
                quote = fetch_dividend_with_retry(client, complex_model, exchange_ticker, exchange, ticker, today)
            else:
                raise

        # Auto-escalate if Simple US ticker returned non-USD (unlisted ADR)
        if (
            primary_model != complex_model
            and not escalated
            and exchange in SIMPLE_US_EXCHANGES
            and quote.dividend_currency != "USD"
        ):
            logger.warning("ESCALATE | %-15s | Non-USD (%s) on US exchange -> %s", exchange_ticker, quote.dividend_currency, complex_model)
            escalated = True
            model_used = f"escalated -> {complex_model}"
            quote = fetch_dividend_with_retry(client, complex_model, exchange_ticker, exchange, ticker, today)

        is_anomaly, record = evaluate_change(row, quote, model_used=model_used)

        # Auto-escalate Simple-tier anomaly for second opinion before opening a PR
        if is_anomaly and primary_model != complex_model and not escalated:
            logger.warning("ESCALATE | %-15s | Simple anomaly (%s) -> %s", exchange_ticker, record.reason if record else "threshold", complex_model)
            escalated = True
            model_used = f"escalated -> {complex_model}"
            quote = fetch_dividend_with_retry(client, complex_model, exchange_ticker, exchange, ticker, today)
            is_anomaly, record = evaluate_change(row, quote, model_used=model_used)

        if is_anomaly and record is not None:
            suppressed, suppress_msg = is_alert_suppressed(exchange_ticker, quote.annual_dividend_per_share, today, ignored_alerts)
            if suppressed:
                logger.info("SUPPRESS | %-15s | %.4f %s | %s", exchange_ticker, quote.annual_dividend_per_share, quote.dividend_currency, suppress_msg)
                return TickerOutcome(idx=idx, status="suppressed", source=model_used, escalated=escalated)

            logger.warning(
                "ANOMALY  | %-15s | [%s] %.4f %s -> %.4f %s (%s | %s)",
                exchange_ticker,
                model_used,
                record.old_value,
                record.old_currency or "N/A",
                record.new_value,
                record.new_currency,
                record.pct_change_display,
                record.reason,
            )
            return TickerOutcome(
                idx=idx,
                status="anomaly",
                source=model_used,
                escalated=escalated,
                updated_row=apply_quote_to_row(row, quote, today),
                anomaly=record,
            )

        logger.info(
            "ROUTINE  | %-15s | [%s] %.4f %s (ex: %s) | %s",
            exchange_ticker,
            model_used,
            quote.annual_dividend_per_share,
            quote.dividend_currency,
            quote.ex_dividend_date or "N/A",
            quote.notes,
        )
        return TickerOutcome(
            idx=idx,
            status="routine",
            source=model_used,
            escalated=escalated,
            updated_row=apply_quote_to_row(row, quote, today),
        )

    except Exception as exc:
        logger.error("FAILED   | %-15s | %s", exchange_ticker, exc)
        return TickerOutcome(idx=idx, status="failed", source=model_used, escalated=escalated)


def build_pr_markdown(anomalies: list[AnomalyRecord], today: date) -> str:
    override_default = (today + timedelta(days=90)).isoformat()
    lines = [
        "## ⚠️ Dividend Anomaly Review Required",
        "",
        f"Automated dividend check (`{today.isoformat()}`) detected **{len(anomalies)}** change(s) "
        f"exceeding the safety threshold. All Simple-tier anomalies were re-verified by `{COMPLEX_MODEL_NAME}`.",
        "",
        "| Ticker | Old Value | New Value | % Change | Currency | Flag Reason | Verified By | Notes |",
        "| :--- | ---: | ---: | ---: | :---: | :--- | :--- | :--- |",
    ]

    for a in sorted(anomalies, key=lambda x: x.exchange_ticker):
        curr_display = a.new_currency if (not a.old_currency or a.old_currency == a.new_currency) else f"{a.old_currency} → {a.new_currency}"
        safe_notes = a.model_notes.replace("|", "/").replace("\n", " ").strip()
        lines.append(
            f"| `{a.exchange_ticker}` | `{a.old_value:.4f}` | `{a.new_value:.4f}` | "
            f"**{a.pct_change_display}** | `{curr_display}` | {a.reason} | `{a.model_used}` | {safe_notes} |"
        )

    snippet_obj = {
        a.exchange_ticker: {
            "override_until": override_default,
            "ignored_value": round(a.new_value, 4),
            "tolerance_pct": 0.15,
            "reason": f"Rejected false alarm ({a.reason})",
        }
        for a in sorted(anomalies, key=lambda x: x.exchange_ticker)
    }

    lines.extend(
        [
            "",
            "### How to Respond",
            "- **Accept changes:** Click **Merge pull request**.",
            "- **Reject false alarm:** Click **Close pull request**, then add to `ignored_alerts.json` on `main`:",
            "",
            "```json",
            json.dumps(snippet_obj, indent=2),
            "```",
        ]
    )
    return "\n".join(lines) + "\n"


def select_due_indices(
    rows: list[dict[str, str]],
    today: date,
    refresh_days: int,
    force: bool,
    limit: int,
    tier_filter: str = "all",
) -> list[int]:
    cutoff = today - timedelta(days=refresh_days)
    candidates: list[tuple[date, int]] = []
    for idx, row in enumerate(rows):
        tier = classify_ticker_tier(row["exchange_ticker"], row["exchange"])
        if tier_filter != "all" and tier != tier_filter:
            continue
        last_dt = parse_iso_date(row.get("last_updated", ""))
        if force or last_dt is None or last_dt <= cutoff:
            candidates.append((last_dt if last_dt is not None else date.min, idx))

    candidates.sort(key=lambda item: (item[0], item[1]))
    selected = [idx for _, idx in candidates]
    return selected[:limit] if limit > 0 else selected


def parse_args() -> argparse.Namespace:
    env_single_model = os.getenv("GEMINI_MODEL", "").strip()
    env_simple = os.getenv("GEMINI_SIMPLE_MODEL", "").strip() or SIMPLE_MODEL_NAME
    env_complex = os.getenv("GEMINI_COMPLEX_MODEL", "").strip() or COMPLEX_MODEL_NAME
    env_refresh_raw = os.getenv("REFRESH_DAYS", "").strip()
    env_refresh = int(env_refresh_raw) if env_refresh_raw.isdigit() else REFRESH_DAYS

    parser = argparse.ArgumentParser(description="Dividend pipeline (yfinance + tiered Gemini + ex-dividend date).")
    parser.add_argument("--csv", type=Path, default=Path("dividends.csv"))
    parser.add_argument("--proposed-csv", type=Path, default=Path("proposed_dividends.csv"))
    parser.add_argument("--pr-body", type=Path, default=Path("anomaly_pr_body.md"))
    parser.add_argument("--ignored-alerts", type=Path, default=Path("ignored_alerts.json"))
    parser.add_argument("--model", type=str, default=env_single_model)
    parser.add_argument("--simple-model", type=str, default=env_simple)
    parser.add_argument("--complex-model", type=str, default=env_complex)
    parser.add_argument("--tier", choices=["all", "simple", "complex"], default="all")
    parser.add_argument("--refresh-days", type=int, default=env_refresh)
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--max-fallbacks", type=int, default=MAX_YFINANCE_FALLBACKS, help=f"Circuit breaker cap (default: {MAX_YFINANCE_FALLBACKS})")
    parser.add_argument("--no-yfinance", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> int:
    start_time = time.monotonic()
    args = parse_args()
    today = datetime.now(timezone.utc).date()

    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        logger.error("GEMINI_API_KEY environment variable is missing.")
        return 1

    simple_model = args.model or args.simple_model
    complex_model = args.model or args.complex_model
    use_yfinance = (not args.no_yfinance) and YFINANCE_AVAILABLE
    circuit_breaker = CircuitBreaker(max_fallbacks=args.max_fallbacks)

    if not args.dry_run:
        for artifact in (args.proposed_csv, args.pr_body):
            if artifact.exists():
                artifact.unlink()

    rows = load_csv(args.csv)
    ignored_alerts = load_ignored_alerts(args.ignored_alerts)
    due_indices = select_due_indices(rows, today, args.refresh_days, args.force, args.limit, args.tier)

    logger.info(
        "Loaded %d tickers | Workers: %d | yfinance: %s | Circuit Breaker: max %d fallbacks | Due: %d",
        len(rows),
        max(1, args.workers),
        use_yfinance,
        args.max_fallbacks,
        len(due_indices),
    )

    if not due_indices:
        logger.info("All matching tickers are up to date. Nothing to do.")
        return 0

    client = genai.Client(api_key=api_key)
    routine_rows = [dict(r) for r in rows]
    anomaly_updates: dict[int, dict[str, str]] = {}
    anomalies: list[AnomalyRecord] = []

    yf_count = 0
    gemini_routine_count = 0
    escalated_count = 0
    suppressed_count = 0
    failed_count = 0
    skipped_count = 0

    max_workers = max(1, min(args.workers, len(due_indices)))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [
            executor.submit(
                process_single_ticker,
                idx,
                rows[idx],
                client,
                simple_model,
                complex_model,
                use_yfinance,
                today,
                ignored_alerts,
                circuit_breaker,
            )
            for idx in due_indices
        ]

        for future in as_completed(futures):
            outcome = future.result()
            if outcome.escalated:
                escalated_count += 1
            if outcome.status == "routine" and outcome.updated_row is not None:
                routine_rows[outcome.idx] = outcome.updated_row
                if outcome.source == "yfinance":
                    yf_count += 1
                else:
                    gemini_routine_count += 1
            elif outcome.status == "anomaly" and outcome.updated_row is not None and outcome.anomaly is not None:
                anomaly_updates[outcome.idx] = outcome.updated_row
                anomalies.append(outcome.anomaly)
            elif outcome.status == "suppressed":
                suppressed_count += 1
            elif outcome.status == "skipped":
                skipped_count += 1
            else:
                failed_count += 1

    routine_total = yf_count + gemini_routine_count

    if args.dry_run:
        logger.info("Dry-run enabled; no files were modified.")
    else:
        if routine_total > 0:
            write_csv_atomic(args.csv, routine_rows)
            logger.info("Wrote %d routine update(s) to %s.", routine_total, args.csv)

        if anomalies:
            proposed_rows = [dict(r) for r in routine_rows]
            for idx, updated_row in anomaly_updates.items():
                proposed_rows[idx] = updated_row
            write_csv_atomic(args.proposed_csv, proposed_rows)
            args.pr_body.write_text(build_pr_markdown(anomalies, today), encoding="utf-8")
            logger.info("Staged %d anomaly update(s) into %s and %s.", len(anomalies), args.proposed_csv, args.pr_body)

    elapsed = time.monotonic() - start_time
    logger.info(
        "Done in %.1fs | Routine: %d (yfinance: %d, Gemini: %d) | Escalated: %d | Anomalies: %d | Suppressed: %d | Skipped: %d | Failed: %d",
        elapsed,
        routine_total,
        yf_count,
        gemini_routine_count,
        escalated_count,
        len(anomalies),
        suppressed_count,
        skipped_count,
        failed_count,
    )

    if failed_count == len(due_indices) and len(due_indices) > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
