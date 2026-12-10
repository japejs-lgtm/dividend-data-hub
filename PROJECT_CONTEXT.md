# VibeCode 2.1 Portfolio Template — Project README

## 1. Overall Goal
Build a smart, automated multi-currency stock portfolio and valuation template in **Google Sheets** (`VibeCode 2.1 Portfolio Template`) designed for eventual **commercial sale**, while establishing a clean data schema that can later power a **standalone web/mobile app**.

## 2. Core Capabilities
- **Automated Owner's Earnings (OE):** Calculate or ingest normalized Owner's Earnings across equities (starting from net income/cash flow and adjusting consistently for maintenance CapEx without double-counting depreciation/amortization or financing items, with explicit handling for special cases such as holdings companies, conglomerates, REITs, or ETFs).
- **Automated Portfolio Look-Through Earnings:** Roll up per-position ownership share or per-share look-through earnings into portfolio-level look-through earnings and look-through earnings yield.
- **Automated Dividend Run Rate & Earned Dividends:** Separate forward annual dividend run rate from historical earned dividends (by date range such as MTD, QTD, YTD, TTM, and cumulative) without requiring manual per-payment entry by the user.
- **Multi-Currency & Multi-Exchange Support:** Handle tickers across exchanges and currencies (including `USD`, `CAD`, `GBX` pence conversions, and `AUD`) cleanly in a unified reporting currency.

## 3. System Architecture & Responsibilities
- **GitHub + Google AI Studio (Data & Edge-Case Pipeline):** Scheduled GitHub Actions fetch and normalize market, fundamental, and dividend data across a ~1,000-ticker universe, using Gemini API (with Google Search grounding when needed) to resolve edge cases and output structured data files (e.g., CSV/JSON) for the sheet.
- **Google Sheets (Presentation, Portfolio Math & User Interface):** Consumes structured data feeds and user holdings/transactions to compute allocations, Owner's Earnings, look-through earnings, dividend run rate, and earned income cleanly and quickly.
- **Commercial & Future-App Readiness:** Keep raw data feeds, calculation/lookup layers, and user-facing views cleanly separated; avoid hardcoded personal data, API keys, or fragile volatile formulas across large tables; and keep column names and identifiers consistent so the data model can transition into a standalone app later.

## 4. How Each AI Should Assist
- **Google AI Studio / Pipeline Prompts:** Return clean, structured, deterministic data and follow exact field definitions, currency/unit rules, and fallback/null conventions for edge cases.
- **Gemini in Google Sheets:** Help write, audit, or optimize formulas, formatting, and sheet workflows within the active workbook without altering core schema conventions unless requested.
