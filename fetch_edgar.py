import csv
import gzip
import json
import os
import time
import urllib.request
from datetime import datetime, date

# ==============================================================================
# CONFIGURATION
# ==============================================================================
INPUT_CSV = "fundamentals_tickers.csv"
OUTPUT_CSV = "fundamentals.csv"
USER_AGENT = "VibeCodePortfolio japejs@gmail.com"  # <-- Put your email here

VALID_FORMS = {"10-K", "10-Q", "40-F", "20-F", "10-K/A", "10-Q/A", "40-F/A", "20-F/A"}
ANNUAL_FORMS = {"10-K", "40-F", "20-F", "10-K/A", "40-F/A", "20-F/A"}

# Priority fallback lists of (taxonomy, tag) for each metric
TAGS = {
    "Revenue": [
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "Revenues"),
        ("us-gaap", "SalesRevenueNet"),
        ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
        ("ifrs-full", "Revenue"),
    ],
    "Operating_Income": [
        ("us-gaap", "OperatingIncomeLoss"),
        ("ifrs-full", "ProfitLossFromOperatingActivities"),
    ],
    "DA": [
        ("us-gaap", "DepreciationDepletionAndAmortization"),
        ("us-gaap", "DepreciationAndAmortization"),
        ("us-gaap", "DepreciationAmortizationAndAccretionNet"),
        ("us-gaap", "Depreciation"),
        ("ifrs-full", "AdjustmentsForDepreciationAndAmortisationExpense"),
        ("ifrs-full", "DepreciationAndAmortisationExpense"),
    ],
    "Total_CapEx": [
        ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"),
        ("us-gaap", "PaymentsToAcquireProductiveAssets"),
        ("us-gaap", "CapitalExpendituresIncurredButNotYetPaid"),
        ("ifrs-full", "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities"),
    ],
    "Interest_Expense": [
        ("us-gaap", "InterestExpense"),
        ("us-gaap", "InterestExpenseDebt"),
        ("us-gaap", "InterestAndDebtExpense"),
        ("ifrs-full", "FinanceCosts"),
        ("ifrs-full", "InterestExpense"),
    ],
    "Interest_Income": [
        ("us-gaap", "InvestmentIncomeInterest"),
        ("us-gaap", "InterestIncomeOther"),
        ("us-gaap", "InterestAndDividendIncomeOperating"),
        ("ifrs-full", "InterestRevenueExpense"),
        ("ifrs-full", "FinanceIncome"),
    ],
    "Income_Tax": [
        ("us-gaap", "IncomeTaxExpenseBenefit"),
        ("ifrs-full", "IncomeTaxExpenseContinuingOperations"),
    ],
    "Long_Term_Debt": [
        ("us-gaap", "LongTermDebtNoncurrent"),
        ("us-gaap", "LongTermDebtAndCapitalLeaseObligations"),
        ("us-gaap", "LongTermDebt"),
        ("ifrs-full", "NoncurrentBorrowings"),
        ("ifrs-full", "LongtermBorrowings"),
    ],
    "Short_Term_Debt": [
        ("us-gaap", "DebtCurrent"),
        ("us-gaap", "ShortTermBorrowings"),
        ("us-gaap", "LongTermDebtCurrent"),
        ("us-gaap", "CommercialPaper"),
        ("ifrs-full", "CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings"),
        ("ifrs-full", "ShorttermBorrowings"),
    ],
    "Cash": [
        ("us-gaap", "CashAndCashEquivalentsAtCarryingValue"),
        ("us-gaap", "CashCashEquivalentsAndShortTermInvestments"),
        ("ifrs-full", "CashAndCashEquivalents"),
    ],
    "Short_Term_Investments": [
        ("us-gaap", "MarketableSecuritiesCurrent"),
        ("us-gaap", "ShortTermInvestments"),
        ("us-gaap", "AvailableForSaleSecuritiesDebtSecuritiesCurrent"),
        ("ifrs-full", "CurrentFinancialAssets"),
    ],
    "Shares_Out": [
        ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding"),
        ("us-gaap", "CommonStockSharesOutstanding"),
        ("dei", "EntityCommonStockSharesOutstanding"),
        ("ifrs-full", "AdjustedWeightedAverageShares"),
        ("ifrs-full", "NumberOfSharesIssued"),
    ],
}


def parse_date(d_str):
    return datetime.strptime(d_str, "%Y-%m-%d").date()


def fetch_company_facts(cik):
    cik_padded = str(cik).strip().zfill(10)
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik_padded}.json"
    req = urllib.request.Request(
        url,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        if resp.info().get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        return json.loads(raw.decode("utf-8"))


def get_fact_entries(facts_json, tag_list, is_shares=False):
    facts = facts_json.get("facts", {})
    for taxonomy, tag in tag_list:
        concept = facts.get(taxonomy, {}).get(tag)
        if not concept:
            continue
        units = concept.get("units", {})
        if is_shares:
            if "shares" in units and units["shares"]:
                return units["shares"], "shares"
        else:
            # Prefer USD or CAD if present, otherwise first available currency
            for curr in ("USD", "CAD"):
                if curr in units and units[curr]:
                    return units[curr], curr
            for curr, vals in units.items():
                if curr != "shares" and vals:
                    return vals, curr
    return [], None


def compute_ttm(entries):
    """Calculates TTM using: Latest FY + Latest YTD - Prior Year YTD."""
    valid = [
        e for e in entries
        if e.get("form") in VALID_FORMS and e.get("start") and e.get("end") and e.get("val") is not None
    ]
    if not valid:
        return None, None, None

    # Deduplicate by (start, end), keeping the most recently filed version
    dedup = {}
    for e in valid:
        key = (e["start"], e["end"])
        if key not in dedup or e.get("filed", "") > dedup[key].get("filed", ""):
            dedup[key] = e
    items = list(dedup.values())

    # 1. Find most recent annual period (330 to 380 days)
    annuals = []
    for e in items:
        days = (parse_date(e["end"]) - parse_date(e["start"])).days
        if 330 <= days <= 380 and e.get("form") in ANNUAL_FORMS:
            annuals.append(e)
    if not annuals:
        return None, None, None

    latest_fy = max(annuals, key=lambda x: x["end"])
    fy_end = parse_date(latest_fy["end"])

    # 2. Check for a newer YTD period starting right after latest_fy ended
    ytds = []
    for e in items:
        s_date = parse_date(e["start"])
        e_date = parse_date(e["end"])
        days = (e_date - s_date).days
        if e_date > fy_end and abs((s_date - fy_end).days) <= 15 and 70 <= days <= 300:
            ytds.append(e)

    if ytds:
        latest_ytd = max(ytds, key=lambda x: x["end"])
        ytd_end = parse_date(latest_ytd["end"])
        ytd_days = (ytd_end - parse_date(latest_ytd["start"])).days

        # 3. Find matching prior-year YTD period
        prev_matches = []
        for e in items:
            e_date = parse_date(e["end"])
            days = (e_date - parse_date(e["start"])).days
            gap = (ytd_end - e_date).days
            if 350 <= gap <= 380 and abs(days - ytd_days) <= 15:
                prev_matches.append(e)

        if prev_matches:
            prev_ytd = max(prev_matches, key=lambda x: x.get("filed", ""))
            ttm_val = latest_fy["val"] + latest_ytd["val"] - prev_ytd["val"]
            return ttm_val, latest_ytd["end"], "EDGAR_TTM"

    return latest_fy["val"], latest_fy["end"], "EDGAR_FY"


def compute_instant(entries):
    """Gets the most recent balance sheet / share count figure."""
    valid = [
        e for e in entries
        if e.get("form") in VALID_FORMS and e.get("end") and e.get("val") is not None
    ]
    if not valid:
        return None, None
    latest = max(valid, key=lambda x: (x["end"], x.get("filed", "")))
    return latest["val"], latest["end"]


def to_millions(val):
    if val is None:
        return ""
    return round(val / 1_000_000, 2)


def process_ticker(row):
    ticker = row["Ticker"].strip()
    exchange = row["Exchange"].strip()
    cik = row["CIK"].strip()

    try:
        facts_json = fetch_company_facts(cik)
    except Exception as exc:
        print(f"[ERROR] {ticker} (CIK {cik}): {exc}")
        return {
            "Ticker": ticker,
            "Exchange": exchange,
            "Report_Curr": row.get("Currency", ""),
            "Period_End": "",
            "Revenue": "",
            "Operating_Income": "",
            "DA": "",
            "Total_CapEx": "",
            "Net_Interest": "",
            "Income_Tax": "",
            "Net_Debt": "",
            "Shares_Out": "",
            "Data_Source": "EDGAR_ERROR",
            "Last_Updated": date.today().isoformat(),
            "Flag": f"FETCH_FAILED: {exc}",
        }

    # Flow metrics (TTM)
    rev_entries, rev_curr = get_fact_entries(facts_json, TAGS["Revenue"])
    rev, period_end, source_mode = compute_ttm(rev_entries)

    op_entries, op_curr = get_fact_entries(facts_json, TAGS["Operating_Income"])
    op_inc, op_end, _ = compute_ttm(op_entries)

    da_entries, _ = get_fact_entries(facts_json, TAGS["DA"])
    da, _, _ = compute_ttm(da_entries)

    capex_entries, _ = get_fact_entries(facts_json, TAGS["Total_CapEx"])
    capex_raw, _, _ = compute_ttm(capex_entries)
    capex = abs(capex_raw) if capex_raw is not None else None

    int_exp_entries, _ = get_fact_entries(facts_json, TAGS["Interest_Expense"])
    int_exp, _, _ = compute_ttm(int_exp_entries)

    int_inc_entries, _ = get_fact_entries(facts_json, TAGS["Interest_Income"])
    int_inc, _, _ = compute_ttm(int_inc_entries)

    if int_exp is not None or int_inc is not None:
        net_interest = (int_exp or 0) - (int_inc or 0)
    else:
        net_interest = None

    tax_entries, _ = get_fact_entries(facts_json, TAGS["Income_Tax"])
    inc_tax, _, _ = compute_ttm(tax_entries)

    # Balance sheet / instant metrics
    lt_debt_entries, _ = get_fact_entries(facts_json, TAGS["Long_Term_Debt"])
    lt_debt, _ = compute_instant(lt_debt_entries)

    st_debt_entries, _ = get_fact_entries(facts_json, TAGS["Short_Term_Debt"])
    st_debt, _ = compute_instant(st_debt_entries)

    cash_entries, _ = get_fact_entries(facts_json, TAGS["Cash"])
    cash, _ = compute_instant(cash_entries)

    sti_entries, _ = get_fact_entries(facts_json, TAGS["Short_Term_Investments"])
    sti, _ = compute_instant(sti_entries)

    if lt_debt is not None or st_debt is not None or cash is not None:
        total_debt = (lt_debt or 0) + (st_debt or 0)
        total_cash = (cash or 0) + (sti or 0)
        net_debt = total_debt - total_cash
    else:
        net_debt = None

    # Shares outstanding (TTM diluted preferred, else instant)
    shares_entries, _ = get_fact_entries(facts_json, TAGS["Shares_Out"], is_shares=True)
    shares, _ = compute_instant(shares_entries)

    report_curr = rev_curr or op_curr or row.get("Currency", "")
    final_period = period_end or op_end or ""

    missing = [
        name for name, val in [
            ("Rev", rev), ("OpInc", op_inc), ("DA", da),
            ("CapEx", capex), ("Tax", inc_tax), ("Shares", shares),
        ]
        if val is None
    ]
    flag = "OK" if not missing else f"MISSING: {','.join(missing)}"

    print(f"[OK] {ticker} | {report_curr} | {final_period} | {source_mode} | {flag}")

    return {
        "Ticker": ticker,
        "Exchange": exchange,
        "Report_Curr": report_curr,
        "Period_End": final_period,
        "Revenue": to_millions(rev),
        "Operating_Income": to_millions(op_inc),
        "DA": to_millions(da),
        "Total_CapEx": to_millions(capex),
        "Net_Interest": to_millions(net_interest),
        "Income_Tax": to_millions(inc_tax),
        "Net_Debt": to_millions(net_debt),
        "Shares_Out": to_millions(shares),
        "Data_Source": source_mode or "EDGAR",
        "Last_Updated": date.today().isoformat(),
        "Flag": flag,
    }


def main():
    fieldnames = [
        "Ticker", "Exchange", "Report_Curr", "Period_End",
        "Revenue", "Operating_Income", "DA", "Total_CapEx",
        "Net_Interest", "Income_Tax", "Net_Debt", "Shares_Out",
        "Data_Source", "Last_Updated", "Flag",
    ]

    # Preserve any existing non-EDGAR rows (e.g., CANADA_AI) if fundamentals.csv exists
    existing_rows = {}
    if os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, "r", newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                existing_rows[r["Ticker"]] = r

    with open(INPUT_CSV, "r", newline="", encoding="utf-8") as f:
        tickers = list(csv.DictReader(f))

    for row in tickers:
        if row.get("Source", "").strip().upper() == "EDGAR" and row.get("CIK", "").strip():
            result = process_ticker(row)
            existing_rows[result["Ticker"]] = result
            time.sleep(0.15)  # Stay safely under SEC's 10 requests/second limit

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for t in tickers:
            tk = t["Ticker"].strip()
            if tk in existing_rows:
                writer.writerow(existing_rows[tk])

    print(f"Done! Wrote {len(existing_rows)} rows to {OUTPUT_CSV}.")


if __name__ == "__main__":
    main()
