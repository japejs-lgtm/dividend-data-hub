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
USER_AGENT = "VibeCodePortfolio japejs@gmail.com"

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
    "PreTax_Income": [
        ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"),
        ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"),
        ("ifrs-full", "ProfitLossBeforeTax"),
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
        ("us-gaap", "LongTermDebt"),
        ("us-gaap", "LongTermDebtAndCapitalLeaseObligations"),
        ("ifrs-full", "NoncurrentBorrowings"),
        ("ifrs-full", "LongtermBorrowings"),
        ("ifrs-full", "Borrowings"),
    ],
    "Short_Term_Debt": [
        ("us-gaap", "DebtCurrent"),
        ("us-gaap", "LongTermDebtCurrent"),
        ("us-gaap", "ShortTermBorrowings"),
        ("us-gaap", "CommercialPaper"),
        ("us-gaap", "OtherShortTermBorrowings"),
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


def get_freshest_entries(facts_json, tag_list, is_shares=False):
    """Evaluates ALL candidate tags and picks the one with the most recent filing end date."""
    facts = facts_json.get("facts", {})
    best_entries = []
    best_curr = None
    best_max_end = ""

    for taxonomy, tag in tag_list:
        concept = facts.get(taxonomy, {}).get(tag)
        if not concept:
            continue
        units = concept.get("units", {})

        entries = None
        curr = None
        if is_shares:
            if "shares" in units and units["shares"]:
                entries, curr = units["shares"], "shares"
        else:
            for c in ("USD", "CAD"):
                if c in units and units[c]:
                    entries, curr = units[c], c
                    break
            if entries is None:
                for c, vals in units.items():
                    if c != "shares" and vals:
                        entries, curr = vals, c
                        break

        if not entries:
            continue

        valid = [
            e for e in entries
            if e.get("form") in VALID_FORMS and e.get("end") and e.get("val") is not None
        ]
        if not valid:
            continue

        max_end = max(e["end"] for e in valid)
        # Strictly greater keeps our priority list order when two tags share the exact same date
        if max_end > best_max_end:
            best_max_end = max_end
            best_entries = valid
            best_curr = curr

    return best_entries, best_curr


def compute_ttm(entries):
    """Calculates TTM using: Direct TTM (if filed) else Latest FY + Latest YTD - Prior Year YTD."""
    valid = [e for e in entries if e.get("start") and e.get("end") and e.get("val") is not None]
    if not valid:
        return None, None, None

    # Deduplicate by (start, end), keeping the most recently filed version
    dedup = {}
    for e in valid:
        key = (e["start"], e["end"])
        if key not in dedup or e.get("filed", "") > dedup[key].get("filed", ""):
            dedup[key] = e
    items = list(dedup.values())

    # 1. Check if company directly files a 12-month period (e.g., AMZN files direct TTM in 10-Q)
    twelve_month = [
        e for e in items
        if 330 <= (parse_date(e["end"]) - parse_date(e["start"])).days <= 380
    ]
    if not twelve_month:
        return None, None, None

    latest_12m = max(twelve_month, key=lambda x: x["end"])
    latest_12m_end = parse_date(latest_12m["end"])

    # 2. Check for an even newer YTD period starting right after latest_12m ended
    annuals = [e for e in twelve_month if e.get("form") in ANNUAL_FORMS]
    latest_fy = max(annuals, key=lambda x: x["end"]) if annuals else latest_12m
    fy_end = parse_date(latest_fy["end"])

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
        # If the direct 12-month figure is already as fresh as the latest YTD, use it directly
        if latest_12m_end >= ytd_end:
            mode = "EDGAR_FY" if latest_12m.get("form") in ANNUAL_FORMS else "EDGAR_TTM"
            return latest_12m["val"], latest_12m["end"], mode

        ytd_days = (ytd_end - parse_date(latest_ytd["start"])).days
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

    mode = "EDGAR_FY" if latest_12m.get("form") in ANNUAL_FORMS else "EDGAR_TTM"
    return latest_12m["val"], latest_12m["end"], mode


def compute_instant(entries):
    """Gets the most recent balance sheet / share count figure."""
    if not entries:
        return None, None
    latest = max(entries, key=lambda x: (x["end"], x.get("filed", "")))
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
    rev_entries, rev_curr = get_freshest_entries(facts_json, TAGS["Revenue"])
    rev, period_end, source_mode = compute_ttm(rev_entries)

    op_entries, op_curr = get_freshest_entries(facts_json, TAGS["Operating_Income"])
    op_inc, op_end, _ = compute_ttm(op_entries)

    da_entries, _ = get_freshest_entries(facts_json, TAGS["DA"])
    da, _, _ = compute_ttm(da_entries)

    capex_entries, _ = get_freshest_entries(facts_json, TAGS["Total_CapEx"])
    capex_raw, _, _ = compute_ttm(capex_entries)
    capex = abs(capex_raw) if capex_raw is not None else None

    int_exp_entries, _ = get_freshest_entries(facts_json, TAGS["Interest_Expense"])
    int_exp, _, _ = compute_ttm(int_exp_entries)

    int_inc_entries, _ = get_freshest_entries(facts_json, TAGS["Interest_Income"])
    int_inc, _, _ = compute_ttm(int_inc_entries)

    if int_exp is not None or int_inc is not None:
        net_interest = (int_exp or 0) - (int_inc or 0)
    else:
        net_interest = None

    # Fallback: derive Operating Income from PreTax_Income + Net_Interest (common for 40-F / IFRS)
    derived_opinc = False
    if op_inc is None:
        pt_entries, _ = get_freshest_entries(facts_json, TAGS["PreTax_Income"])
        pretax, pt_end, _ = compute_ttm(pt_entries)
        if pretax is not None:
            op_inc = pretax + (net_interest or 0)
            op_end = op_end or pt_end
            derived_opinc = True

    tax_entries, _ = get_freshest_entries(facts_json, TAGS["Income_Tax"])
    inc_tax, _, _ = compute_ttm(tax_entries)

    # Balance sheet / instant metrics
    lt_debt_entries, _ = get_freshest_entries(facts_json, TAGS["Long_Term_Debt"])
    lt_debt, _ = compute_instant(lt_debt_entries)

    st_debt_entries, _ = get_freshest_entries(facts_json, TAGS["Short_Term_Debt"])
    st_debt, _ = compute_instant(st_debt_entries)

    cash_entries, _ = get_freshest_entries(facts_json, TAGS["Cash"])
    cash, _ = compute_instant(cash_entries)

    sti_entries, _ = get_freshest_entries(facts_json, TAGS["Short_Term_Investments"])
    sti, _ = compute_instant(sti_entries)

    # Only compute Net Debt if at least one debt tag was found (prevents fake negative net debt)
    if lt_debt is not None or st_debt is not None:
        total_debt = (lt_debt or 0) + (st_debt or 0)
        total_cash = (cash or 0) + (sti or 0)
        net_debt = total_debt - total_cash
    else:
        net_debt = None

    # Shares outstanding
    shares_entries, _ = get_freshest_entries(facts_json, TAGS["Shares_Out"], is_shares=True)
    shares, _ = compute_instant(shares_entries)

    report_curr = rev_curr or op_curr or row.get("Currency", "")
    final_period = period_end or op_end or ""

    missing = [
        name for name, val in [
            ("Rev", rev), ("OpInc", op_inc), ("DA", da),
            ("CapEx", capex), ("Tax", inc_tax), ("NetDebt", net_debt), ("Shares", shares),
        ]
        if val is None
    ]
    if missing:
        flag = f"MISSING: {','.join(missing)}"
    elif derived_opinc:
        flag = "OK (OpInc derived)"
    else:
        flag = "OK"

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
            time.sleep(0.15)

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
