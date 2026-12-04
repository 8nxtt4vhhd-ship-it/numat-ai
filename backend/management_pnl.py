"""Numat's management P&L presentation, based on the workbook Summary."""

from decimal import Decimal
import re
from statistics import median

from quickbooks import report_lines


GROUPS = {
    "INCOME": "4006 4008 4007 4200.1",
    "COST OF GOODS SOLD": "5050 5059 5100 5102",
    "EQUIPMENT EXPENSE": "7010 7015 7020 7060 7761",
    "PAYROLL COSTS": "5150 5151 6500 6710 7200",
    "PREMISES EXPENSES": "6700 7000 7001 7050 7055 7400 7850",
    "SALES & MARKETING EXPENSE": "6450 6100 6010 6451 6460 7600 7601 7650 7651 7660 7662 8950",
    "OTHER EXPENSES": "6150 6200 6201 6600 6850 7100 7120 7350 6202 9940 7760",
    "TAXES": "7300 9900 9910 9930",
}
FREIGHT = "5760 5765 5752"
DIRECT_EXPENSE = "5200 6400 7800"
ANNUAL_POSTING_CODES = {"5102", "5151", "6202"}
HEADINGS = (
    "INCOME", "COST OF GOODS SOLD", "FREIGHT", "5100 DIRECT LABOR", "DIRECT EXPENSE", "GP",
    "EQUIPMENT EXPENSE", "PAYROLL COSTS", "PREMISES EXPENSES", "SALES & MARKETING EXPENSE",
    "OTHER EXPENSES", "TAXES", "OVERHEAD TOTAL", "PROFIT BEFORE TAX", "PROFIT AFTER TAX",
    "LABOUR", "LABOUR %",
)
KNOWN_CODES = {
    code for codes in (*GROUPS.values(), FREIGHT, DIRECT_EXPENSE) for code in codes.split()
}
MAPPING_HEADINGS = (*GROUPS, "FREIGHT", "DIRECT EXPENSE")


def summarize(report, detail=None, mappings=None, estimates=None):
    amounts = dict.fromkeys(KNOWN_CODES, Decimal(0))
    extra = dict.fromkeys(MAPPING_HEADINGS, Decimal(0))
    unmapped = []
    for account_id, (_, label, value) in report_lines(report).items():
        value = Decimal((estimates or {}).get(account_id, value))
        match = re.match(r"^\s*(\d+(?:\.\d+)?)(?=\s|$|[-:])", label)
        if match and match[1] in amounts:
            amounts[match[1]] += Decimal(value)
            if detail is not None:
                detail[account_id] = (match[1], label, Decimal(value))
        else:
            heading = (mappings or {}).get(account_id)
            if not heading and match and match[1] == "7550":
                heading = "OTHER EXPENSES"
            if heading in extra:
                extra[heading] += Decimal(value)
                if detail is not None:
                    detail[account_id] = (heading, label, Decimal(value))
            else:
                unmapped.append((account_id, label, Decimal(value)))

    def total(codes):
        return sum((amounts[code] for code in codes.split()), Decimal(0))

    result = {heading: total(codes) + extra[heading] for heading, codes in GROUPS.items()}
    freight = total(FREIGHT) + extra["FREIGHT"]
    result["FREIGHT"] = -freight
    result["5100 DIRECT LABOR"] = result["LABOUR"] = amounts["5100"]
    result["DIRECT EXPENSE"] = freight + total(DIRECT_EXPENSE) + extra["DIRECT EXPENSE"]
    result["GP"] = result["INCOME"] - result["COST OF GOODS SOLD"] - result["DIRECT EXPENSE"]
    result["OVERHEAD TOTAL"] = sum(result[heading] for heading in (
        "EQUIPMENT EXPENSE", "PAYROLL COSTS", "PREMISES EXPENSES",
        "SALES & MARKETING EXPENSE", "OTHER EXPENSES",
    ))
    result["PROFIT BEFORE TAX"] = result["GP"] - result["OVERHEAD TOTAL"]
    result["PROFIT AFTER TAX"] = result["PROFIT BEFORE TAX"] - result["TAXES"]
    result["LABOUR %"] = result["LABOUR"] / result["INCOME"] if result["INCOME"] else None
    return result, unmapped


FLASH_HEADINGS = HEADINGS[:11] + ("OVERHEAD TOTAL", "PROFIT BEFORE TAX", "TAXES", "PROFIT AFTER TAX")
FLASH_SALES_SHARE = {
    "COST OF GOODS SOLD", "FREIGHT", "5100 DIRECT LABOR", "DIRECT EXPENSE", "GP",
    "OVERHEAD TOTAL", "PROFIT BEFORE TAX", "PROFIT AFTER TAX",
}
FLASH_ABSOLUTE_YOY = {"FREIGHT", "PROFIT BEFORE TAX", "PROFIT AFTER TAX"}


def flash_rows(snapshot):
    report, mappings = snapshot["report"], snapshot["mappings"]
    original, _ = summarize(report, mappings=mappings)
    flash, _ = summarize(report, mappings=mappings, estimates=snapshot["estimates"])
    history = {key: summarize(value, mappings=mappings)[0]
               for key, value in snapshot["history"].items()}
    year, month = map(int, snapshot["month"].split("-"))
    prior = [history.get(f"{year - offset:04d}-{month:02d}") for offset in (1, 2, 3)]
    index = 12 * year + month - 1
    trailing = [history.get(f"{step // 12:04d}-{step % 12 + 1:02d}")
                for step in range(index - 12, index)]
    rows = []
    for heading in FLASH_HEADINGS:
        value = flash[heading]
        comparisons = [period[heading] if period is not None else None for period in prior]
        previous = comparisons[0]
        average = sum(period[heading] for period in trailing) / 12 if all(p is not None for p in trailing) else None
        sales_share = value / flash["INCOME"] if heading in FLASH_SALES_SHARE and flash["INCOME"] else None
        yoy = None
        if previous and heading != "TAXES":
            yoy = (value - previous) / (abs(previous) if heading in FLASH_ABSOLUTE_YOY else previous)
        rolling = (value - average) / abs(average) if average and heading != "TAXES" else None
        rows.append((heading, original[heading], value, sales_share, comparisons, yoy, rolling))
    return rows


def final_comparisons(snapshot, rows):
    flash = snapshot.get("flash")
    original = (summarize(flash["report"], mappings=flash["mappings"], estimates=flash["estimates"])[0]
                if flash else None)
    return [
        (heading, original[heading] if original is not None else None, actual,
         actual - original[heading] if original is not None else None, snapshot["comments"].get(heading, ""))
        for heading, _, actual, *_ in rows
    ]


def flash_ytd(snapshot, current):
    """Compare like-for-like fiscal periods from the snapshot's saved history."""
    year, month = map(int, snapshot["month"].split("-"))
    end = year * 12 + month - 1
    start = (year - (month < 4)) * 12 + 3
    history = snapshot["history"]

    def accumulate(periods, month_result=None):
        values = [month_result] if month_result is not None else []
        for period in periods:
            raw = history.get(f"{period // 12:04d}-{period % 12 + 1:02d}")
            if raw is None:
                return None
            values.append(summarize(raw, mappings=snapshot["mappings"])[0])
        return {heading: sum(row[heading] for row in values)
                for heading in ("INCOME", "COST OF GOODS SOLD", "GP", "PROFIT AFTER TAX")}

    return accumulate(range(start, end), current), accumulate(range(start - 12, end - 11))


def flash_insights(snapshot):
    mappings = snapshot["mappings"]
    current_accounts = {}
    current, _ = summarize(snapshot["report"], current_accounts, mappings, snapshot["estimates"])
    year, month = map(int, snapshot["month"].split("-"))
    last_year = snapshot["history"].get(f"{year - 1:04d}-{month:02d}")
    prior = summarize(last_year, mappings=mappings)[0] if last_year is not None else None
    end = year * 12 + month - 1
    history = [snapshot["history"].get(f"{step // 12:04d}-{step % 12 + 1:02d}")
               for step in range(end - 12, end)]
    history_accounts = []
    if all(report is not None for report in history):
        for report in history:
            accounts = {}
            summarize(report, accounts, mappings)
            history_accounts.append(accounts)

    def movements(headings, codes):
        if not history_accounts:
            return None
        codes = set(codes.split())
        accounts = {}
        for period in [*history_accounts, current_accounts]:
            accounts.update(period)
        moves = []
        for key, (code, label, _) in accounts.items():
            if code in ANNUAL_POSTING_CODES:
                continue
            if code not in codes and code not in headings:
                continue
            value = current_accounts.get(key, ("", "", Decimal(0)))[2]
            average = sum(period.get(key, ("", "", Decimal(0)))[2] for period in history_accounts) / 12
            if value != average:
                moves.append((label, value, average))
        return sorted(moves, key=lambda row: (-abs(row[1] - row[2]), row[0]))[:6]

    overheads = ("EQUIPMENT EXPENSE", "PAYROLL COSTS", "PREMISES EXPENSES",
                 "SALES & MARKETING EXPENSE", "OTHER EXPENSES")

    def freight_totals(accounts):
        amounts = dict.fromkeys(FREIGHT.split(), Decimal(0))
        for code, _, amount in accounts.values():
            if code in amounts:
                amounts[code] += amount
        # QuickBooks presents invoiced freight as a credit in this P&L.
        revenue = -amounts["5760"]
        cost = amounts["5765"]
        other = amounts["5752"]
        sold_profit = revenue - cost
        return revenue, cost, sold_profit, other, sold_profit - other

    freight = freight_totals(current_accounts)
    averages = None
    if history_accounts:
        averages = tuple(sum(period) / 12 for period in zip(*(freight_totals(accounts) for accounts in history_accounts)))
    bridge = [
        (label, (current[key] - prior[key]) * sign)
        for label, key, sign in (
            ("Sales", "INCOME", 1), ("Cost of sales", "COST OF GOODS SOLD", -1),
            ("Direct expenses", "DIRECT EXPENSE", -1), ("Overheads", "OVERHEAD TOTAL", -1),
            ("Taxes", "TAXES", -1),
        )
    ] if prior else None
    return (
        movements(("COST OF GOODS SOLD",), GROUPS["COST OF GOODS SOLD"]),
        (freight, averages),
        movements(overheads, " ".join(GROUPS[group] for group in overheads)),
        bridge,
    )


def _unusual_flash_accounts(snapshot, history_reports, history_totals, current_sales):
    """Rank material movements outside an account's usual monthly range."""
    mappings = snapshot["mappings"]
    cost_codes = set(GROUPS["COST OF GOODS SOLD"].split()) | {"COST OF GOODS SOLD"}
    labels = {}

    def accounts(report, estimates=None):
        detail = {}
        summarize(report, detail, mappings, estimates)
        amounts = {}
        for account, (code, label, amount) in detail.items():
            if code in ANNUAL_POSTING_CODES:
                continue
            # Account numbers also match comparative periods where QuickBooks IDs changed.
            key = ("code", code) if code in KNOWN_CODES else ("id", account)
            labels[key] = (label, code)
            amounts[key] = amounts.get(key, Decimal(0)) + amount
        return amounts

    history = [accounts(report) for report in history_reports]
    current = accounts(snapshot["report"], snapshot["estimates"])
    monthly_sales = [row["INCOME"] for row in history_totals]
    materiality = max(Decimal(100), abs(current_sales) * Decimal("0.005"))
    exceptions = []
    for key, (label, code) in labels.items():
        actual = current.get(key, Decimal(0))
        values = [period.get(key, Decimal(0)) for period in history]
        adjusted = code in cost_codes
        if adjusted:
            if current_sales <= 0 or any(sales <= 0 for sales in monthly_sales):
                continue
            values = [value * current_sales / sales for value, sales in zip(values, monthly_sales)]
        usual = median(values)
        deviation = median(abs(value - usual) for value in values)
        change = actual - usual
        cutoff = max(materiality, abs(usual) * Decimal("0.10"), deviation * 3)
        if abs(change) >= cutoff:
            exceptions.append((label, actual, usual, change, adjusted))
    return sorted(exceptions, key=lambda item: (-abs(item[3]), item[0]))


def flash_commentary(snapshot, rows, year_to_date, previous_year_to_date):
    """Summarize the verified figures without inferring causes from ledger data."""
    current = {row[0]: row[2] for row in rows}
    previous = {row[0]: row[4][0] for row in rows}
    currency = snapshot["currency"]
    symbol = {"USD": "$", "GBP": "£", "EUR": "€"}.get(currency, f"{currency} " if currency else "")

    def money(value):
        return f"{'-' if value < 0 else ''}{symbol}{abs(value):,.0f}"

    def comparison(value, baseline):
        change = value - baseline
        if not change:
            return "unchanged"
        direction = "up" if change > 0 else "down"
        return f"{direction} {money(abs(change))}"

    def results(actual, prior):
        sales, gross, net = (actual[key] for key in ("INCOME", "GP", "PROFIT AFTER TAX"))
        margin = f" with a gross margin of {gross / sales:.1%}" if sales else ""
        net_label = "net profit" if net >= 0 else "net loss"
        output = f"Sales were {money(sales)}{margin} and {net_label} was {money(abs(net))}."
        if prior and prior["INCOME"] is not None and prior["PROFIT AFTER TAX"] is not None:
            sales_change = comparison(sales, prior["INCOME"])
            net_change = comparison(net, prior["PROFIT AFTER TAX"])
            output += f" Against the same period last year, sales were {sales_change} and the net result was {net_change}."
        else:
            output += " The matching prior-year figures are unavailable."
        return output

    def cost_rate(actual, baseline, period_label):
        sales = actual["INCOME"]
        baseline_sales = baseline["INCOME"]
        if sales <= 0 or baseline_sales <= 0:
            return ""
        actual_cost = actual["COST OF GOODS SOLD"]
        baseline_rate = baseline["COST OF GOODS SOLD"] / baseline_sales
        rate = actual_cost / sales
        points = (rate - baseline_rate) * 100
        prefix = f" Cost of sales was {rate:.1%} of sales versus {baseline_rate:.1%} {period_label}"
        if abs(points) < Decimal("0.05"):
            return prefix + ", broadly in line after allowing for the change in sales."
        excess = actual_cost - sales * baseline_rate
        return (prefix + f" ({points:+.1f} percentage points). That puts cost of sales {money(abs(excess))} "
                f"{'higher' if excess > 0 else 'lower'} than if costs had moved in line with sales.")

    ytd_text = (results(year_to_date, previous_year_to_date) if year_to_date is not None else
                "YTD figures are unavailable because one or more months in the financial year have not been synced.")
    if year_to_date is not None and previous_year_to_date is not None:
        ytd_text += cost_rate(year_to_date, previous_year_to_date, "in the same YTD period last year")
    month_text = results(current, previous)
    year, month = map(int, snapshot["month"].split("-"))
    end = year * 12 + month - 1
    raw_history = [snapshot["history"].get(f"{step // 12:04d}-{step % 12 + 1:02d}")
                   for step in range(end - 12, end)]
    if all(report is not None for report in raw_history):
        history = [summarize(report, mappings=snapshot["mappings"])[0] for report in raw_history]
        baseline = {heading: sum(period[heading] for period in history) / 12
                    for heading in ("INCOME", "COST OF GOODS SOLD")}
        month_text += cost_rate(current, baseline, "over the preceding 12 months")
        exceptions = _unusual_flash_accounts(snapshot, raw_history, history, current["INCOME"])
        if exceptions:
            lines = []
            display_limit = 4 if len(exceptions) == 4 else 3
            for label, actual, usual, change, adjusted in exceptions[:display_limit]:
                basis = "sales-adjusted typical month" if adjusted else "typical month"
                lines.append(f"{label} was {money(actual)}, {money(abs(change))} "
                             f"{'above' if change > 0 else 'below'} its {basis} of {money(usual)}")
            month_text += " " + ". ".join(lines) + "."
        else:
            month_text += " No account movements stood out against the preceding 12 months."
    else:
        month_text += " The prior 12-month comparison is unavailable."
    return (("Year to date", ytd_text), ("Current month", month_text))
