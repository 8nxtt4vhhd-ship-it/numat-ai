"""Numat's management P&L presentation, based on the workbook Summary."""

from decimal import Decimal, ROUND_HALF_UP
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
TAX_POSTING_RATES = {
    "9900": ("Federal tax (21%)", Decimal("0.21")),
    "9910": ("Alabama tax (6.5%)", Decimal("0.065")),
}
ESTIMATE_CODE_PREFIX = "code:"
ACCOUNT_LABELS = {"7000": "7000 Building Maintenance & Repairs"}


def account_code(label):
    match = re.match(r"^\s*(\d+(?:\.\d+)?)(?=\s|$|[-:])", label)
    return match[1] if match else ""


def suggested_tax_postings(report, net_profit):
    posted = {}
    for _, label, value in report_lines(report, include_blank=False).values():
        code = account_code(label)
        if code in TAX_POSTING_RATES:
            posted[code] = posted.get(code, Decimal(0)) + Decimal(value)
    # Both taxes use the same profit base, before either of these two GLs.
    basis = net_profit + sum(posted.values(), Decimal(0))
    return {code: (basis * rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            for code, (_, rate) in TAX_POSTING_RATES.items() if code not in posted}


def estimate_code(account, lines):
    code = account.removeprefix(ESTIMATE_CODE_PREFIX)
    if account.startswith(ESTIMATE_CODE_PREFIX) and code in KNOWN_CODES:
        if not any(account_code(label) == code for _, label, _ in lines.values()):
            return code
    return ""


def summarize(report, detail=None, mappings=None, estimates=None):
    amounts = dict.fromkeys(KNOWN_CODES, Decimal(0))
    extra = dict.fromkeys(MAPPING_HEADINGS, Decimal(0))
    unmapped = []
    lines = report_lines(report)
    posted_codes = {account_code(label) for _, label, _ in lines.values()}
    for account_id, (_, label, value) in lines.items():
        value = Decimal((estimates or {}).get(account_id, value))
        code = account_code(label)
        if code in amounts:
            amounts[code] += value
            if detail is not None:
                detail[account_id] = (code, label, value)
        else:
            heading = (mappings or {}).get(account_id)
            if not heading and code == "7550":
                heading = "OTHER EXPENSES"
            if heading in extra:
                extra[heading] += Decimal(value)
                if detail is not None:
                    detail[account_id] = (heading, label, Decimal(value))
            else:
                unmapped.append((account_id, label, Decimal(value)))
    for account_id, amount in (estimates or {}).items():
        if not account_id.startswith(ESTIMATE_CODE_PREFIX):
            continue
        code = account_id.removeprefix(ESTIMATE_CODE_PREFIX)
        if code in amounts and code not in posted_codes:
            value = Decimal(amount)
            amounts[code] += value
            if detail is not None:
                detail[account_id] = (code, ACCOUNT_LABELS.get(code, code), value)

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


def _prior_twelve_reports(snapshot):
    year, month = map(int, snapshot["month"].split("-"))
    end = year * 12 + month - 1
    return [snapshot["history"].get(f"{step // 12:04d}-{step % 12 + 1:02d}")
            for step in range(end - 12, end)]


def flash_estimate_rows(snapshot):
    lines = report_lines(snapshot["report"])
    groups = {code: group.title() for group, codes in {
        **GROUPS, "FREIGHT": FREIGHT, "DIRECT EXPENSE": DIRECT_EXPENSE,
    }.items() for code in codes.split()}
    labels = dict(ACCOUNT_LABELS)
    history = _prior_twelve_reports(snapshot)
    complete = all(report is not None for report in history)
    history_totals = {}
    posted_counts = {}
    for _, label, _ in lines.values():
        code = account_code(label)
        posted_counts[code] = posted_counts.get(code, 0) + 1
    for report in history:
        if report is None:
            continue
        for account, (_, label, amount) in report_lines(report).items():
            code = account_code(label)
            if code in KNOWN_CODES:
                labels[code] = label
            historical_key = (("code", code) if code in KNOWN_CODES and posted_counts.get(code, 0) <= 1
                              else ("id", account))
            history_totals[historical_key] = history_totals.get(historical_key, Decimal(0)) + Decimal(amount)

    rows = []
    for account, (group, label, amount) in lines.items():
        code = account_code(label)
        key = ("code", code) if code in KNOWN_CODES and posted_counts[code] == 1 else ("id", account)
        average = history_totals.get(key, Decimal(0)) / 12 if complete else None
        rows.append((account, group, label, Decimal(amount), average))
    for code in KNOWN_CODES - posted_counts.keys():
        average = history_totals.get(("code", code), Decimal(0)) / 12 if complete else None
        rows.append((ESTIMATE_CODE_PREFIX + code, groups[code], labels.get(code, code), None, average))
    return sorted(rows, key=lambda row: (not bool(account_code(row[2])), row[2].casefold()))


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
        yoy = reporting_yoy(heading, value, previous)
        rolling = (value - average) / abs(average) if average and heading != "TAXES" else None
        rows.append((heading, original[heading], value, sales_share, comparisons, yoy, rolling))
    return rows


def reporting_yoy(heading, current, prior):
    if current is None or not prior or heading == "TAXES":
        return None
    return (current - prior) / (abs(prior) if heading in FLASH_ABSOLUTE_YOY else prior)


def final_comparisons(snapshot, rows):
    flash = snapshot.get("flash")
    original = (summarize(flash["report"], mappings=flash["mappings"], estimates=flash["estimates"])[0]
                if flash else None)
    return [
        (heading, original[heading] if original is not None else None, actual,
         actual - original[heading] if original is not None else None, snapshot["comments"].get(heading, ""))
        for heading, _, actual, *_ in rows
    ]


def final_variance_summary(snapshot):
    flash = snapshot.get("flash")
    if not flash:
        return "No comparable issued Flash is available for this month."
    groups = {code: heading for heading, codes in {
        **GROUPS, "DIRECT EXPENSE": f"{FREIGHT} {DIRECT_EXPENSE}",
    }.items() for code in codes.split()}

    def amounts(period):
        detail = {}
        totals, _ = summarize(period["report"], detail, period["mappings"], period["estimates"])
        values = {}
        for account, (code, label, amount) in detail.items():
            heading = groups.get(code, "DIRECT EXPENSE" if code == "FREIGHT" else code)
            key = ("code", code) if code in groups else ("id", account)
            label, _, old = values.get(key, (label, heading, Decimal(0)))
            values[key] = (label, heading, old + (amount if heading == "INCOME" else -amount))
        return totals, values

    actual, current = amounts(snapshot)
    prior, original = amounts(flash)
    empty = ("", "", Decimal(0))
    drivers = []
    for key in current.keys() | original.keys():
        label, heading, _ = current.get(key) or original[key]
        change = current.get(key, empty)[2] - original.get(key, empty)[2]
        if change:
            drivers.append((label, heading, change))
    drivers.sort(key=lambda row: (-abs(row[2]), row[0], row[1], row[2]))
    currency = snapshot["currency"]
    symbol = {"USD": "$", "GBP": "£", "EUR": "€"}.get(currency, currency + " " if currency else "")

    def money(value):
        return f"{symbol}{abs(value):,.0f}"

    net = actual["PROFIT AFTER TAX"] - prior["PROFIT AFTER TAX"]
    summary = ("Net profit matched the issued Flash." if not net else
               f"Net profit was {money(net)} {'above' if net > 0 else 'below'} the issued Flash.")
    if drivers:
        summary += "\n" + "\n".join(
            f"{label} {'increased' if change > 0 else 'reduced'} profit by {money(change)}."
            for label, _, change in drivers
        )
    unreconciled = net - sum(row[2] for row in drivers)
    if unreconciled:
        sign = "+" if unreconciled > 0 else "-"
        summary += f"\nUnreconciled difference: {sign}{money(unreconciled)}."
    notes = snapshot.get("comments", {})
    relevant = [heading for _, heading, _ in drivers]
    if any(account_code(label) in FREIGHT.split() for label, _, _ in drivers):
        relevant.append("FREIGHT")
    relevant.extend(heading for heading in FLASH_HEADINGS if actual[heading] != prior[heading])
    comment = next((" ".join(notes[heading].split()) for heading in relevant if notes.get(heading, "").strip()), "")
    if comment:
        excerpt = comment if len(comment) <= 180 else comment[:177].rsplit(" ", 1)[0] + "..."
        summary += f"\nRecorded explanation for a variance: {excerpt}"
    return summary


def final_pnl_rows(snapshot):
    """Full Final statement, with each account shown under its owning subtotal."""
    year, month = map(int, snapshot["month"].split("-"))
    end = year * 12 + month - 1
    start = (year - (month < 4)) * 12 + 3
    earlier = [snapshot["history"].get(f"{step // 12:04d}-{step % 12 + 1:02d}")
               for step in range(start, end)]
    complete = all(report is not None for report in earlier)
    groups = {code: heading for heading, codes in {
        **GROUPS, "DIRECT EXPENSE": f"{FREIGHT} {DIRECT_EXPENSE}",
    }.items() for code in codes.split()}
    labels = {}

    def summarize_period(report):
        detail = {}
        totals, _ = summarize(report, detail, snapshot["mappings"])
        amounts = {}
        for account, (code, name, amount) in detail.items():
            key = ("code", code) if code in groups else ("id", account)
            heading = groups.get(code, "DIRECT EXPENSE" if code == "FREIGHT" else code)
            labels[key] = (heading, name)
            amounts[key] = amounts.get(key, Decimal(0)) + amount
        return totals, amounts

    earlier_periods = [summarize_period(report) for report in earlier if report is not None]
    current, current_accounts = summarize_period(snapshot["report"])
    periods = [*earlier_periods, (current, current_accounts)]
    totals = []
    for heading in HEADINGS:
        percentage = heading == "LABOUR %"
        annual = None
        if complete:
            if percentage:
                sales = sum(period[0]["INCOME"] for period in periods)
                annual = sum(period[0]["LABOUR"] for period in periods) / sales if sales else None
            else:
                annual = sum(period[0][heading] for period in periods)
        details = []
        for key, (group, name) in labels.items():
            if group != heading:
                continue
            amount = current_accounts.get(key, Decimal(0))
            ytd = sum(period[1].get(key, Decimal(0)) for period in periods) if complete else None
            details.append((name, amount, ytd))
        totals.append((heading, current[heading], annual, percentage, sorted(details)))
    return totals, complete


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
                for heading in FLASH_HEADINGS}

    return accumulate(range(start, end), current), accumulate(range(start - 12, end - 11))


def flash_insights(snapshot, *, rolling_history=None, exclude_year_end_payroll_reclass=False):
    mappings = snapshot["mappings"]
    current_accounts = {}
    current, _ = summarize(snapshot["report"], current_accounts, mappings, snapshot["estimates"])
    year, month = map(int, snapshot["month"].split("-"))
    last_year = snapshot["history"].get(f"{year - 1:04d}-{month:02d}")
    prior = summarize(last_year, mappings=mappings)[0] if last_year is not None else None
    end = year * 12 + month - 1
    rolling_history = snapshot["history"] if rolling_history is None else rolling_history
    periods = [f"{step // 12:04d}-{step % 12 + 1:02d}" for step in range(end - 12, end)]
    history = [rolling_history.get(period) for period in periods]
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

        def group_period(period):
            result = {}
            for account, (code, label, amount) in period.items():
                key = ("code", code) if code in KNOWN_CODES else ("id", account)
                if key not in accounts or not account.startswith(ESTIMATE_CODE_PREFIX):
                    accounts[key] = (code, label)
                result[key] = result.get(key, Decimal(0)) + amount
            return result

        historical_amounts = [group_period(period) for period in history_accounts]
        if exclude_year_end_payroll_reclass and "2026-03" in periods:
            march = historical_amounts[periods.index("2026-03")]
            key = ("code", "5150")
            if march.get(key, Decimal(0)) < 0:
                # 25 - 26 YE ADJ moved officer compensation out of indirect labor.
                march[key] += Decimal("161844.27")
        current_amounts = group_period(current_accounts)
        moves = []
        for key, (code, label) in accounts.items():
            if code in ANNUAL_POSTING_CODES:
                continue
            if code not in codes and code not in headings:
                continue
            value = current_amounts.get(key, Decimal(0))
            average = sum(period.get(key, Decimal(0)) for period in historical_amounts) / 12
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
            if key not in labels or not account.startswith(ESTIMATE_CODE_PREFIX):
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


def flash_commentary(snapshot, rows, year_to_date, previous_year_to_date, *, percent_digits=1):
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
        output = f"Sales are {money(sales)}."
        if sales > 0:
            output = (f"Sales are {money(sales)}, gross profit margin is {gross / sales:.{percent_digits}%}, "
                      f"and net profit margin is {net / sales:.{percent_digits}%}.")
        if prior and prior["INCOME"] is not None:
            sales_change = comparison(sales, prior["INCOME"])
            output += f" Against the same period last year, sales are {sales_change}."
            if sales > 0 and prior["INCOME"] > 0 and all(prior[key] is not None for key in ("GP", "PROFIT AFTER TAX")):
                gross_change = (gross / sales - prior["GP"] / prior["INCOME"]) * 100
                net_change = (net / sales - prior["PROFIT AFTER TAX"] / prior["INCOME"]) * 100
                output += f" Gross margin is {gross_change:+.{percent_digits}f} pp and net margin is {net_change:+.{percent_digits}f} pp versus last year."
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
        prefix = f" Cost of sales is {rate:.{percent_digits}%} of sales versus {baseline_rate:.{percent_digits}%} {period_label}"
        if abs(points) < Decimal("0.05"):
            return prefix + ", broadly in line after allowing for the change in sales."
        excess = actual_cost - sales * baseline_rate
        return (prefix + f" ({points:+.{percent_digits}f} percentage points). That puts cost of sales {money(abs(excess))} "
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
                lines.append(f"{label} is {money(actual)}, {money(abs(change))} "
                             f"{'above' if change > 0 else 'below'} its {basis} of {money(usual)}")
            month_text += " " + ". ".join(lines) + "."
        else:
            month_text += " No account movements stand out against the preceding 12 months."
    else:
        month_text += " The prior 12-month comparison is unavailable."
    return (("Year to date", ytd_text), ("Current month", month_text))
