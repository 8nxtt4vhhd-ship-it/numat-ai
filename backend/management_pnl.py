"""Numat's management P&L presentation, based on the workbook Summary."""

from decimal import Decimal
import re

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
