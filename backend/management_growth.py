"""Growth Index calculations shared by Sales Focus and the Final PDF."""

from datetime import date
from decimal import Decimal

from management_pnl import summarize


SERIES = (
    ("Sales growth", "#168078"),
    ("Margin growth", "#9b5a22"),
    ("Growth Index", "#2459e8"),
)
CHART_MONTHS = 16
HISTORY_MONTHS = CHART_MONTHS - 1 + 11 + 11 + 12


def month_key(index):
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def growth_index(snapshot):
    """Average the two relative YTD changes, then smooth each series over 12 months."""
    year, month = map(int, snapshot["month"].split("-"))
    end = year * 12 + month - 1
    reports = {**snapshot["history"], snapshot["month"]: snapshot["report"]}
    totals = {key: summarize(report, mappings=snapshot["mappings"])[0] for key, report in reports.items()}

    def ytd(index):
        calendar_year, offset = divmod(index, 12)
        april = (calendar_year - (offset < 3)) * 12 + 3
        months = [totals.get(month_key(step)) for step in range(april, index + 1)]
        if any(row is None for row in months):
            return None
        return tuple(sum(row[heading] for row in months) for heading in ("INCOME", "PROFIT BEFORE TAX"))

    raw = {}
    for index in range(end - CHART_MONTHS - 10, end + 1):
        current, prior = ytd(index), ytd(index - 12)
        sales_growth = margin_growth = None
        if current is not None and prior is not None and prior[0]:
            sales_growth = (current[0] - prior[0]) / prior[0]
            if current[0] and prior[1]:
                prior_margin = prior[1] / prior[0]
                margin_growth = (current[1] / current[0] - prior_margin) / prior_margin
        raw[index] = (sales_growth, margin_growth,
                      (sales_growth + margin_growth) / 2 if sales_growth is not None and margin_growth is not None else None)
    chart = []
    for index in range(end - CHART_MONTHS + 1, end + 1):
        window = [raw[step] for step in range(index - 11, index + 1)]
        values = [sum(values, Decimal(0)) / 12 if all(value is not None for value in values) else None
                  for values in zip(*window)]
        chart.append((month_key(index), *values))
    return chart


def growth_analysis(points, *, partial=False, percent_digits=1):
    if not points or points[-1][3] is None:
        return ""
    latest = points[-1]
    recent = []
    for row in reversed(points):
        if row[3] is None:
            break
        recent.append(row)
    if len(recent) < 2:
        return ""

    def month_label(row):
        return date.fromisoformat(row[0] + "-01").strftime("%b %Y")

    tolerance = Decimal("0.005")
    baseline = recent[1]
    change = latest[3] - baseline[3]
    if abs(change) >= tolerance:
        direction = 1 if change > 0 else -1
        for earlier in recent[2:]:
            if (baseline[3] - earlier[3]) * direction < -tolerance:
                break
            if (baseline[3] - earlier[3]) * direction > 0:
                baseline = earlier
        movement = "improved" if direction == 1 else "weakened"
        summary = (f"The Growth Index {movement} from {baseline[3]:.{percent_digits}%} in {month_label(baseline)} "
                   f"to {latest[3]:.{percent_digits}%} in {month_label(latest)}.")
        changes = [(latest[1] - baseline[1], "sales", 1), (latest[2] - baseline[2], "margin", 2)]
        changes.sort(key=lambda item: -(item[0] * direction))
        primary, secondary = changes
        if abs(primary[0] - secondary[0]) < tolerance:
            summary += " Sales and margin contributed about equally."
        else:
            summary += (f" The bigger change came from {primary[1]}, which moved from "
                        f"{baseline[primary[2]]:.{percent_digits}%} to {latest[primary[2]]:.{percent_digits}%}.")
    else:
        summary = (f"The Growth Index was broadly steady at {latest[3]:.{percent_digits}%} in {month_label(latest)}, "
                   f"compared with {baseline[3]:.{percent_digits}%} in {month_label(baseline)}.")
    if latest[1] < 0 and latest[2] < 0:
        summary += " Both growth measures remain negative."
    elif latest[1] > 0 and latest[2] > 0:
        summary += " Both growth measures are positive."
    else:
        summary += f" Sales growth is {latest[1]:.{percent_digits}%} and margin growth is {latest[2]:.{percent_digits}%}."
    if partial:
        summary += f" {month_label(latest)} is provisional until the month closes."
    return summary
