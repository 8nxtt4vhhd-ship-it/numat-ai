"""Printable Management Accounts Flash, using the same calculations as the web view."""

from datetime import date
from decimal import Decimal
from math import ceil, floor
from io import BytesIO

from reportlab.lib.colors import HexColor, white
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.utils import simpleSplit
from reportlab.pdfgen import canvas

import management_pnl
from management_growth import SERIES, growth_analysis, growth_index


BLUE = HexColor("#2459e8")
DARK = HexColor("#172439")
MUTED = HexColor("#53657b")
LINE = HexColor("#d9e2ee")
PALE = HexColor("#f2f6fc")
WIDTH, HEIGHT = landscape(A4)
MARGIN = 30
CONTENT = WIDTH - 2 * MARGIN


def flash_pdf(snapshot, *, exclude_year_end_payroll_reclass=False):
    stream = BytesIO()
    pdf = canvas.Canvas(stream, pagesize=(WIDTH, HEIGHT), pageCompression=1)
    period = date.fromisoformat(snapshot["month"] + "-01")
    kind = snapshot.get("kind", "Flash")
    title = f"{kind} report | {period:%B %Y}"
    status = "Issued" if snapshot["issued"] else "Draft"
    currency = snapshot["currency"]
    figures = f"Figures in {currency}" if currency else "Report currency"
    pdf.setTitle(title)
    pdf.setAuthor("Numat Systems")

    def text(x, top, value, size=9, bold=False, color=DARK, right=False, max_width=None):
        font = "Helvetica-Bold" if bold else "Helvetica"
        value = str(value)
        if max_width:
            while size > 6 and pdf.stringWidth(value, font, size) > max_width:
                size -= 0.25
            if pdf.stringWidth(value, font, size) > max_width:
                value = value.rstrip()
                while value and pdf.stringWidth(value + "...", font, size) > max_width:
                    value = value[:-1]
                value += "..."
        pdf.setFillColor(color)
        pdf.setFont(font, size)
        draw = pdf.drawRightString if right else pdf.drawString
        draw(x, HEIGHT - top - size, value)

    def rect(x, top, w, h, fill, border=None, radius=0):
        pdf.setFillColor(fill)
        pdf.setStrokeColor(border or fill)
        pdf.roundRect(x, HEIGHT - top - h, w, h, radius, fill=1, stroke=bool(border))

    def rule(x1, x2, top):
        pdf.setStrokeColor(LINE)
        pdf.setLineWidth(0.6)
        pdf.line(x1, HEIGHT - top, x2, HEIGHT - top)

    def page_header(number):
        rect(0, 0, WIDTH, 5, BLUE)
        text(MARGIN, 23, "NUMAT SYSTEMS  /  MANAGEMENT ACCOUNTS", 9, True, MUTED)
        text(MARGIN, 37, title, 23, True)
        text(WIDTH - MARGIN, 44, f"{status}  |  {figures}", 10, False, MUTED, True)
        rule(MARGIN, WIDTH - MARGIN, 69)
        rule(MARGIN, WIDTH - MARGIN, HEIGHT - 28)
        text(MARGIN, HEIGHT - 23, f"Numat Systems  |  {kind} report", 8, False, MUTED)
        text(WIDTH - MARGIN, HEIGHT - 23, f"{number} / {page_count}", 8, False, MUTED, True)

    amount_digits = 0 if kind == "Final" else 2
    percent_digits = 0 if kind == "Final" else 1

    def number(value, decimals=0, signed=False):
        if value is None:
            return "-"
        return format(value, f"{'+' if signed else ''},.{decimals}f")

    def percent(value, signed=False):
        return format(value, f"{'+' if signed else ''}.{percent_digits}%") if value is not None else "-"

    rows = management_pnl.flash_rows(snapshot)
    statement_pages = []
    statement_complete = True
    if kind == "Final":
        statement, statement_complete = management_pnl.final_pnl_rows(snapshot)
        page_rows = []
        for heading, actual, annual, is_percent, details in statement:
            if len(page_rows) >= 27 - bool(details):
                statement_pages.append(page_rows)
                page_rows = []
            page_rows.append((heading, actual, annual, is_percent, True))
            for label, month_amount, year_amount in details:
                if len(page_rows) == 27:
                    statement_pages.append(page_rows)
                    page_rows = [(f"{heading} (continued)", None, None, False, True)]
                page_rows.append((label, month_amount, year_amount, False, False))
        if page_rows:
            statement_pages.append(page_rows)
    page_count = 2 + len(statement_pages) + (kind == "Final")
    metrics = {row[0]: row for row in rows}
    ytd, previous_ytd = management_pnl.flash_ytd(snapshot, {row[0]: row[2] for row in rows})
    cards = (("INCOME", "Sales"), ("GP", "Gross profit"), ("PROFIT AFTER TAX", "Net profit"))
    page_header(1)
    card_width = (CONTENT - 20) / 3
    for i, (key, label) in enumerate(cards):
        x = MARGIN + i * (card_width + 10)
        rect(x, 84, card_width, 100, white, LINE, 7)
        rect(x + 6, 85, card_width - 12, 2, BLUE)
        text(x + 11, 96, label, 12, True)
        _, _, value, margin, prior, yoy, _ = metrics[key]
        year_value = ytd[key] if ytd is not None else None
        year_prior = previous_ytd[key] if previous_ytd is not None else None
        year_margin = year_value / ytd["INCOME"] if ytd and ytd["INCOME"] and key != "INCOME" else None
        year_yoy = (year_value - year_prior) / abs(year_prior) if year_value is not None and year_prior else None
        pdf.setStrokeColor(LINE)
        pdf.line(x + card_width / 2, HEIGHT - 116, x + card_width / 2, HEIGHT - 174)
        for col, (period_label, amount, share, comparator, change) in enumerate((
            ("Month", value, margin, prior[0], yoy),
            ("YTD", year_value, year_margin, year_prior, year_yoy),
        )):
            start = x + 11 + col * card_width / 2
            space = card_width / 2 - 19
            text(start, 115, period_label, 8, False, MUTED)
            text(start, 126, number(amount), 17, True, max_width=space)
            detail = f"{percent(share)} of sales" if share is not None else ""
            text(start, 148, detail, 8, False, MUTED, max_width=space)
            comparison = "Incomplete period" if amount is None else "Prior year unavailable"
            if amount is not None and comparator is not None:
                comparison = f"{number(amount - comparator, signed=True)}"
                if change is not None:
                    comparison += f" ({percent(change, signed=True)})"
                comparison += " vs last year"
            text(start, 161, comparison, 8, True, BLUE, max_width=space)

    cost, (freight, average), overheads, bridge = management_pnl.flash_insights(
        snapshot, rolling_history=snapshot.get("insight_history"),
        exclude_year_end_payroll_reclass=exclude_year_end_payroll_reclass,
    )
    insight_width = (CONTENT - 12) / 2

    def insight(x, top, label, subtitle, items, empty):
        rect(x, top, insight_width, 146, white, LINE, 7)
        text(x + 11, top + 9, label, 12, True)
        text(x + 11, top + 25, subtitle, 8, False, MUTED)
        if not items:
            text(x + 11, top + 49, empty, 9, False, MUTED, max_width=insight_width - 22)
        for i, (name, value, emphasis) in enumerate(items):
            y = top + 42 + i * 15
            rule(x + 11, x + insight_width - 11, y)
            text(x + 11, y + 3, name, 8, emphasis, max_width=insight_width * .54)
            text(x + insight_width - 11, y + 3, value, 8, emphasis, BLUE if emphasis else DARK,
                 right=True, max_width=insight_width * .39)

    def movements(entries):
        return [(label, f"{number(value)} vs {number(base)}"
                 + (f"  ({percent((value - base) / abs(base), True)})" if base else ""),
                 False) for label, value, base in (entries or [])]

    text(MARGIN, 200, f"{kind} insights", 13, True)
    subtitle = "Largest account movements vs prior 12-month average"
    for x, top, label, entries in ((MARGIN, 222, "Cost of sales", cost), (MARGIN, 380, "Overheads", overheads)):
        insight(x, top, label, subtitle, movements(entries),
                "Prior 12-month comparison unavailable." if entries is None else "No account movements.")
    labels = ("5760 Freight income", "5765 Cost of freight sold", "Profit on freight sold",
              "5752 Other freight expenses", "Overall freight profit")
    insight(MARGIN + insight_width + 12, 222, "Freight",
            f"{kind} month vs prior 12-month average" if average is not None else f"{kind} month",
            [(label, number(value) + (f" vs {number(average[i])}" if average is not None else ""), i in (2, 4))
             for i, (label, value) in enumerate(zip(labels, freight))], "")
    bridge_items = [(label, number(value, signed=True), False) for label, value in (bridge or [])]
    if bridge is not None:
        bridge_items.append(("Net profit change", number(sum(value for _, value in bridge), signed=True), True))
    insight(MARGIN + insight_width + 12, 380, "Net profit vs last year",
            "Contribution to the change in after-tax profit", bridge_items, "Prior-year figures unavailable.")
    pdf.showPage()

    page_header(2)
    text(MARGIN, 83, "Reporting detail", 13, True)
    edges = [MARGIN, MARGIN + 200, MARGIN + 292, MARGIN + 388, MARGIN + 487, MARGIN + 600, WIDTH - MARGIN]
    headers = ("Reporting line", kind, "Prior year", "% of sales", "YoY variance", "Vs 12-month avg.")
    if kind == "Final":
        headers = ("Reporting line", period.strftime("%B"), "Prior year", "YoY variance", "% of sales",
                   "Vs 12-month avg.", "YTD", "Prior YTD", "YTD YoY variance")
        edges = [MARGIN + offset for offset in (0, 170, 242, 314, 387, 452, 545, 622, 699)] + [WIDTH - MARGIN]
    rect(MARGIN, 105, CONTENT, 20, PALE)
    bold_columns = {1, headers.index("YTD")} if kind == "Final" else {1}
    for i, label in enumerate(headers):
        text(edges[i + 1] - 8 if i else MARGIN + 8, 111, label, 8, True, right=bool(i))
    for i, (label, _, value, share, prior, yoy, rolling) in enumerate(rows):
        top = 125 + i * 15
        highlight = label in {"GP", "PROFIT BEFORE TAX", "PROFIT AFTER TAX"}
        rect(MARGIN, top, CONTENT, 15, BLUE if highlight else (PALE if i % 2 else white))
        ink = white if highlight else DARK
        text(MARGIN + 8, top + 3, label, 8, highlight, ink, max_width=edges[1] - MARGIN - 16)
        month_percentages = (yoy, share) if kind == "Final" else (share, yoy)
        figures = (number(value, amount_digits), number(prior[0], amount_digits),
                   *(percent(value) for value in month_percentages), percent(rolling))
        if kind == "Final":
            current = (ytd or {}).get(label)
            previous = (previous_ytd or {}).get(label)
            figures += (number(current), number(previous), percent(management_pnl.reporting_yoy(label, current, previous)))
        for column, figure in enumerate(figures, 1):
            text(edges[column + 1] - 8, top + 3, figure, 8, highlight or column in bold_columns, ink, True)

    text(MARGIN, 368, "Same month across four years", 13, True)
    for i, (key, label) in enumerate(cards):
        x = MARGIN + i * (card_width + 10)
        rect(x, 390, card_width, 128, white, LINE, 7)
        text(x + 10, 400, label, 11, True)
        current = metrics[key][2]
        values = [*reversed(metrics[key][4]), current]
        low = min([Decimal(0), *(v for v in values if v is not None)])
        high = max([Decimal(0), *(v for v in values if v is not None)])
        scale = high - low or Decimal(1)
        track = card_width - 120
        zero = float(-low / scale) * track
        for index, value in enumerate(values):
            top = 422 + index * 20
            is_current = index == 3
            text(x + 10, top, f"{period:%b} {period.year - 3 + index}", 8, is_current)
            rect(x + 61, top + 1, track, 7, PALE, radius=2)
            if value is not None:
                bar = float(abs(value) / scale) * track
                start = zero - bar if value < 0 else zero
                rect(x + 61 + start, top + 1, bar, 7, BLUE if is_current else MUTED, radius=2)
            pdf.setStrokeColor(MUTED)
            pdf.setLineWidth(0.45)
            pdf.line(x + 61 + zero, HEIGHT - top, x + 61 + zero, HEIGHT - top - 9)
            text(x + card_width - 10, top, number(value), 8, is_current, right=True, max_width=46)
    text(MARGIN, 536, "A dash indicates an unavailable or inapplicable comparison.", 9, False, MUTED)
    pdf.showPage()
    for page_number, page_rows in enumerate(statement_pages, 3):
        page_header(page_number)
        text(MARGIN, 83, "Full Profit & Loss", 13, True)
        explanation = "Month and financial year to date"
        if not statement_complete:
            explanation = "YTD unavailable because one or more preceding months have not been synced."
        if management_pnl.summarize(snapshot["report"], mappings=snapshot["mappings"])[1]:
            explanation += " Unmapped accounts are excluded."
        text(MARGIN, 101, explanation, 9, False, MUTED, max_width=CONTENT)
        rect(MARGIN, 119, CONTENT, 20, PALE)
        month_x = MARGIN + CONTENT - 137
        ytd_x = WIDTH - MARGIN - 10
        text(MARGIN + 8, 125, "Reporting line / Account", 8, True)
        text(month_x, 125, "Month", 8, True, right=True)
        text(ytd_x, 125, "YTD", 8, True, right=True)
        for i, (heading, actual, annual, is_percent, section) in enumerate(page_rows):
            top = 139 + i * 15
            highlight = heading in {"GP", "PROFIT BEFORE TAX", "PROFIT AFTER TAX"}
            ink = white if highlight else DARK
            rect(MARGIN, top, CONTENT, 15, BLUE if highlight else PALE if section or i % 2 else white)
            text(MARGIN + (8 if section else 20), top + 3, heading, 8, section, ink, max_width=CONTENT - 280)
            for x, value in ((month_x, actual), (ytd_x, annual)):
                shown = percent(value) if is_percent else number(value)
                text(x, top + 3, shown, 8, section, ink, right=True)
        pdf.showPage()
    if kind == "Final":
        page_header(page_count)
        text(MARGIN, 88, "Growth Index", 16, True)
        text(MARGIN, 111, "Rolling 12-month averages of year-on-year YTD sales and profit-before-tax margin growth.", 10, False, MUTED)
        text(MARGIN, 126, "The index weights both measures equally.", 10, False, MUTED)
        chart_history = snapshot.get("growth_history")
        points = growth_index({**snapshot, "history": chart_history}) if chart_history is not None else growth_index(snapshot)
        analysis = growth_analysis(points, partial=period == date.today().replace(day=1), percent_digits=0)
        values = [value for _, *series in points for value in series if value is not None]
        if values:
            low_points = floor(min(Decimal(0), min(values)) * 100)
            high_points = ceil(max(Decimal(0), max(values)) * 100)
            step = max(1, ceil((high_points - low_points) / 4))
            high = Decimal(low_points + step * 4) / 100
            span = Decimal(step * 4) / 100
            x_start, x_end = MARGIN + 62, WIDTH - MARGIN - 26
            y_top, y_bottom = 187, 418 if analysis else 490

            def x(index):
                return x_start + (x_end - x_start) * index / (len(points) - 1)

            def y(value):
                return y_top + float((high - value) / span) * (y_bottom - y_top)

            for i, (label, color) in enumerate(SERIES):
                legend_x = MARGIN + i * 130
                rect(legend_x, 153, 17, 3, HexColor(color))
                text(legend_x + 23, 149, label, 9, i == 2)
            for tick in range(5):
                value = high - span * tick / 4
                position = y(value)
                rule(x_start, x_end, position)
                text(x_start - 8, position - 4, f"{value:.0%}", 8, False, MUTED, True)
            for index, (key, *_) in enumerate(points):
                if index % 2 == 0 or index == len(points) - 1:
                    text(x(index) + 13, y_bottom + 11, date.fromisoformat(key + "-01").strftime("%b %y"),
                         8, False, MUTED, True)
            for column, (_, color) in enumerate(SERIES, 1):
                ink = HexColor(color)
                pdf.setStrokeColor(ink)
                pdf.setFillColor(ink)
                pdf.setLineWidth(2 if column == 3 else 1.3)
                previous = None
                for index, row in enumerate(points):
                    if row[column] is None:
                        previous = None
                        continue
                    point = (x(index), HEIGHT - y(row[column]))
                    if previous:
                        pdf.line(*previous, *point)
                    pdf.circle(*point, 2, stroke=0, fill=1)
                    previous = point
        else:
            text(MARGIN, 160, "The saved report does not contain enough QuickBooks history to show this chart.", 10, False, MUTED)
        if analysis:
            lines = simpleSplit(analysis, "Helvetica", 9, CONTENT - 24)
            rect(MARGIN, 453, CONTENT, 26 + 11 * len(lines), PALE, LINE, 7)
            text(MARGIN + 12, 461, "Trend analysis", 11, True)
            for index, line in enumerate(lines):
                text(MARGIN + 12, 476 + index * 11, line, 9)
        if chart_history is not None:
            text(MARGIN, 536 if analysis else 525, "This chart can use saved QuickBooks history for months missing from the issued report.",
                 9, False, MUTED)
        pdf.showPage()
    pdf.save()
    return stream.getvalue()
