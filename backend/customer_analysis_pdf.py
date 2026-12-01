from io import BytesIO
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle


def build_customer_analysis_pdf(group, start, today, status, metrics, rows, money):
    output = BytesIO()
    document = SimpleDocTemplate(
        output, pagesize=landscape(A4), title="Customer Location Coverage",
        leftMargin=28, rightMargin=28, topMargin=26, bottomMargin=30,
    )
    styles = getSampleStyleSheet()
    tile_style = ParagraphStyle("Tile", parent=styles["Normal"], leading=20)
    cell_style = ParagraphStyle("Cell", parent=styles["Normal"], fontSize=9, leading=12)
    blue = colors.HexColor("#245cff")
    border = colors.HexColor("#dbe5f0")
    tiles = Table([[
        Paragraph(f'{escape(label)}<br/><b><font size="14">{escape(value)}</font></b>', tile_style)
        for label, value in metrics
    ]], colWidths=[document.width / 6] * 6)
    tiles.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#f5f8ff")),
        ("GRID", (0, 0), (-1, -1), 0.5, border),
        ("LINEABOVE", (0, 0), (-1, 0), 2, blue),
        ("LEFTPADDING", (0, 0), (-1, -1), 9),
    ]))
    data = [["Location", "State", "Status", "Period value", "Period orders", "Lifetime value", "Last order"]]
    for row in rows:
        data.append([
            Paragraph(escape(row["name"]), cell_style),
            Paragraph(escape(row["state"]), cell_style),
            row["status"], money(row["value"]), f'{row["orders"]:,}', money(row["lifetime"]),
            row["last_order"].strftime("%m/%d/%Y") if row["last_order"] else "-",
        ])
    if not rows:
        data.append(["No locations match these filters.", "", "", "", "", "", ""])
    table = Table(data, colWidths=[document.width * share for share in (
        .33, .09, .12, .12, .10, .12, .12,
    )], repeatRows=1)
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e8eff8")),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 9),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f7f9fc")]),
        ("LINEBELOW", (0, 0), (-1, -1), 0.4, border),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("ALIGN", (3, 1), (5, -1), "RIGHT"),
    ]))
    filters = f"{escape(group)} | {start:%m/%d/%Y} to {today:%m/%d/%Y} | {escape(status or 'All statuses')}"
    story = [
        Paragraph("Customer Location Coverage", styles["Title"]),
        Paragraph(filters, styles["Normal"]), Spacer(1, 12), tiles, Spacer(1, 12),
        Paragraph("Location breakdown", styles["Heading2"]),
        Paragraph("Lost = Not ordered within the last 24 months", styles["Normal"]),
        Spacer(1, 8), table,
    ]

    def page_number(canvas, doc):
        canvas.setFont("Helvetica", 8)
        canvas.drawRightString(doc.pagesize[0] - doc.rightMargin, 16, f"Page {doc.page}")

    document.build(story, onFirstPage=page_number, onLaterPages=page_number)
    return output.getvalue()
