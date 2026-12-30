"""Put all pipeline results into one Excel workbook: workspace/outputs/CityPulse_Dashboard.xlsx

Run AFTER run_all.py:   python export_excel.py      (needs: pip install openpyxl)
"""
import csv
import json
import sys
from datetime import date, datetime
from pathlib import Path

try:
    from openpyxl import Workbook
    from openpyxl.chart import BarChart, Reference
    from openpyxl.styles import Font, PatternFill
except ImportError:
    sys.exit("openpyxl is missing. Run:  python -m pip install openpyxl")

OUT = Path(__file__).resolve().parent / "workspace" / "outputs"
SHEETS = {  # csv file -> sheet name
    "01_demand_by_zone_5min": "Demand 5min", "02_wait_and_duration_by_zone": "Wait Duration",
    "03_vehicle_utilisation": "Utilisation", "04_cancellation_rate": "Cancellations",
    "05_driver_activity_shift": "Driver Activity", "06_revenue_reconciliation": "Revenue",
    "07_gps_freshness_late": "GPS Freshness", "08_incidents_by_zone": "Incidents",
    "09_demand_supply_imbalance": "Demand Supply", "10_quality_freshness_scorecard": "Scorecard"}
HEAD = Font(name="Arial", bold=True, color="FFFFFF")
FILL = PatternFill("solid", fgColor="1F4E78")
BODY = Font(name="Arial")


def convert(text):
    """CSV text -> number / date / datetime, so Excel can sort and sum it."""
    if text == "":
        return None
    for fn in (int, float, date.fromisoformat, datetime.fromisoformat):
        try:
            return fn(text)
        except ValueError:
            pass
    return text


def add_table(ws, rows):
    for r, row in enumerate(rows, 1):
        for c, value in enumerate(row, 1):
            cell = ws.cell(r, c, value)
            cell.font = HEAD if r == 1 else BODY
            if r == 1:
                cell.fill = FILL
            elif isinstance(value, datetime):
                cell.number_format = "yyyy-mm-dd hh:mm"
            elif isinstance(value, date):
                cell.number_format = "yyyy-mm-dd"
    for i, column in enumerate(ws.columns):
        ws.column_dimensions[column[0].column_letter].width = max(
            14, max(len(str(row[i])) for row in rows) + 3)
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions


def chart(summary, title, first_row, last_row, value_col, anchor):
    c = BarChart()
    c.title, c.legend, c.roundedCorners = title, None, False
    c.title.overlay = False
    c.width, c.height = 16, 7.5
    c.add_data(Reference(summary, min_col=value_col, min_row=first_row, max_row=last_row))
    c.set_categories(Reference(summary, min_col=1, min_row=first_row, max_row=last_row))
    c.x_axis.delete = c.y_axis.delete = False
    c.y_axis.scaling.min = 0                  # start at zero so zones compare honestly
    summary.add_chart(c, anchor)


def main():
    files = {name: OUT / "analytics" / f"{name}.csv" for name in SHEETS}
    if not all(p.exists() for p in files.values()):
        sys.exit("Results not found. Run  python run_all.py  first.")

    wb = Workbook()
    summary = wb.active
    summary.title = "Summary"
    data = {}
    for name, path in files.items():
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        data[name] = [rows[0]] + [[convert(v) for v in row] for row in rows[1:]]
        add_table(wb.create_sheet(SHEETS[name]), data[name])

    # alerts come from the latest entries in the pipeline log
    alerts = {}
    for line in (OUT / "pipeline_log.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row["event"] == "alert_check":
            alerts[row["name"]] = [row["name"], row["value"], "YES" if row["firing"] else "no"]
    add_table(wb.create_sheet("Alerts"), [["alert", "value", "firing"], *alerts.values()])

    def block(row, heading, labels, formula):
        """A small labelled table of live formulas on the Summary sheet."""
        for c, text in enumerate(heading, 1):
            cell = summary.cell(row, c, text)
            cell.font, cell.fill = HEAD, FILL
        for i, label in enumerate(labels, row + 1):
            summary.cell(i, 1, label).font = BODY
            cell = summary.cell(i, 2, formula(f"A{i}"))
            cell.font, cell.number_format = BODY, "#,##0.00" if "revenue" in heading[1] else "#,##0"
        return row + 1, row + len(labels)

    summary["A1"] = "CityPulse dashboard (synthetic data, local simulation)"
    summary["A1"].font = Font(name="Arial", bold=True, size=16)
    kpis = [("Net revenue", "=SUM(Revenue!E:E)", "#,##0.00"),
            ("Expected revenue", "=SUM(Revenue!D:D)", "#,##0.00"),
            ("Billable trips", "=SUM(Revenue!C:C)", "#,##0"),
            ("Cancelled trips", "=SUM(Cancellations!E:E)", "#,##0"),
            ("Unpaid trips", "=SUM(Revenue!G:G)", "#,##0"),
            ("Rejected records", "=SUM(Scorecard!D:D)", "#,##0")]
    for i, (label, formula, fmt) in enumerate(kpis, 3):
        summary.cell(i, 1, label).font = Font(name="Arial", bold=True)
        cell = summary.cell(i, 2, formula)
        cell.font, cell.number_format = BODY, fmt

    zones = sorted({r[1] for r in data["06_revenue_reconciliation"][1:]})
    channels = sorted({r[0] for r in data["04_cancellation_rate"][1:]})
    a = block(10, ["zone", "net revenue"], zones,
              lambda ref: f"=SUMIFS(Revenue!E:E,Revenue!B:B,{ref})")
    b = block(a[1] + 2, ["channel", "cancelled trips"], channels,
              lambda ref: f"=SUMIFS(Cancellations!E:E,Cancellations!A:A,{ref})")
    w = block(b[1] + 2, ["zone", "avg wait (min)"], zones,
              lambda ref: f"=INDEX('Wait Duration'!C:C,MATCH({ref},'Wait Duration'!A:A,0))")
    for i in range(w[0], w[1] + 1):
        summary.cell(i, 2).number_format = "0.00"
    chart(summary, "Net revenue by zone", *a, 2, "D3")
    chart(summary, "Cancelled trips by booking channel", *b, 2, "D19")
    chart(summary, "Average pickup wait (minutes)", *w, 2, "D35")
    summary.column_dimensions["A"].width = 22
    summary.column_dimensions["B"].width = 18

    target = OUT / "CityPulse_Dashboard.xlsx"
    try:
        wb.save(target)
    except PermissionError:
        sys.exit("Close the Excel file and run again.")
    print("Created", target)


if __name__ == "__main__":
    main()
