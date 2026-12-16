"""
build_baseline_estimate_check.py

Builds baseline_estimate_check_LIRR.xlsx and baseline_estimate_check_MNR.xlsx in this folder:
one simple sheet per agency comparing, for each month of 2019,
    ESTIMATED 2019 ridership (rebuilt from MTA's "% of comparable pre-pandemic day")
    vs ACTUAL 2019 ridership (Report Card data).

How the estimate is made:
  1. MTA Daily Ridership Data: 2020 - 2025 (data.ny.gov vxuj-8kew) gives each day's ridership and its
     "% of comparable pre-pandemic day" (= share of MTA's 2019 monthly average for that day group:
     non-holiday weekday / Saturday / Sunday+holiday). So ridership / % = that 2019 average.
  2. For each month and day group, take the median of ridership / % over all 2020-2025 days with
     % >= MIN_PCT (the % is rounded to 2 decimals, so low-% days are noisy).
  3. Count the weekdays, Saturdays and Sundays+holidays in each 2019 month, multiply by those
     averages, and add up: the estimated 2019 monthly total.

Holiday calendar (inferred from the vxuj-8kew data: these weekdays are compared to the Sunday/holiday
average): New Year's, MLK, Presidents', Memorial, Juneteenth (2020+), Independence, Labor, Veterans,
Thanksgiving, day after Thanksgiving, Christmas, on observed dates; Saturday holidays stay Saturday.
Not holidays: Columbus Day, Christmas Eve, New Year's Eve (except Dec 31 2024).

Inputs:
  - data.ny.gov vxuj-8kew (cached as vxuj_rail_2020_2025.json in this folder; --refresh re-downloads)
  - Report Card database (UrbanBlogs src/report_card.duckdb), table mta_overall_ridership_traffic_old
    (2019 monthly actuals; data.ny.gov xfre-bxip, pulled by api_pull_test.py). Opened read-only.

Run:   python3 build_baseline_estimate_check.py [--refresh]
Needs: pandas, openpyxl, duckdb.
"""

import json
import sys
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Font

HERE = Path(__file__).resolve().parent
CACHE = HERE / "vxuj_rail_2020_2025.json"
REPORT_CARD_DB = Path("/home/doke30/urban_blogs/UrbanBlogs/src/report_card.duckdb")
ACTUALS_TABLE = "mta_overall_ridership_traffic_old"
VXUJ_URL = "https://data.ny.gov/resource/vxuj-8kew.json"

MIN_PCT = 0.50

AGENCIES = {
    "LIRR": ("lirr_total_estimated_ridership", "lirr_of_comparable_pre_pandemic_day"),
    "MNR": ("metro_north_total_estimated_ridership", "metro_north_of_comparable_pre_pandemic_day"),
}

EXTRA_HOLIDAYS = {date(2024, 12, 31)}  # MTA treated New Year's Eve 2024 (only) as a holiday


# ---------------------------------------------------------------------------------------------
# MTA day groups
# ---------------------------------------------------------------------------------------------
def nth_weekday(year, month, weekday, n):
    """weekday: Mon=0..Sun=6; n=-1 for last"""
    if n > 0:
        d = date(year, month, 1)
        d += timedelta(days=(weekday - d.weekday()) % 7)
        return d + timedelta(weeks=n - 1)
    d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def mta_holidays(year):
    fixed = [(1, 1), (7, 4), (11, 11), (12, 25)]
    if year >= 2020:  # Juneteenth: in MTA's calendar from 2020; not a NY holiday in 2019
        fixed.append((6, 19))
    out = set()
    for m, d in fixed:
        day = date(year, m, d)
        if day.weekday() == 5:
            day -= timedelta(days=1)
        elif day.weekday() == 6:
            day += timedelta(days=1)
        out.add(day)
    if date(year + 1, 1, 1).weekday() == 5:  # next New Year's Day on a Saturday -> observed Dec 31
        out.add(date(year, 12, 31))
    thanksgiving = nth_weekday(year, 11, 3, 4)
    out |= {nth_weekday(year, 1, 0, 3), nth_weekday(year, 2, 0, 3), nth_weekday(year, 5, 0, -1),
            nth_weekday(year, 9, 0, 1), thanksgiving, thanksgiving + timedelta(days=1)}
    out |= {d for d in EXTRA_HOLIDAYS if d.year == year}
    return out


def mta_group(d, holidays):
    if d.weekday() == 5:
        return "Saturday"
    if d.weekday() == 6 or d in holidays:
        return "Sunday/Holiday"
    return "Weekday"


# ---------------------------------------------------------------------------------------------
# data
# ---------------------------------------------------------------------------------------------
def load_vxuj(refresh):
    if refresh or not CACHE.exists():
        cols = ["date"] + [c for pair in AGENCIES.values() for c in pair]
        params = {"$select": ",".join(cols), "$order": "date", "$limit": "50000"}
        with urllib.request.urlopen(VXUJ_URL + "?" + urllib.parse.urlencode(params), timeout=120) as r:
            CACHE.write_bytes(r.read())
        print(f"downloaded vxuj-8kew -> {CACHE.name}")
    df = pd.DataFrame(json.loads(CACHE.read_text()))
    df["date"] = pd.to_datetime(df["date"]).dt.date
    for c in df.columns:
        if c != "date":
            df[c] = pd.to_numeric(df[c])
    return df


def load_actuals_2019(agency):
    con = duckdb.connect(str(REPORT_CARD_DB), read_only=True)
    try:
        a = con.execute(f"""
            SELECT month(month) AS m, ridership FROM {ACTUALS_TABLE}
            WHERE agency = ? AND year(month) = 2019 ORDER BY m
        """, [agency]).df()
    finally:
        con.close()
    out = a.set_index("m")["ridership"]
    if len(out) != 12:
        raise SystemExit(f"expected 12 months of 2019 actuals for {agency} in {ACTUALS_TABLE}, got {len(out)}")
    return out


def baselines_2019(vxuj, rcol, pcol):
    """MTA's 2019 average per (month, day group), recovered as median(ridership / %)."""
    d = vxuj[["date", rcol, pcol]].dropna()
    d = d[d[pcol] >= MIN_PCT].copy()
    holidays = {}
    d["group"] = [mta_group(x, holidays.setdefault(x.year, mta_holidays(x.year))) for x in d["date"]]
    d["month"] = [x.month for x in d["date"]]
    d["implied_2019"] = d[rcol] / d[pcol]
    return d.groupby(["month", "group"])["implied_2019"].median()


def estimate_2019(baseline):
    """estimated 2019 total per month (1-12)"""
    hol2019 = mta_holidays(2019)
    est = {m: 0.0 for m in range(1, 13)}
    day = date(2019, 1, 1)
    while day.year == 2019:
        est[day.month] += baseline[(day.month, mta_group(day, hol2019))]
        day += timedelta(days=1)
    return est


# ---------------------------------------------------------------------------------------------
# semi-holidays: days that are neither a normal weekday nor a Sunday-like holiday
# ---------------------------------------------------------------------------------------------
# 2019 dates, what MTA counts them as, and how to find the same day in 2022-2024 (to measure how
# it is ridden compared with a normal weekday). Juneteenth is also a semi-holiday in 2022-2024 but
# was not a holiday in 2019, so it is already a normal weekday there.
SEMI_HOLIDAYS_2019 = {
    11: [("Veterans Day", date(2019, 11, 11), "Sunday/Holiday",
          lambda x: x.month == 11 and 10 <= x.day <= 12 and x.weekday() < 5 and x in mta_holidays(x.year)),
         ("Day after Thanksgiving", date(2019, 11, 29), "Sunday/Holiday",
          lambda x: x == nth_weekday(x.year, 11, 3, 4) + timedelta(days=1))],
    12: [("Christmas Eve", date(2019, 12, 24), "Weekday",
          lambda x: x.month == 12 and x.day == 24 and x.weekday() < 5),
         ("New Year's Eve", date(2019, 12, 31), "Weekday",
          lambda x: x.month == 12 and x.day == 31 and x.weekday() < 5)],
}
SEMI_YEARS = (2022, 2023, 2024)  # 2020-2021 left out (pandemic lows; Omicron in Dec 2021)


def semi_holiday_rates(vxuj, rcol):
    """{name: median over SEMI_YEARS of (ridership that day / median normal weekday that month)}.
    Normal weekday = non-holiday Mon-Fri; for December only Dec 1-19 (Christmas week is lighter)."""
    d = vxuj[["date", rcol]].dropna()
    d = d[[x.year in SEMI_YEARS for x in d["date"]]]
    rates = {}
    for m, items in SEMI_HOLIDAYS_2019.items():
        normal = d[[x.month == m and x.weekday() < 5 and x not in mta_holidays(x.year) and (m != 12 or x.day <= 19)
                    for x in d["date"]]]
        normal_med = normal.groupby([x.year for x in normal["date"]])[rcol].median()
        for name, _, _, match in items:
            days = d[[x.month == m and match(x) for x in d["date"]]]
            r = [row[rcol] / normal_med[row["date"].year] for _, row in days.iterrows()]
            rates[name] = (float(pd.Series(r).median()), len(r))
    return rates


# ---------------------------------------------------------------------------------------------
# workbook: one plain sheet
# ---------------------------------------------------------------------------------------------
def build_scenarios(wb, baseline, actual, rates, font, bold):
    """Second sheet: Nov and Dec 2019 with the semi-holidays counted as different day types."""
    ws = wb.create_sheet("Nov_Dec_Semi_Holidays")
    headers = ["Month (2019)", "Semi-holiday days", "Count", "Counted as", "Value per semi-holiday day",
               "Rest of month (other days)", "Estimated total", "Actual (Report Card)", "Difference", "% Difference"]
    for i, h in enumerate(headers, start=1):
        ws.cell(row=1, column=i, value=h).font = bold

    hol2019 = mta_holidays(2019)
    r = 2
    for m, items in SEMI_HOLIDAYS_2019.items():
        semi_dates = {it[1] for it in items}
        rest = 0.0
        day = date(2019, m, 1)
        while day.month == m:
            if day not in semi_dates:
                rest += baseline[(m, mta_group(day, hol2019))]
            day += timedelta(days=1)
        W, Sa, Su = (baseline[(m, g)] for g in ("Weekday", "Saturday", "Sunday/Holiday"))
        partial = sum(rates[it[0]][0] for it in items) / len(items) * W
        as_built = items[0][2]
        options = [
            (f"{as_built} avg (as built: MTA's grouping)", {"Weekday": W, "Sunday/Holiday": Su}[as_built]),
            ("Sunday/Holiday avg" if as_built == "Weekday" else "Weekday avg", Su if as_built == "Weekday" else W),
            ("Saturday avg", Sa),
            ("Partial workday (2022-24 rate x weekday avg)", partial),
        ]
        days_text = ", ".join(f"{it[0]} ({it[1]:%a %b %d})" for it in items)
        for label, val in options + [("Break-even (value that matches actual)", None)]:
            ws.cell(row=r, column=1, value=date(2019, m, 1).strftime("%b %Y"))
            ws.cell(row=r, column=2, value=days_text)
            ws.cell(row=r, column=3, value=len(items))
            ws.cell(row=r, column=4, value=label)
            ws.cell(row=r, column=5, value=round(val) if val is not None else f"=(H{r}-F{r})/C{r}")
            ws.cell(row=r, column=6, value=round(rest))
            ws.cell(row=r, column=7, value=f"=F{r}+C{r}*E{r}")
            ws.cell(row=r, column=8, value=round(float(actual[m])))
            ws.cell(row=r, column=9, value=f"=G{r}-H{r}")
            ws.cell(row=r, column=10, value=f"=I{r}/H{r}")
            r += 1
        r += 1

    for row in ws.iter_rows(min_row=2, max_row=r):
        for c in row:
            c.font = font
        for c in row[4:9]:
            c.number_format = "#,##0"
        row[9].number_format = "0.00%"

    notes = [
        "Rest of month = every other day of the month at MTA's 2019 average for its day group (same as Monthly_Difference).",
        "Weekday / Saturday / Sunday-holiday avg = MTA's 2019 average for that month, recovered from vxuj-8kew.",
        "Partial workday rate = how that day was ridden in 2022-2024 vs a normal weekday the same month "
        "(December: vs Dec 1-19 weekdays); the two days' rates are averaged: "
        + "; ".join(f"{k} {v[0]:.0%} ({v[1]} day{'s' if v[1] != 1 else ''})" for k, v in rates.items()) + ".",
        "Christmas Eve and New Year's Eve fell on a weekday only once in 2022-2024 (2024), so their rate rests on one day.",
        "Break-even = the average value per semi-holiday day that would make the estimate equal the actual.",
    ]
    for i, n in enumerate(notes):
        ws.cell(row=r + i, column=1, value=n).font = Font(name="Arial", size=9, italic=True)

    for col, w in zip("ABCDEFGHIJ", [12, 58, 7, 44, 16, 16, 14, 16, 12, 12]):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = "A2"


def build(agency, est, actual, baseline, rates):
    wb = Workbook()
    ws = wb.active
    ws.title = "Monthly_Difference"
    font, bold = Font(name="Arial", size=10), Font(name="Arial", size=10, bold=True)

    headers = ["Month (2019)", "Estimated from MTA baselines", "Actual (Report Card)", "Difference", "% Difference"]
    for i, h in enumerate(headers, start=1):
        ws.cell(row=1, column=i, value=h).font = bold

    for m in range(1, 13):
        r = m + 1
        ws.cell(row=r, column=1, value=date(2019, m, 1).strftime("%b %Y"))
        ws.cell(row=r, column=2, value=round(est[m]))
        ws.cell(row=r, column=3, value=round(float(actual[m])))
        ws.cell(row=r, column=4, value=f"=B{r}-C{r}")
        ws.cell(row=r, column=5, value=f"=D{r}/C{r}")

    t = 14
    ws.cell(row=t, column=1, value="Total 2019")
    ws.cell(row=t, column=2, value="=SUM(B2:B13)")
    ws.cell(row=t, column=3, value="=SUM(C2:C13)")
    ws.cell(row=t, column=4, value=f"=B{t}-C{t}")
    ws.cell(row=t, column=5, value=f"=D{t}/C{t}")

    for row in ws.iter_rows(min_row=2, max_row=t):
        for c in row:
            c.font = bold if c.row == t else font
        for c in row[1:4]:
            c.number_format = "#,##0"
        row[4].number_format = "0.00%"

    ws.cell(row=16, column=1, value=(
        f"Estimated: sum over each 2019 day of MTA's 2019 average for that month and day group "
        f"(weekday / Saturday / Sunday+holiday), recovered as ridership / '% of comparable pre-pandemic day' "
        f"(data.ny.gov vxuj-8kew, median of 2020-2025 days with % >= {MIN_PCT:.0%}). "
        f"Actual: Report Card data, {ACTUALS_TABLE} (data.ny.gov xfre-bxip). "
        f"Built by build_baseline_estimate_check.py.")).font = Font(name="Arial", size=9, italic=True)

    widths = [14, 28, 22, 14, 14]
    for i, w in enumerate(widths, start=1):
        ws.column_dimensions[chr(64 + i)].width = w
    ws.freeze_panes = "A2"

    build_scenarios(wb, baseline, actual, rates, font, bold)

    out = HERE / f"baseline_estimate_check_{agency}.xlsx"
    wb.save(out)
    print(f"wrote {out}")


def main():
    vxuj = load_vxuj("--refresh" in sys.argv)
    for agency, (rcol, pcol) in AGENCIES.items():
        baseline = baselines_2019(vxuj, rcol, pcol)
        build(agency, estimate_2019(baseline), load_actuals_2019(agency), baseline, semi_holiday_rates(vxuj, rcol))


if __name__ == "__main__":
    main()
