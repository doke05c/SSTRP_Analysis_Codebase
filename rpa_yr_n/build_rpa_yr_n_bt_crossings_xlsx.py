#builds the 4 bridge & tunnel (BT) crossings workbooks:
#  rpa_yr_n_mta_bt_crossings_monthly_averages.xlsx
#  rpa_yr_n_mta_bt_crossings_yearly_averages.xlsx
#  rpa_yr_n_panynj_bt_crossings_monthly_averages.xlsx
#  rpa_yr_n_panynj_bt_crossings_yearly_averages.xlsx
#
#sources:
#  MTA:    rpa_yr_n_json/monthly_avg_daily_mta_bt_crossings_by_vehicle_type.json
#          (written by: node scripts/build_views.js --RPA_CP, in the UrbanBlogs repo)
#  PANYNJ: UrbanBlogs/src/json/monthly_*_panynj_crossings_from_jan_2011.json, one file per vehicle type
#          (written by the Report Card update: node scripts/build_views.js, no flag)
#
#sheets, MTA:    CRZ total | non-CRZ total (every crossing not in mta_crz) | one per crossing
#sheets, PANYNJ: CRZ total | GW Bridge | non-CRZ total (every crossing not in panynj_crz, so it includes the
#                GW Bridge) | one per remaining crossing (the GW Bridge sheet is already that crossing's own)
#the CRZ and non-CRZ totals always add up to every crossing; the script stops if they don't.
#
#every number is an average over ALL days (no weekday/weekend split): crossings / calendar days.
#broken down by vehicle type. first year is 2024 (the pre-congestion-pricing year); no 2019.
#
#directions: below its main tables, every MTA sheet repeats them once per direction.
#  one crossing:  the dataset's own directions (e.g. "Westbound to Manhattan")
#  CRZ total:     into the CRZ (directions "to Manhattan") and out of the CRZ
#  non-CRZ total: Northbound, Southbound, Eastbound, Westbound
#  the directions always add up to the main tables; the script stops if they don't.
#  PANYNJ only reports eastbound traffic, so its sheets are labeled Eastbound and have nothing to split.
#
#monthly workbooks: same layout as the ridership workbook, with a block per vehicle type instead of
#  per day type: Month | value | YOY columns, one set of columns per year.
#yearly workbooks: one row per vehicle type, one column per year, then the YOY columns.
#  yearly average = the year's crossings / the year's days (not the average of 12 monthly averages).
#  a year with months still missing only covers the months it has, so its YOY columns compare the SAME
#  MONTHS of both years (labeled, e.g. "YOY 2025-2026 (Jan-Nov)"); a second table shows those averages.
#
#YOY colors and congestion pricing (CP) labels come from build_rpa_yr_n_mta_ridership_xlsx.py, with the
#colors flipped: more crossings is worse (red), fewer crossings is better (green).
#cells hold plain values computed here in Python: no formulas.
#
#run: python3 build_rpa_yr_n_bt_crossings_xlsx.py

import calendar
import datetime
import json
import os
from openpyxl import Workbook

import build_rpa_yr_n_mta_ridership_xlsx as ridership
from build_rpa_yr_n_mta_ridership_xlsx import bold, month_format, month_names, percent_format

here = os.path.dirname(os.path.abspath(__file__))
mta_json = os.path.join(here, "rpa_yr_n_json", "monthly_avg_daily_mta_bt_crossings_by_vehicle_type.json")
panynj_json_dir = "/home/doke30/urban_blogs/UrbanBlogs/src/json"
panynj_files = {
    "Automobiles": "monthly_automo_panynj_crossings_from_jan_2011.json",
    "Buses": "monthly_buses_panynj_crossings_from_jan_2011.json",
    "Trucks": "monthly_trucks_panynj_crossings_from_jan_2011.json",
    "Total Vehicles": "monthly_total_vehicles_panynj_crossings_from_jan_2011.json",
}

first_year = 2024
total_type = "Total Vehicles"
mta_vehicle_order = ["Car", "Bus", "Truck", "Motorcycle"]

#crossings that lead directly into the Congestion Relief Zone (CRZ: Manhattan at and below 60 St)
mta_crz = ["Hugh L. Carey Tunnel", "Queens Midtown Tunnel"]
panynj_crz = ["Holland Tunnel", "Lincoln Tunnel"]
panynj_gw = ["George Washington Bridge"]
panynj_all = "Systemwide"          #the PANYNJ JSONs' own all-crossings total, used as a check

#sheet names can't be over 31 characters
short_names = {
    "Robert F. Kennedy Bridge Bronx": "RFK Bridge Bronx",
    "Robert F. Kennedy Bridge Manhattan": "RFK Bridge Manhattan",
}

section_titles = ["Average daily crossings", "Number of days in each average"]
count_format = "#,##0"             #shows whole crossings; the cell keeps the exact average


#---- loading: both datasets become {crossing: {vehicle type: {(year, month): crossings}}} ----

def load_mta():
    with open(mta_json) as f:
        data = json.load(f)

    def month_totals(by_type):
        return {vehicle_type: {(int(year), int(row["month"])): row["total"] for year, rows in by_year.items() for row in rows}
                for vehicle_type, by_year in by_type.items()}

    crossings = {name: month_totals(by_type) for name, by_type in data["crossings"].items()}
    directions = {name: {direction: month_totals(by_type) for direction, by_type in by_direction.items()}
                  for name, by_direction in data["directions"].items()}
    found = {vehicle_type for by_type in crossings.values() for vehicle_type in by_type}
    types = [t for t in mta_vehicle_order if t in found] + sorted(found - set(mta_vehicle_order) - {total_type}) + [total_type]
    notes = [f"Source: {data['sources']['daily']}",
             "Direction: both directions are counted, and split below the main tables. RFK Bridge Manhattan only has eastbound "
             "in MTA's data; trips toward Manhattan appear in RFK Bridge Bronx's directions (\"... to Manhattan or Bronx/Queens\").",
             "Vehicle types (MTA's vehicle classes): "
             + "; ".join(f"{t} = {', '.join(data['vehicle_classes'][t])}" for t in types if t != total_type)]
    return crossings, directions, types, notes


def load_panynj():
    crossings = {}
    for vehicle_type, filename in panynj_files.items():
        with open(os.path.join(panynj_json_dir, filename)) as f:
            for name, rows in json.load(f).items():
                months = {tuple(map(int, row["month"].split("-"))): row["count"] for row in rows}
                crossings.setdefault(name, {})[vehicle_type] = {k: v for k, v in months.items() if k[0] >= first_year}
    notes = ["Source: Port Authority (PANYNJ) monthly traffic reports, via UrbanBlogs/src/json/monthly_*_panynj_crossings_from_jan_2011.json",
             "Direction: EASTBOUND ONLY (toward New York), the only direction the Port Authority reports. "
             "There is no westbound data to break out. The MTA workbooks count both directions, so don't compare or add the two directly.",
             "Vehicle types: as the Port Authority reports them. Recent figures are preliminary and subject to change."]
    return crossings, list(panynj_files), notes


def add_up(crossings, names, types):
    #{vehicle type: {(year, month): crossings}} summed over the named crossings
    result = {}
    for vehicle_type in types:
        result[vehicle_type] = {}
        for name in names:
            for month, count in crossings[name].get(vehicle_type, {}).items():
                result[vehicle_type][month] = result[vehicle_type].get(month, 0) + count
    return result


def check(crossings, groups, types, everything):
    #the groups hold every crossing exactly once; vehicle types add up to the total; every crossing and
    #type covers the same months; and the groups add up to the all-crossings total
    grouped = sorted(name for names in groups for name in names)
    if grouped != sorted(crossings):
        raise SystemExit(f"groups don't match the crossings: {grouped} vs {sorted(crossings)}")
    months = set(everything[total_type])
    for name, by_type in crossings.items():
        if set(by_type[total_type]) != months:
            raise SystemExit(f"{name}: months differ from the other crossings")
        for month in months:
            if sum(by_type.get(t, {}).get(month, 0) for t in types if t != total_type) != by_type[total_type][month]:
                raise SystemExit(f"{name} {month}: vehicle types don't add up to {total_type}")
    group_sums = [add_up(crossings, names, types) for names in groups]
    for vehicle_type in types:
        for month in months:
            if sum(g[vehicle_type].get(month, 0) for g in group_sums) != everything[vehicle_type][month]:
                raise SystemExit(f"{vehicle_type} {month}: the group sheets don't add up to all crossings")


#---- directions ----

def crz_direction(direction):
    return "Into the CRZ" if direction.endswith("to Manhattan") else "Out of the CRZ"


def compass_direction(direction):
    return direction.split(" ")[0]          #"Northbound to Bronx" -> "Northbound"


def split_by_direction(directions, names, types, label, counts):
    #[(label, [(crossing, direction), ...], {vehicle type: {(year, month): crossings}}), ...] for one sheet:
    #the named crossings' directions, added up by label(direction)
    members = {}
    for name in names:
        for direction in directions[name]:
            members.setdefault(label(direction), []).append((name, direction))
    each = {(name, direction): directions[name][direction] for name in names for direction in directions[name]}
    result = [(text, pairs, add_up(each, pairs, types)) for text, pairs in sorted(members.items())]

    for vehicle_type in types:
        for month, count in counts[vehicle_type].items():
            if sum(split[vehicle_type].get(month, 0) for _, _, split in result) != count:
                raise SystemExit(f"{', '.join(names)}: {vehicle_type} {month}: directions don't add up")
    for text, _, split in result:
        if set(split[total_type]) != set(counts[total_type]):
            raise SystemExit(f"{', '.join(names)}: {text} doesn't cover the same months")
    return result


#---- averages ----

def days_in(months):
    return sum(calendar.monthrange(year, month)[1] for year, month in months)


def average(counts, months):
    #crossings per day over these months, or None if there are none
    return sum(counts.get(m, 0) for m in months) / days_in(months) if months else None


def yoy_columns(years):
    #{year: [(header, other year, "change"), ...]}, the ridership workbook's columns without "% of 2019"
    return {int(year): [c for c in columns if c[2] == "change"]
            for year, columns in ridership.comparisons([str(y) for y in years]).items()}


def write_yoy(sheet, row, column, value, other):
    if value is None or not other:
        return
    change = value / other - 1
    cell = sheet.cell(row=row, column=column, value=change)
    cell.number_format = percent_format
    cell.fill, _ = ridership.comparison_style(-change, "change")   #flipped: more crossings = red


def write_count(sheet, row, column, value):
    if value is not None:
        sheet.cell(row=row, column=column, value=value).number_format = count_format


def write_headers(sheet, row, column, labels):
    for offset, label in enumerate(labels):
        sheet.cell(row=row, column=column + offset, value=label).font = bold


#---- monthly sheets ----

#write_monthly and write_yearly write one set of tables starting at row, and return
#(rows holding emphasized titles, last column used, last row used)

def write_monthly(sheet, row, title, counts, types, years, with_days=True):
    yoy = yoy_columns(years)
    columns, column = {}, 1
    for year in years:
        columns[year] = column
        column += 2 + len(yoy[year]) + ridership.columns_between_years
    last_column = column - 1 - ridership.columns_between_years
    available = set(counts[total_type])

    title_rows = [row]
    sheet.cell(row=row, column=1, value=f"{section_titles[0]}, {title}")
    row += 1   #CP labels get their own row: the title's merged cells would cover them
    ridership.write_cp_labels(sheet, row, {str(y): c for y, c in columns.items()},
                              {str(y): c for y, c in yoy.items()}, [str(y) for y in years])
    row += 1

    def month_cells(top):
        for year, column in columns.items():
            for month in range(1, 13):
                cell = sheet.cell(row=top + month, column=column, value=datetime.date(year, month, 1))
                cell.number_format = month_format

    #one block of 12 months per vehicle type
    for vehicle_type in types:
        for year, column in columns.items():
            write_headers(sheet, row, column, ["Month", vehicle_type] + [header for header, _, _ in yoy[year]])
        month_cells(row)
        for year, column in columns.items():
            for month in range(1, 13):
                def value(y):
                    return average(counts[vehicle_type], [(y, month)]) if (y, month) in available else None
                write_count(sheet, row + month, column + 1, value(year))
                for offset, (_, other_year, _) in enumerate(yoy[year]):
                    write_yoy(sheet, row + month, column + 2 + offset, value(year), value(int(other_year)))
        row += 12 + ridership.rows_between_day_types

    #days behind each average: the same for every vehicle type and direction, so one block per sheet
    if not with_days:
        return title_rows, last_column, row - ridership.rows_between_day_types
    row += ridership.rows_between_tables - ridership.rows_between_day_types + 1
    sheet.cell(row=row, column=1, value=section_titles[1])
    row += 1
    for column in columns.values():
        write_headers(sheet, row, column, ["Month", "Days"])
    month_cells(row)
    for year, month in available:
        sheet.cell(row=row + month, column=columns[year] + 1, value=days_in([(year, month)]))
    return title_rows, last_column, row + 12


#---- yearly sheets ----

def month_span(months):
    #"Jan-Nov" for the months of one year
    numbers = sorted(month for _, month in months)
    first, last = month_names[numbers[0] - 1], month_names[numbers[-1] - 1]
    return first if first == last else f"{first}-{last}"


def write_yearly(sheet, row, title, counts, types, years, with_days=True):
    yoy = yoy_columns(years)
    months = {year: sorted(m for m in counts[total_type] if m[0] == year) for year in years}
    partial = [year for year in years if len(months[year]) < 12]

    def same_months(year, other_year):
        #the other year's months that this year also has
        return [(other_year, month) for _, month in months[year] if (other_year, month) in counts[total_type]]

    def year_label(year):
        return f"{year} ({month_span(months[year])})" if year in partial else str(year)

    #table 1: every year's average, then the YOY columns after an empty one
    title_rows = [row]
    sheet.cell(row=row, column=1, value=f"{section_titles[0]}, {title}")
    row += 2   #CP labels get their own row: the title's merged cells would cover them
    pairs = [(year, header, int(other_year)) for year in years for header, other_year, _ in yoy[year]]
    first_yoy = len(years) + 3
    last_column = first_yoy + len(pairs) - 1
    for offset, (year, _, other_year) in enumerate(pairs):
        label = ridership.cp_label(str(year), str(other_year), "change", [str(y) for y in years])
        sheet.cell(row=row - 1, column=first_yoy + offset, value=label).font = bold
    write_headers(sheet, row, 1, ["Vehicle type"] + [year_label(y) for y in years])
    write_headers(sheet, row, first_yoy,
                  [header + (f" ({month_span(months[year])})" if year in partial else "") for year, header, _ in pairs])
    for vehicle_type in types:
        row += 1
        sheet.cell(row=row, column=1, value=vehicle_type)
        for offset, year in enumerate(years):
            write_count(sheet, row, 2 + offset, average(counts[vehicle_type], months[year]))
        for offset, (year, _, other_year) in enumerate(pairs):
            write_yoy(sheet, row, first_yoy + offset, average(counts[vehicle_type], months[year]),
                      average(counts[vehicle_type], same_months(year, other_year)))
    if with_days:
        row += 1
        sheet.cell(row=row, column=1, value="Days in average")
        for offset, year in enumerate(years):
            sheet.cell(row=row, column=2 + offset, value=days_in(months[year]))

    #table 2, per partial year: every year averaged over only that year's months
    for year in partial:
        row += ridership.rows_between_tables
        span = month_span(months[year])
        title_rows.append(row)
        sheet.cell(row=row, column=1, value=f"{section_titles[0]}, {title}, {span} only")
        row += 1
        write_headers(sheet, row, 1, ["Vehicle type"] + [f"{y} ({span})" for y in years if y <= year])
        for vehicle_type in types:
            row += 1
            sheet.cell(row=row, column=1, value=vehicle_type)
            for offset, y in enumerate(y for y in years if y <= year):
                write_count(sheet, row, 2 + offset, average(counts[vehicle_type], same_months(year, y)))
        if with_days:
            row += 1
            sheet.cell(row=row, column=1, value="Days in average")
            for offset, y in enumerate(y for y in years if y <= year):
                sheet.cell(row=row, column=2 + offset, value=days_in(same_months(year, y)))
    return title_rows, last_column, row


#---- workbooks ----

def build_workbook(path, agency, period, sheets, types, notes, group_notes):
    #sheets: [(sheet name, title, crossings in it, {vehicle type: {(year, month): crossings}}, directions), ...]
    #directions: from split_by_direction, or [] when the agency has nothing to split
    workbook = Workbook()
    workbook.remove(workbook.active)
    write = write_monthly if period == "monthly" else write_yearly
    #every sheet's tables start on the same row, below the longest header
    most_directions = max(len(directions) for _, _, members, _, directions in sheets if len(members) > 1)
    first_row = 2 + len(group_notes) + len(notes) + (period == "yearly") + most_directions + 2
    for name, title, members, counts, directions in sheets:
        sheet = workbook.create_sheet(title=name)
        years = sorted({year for year, _ in counts[total_type]})
        header = [f"{agency}: {period} average daily crossings by vehicle type (all days: no weekday/weekend split)",
                  f"This sheet counts: {' + '.join(members)}"] + group_notes + notes
        if period == "yearly" and any(len([m for m in counts[total_type] if m[0] == y]) < 12 for y in years):
            header.append("Years marked with months are not complete yet; their YOY columns compare the same months of both years.")
        if len(members) > 1:
            header += [f"{text}: {', '.join(f'{crossing} ({direction})' for crossing, direction in pairs)}"
                       for text, pairs, _ in directions]
        for index, line in enumerate(header):
            sheet.cell(row=1 + index, column=1, value=line).font = bold if index == 1 else ridership.Font()
        title_rows, last_column, row = write(sheet, first_row, title, counts, types, years)
        for text, _, direction_counts in directions:
            more_title_rows, _, row = write(sheet, row + ridership.rows_between_tables + 1, f"{title}, {text}",
                                            direction_counts, types, years, with_days=False)
            title_rows += more_title_rows
        ridership.fit_column_widths(sheet, last_column, first_row, section_titles)
        for title_row in title_rows:
            ridership.emphasize_title(sheet, title_row, last_column)
    workbook.save(path)
    print(f"wrote {path} ({len(workbook.sheetnames)} sheets: {', '.join(workbook.sheetnames)})")


def build_agency(agency, prefix, crossings, directions, types, notes, groups, everything):
    #groups: [(sheet name, title, crossings, how to label their directions), ...], the sheets before the per-crossing ones
    #directions: {crossing: {direction: ...}}, or None when only one direction is reported
    #a group of one (GW Bridge) is only that crossing's own sheet, already counted in one of the totals
    check(crossings, [names for _, _, names, _ in groups if len(names) > 1], types, everything)
    group_notes = [f"{title}: {', '.join(names)}" for _, title, names, _ in groups]
    own_sheet = {names[0] for _, _, names, _ in groups if len(names) == 1}
    sheets = []
    for sheet, title, names, label in groups + [(short_names.get(name, name), name, [name], str)
                                                for name in sorted(crossings) if name not in own_sheet]:
        counts = add_up(crossings, names, types)
        if directions is None:
            sheets.append((sheet, f"{title}, Eastbound", names, counts, []))
        else:
            sheets.append((sheet, title, names, counts, split_by_direction(directions, names, types, label, counts)))
    for period in ["monthly", "yearly"]:
        build_workbook(os.path.join(here, f"rpa_yr_n_{prefix}_bt_crossings_{period}_averages.xlsx"),
                       agency, period, sheets, types, notes, group_notes)


def build():
    crossings, directions, types, notes = load_mta()
    build_agency("MTA Bridges & Tunnels", "mta", crossings, directions, types, notes, [
        ("CRZ Total", "CRZ crossings", mta_crz, crz_direction),
        ("Non-CRZ Total", "Non-CRZ crossings", sorted(set(crossings) - set(mta_crz)), compass_direction),
    ], add_up(crossings, list(crossings), types))

    crossings, types, notes = load_panynj()
    everything = crossings.pop(panynj_all)
    build_agency("PANYNJ", "panynj", crossings, None, types, notes, [
        ("CRZ Total", "CRZ crossings", panynj_crz, None),
        ("GW Bridge", "GW Bridge crossings", panynj_gw, None),
        ("Non-CRZ Total", "Non-CRZ crossings", sorted(set(crossings) - set(panynj_crz)), None),
    ], everything)


if __name__ == "__main__":
    build()
