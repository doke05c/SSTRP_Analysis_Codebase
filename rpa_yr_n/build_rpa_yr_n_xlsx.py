#builds rpa_yr_n_monthly_averages.xlsx from the JSONs in rpa_yr_n_json
#(those JSONs are written by: node scripts/build_views.js --RPA_CP, in the UrbanBlogs repo)
#
#one sheet per JSON file. each sheet has the finest detail the JSON holds:
#one value per (day type, year, month) = that month's average daily ridership,
#laid out as columns (one column per day type + year), one row per month.
#a second table below it gives the number of days behind each average.
#
#plain values only: no formatting, no colors, no formulas (yet).
#
#run: python3 build_rpa_yr_n_xlsx.py

import json
import glob
import os
from openpyxl import Workbook

here = os.path.dirname(os.path.abspath(__file__))
json_dir = os.path.join(here, "rpa_yr_n_json")
output_path = os.path.join(here, "rpa_yr_n_monthly_averages.xlsx")

#sheet order (any other JSON in the folder is added after these, alphabetically)
mode_order = ["Subway", "Bus", "AAR", "LIRR", "MNR"]

month_names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
               "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

#keys in each JSON that are not day types
not_day_types = ["mode", "metric", "sources"]


def load_jsons():
    files = sorted(glob.glob(os.path.join(json_dir, "*.json")))
    if not files:
        raise SystemExit(f"no JSON files found in {json_dir}")

    data = []
    for path in files:
        with open(path) as f:
            data.append((os.path.basename(path), json.load(f)))

    #known modes first, in mode_order; anything else after
    def sort_key(item):
        mode = item[1].get("mode")
        return (mode_order.index(mode) if mode in mode_order else len(mode_order), item[0])

    return sorted(data, key=sort_key)


def write_table(sheet, start_row, title, day_types, years, data, field):
    #title row
    sheet.cell(row=start_row, column=1, value=title)

    #header row: Month, then one column per day type + year
    header_row = start_row + 1
    sheet.cell(row=header_row, column=1, value="Month")
    column = 2
    for day_type in day_types:
        for year in years:
            sheet.cell(row=header_row, column=column, value=f"{day_type.capitalize()} {year}")
            column += 1

    #one row per month; blank where the JSON has no value (e.g. months not yet complete)
    for month_index, month_name in enumerate(month_names):
        row = header_row + 1 + month_index
        month = f"{month_index + 1:02d}"
        sheet.cell(row=row, column=1, value=month_name)

        column = 2
        for day_type in day_types:
            for year in years:
                match = [r for r in data[day_type].get(year, []) if r["month"] == month]
                if match:
                    sheet.cell(row=row, column=column, value=match[0][field])
                column += 1

    #row after the last month
    return header_row + 1 + len(month_names)


def build():
    workbook = Workbook()
    workbook.remove(workbook.active)

    for filename, data in load_jsons():
        mode = data.get("mode", filename)
        day_types = [k for k in data if k not in not_day_types]
        years = sorted({year for day_type in day_types for year in data[day_type]})

        sheet = workbook.create_sheet(title=str(mode)[:31])

        #what the sheet is and where it came from
        sheet.cell(row=1, column=1, value=f"{mode}: {data.get('metric', '')}")
        sheet.cell(row=2, column=1, value=f"Source file: rpa_yr_n_json/{filename}")
        row = 3
        for year_key, source in data.get("sources", {}).items():
            sheet.cell(row=row, column=1, value=f"Source ({year_key}): {source}")
            row += 1

        #table 1: average daily ridership
        row = write_table(sheet, row + 1, "Average daily ridership",
                          day_types, years, data, "count")

        #table 2: number of days behind each average
        write_table(sheet, row + 1, "Number of days in each average",
                    day_types, years, data, "num_days")

    workbook.save(output_path)
    print(f"wrote {output_path} ({len(workbook.sheetnames)} sheets: {', '.join(workbook.sheetnames)})")


if __name__ == "__main__":
    build()
