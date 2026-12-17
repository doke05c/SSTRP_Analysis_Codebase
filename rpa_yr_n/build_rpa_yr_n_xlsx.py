#builds rpa_yr_n_monthly_averages.xlsx from the JSONs in rpa_yr_n_json
#(those JSONs are written by: node scripts/build_views.js --RPA_CP, in the UrbanBlogs repo)
#
#one sheet per JSON file. each sheet has the finest detail the JSON holds:
#one value per (day type, year, month) = that month's average daily ridership.
#layout (per section):
#  - each year is its own set of 2 columns: Month | value, side by side left to right
#    (Month is one real date cell per row, shown as "Jan 2019")
#    (1 empty column between back-to-back years, 3 between years that skip: 2019 ... 2024)
#  - each day type is a block of 12 month rows; the day type blocks are stacked top to bottom
#    (weekday, then weekend, then overall), 2 blank rows apart, so the same day type for every
#    year sits in the same rows
#  - header rows (Month | day type) are bold
#a second section below repeats the same layout for the number of days behind each average.
#
#plain values only apart from the bold headers: no number formats, no colors, no formulas (yet).
#
#run: python3 build_rpa_yr_n_xlsx.py

import json
import datetime
import glob
import os
from openpyxl import Workbook
from openpyxl.styles import Font
from openpyxl.utils import get_column_letter

here = os.path.dirname(os.path.abspath(__file__))
json_dir = os.path.join(here, "rpa_yr_n_json")
output_path = os.path.join(here, "rpa_yr_n_monthly_averages.xlsx")

#sheet order (any other JSON in the folder is added after these, alphabetically)
mode_order = ["Subway", "Bus", "AAR", "LIRR", "MNR"]

month_names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
               "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

#keys in each JSON that are not day types
not_day_types = ["mode", "metric", "sources"]

#layout
column_width = 13            #every column of the layout (Excel's default is ~8.4)
columns_between_years = 1    #empty columns between back-to-back years (2024 | 2025 | 2026)
columns_between_year_gap = 3 #empty columns between years that are not back to back (2019 ... 2024)
rows_between_day_types = 2   #rows between day type blocks (the 2nd one holds the next block's header)
rows_between_tables = 4      #blank rows between the ridership section and the days section
bold = Font(bold=True)
month_format = "mmm yyyy"    #how the Month date cells display (Jan 2019)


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


def year_start_columns(years):
    #{year: first column of its Month | value set}, starting at column A
    columns = {}
    column = 1
    for index, year in enumerate(years):
        if index > 0:
            back_to_back = int(year) - int(years[index - 1]) == 1
            column += 2 + (columns_between_years if back_to_back else columns_between_year_gap)
        columns[year] = column
    return columns


def write_header(sheet, row, columns, day_type):
    #bold Month | day type, once per year
    for year, column in columns.items():
        for offset, label in enumerate(["Month", day_type.capitalize()]):
            sheet.cell(row=row, column=column + offset, value=label).font = bold


def write_section(sheet, start_row, title, day_types, years, data, field):
    #section title, then one block of 12 month rows per day type, stacked top to bottom;
    #within a block, each year is its own Month | value set of columns, left to right
    sheet.cell(row=start_row, column=1, value=title)
    columns = year_start_columns(years)
    row = start_row + 1

    for block_index, day_type in enumerate(day_types):
        if block_index > 0:
            row += rows_between_day_types - 1   #the last of these rows is the header row

        write_header(sheet, row, columns, day_type)
        row += 1

        #one row per month; blank value where the JSON has none (e.g. months not yet complete)
        #the month is one date cell (1st of the month), displayed as "Jan 2019"
        for month_index, month_name in enumerate(month_names):
            month = f"{month_index + 1:02d}"
            for year, column in columns.items():
                month_cell = sheet.cell(row=row + month_index, column=column,
                                        value=datetime.date(int(year), month_index + 1, 1))
                month_cell.number_format = month_format
                match = [r for r in data[day_type].get(year, []) if r["month"] == month]
                if match:
                    sheet.cell(row=row + month_index, column=column + 1, value=match[0][field])

        row += len(month_names)

    #row after the last month of the last block
    return row


def last_layout_column(years):
    return max(year_start_columns(years).values()) + 1


def build():
    workbook = Workbook()
    workbook.remove(workbook.active)

    all_jsons = load_jsons()

    #every sheet's data starts on the same row: the header lines (mode, source file, one line per
    #source) differ in count between JSONs, so start below the longest header of all of them
    most_sources = max(len(data.get("sources", {})) for _, data in all_jsons)
    first_section_row = 3 + most_sources + 1

    for filename, data in all_jsons:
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

        #section 1: average daily ridership
        row = write_section(sheet, first_section_row, "Average daily ridership",
                            day_types, years, data, "count")

        #section 2: number of days behind each average
        write_section(sheet, row + 1 + rows_between_tables, "Number of days in each average",
                      day_types, years, data, "num_days")

        #column widths: the same width for every column of the layout, gap columns included
        for column in range(1, last_layout_column(years) + 1):
            sheet.column_dimensions[get_column_letter(column)].width = column_width

    workbook.save(output_path)
    print(f"wrote {output_path} ({len(workbook.sheetnames)} sheets: {', '.join(workbook.sheetnames)})")


if __name__ == "__main__":
    build()
