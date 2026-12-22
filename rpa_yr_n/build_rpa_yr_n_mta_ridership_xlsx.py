#builds rpa_yr_n_mta_ridership_monthly_averages.xlsx from the JSONs in rpa_yr_n_json
#(those JSONs are written by: node scripts/build_views.js --RPA_CP, in the UrbanBlogs repo)
#
#(crossings have their own script: build_rpa_yr_n_bt_crossings_xlsx.py, which reuses this one's styles)
#
#one sheet per ridership JSON file (*_ridership_by_day_type.json). each sheet has the finest detail the JSON holds:
#one value per (day type, year, month) = that month's average daily ridership.
#layout (per section):
#  - each year is its own set of 2 columns: Month | value, side by side left to right
#    (Month is one real date cell per row, shown as "Jan 2019")
#    (1 empty column between back-to-back years, 3 between years that skip: 2019 ... 2024)
#  - each day type is a block of 12 month rows; the day type blocks are stacked top to bottom
#    (weekday, then weekend, then overall), 2 blank rows apart, so the same day type for every
#    year sits in the same rows
#  - header rows (Month | day type | comparisons) are bold
#  - comparison columns (computed here in Python and written as plain numbers, not Excel formulas,
#    so the file holds every value without Excel/LibreOffice recalculating it;
#    average daily ridership section only), to the right of
#    each year's values (2019, the pre-pandemic year, is always the baseline; the first year after
#    2019 in the JSONs, 2024, is the
#    YOY anchor):
#      every year after 2019:   % of 2019        = value / 2019 value
#      every year after 2024:   YOY prev-year    = value / previous year's value - 1
#      every year after 2025:   YOY 2024-year    = value / 2024 value - 1
#    e.g. 2024: % of 2019 | 2025: % of 2019, YOY 2024-2025 |
#         2026: % of 2019, YOY 2025-2026, YOY 2024-2026 | 2027: % of 2019, YOY 2026-2027, YOY 2024-2027
#    blank where either month is missing (e.g. Dec 2026 before it is complete)
#a second section below repeats the same layout for the number of days behind each average.
#
#congestion pricing (CP) labels: above every YOY column of every year, only in the top row of the
#section (the row above the first day type block's header = the section title row, so no rows are
#added and the spacing stays the same; the weekend/overall blocks below are not labeled again):
#  "Y1 CP"               above YOY <anchor>-<anchor+1>   (2024-2025: first year of CP)
#  "Over previous year"  above every later YOY prev-year (2025-2026, 2026-2027, ...)
#  "Since CP (NY)"       above every YOY <anchor>-year, N = years since the anchor
#                        (2024-2026: "Since CP (2Y)", 2024-2027: "Since CP (3Y)", ...)
#
#2019 caveat: each sheet has a "2019 caveat" under its sources saying whether its 2019 values are
#exact counts or estimates. where a block's 2019 values are estimates (LIRR/MNR weekday and weekend,
#back-calculated in build_views.js), its 2019 value header and every "% of 2019" header in that
#block carry "(est.)". congestion pricing comparisons to the 2024 baseline (the YOY columns) never
#use 2019.
#
#colors (fills computed here in Python, not Excel conditional formatting):
#  - "% of 2019": dark red (0%) -> dark amber -> dark green (100% and above), white text
#  - YOY: light tones, white at 0%; greener the more positive, redder the more negative,
#    full color at +/- yoy_color_cap (20%) and beyond
#
#2019 is the one fixed year (pre_pandemic_year): it will always be the pre-pandemic baseline. no
#other year is hardcoded: the years come from the JSONs, the YOY anchor is the first year after 2019
#(2024), and every later year gets its comparison columns automatically, so the same script works
#year after year as build_views.js adds years to the JSONs.
#
#every cell is a plain value computed in Python: no formulas. formatting: bold headers,
#"mmm yyyy" month dates, "0.0%" comparisons, colored comparison fills.
#
#run: python3 build_rpa_yr_n_mta_ridership_xlsx.py

import json
import datetime
import glob
import os
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

here = os.path.dirname(os.path.abspath(__file__))
json_dir = os.path.join(here, "rpa_yr_n_json")
output_path = os.path.join(here, "rpa_yr_n_mta_ridership_monthly_averages.xlsx")

#sheet order (any other JSON in the folder is added after these, alphabetically)
mode_order = ["Subway", "Bus", "AAR", "LIRR", "MNR"]

#the pre-pandemic year: always the baseline for "% of 2019" (the one year this script fixes)
pre_pandemic_year = "2019"

month_names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
               "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

#keys in each JSON that are not day types
not_day_types = ["mode", "metric", "sources"]

#layout
column_width = 13            #minimum width of every column of the layout (Excel's default is ~8.4);
                             #a column is widened past this when its longest cell needs more room
column_padding = 2           #extra characters of room on top of the longest cell in a column
bold_extra = 1.1             #bold text is ~10% wider than regular text
columns_between_years = 1    #empty columns between back-to-back years (2024 | 2025 | 2026)
columns_between_year_gap = 3 #empty columns between years that are not back to back (2019 ... 2024)
rows_between_day_types = 2   #rows between day type blocks (the 2nd one holds the next block's header)
rows_between_tables = 4      #blank rows between the ridership section and the days section
bold = Font(bold=True)
month_format = "mmm yyyy"    #how the Month date cells display (Jan 2019)
percent_format = "0.0%"      #how the comparison cells display
caveat_lines = 3             #rows reserved for the 2019 caveat on every sheet (2 wrapped rows + the
                             #congestion pricing sentence), so every sheet's data starts on the same row
#section titles; the agency name (the JSON's "mode") is added after a comma: "Average daily ridership, Subway"
section_titles = ["Average daily ridership", "Number of days in each average"]

#emphasized title: bold, italic, default_font_size + title_size_increase points; its row is made taller
#and the title cell is merged across as many columns as its text needs
emphasized_titles = ["Average daily ridership"]
default_font_size = 11       #openpyxl's default (Calibri 11)
title_size_increase = 10
row_height_per_point = 1.3   #row height (points) per font point, so the bigger text is not clipped

#comparison colors (RGB)
share_colors = [(0.0, (128, 0, 0)),       #"% of 2019" at 0% and below: dark red
                (0.5, (150, 100, 0)),     #50%: dark amber
                (1.0, (0, 100, 0))]       #100% and above: dark green
share_font = Font(color="FFFFFF")         #white text on the dark fills
yoy_zero_color = (255, 255, 255)          #YOY 0%: white
yoy_positive_color = (160, 220, 160)      #YOY at +yoy_color_cap and above: light green
yoy_negative_color = (240, 160, 160)      #YOY at -yoy_color_cap and below: light red
yoy_color_cap = 0.20                      #YOY reaches full color at +/- 20%


def load_jsons():
    files = sorted(glob.glob(os.path.join(json_dir, "*_ridership_by_day_type.json")))
    if not files:
        raise SystemExit(f"no ridership JSON files found in {json_dir}")

    data = []
    for path in files:
        with open(path) as f:
            data.append((os.path.basename(path), json.load(f)))

    #known modes first, in mode_order; anything else after
    def sort_key(item):
        mode = item[1].get("mode")
        return (mode_order.index(mode) if mode in mode_order else len(mode_order), item[0])

    return sorted(data, key=sort_key)


def comparisons(years):
    #{year: [(header, other_year, kind), ...]} for the columns to the right of each year's values
    #kind "share": value / other; kind "change": value / other - 1
    #  every year after 2019:              % of 2019
    #  every year after the anchor (2024):  YOY previous year-year
    #  every year after anchor + 1:         YOY anchor-year
    later_years = [y for y in years if y > pre_pandemic_year]
    anchor_year = later_years[0] if later_years else None   #2024: first year after 2019
    result = {year: [] for year in years}
    for index, year in enumerate(later_years):
        result[year].append((f"% of {pre_pandemic_year}", pre_pandemic_year, "share"))
        if index > 0:
            previous_year = later_years[index - 1]
            result[year].append((f"YOY {previous_year}-{year}", previous_year, "change"))
            if previous_year != anchor_year:
                result[year].append((f"YOY {anchor_year}-{year}", anchor_year, "change"))
    return result


def year_start_columns(years):
    #{year: first column of its Month | value | comparisons set}, starting at column A;
    #the gaps between sets stay the same however many comparison columns a set has
    widths = {year: 2 + len(extra) for year, extra in comparisons(years).items()}
    columns = {}
    column = 1
    for index, year in enumerate(years):
        if index > 0:
            previous_year = years[index - 1]
            back_to_back = int(year) - int(previous_year) == 1
            column += widths[previous_year] + (columns_between_years if back_to_back else columns_between_year_gap)
        columns[year] = column
    return columns


def blend(color_a, color_b, t):
    #color between color_a (t=0) and color_b (t=1), as an "RRGGBB" hex string
    return "".join(f"{round(a + (b - a) * t):02X}" for a, b in zip(color_a, color_b))


def comparison_style(value, kind):
    #(fill, font or None) for a comparison cell
    if kind == "share":
        t = min(max(value, share_colors[0][0]), share_colors[-1][0])
        for (low, low_color), (high, high_color) in zip(share_colors, share_colors[1:]):
            if t <= high:
                color = blend(low_color, high_color, (t - low) / (high - low))
                break
        return PatternFill(fill_type="solid", start_color=color, end_color=color), share_font
    t = min(abs(value) / yoy_color_cap, 1)
    color = blend(yoy_zero_color, yoy_positive_color if value >= 0 else yoy_negative_color, t)
    return PatternFill(fill_type="solid", start_color=color, end_color=color), None


def is_2019_estimated(data, day_type):
    #build_views.js marks back-calculated 2019 values in the JSON's "2019" source note; only the
    #weekday/weekend/holiday side is back-calculated, 2019 overall is always an exact monthly total
    return "back-calculated" in data.get("sources", {}).get(pre_pandemic_year, "") and day_type != "overall"


def caveat_2019(data, day_types, years):
    #the caveat rows describing how exact this sheet's 2019 values are: the main text wrapped onto
    #2 rows at a sentence break, then the congestion pricing sentence on its own row (estimate sheets only)
    main_text, congestion_pricing_sentence = caveat_2019_text(data, day_types, years)
    lines = split_in_two(main_text)
    if congestion_pricing_sentence:
        lines.append(congestion_pricing_sentence)
    return lines


def caveat_2019_text(data, day_types, years):
    #(main caveat text, congestion pricing sentence or None)
    later_years = [y for y in years if y > pre_pandemic_year]
    anchor_year = later_years[0] if later_years else None   #2024
    estimated = [d for d in day_types if is_2019_estimated(data, d)]
    exact = [d for d in day_types if d not in estimated]
    if not estimated:
        return ("2019 caveat: none. every 2019 value on this sheet is an EXACT count from MTA data, "
                "so every '% of 2019' compares against an exact figure.", None)
    #the table the estimates were back-calculated from = first word of the JSON's 2019 source note
    estimate_table = data["sources"][pre_pandemic_year].split(" ")[0]
    return (f"2019 caveat: 2019 {' and '.join(estimated)} values are ESTIMATES (marked 'est.'): "
            f"back-calculated as {estimate_table} daily ridership / MTA's '% of comparable pre-pandemic day', "
            "then averaged by month. their '% of 2019' columns compare against an estimate. "
            f"2019 {' and '.join(exact)} values are EXACT (MTA monthly total / days in month), "
            "so their '% of 2019' compares against an exact figure.",
            f"congestion pricing comparisons to {anchor_year} baseline do not use estimates."
            if anchor_year else None)


def split_in_two(text):
    #split text into 2 lines at the sentence break closest to its middle
    breaks = [i + 1 for i in range(len(text) - 1) if text[i] == "." and text[i + 1] == " "]
    if not breaks:
        return [text, ""]
    cut = min(breaks, key=lambda i: abs(i - len(text) / 2))
    return [text[:cut], text[cut + 1:]]


def cp_label(year, other_year, kind, later_years):
    #the congestion pricing label kind for a YOY column, or None (years come from the JSONs:
    #the anchor is the first year after 2019, CP's first year is the one after the anchor)
    if kind != "change":
        return None
    anchor_year = later_years[0]
    previous_year = later_years[later_years.index(year) - 1]
    if other_year == anchor_year and previous_year == anchor_year:
        return "Y1 CP"                  #YOY 2024-2025
    if other_year == previous_year:
        return "Over previous year"     #YOY 2025-2026, 2026-2027, ...
    if other_year == anchor_year:
        return f"Since CP ({int(year) - int(anchor_year)}Y)"   #YOY 2024-2026: (2Y), 2024-2027: (3Y), ...
    return None


def write_cp_labels(sheet, row, columns, extra_columns, years):
    #bold CP labels in row `row`, above every YOY column of every year
    later_years = [y for y in years if y > pre_pandemic_year]
    for year, column in columns.items():
        for offset, (_, other_year, kind) in enumerate(extra_columns.get(year, [])):
            label = cp_label(year, other_year, kind, later_years)
            if label:
                sheet.cell(row=row, column=column + 2 + offset, value=label).font = bold


def write_header(sheet, row, columns, day_type, extra_columns, estimated_2019):
    #bold Month | day type | comparison headers, once per year;
    #"(est.)" on the 2019 value header and on "% of 2019" headers when the 2019 values are estimates
    for year, column in columns.items():
        value_label = day_type.capitalize()
        if estimated_2019 and year == pre_pandemic_year:
            value_label += " (est.)"
        comparison_labels = [header + (" (est.)" if estimated_2019 and other_year == pre_pandemic_year else "")
                             for header, other_year, _ in extra_columns.get(year, [])]
        labels = ["Month", value_label] + comparison_labels
        for offset, label in enumerate(labels):
            sheet.cell(row=row, column=column + offset, value=label).font = bold


def write_section(sheet, start_row, title, day_types, years, data, field, with_comparisons):
    #section title, then one block of 12 month rows per day type, stacked top to bottom;
    #within a block, each year is its own Month | value set of columns, left to right
    sheet.cell(row=start_row, column=1, value=title)
    columns = year_start_columns(years)
    extra_columns = comparisons(years) if with_comparisons else {}
    row = start_row + 1

    for block_index, day_type in enumerate(day_types):
        if block_index > 0:
            row += rows_between_day_types - 1   #the last of these rows is the header row

        write_header(sheet, row, columns, day_type, extra_columns, is_2019_estimated(data, day_type))
        if block_index == 0 and extra_columns:
            write_cp_labels(sheet, row - 1, columns, extra_columns, years)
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

                #comparisons, computed in Python: this year's value vs another year's value, same month;
                #left blank where either value is missing (or the other year's is 0)
                this_value = match[0][field] if match else None
                for offset, (_, other_year, kind) in enumerate(extra_columns.get(year, [])):
                    other_match = [r for r in data[day_type].get(other_year, []) if r["month"] == month]
                    other_value = other_match[0][field] if other_match else None
                    if this_value is None or not other_value:
                        continue
                    ratio = this_value / other_value - (1 if kind == "change" else 0)
                    cell = sheet.cell(row=row + month_index, column=column + 2 + offset, value=ratio)
                    cell.number_format = percent_format
                    fill, font = comparison_style(ratio, kind)
                    cell.fill = fill
                    if font:
                        cell.font = font

        row += len(month_names)

    #row after the last month of the last block
    return row


def last_layout_column(years):
    last_year = years[-1]
    return year_start_columns(years)[last_year] + 1 + len(comparisons(years)[last_year])


def is_title(value, titles):
    #True when value is one of titles, with or without the ", <agency>" suffix
    return isinstance(value, str) and value.split(",")[0] in titles


def displayed_text(cell):
    #the text a cell shows with its number format, for measuring column widths
    value = cell.value
    if value is None:
        return ""
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.strftime("%b %Y")
    if isinstance(value, float) and cell.number_format == percent_format:
        return f"{value:.1%}"
    if isinstance(value, float):
        return f"{value:,.2f}"
    return str(value)


def fit_column_widths(sheet, last_column, first_row, titles=section_titles):
    #widen each layout column to fit its longest cell (never narrower than column_width).
    #rows above first_row (sheet header lines) and the section titles in column A are skipped:
    #they are long single lines that spill into the empty cells to their right
    for column in range(1, last_column + 1):
        longest = 0
        for (cell,) in sheet.iter_rows(min_row=first_row, min_col=column, max_col=column):
            if is_title(cell.value, titles):
                continue
            length = len(displayed_text(cell)) * (bold_extra if cell.font.bold else 1)
            longest = max(longest, length)
        sheet.column_dimensions[get_column_letter(column)].width = max(column_width, round(longest + column_padding, 1))


def emphasize_title(sheet, row, last_column):
    #bold + italic + bigger font, taller row, and merge across enough columns to show the whole title
    cell = sheet.cell(row=row, column=1)
    size = default_font_size + title_size_increase
    cell.font = Font(bold=True, italic=True, size=size)
    sheet.row_dimensions[row].height = round(size * row_height_per_point, 1)

    needed_width = len(str(cell.value)) * (size / default_font_size) * bold_extra + column_padding
    column, width = 1, 0
    while column < last_column:
        width += sheet.column_dimensions[get_column_letter(column)].width
        if width >= needed_width:
            break
        column += 1
    if column > 1:
        sheet.merge_cells(start_row=row, start_column=1, end_row=row, end_column=column)


def build():
    workbook = Workbook()
    workbook.remove(workbook.active)

    all_jsons = load_jsons()

    #every sheet's data starts on the same row: the header lines (mode, source file, one line per
    #source, 2019 caveat) differ in count between JSONs, so start below the longest header of them all
    most_sources = max(len(data.get("sources", {})) for _, data in all_jsons)
    first_section_row = 3 + most_sources + caveat_lines + 1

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
        for line in caveat_2019(data, day_types, years):
            sheet.cell(row=row, column=1, value=line).font = bold
            row += 1

        #section 1: average daily ridership
        row = write_section(sheet, first_section_row, f"Average daily ridership, {mode}",
                            day_types, years, data, "count", with_comparisons=True)

        #section 2: number of days behind each average
        write_section(sheet, row + 1 + rows_between_tables, "Number of days in each average",
                      day_types, years, data, "num_days", with_comparisons=False)

        #column widths: every column at least column_width, wider where a cell needs more room
        fit_column_widths(sheet, last_layout_column(years), first_section_row)

        #emphasized section titles (after the widths are set, so the merge knows how far to reach)
        for title_row in range(first_section_row, sheet.max_row + 1):
            if is_title(sheet.cell(row=title_row, column=1).value, emphasized_titles):
                emphasize_title(sheet, title_row, last_layout_column(years))

    workbook.save(output_path)
    print(f"wrote {output_path} ({len(workbook.sheetnames)} sheets: {', '.join(workbook.sheetnames)})")


if __name__ == "__main__":
    build()
