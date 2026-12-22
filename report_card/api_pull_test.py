# make sure to install these packages before running:
# pip install pandas
# pip install sodapy
# pip install duckdb

import duckdb #DuckDB will process the data with SQL
import pandas as pd #pandas to work with smaller result summary tables
from sodapy import Socrata #socrata is used to pull and organize data from NYS opendata
import time #to sleep between requests
from datetime import timedelta #to look back at recent dates for backfills
import requests #to manage multiple requests via API if first attempt breaks

#list the datasets in use for the website project and define their NYS Open Data Codes:
open_data_dict = {
    "mta_bridge_traffic": "ebfx-2m7v",
    "mta_subway_ridership": "5wq4-mkjj",
    "cbd_entries": "t6yz-b64h",
    "mta_overall_ridership_traffic": "sayj-mze2",
    "mta_subway_otp": "f6rf-2a3t",
    "mta_overall_ridership_traffic_old": "xfre-bxip",
    "mta_bus_speeds": "cudb-vcni",
    "mta_bus_otp": "8mkn-d32t",
    "mta_lirr_otp" : "6kq9-5ikh",
    "mta_mnr_otp" : "83hw-i6xw",

    #Access-A-Ride (AAR): ALL AAR numbers (Report Card + RPA) come from these two paratransit datasets,
    #"ridership" column (clients + personal care attendants + guests). NOT from sayj-mze2's AAR,
    #which counts scheduled trips (see the sayj-mze2 overview PDF, "Data Collection Methodology").
    "mta_nyct_paratransit_ridership_2016_2023": "fn46-66ir",     #Oct 2016 - Dec 2023 (static)
    "mta_nyct_paratransit_ridership_2024_present": "hasd-hdb7",  #Jan 2024 - present (updated monthly)

    #RPA YR X: pre-2020 sources for the 2019 numbers (read by build_views.js --RPA_CP)
    "mta_subway_daily_ridership_2019": "t69i-h2me",   #2019 daily totals, summed by Socrata from MTA Subway Hourly Ridership: 2017-2019
    "mta_bus_daily_ridership_2019": "98u6-vmgs",      #2019 daily totals, summed by Socrata from MTA Bus Hourly Ridership: 2017-2019
    "mta_daily_ridership_2020_2025": "vxuj-8kew"
}

#initialize DuckDB database for the report card
duck_report_card_connect = duckdb.connect(database="/home/doke30/urban_blogs/UrbanBlogs/src/report_card.duckdb") 

#use spatial element
duck_report_card_connect.execute("INSTALL spatial;")
duck_report_card_connect.execute("LOAD spatial;")

# create table "mta_bridge_traffic", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/ebfx-2m7v 
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_bridge_traffic (
        transit_timestamp TIMESTAMP,
        date DATE,
        hour INTEGER,
        facility_id TEXT,
        facility TEXT,
        direction TEXT,
        payment_method TEXT,
        vehicle_class INTEGER,
        vehicle_class_description TEXT,
        vehicle_class_category TEXT,
        traffic_count INTEGER,
        CONSTRAINT unique_row UNIQUE (transit_timestamp, facility, direction, payment_method, vehicle_class)    
    );
""")

# create table "mta_subway_ridership", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/5wq4-mkjj
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_subway_ridership (
        transit_timestamp TIMESTAMP,
        transit_mode TEXT,
        station_complex_id TEXT,
        station_complex TEXT,
        borough TEXT,
        payment_method TEXT,
        fare_class_category TEXT,
        ridership FLOAT,
        transfers FLOAT,
        latitude FLOAT,
        longitude FLOAT,
        georeference GEOMETRY,
        CONSTRAINT unique_row UNIQUE(transit_timestamp, station_complex_id, transit_mode, payment_method, fare_class_category)
    );
""")

# create table "cbd_entries", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/t6yz-b64h
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS cbd_entries (
        toll_date TIMESTAMP,
        toll_hour TIMESTAMP,
        toll_10_minute_block TIMESTAMP,
        minute_of_hour FLOAT,
        hour_of_day FLOAT,
        day_of_week_int FLOAT,
        day_of_week TEXT,
        toll_week TIMESTAMP,
        time_period TEXT,
        vehicle_class TEXT,
        detection_group TEXT,
        detection_region TEXT,
        crz_entries FLOAT,
        excluded_roadway_entries FLOAT,
        CONSTRAINT unique_row UNIQUE(toll_10_minute_block, vehicle_class, detection_group, detection_region)
    );
""")

# create table "mta_overall_ridership_traffic", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/sayj-mze2
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_overall_ridership_traffic (
        date TIMESTAMP,
        mode TEXT,
        count FLOAT,
        CONSTRAINT unique_row UNIQUE(date, mode)
    );
""")

# create table "mta_subway_otp", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/f6rf-2a3t
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_subway_otp (
        month TIMESTAMP,
        division TEXT,
        line TEXT,
        day_type FLOAT,
        num_on_time_trips FLOAT,
        num_sched_trips FLOAT,
        terminal_on_time_performance FLOAT,
        CONSTRAINT unique_row UNIQUE(month, division, line, day_type)    
    );
""")

# create table "mta_overall_ridership_traffic_old", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/xfre-bxip
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_overall_ridership_traffic_old (
        month TIMESTAMP,
        agency TEXT,
        ridership FLOAT,
        CONSTRAINT unique_row UNIQUE(month, agency)
    );
""")

# create table "mta_bus_speeds", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/cudb-vcni
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_bus_speeds (
        month TIMESTAMP,
        borough TEXT,
        day_type FLOAT,
        trip_type TEXT,
        route_id TEXT,
        period TEXT,
        total_operating_time FLOAT,
        total_mileage FLOAT,
        average_speed FLOAT, 
        CONSTRAINT unique_bus_speed_record UNIQUE (month, borough, day_type, trip_type, route_id, period)
    );
""")

# create table "mta_bus_otp", define the columns from the dataset
# enforce uniqueness in table
# https://dev.socrata.com/foundry/data.ny.gov/8mkn-d32t
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_bus_otp (
        month TIMESTAMP,
        borough TEXT,
        trip_type TEXT,
        route_id TEXT,
        period TEXT,
        number_of_customers FLOAT,
        additional_bus_stop_time FLOAT,
        additional_travel_time FLOAT,
        customer_journey_time FLOAT,
        CONSTRAINT unique_bus_speed_record UNIQUE (month, borough, trip_type, route_id, period)
    );
""")

#=====================================================================================
# RPA YR X tables: pre-2020 sources for the 2019 numbers in build_views.js --RPA_CP
# (table + column names must match AGGREGATORS_2019 / PCT_BASELINE_2019 / AAR_PARATRANSIT in build_views.js)
# uniqueness keys checked against the live datasets: no duplicate keys, no null key parts
#=====================================================================================

# create tables "mta_subway_daily_ridership_2019" and "mta_bus_daily_ridership_2019"
# one row per 2019 day: Socrata adds up the hourly rows server-side (see pull_daily_totals_from_hourly below),
# instead of downloading the raw hourly rows (2019 alone: 20.7M subway rows, 89.4M bus rows, mostly zero-ridership combinations)
# enforce uniqueness in table (one row per day)
# https://dev.socrata.com/foundry/data.ny.gov/t69i-h2me  (subway rows only: transit_mode = 'subway')
# https://dev.socrata.com/foundry/data.ny.gov/98u6-vmgs
for daily_2019_table in ["mta_subway_daily_ridership_2019", "mta_bus_daily_ridership_2019"]:
    duck_report_card_connect.execute(f"""
        CREATE TABLE IF NOT EXISTS {daily_2019_table} (
            day TIMESTAMP,
            ridership FLOAT,
            transfers FLOAT,
            CONSTRAINT unique_row UNIQUE(day)
        );
    """)

# create tables "mta_nyct_paratransit_ridership_2016_2023" and "mta_nyct_paratransit_ridership_2024_present"
# (Access-A-Ride: used by the Report Card AND build_views.js --RPA_CP; same columns in both datasets)
# one row per day x hour_of_promise_time x provider_type x pickup_borough
#   trips     = completed trips for registered AAR clients
#   ridership = riders on those trips: clients + personal care attendants (PCAs) + guests  <- what we use
# enforce uniqueness in table (keys checked against the live datasets: no duplicates, no null key parts)
# 2016-2023: static (2016-10-01 to 2023-12-31), ~1.23 million rows
#   https://dev.socrata.com/foundry/data.ny.gov/fn46-66ir
# 2024-present: updated monthly (~20k rows/month), ~690k rows as of Nov 2026
#   https://dev.socrata.com/foundry/data.ny.gov/hasd-hdb7
for paratransit_table in ["mta_nyct_paratransit_ridership_2016_2023", "mta_nyct_paratransit_ridership_2024_present"]:
    duck_report_card_connect.execute(f"""
        CREATE TABLE IF NOT EXISTS {paratransit_table} (
            day TIMESTAMP,
            hour_of_promise_time FLOAT,
            provider_type TEXT,
            pickup_borough TEXT,
            trips FLOAT,
            ridership FLOAT,
            CONSTRAINT unique_row UNIQUE(day, hour_of_promise_time, provider_type, pickup_borough)
        );
    """)

# create table "mta_daily_ridership_2020_2025", define the columns from the dataset
# enforce uniqueness in table (one row per date)
# static dataset (2020-03-01 to 2025-01-09), 1,776 rows. "_of_comparable_pre_pandemic_day" columns are fractions (0.65 = 65%)
# note: "buses_total_estimated_ridersip" is misspelled in the source dataset; keep it as is
# https://dev.socrata.com/foundry/data.ny.gov/vxuj-8kew
duck_report_card_connect.execute(f"""
    CREATE TABLE IF NOT EXISTS mta_daily_ridership_2020_2025 (
        date TIMESTAMP,
        subways_total_estimated_ridership FLOAT,
        subways_of_comparable_pre_pandemic_day FLOAT,
        buses_total_estimated_ridersip FLOAT,
        buses_of_comparable_pre_pandemic_day FLOAT,
        lirr_total_estimated_ridership FLOAT,
        lirr_of_comparable_pre_pandemic_day FLOAT,
        metro_north_total_estimated_ridership FLOAT,
        metro_north_of_comparable_pre_pandemic_day FLOAT,
        access_a_ride_total_scheduled_trips FLOAT,
        access_a_ride_of_comparable_pre_pandemic_day FLOAT,
        bridges_and_tunnels_total_traffic FLOAT,
        bridges_and_tunnels_of_comparable_pre_pandemic_day FLOAT,
        staten_island_railway_total_estimated_ridership FLOAT,
        staten_island_railway_of_comparable_pre_pandemic_day FLOAT,
        CONSTRAINT unique_row UNIQUE(date)
    );
""")

##DO LIRR + MNR


# Unauthenticated client only works with public data sets. Note 'None' <- DEPRECATED UNAUTHENTICATED API CLIENT, DO NOT USE
# in place of application token, and no username or password:
# client = Socrata("data.ny.gov", None, timeout=60)

#Authenticated client:
# open the api login text file to pass through login credentials
# avoids listing login credentials directly in program file, which is bad for security
# (CONSIDER ENCRYPTING LOGIN FILE / HASHING FOR WEB DEPLOYMENT) 
with open("api_login.txt") as f:
    token = f.readline().strip()
    user = f.readline().strip()
    password = f.readline().strip()

# load source site, user token + name + password, max timeout of 60s to avoid crashing before median pull time of ~40s
nys_client = Socrata(
    "data.ny.gov",
    token,
    user,
    password,
    timeout=60
)

#declare size for how big of an api request to make at one time
api_pull_size = 200000


# #TEMPORARY, REMOVE LATER
# temp_row_count = 0

#function for the timestamp name used for each nys opendata dataset
def get_timestamp_name(duckdb_database):
    return ({
        "mta_bridge_traffic" : "transit_timestamp",
        "mta_subway_ridership" : "transit_timestamp",
        "cbd_entries" : "toll_10_minute_block",
        "mta_overall_ridership_traffic" : "date",
        "mta_subway_otp" : "month",
        "mta_overall_ridership_traffic_old" : "month",
        "mta_bus_speeds" : "month",
        "mta_bus_otp" : "month",
        "mta_subway_daily_ridership_2019" : "day",
        "mta_bus_daily_ridership_2019" : "day",
        "mta_nyct_paratransit_ridership_2016_2023" : "day",
        "mta_nyct_paratransit_ridership_2024_present" : "day",
        "mta_daily_ridership_2020_2025" : "date"

    }.get(duckdb_database)
    or "none_found")

#importing georeference will be in the following format:
    # type VARCHAR,
    # coordinates DOUBLE[]
# this MUST be converted to WKT point geometry to work as a GEOMETRY type.
def convert_georeference_to_wkt(row):
    geo_text = row.get("georeference")

    if geo_text and "coordinates" in geo_text:
        lon, lat = geo_text["coordinates"]
        return f"POINT ({lon} {lat})"
    else:
        return None

#the MTA often first publishes a day/month of ridership as blank or 0, then fills in the real number later.
#for these datasets, re-pull recent dates on every run and correct the rows we already have.
    # key: columns that identify a row, value: column (or list of columns) that gets corrected,
    # days: how far back to re-pull. Ridership datasets that are still updated: 100 days.
    # Datasets that ended (no longer updated by MTA): only the last 7 days of the dataset.
backfill_settings = {
    "mta_overall_ridership_traffic": {"key": ["date", "mode"], "value": "count", "days": 100},
    "mta_overall_ridership_traffic_old": {"key": ["month", "agency"], "value": "ridership", "days": 100},
    #AAR (Access-A-Ride), both paratransit datasets: riders AND trips are re-checked
    "mta_nyct_paratransit_ridership_2016_2023": {"key": ["day", "hour_of_promise_time", "provider_type", "pickup_borough"], "value": ["ridership", "trips"], "days": 7},     #ended Dec 2023
    "mta_nyct_paratransit_ridership_2024_present": {"key": ["day", "hour_of_promise_time", "provider_type", "pickup_borough"], "value": ["ridership", "trips"], "days": 100},
    #MTA Daily Ridership 2020-2025 (2019 baselines for LIRR / MNR), ended Jan 2025: every ridership and % column re-checked
    "mta_daily_ridership_2020_2025": {"key": ["date"], "value": [
        "subways_total_estimated_ridership", "subways_of_comparable_pre_pandemic_day",
        "buses_total_estimated_ridersip", "buses_of_comparable_pre_pandemic_day",
        "lirr_total_estimated_ridership", "lirr_of_comparable_pre_pandemic_day",
        "metro_north_total_estimated_ridership", "metro_north_of_comparable_pre_pandemic_day",
        "access_a_ride_total_scheduled_trips", "access_a_ride_of_comparable_pre_pandemic_day",
        "bridges_and_tunnels_total_traffic", "bridges_and_tunnels_of_comparable_pre_pandemic_day",
        "staten_island_railway_total_estimated_ridership", "staten_island_railway_of_comparable_pre_pandemic_day"
    ], "days": 7}
    #(mta_subway_daily_ridership_2019 / mta_bus_daily_ridership_2019 are not here: they are pulled whole by
    # pull_daily_totals_from_hourly, not by update_duckdb_database; see the note at that function)
}

#what to do when a pulled row is already in our database
def get_conflict_action(duckdb_database):
    settings = backfill_settings.get(duckdb_database)

    if settings is None:
        return "ON CONFLICT DO NOTHING"

    value = settings["value"]

    #one corrected column (the original form)
    #never replace a number with a blank, or a real number with a placeholder 0
    if isinstance(value, str):
        return f"""
            ON CONFLICT ({", ".join(settings["key"])}) DO UPDATE SET {value} = excluded.{value}
            WHERE excluded.{value} IS NOT NULL
            AND (excluded.{value} <> 0 OR {duckdb_database}.{value} IS NULL)
        """

    #several corrected columns: same rule, applied to each column on its own.
    #pulled values arrive as text (Socrata JSON), so cast each one to its column's type first
    #(a CASE cannot mix the table's FLOAT with the pulled VARCHAR)
    column_types = dict(duck_report_card_connect.execute(f"""
        SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = '{duckdb_database}'
    """).fetchall())
    set_clauses = ",\n            ".join(
        f"""{v} = CASE WHEN CAST(excluded.{v} AS {column_types[v]}) IS NOT NULL
                       AND (CAST(excluded.{v} AS {column_types[v]}) <> 0 OR {duckdb_database}.{v} IS NULL)
                  THEN CAST(excluded.{v} AS {column_types[v]}) ELSE {duckdb_database}.{v} END"""
        for v in value
    )
    return f"""
        ON CONFLICT ({", ".join(settings["key"])}) DO UPDATE SET
            {set_clauses}
    """

#function to retrieve all rows from a given dataset:
    # takes in the client credentials, desired dataset, and desired output database
    # hard limit of 200k rows per refresh, refreshes until no more data to pull
def update_duckdb_database(client, dataset, duckdb_database, limit=api_pull_size):

    # #TEMPORARY, REMOVE LATER
    # global temp_row_count

    #get the latest timestamp. only pull data that is newer than the latest timestamp in order to not get repeat data

    latest_timestamp = duck_report_card_connect.execute(f"""
        SELECT MAX({get_timestamp_name(duckdb_database)}) FROM {duckdb_database}
    """).fetchone()[0]

    #for datasets that get corrected after publishing, start further back to re-pull recent dates
    if ((latest_timestamp is not None) and (duckdb_database in backfill_settings)):
        latest_timestamp -= timedelta(days=backfill_settings[duckdb_database]["days"])
    
    #first_pull: always make at least one pull. (This used to be a 1-row placeholder list, so a real
    #pull that returned exactly 1 row looped forever, re-pulling that same row: e.g. a dataset whose
    #last date has a single row, like mta_daily_ridership_2020_2025.)
    rows = []
    first_pull = True

    #if the previous pull was full size, or if there hasn't been a pull yet, loop through pulls
    while (first_pull or (len(rows) == api_pull_size)): #<- loop

        #if no latest timestamp, data is not in database yet, make up some date that is impossible to precede to pull oldest data first
        if ((latest_timestamp is None) and first_pull):
            latest_timestamp = "1900-01-01T00:00:00"
        elif hasattr(latest_timestamp, "strftime"):
            #convert timestamp to proper timestamp format
            latest_timestamp = latest_timestamp.strftime("%Y-%m-%dT%H:%M:%S")
        
        # print(latest_timestamp)

        #max of 5 https API requests per run
        max_retries = 5
        for attempt in range(max_retries):

            try:
                #get data only if the date is more recent than our most recent available data.
                #obtain data in chronological order: oldest -> newest
                rows = client.get(dataset, limit=limit, where=f"{get_timestamp_name(duckdb_database)} >= '{latest_timestamp}'", order=f"{get_timestamp_name(duckdb_database)} ASC")

                break
            
            #catch exception for misencoding https request
            except requests.exceptions.ChunkedEncodingError:
                print(f"ChunkedEncodingError, retrying {attempt+1}/{max_retries}...")
                time.sleep(2 ** attempt)
            
            #catch exception for timeouts, allow retries on timeouts
            except requests.exceptions.ReadTimeout:
                print(f"ReadTimeout, retrying {attempt+1}/{max_retries}...")
                time.sleep(2 ** attempt)

        else: 
            #after multiple failed attempts, finally throw the error
            raise RuntimeError("Failed after multiple request retries")


        first_pull = False

        if not rows:
            break #<- until nothing is left

        #put each chunk into a pandas df
        df_rows = pd.DataFrame.from_records(rows)

        #for databases with georeferences, convert them properly to WKT geometry before adding
        if "georeference" in df_rows.columns:
            df_rows["georeference"] = df_rows["georeference"].map(convert_georeference_to_wkt)

        #get columns dynamically
        table_columns = [row[0] for row in duck_report_card_connect.execute(f"DESCRIBE {duckdb_database}").fetchall()]

        #ensure df_rows has the same columns and order
        df_rows = df_rows.reindex(columns=table_columns)

        #update latest_timestamp using rows because we won't get to see those new rows in our duckdb database for a while-- we have yielded them            
        duck_report_card_connect.register("df_rows_view", df_rows)

        latest_timestamp = duck_report_card_connect.execute(f"""
            SELECT MAX({get_timestamp_name(duckdb_database)}) FROM df_rows_view
        """).fetchone()[0]

        # #TEMPORARY, REMOVE LATER
        # temp_row_count += len(rows)
        # print(temp_row_count)

        duck_report_card_connect.execute(f"""
            INSERT INTO {duckdb_database}
            SELECT *
            FROM df_rows_view
            {get_conflict_action(duckdb_database)}
        """)
    
    return        

#function to make our stored crossings match ebfx-2m7v (MTA Bridges and Tunnels Hourly Crossings), the source of truth:
    # MTA adds late-arriving crossings to days it already published, and update_duckdb_database only adds new rows,
    # so stored days drift from the dataset. (Fall 2026: MTA also moved transit_timestamp from local time to UTC,
    # which double-counted part of 2026-09-08 here. "date" and "hour" are still local: use those, not transit_timestamp.)
    # 1. Socrata adds up every day since first_day (one request): first timestamp, number of rows, crossings
    # 2. any day where our table disagrees is downloaded again, checked against those sums, and replaced whole
bridge_sync_first_day = "2024-01-01"   #first day the RPA crossings use; earlier days are left as they are
bridge_sync_days_per_pull = 30         #~150k rows, under the 200k api_pull_size

def sync_bridge_traffic_days(dataset, duckdb_database):

    #the server-side sum can take over a minute, so use a longer timeout than nys_client's 60s
    slow_client = Socrata("data.ny.gov", token, user, password, timeout=300)

    def get_rows(**request):
        max_retries = 5
        for attempt in range(max_retries):
            try:
                return slow_client.get(dataset, **request)
            except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ConnectionError, requests.exceptions.ReadTimeout) as e:
                print(f"{type(e).__name__}, retrying {attempt+1}/{max_retries}...")
                time.sleep(2 ** attempt)
        raise RuntimeError("Failed after multiple request retries")

    #{day: (first timestamp, number of rows, crossings)} in the dataset, and in our table
    source_days = {
        row["date"][:10]: (row["first_timestamp"][:19], int(row["row_count"]), int(row["total"]))
        for row in get_rows(
            select="date, min(transit_timestamp) AS first_timestamp, count(*) AS row_count, sum(traffic_count) AS total",
            where=f"date >= '{bridge_sync_first_day}T00:00:00'",
            group="date",
            order="date",
            limit=50000
        )
    }
    if not source_days:
        raise RuntimeError(f"{duckdb_database}: the dataset returned no days since {bridge_sync_first_day}")

    our_days = {
        day: (first_timestamp, row_count, total)
        for day, first_timestamp, row_count, total in duck_report_card_connect.execute(f"""
            SELECT strftime(date, '%Y-%m-%d'), strftime(MIN(transit_timestamp), '%Y-%m-%dT%H:%M:%S'), COUNT(*), CAST(SUM(traffic_count) AS BIGINT)
            FROM {duckdb_database}
            WHERE date >= DATE '{bridge_sync_first_day}'
            GROUP BY date
        """).fetchall()
    }

    different_days = sorted(day for day in source_days if our_days.get(day) != source_days[day])
    print(f"{duckdb_database}: {len(different_days)} of {len(source_days)} days differ from the dataset")
    if not different_days:
        return

    #download everything into a temporary table first, so a failed download leaves our table untouched
    duck_report_card_connect.execute(f"CREATE OR REPLACE TEMP TABLE repulled_days AS SELECT * FROM {duckdb_database} LIMIT 0")
    table_columns = [row[0] for row in duck_report_card_connect.execute(f"DESCRIBE {duckdb_database}").fetchall()]
    for start in range(0, len(different_days), bridge_sync_days_per_pull):
        days = different_days[start:start + bridge_sync_days_per_pull]
        day_list = ", ".join(f"'{day}T00:00:00'" for day in days)
        df_pull = pd.DataFrame.from_records(get_rows(where=f"date in({day_list})", limit=api_pull_size))

        expected_rows = sum(source_days[day][1] for day in days)
        expected_total = sum(source_days[day][2] for day in days)
        pulled_total = int(df_pull["traffic_count"].astype(int).sum()) if len(df_pull) else 0
        if (len(df_pull), pulled_total) != (expected_rows, expected_total):
            raise RuntimeError(f"{duckdb_database}: {days[0]} to {days[-1]} came back incomplete "
                               f"({len(df_pull)} of {expected_rows} rows, {pulled_total} of {expected_total} crossings)")
        duck_report_card_connect.register("df_rows_view", df_pull.reindex(columns=table_columns))
        duck_report_card_connect.execute("INSERT INTO repulled_days SELECT * FROM df_rows_view")
        print(f"{duckdb_database}: re-pulled {start + len(days)}/{len(different_days)} days")

    #replace those days. the delete is saved before the insert because DuckDB can still count deleted rows
    #against the UNIQUE constraint inside one transaction; if the insert fails, the next run re-pulls the missing days
    different_day_list = ", ".join(f"DATE '{day}'" for day in different_days)
    duck_report_card_connect.execute(f"DELETE FROM {duckdb_database} WHERE date IN ({different_day_list})")
    duck_report_card_connect.execute(f"INSERT INTO {duckdb_database} SELECT * FROM repulled_days")
    duck_report_card_connect.execute("DROP TABLE repulled_days")

    return

#run function for CBD Entries
update_duckdb_database(nys_client, open_data_dict["cbd_entries"], "cbd_entries")

#run function for MTA Bridge Traffic
update_duckdb_database(nys_client, open_data_dict["mta_bridge_traffic"], "mta_bridge_traffic")
#then re-pull any day since 2024 that no longer matches the dataset (late-arriving crossings)
sync_bridge_traffic_days(open_data_dict["mta_bridge_traffic"], "mta_bridge_traffic")

#run function for MTA Overall Ridership/Traffic
update_duckdb_database(nys_client, open_data_dict["mta_overall_ridership_traffic"], "mta_overall_ridership_traffic")

# run function for MTA Subway Ridership
# update_duckdb_database(nys_client, open_data_dict["mta_subway_ridership"], "mta_subway_ridership")
# ^^Too big, drop for now

#run function for MTA Subway On-Time Performance
update_duckdb_database(nys_client, open_data_dict["mta_subway_otp"], "mta_subway_otp")

#run function for OLD MTA Overall Ridership/Traffic
update_duckdb_database(nys_client, open_data_dict["mta_overall_ridership_traffic_old"], "mta_overall_ridership_traffic_old")

#run function for MTA Bus Speeds
update_duckdb_database(nys_client, open_data_dict["mta_bus_speeds"], "mta_bus_speeds")

#run function for MTA Bus OTP
update_duckdb_database(nys_client, open_data_dict["mta_bus_otp"], "mta_bus_otp")

#run functions for MTA NYCT Paratransit (Access-A-Ride) Ridership: Report Card + RPA AAR numbers
#2016-2023 (~1.23M rows, ~7 pulls the first time, then its last 7 days each run: the dataset ended Dec 2023)
update_duckdb_database(nys_client, open_data_dict["mta_nyct_paratransit_ridership_2016_2023"], "mta_nyct_paratransit_ridership_2016_2023")
#2024-present (~690k rows, ~4 pulls the first time, then the last 100 days each run)
update_duckdb_database(nys_client, open_data_dict["mta_nyct_paratransit_ridership_2024_present"], "mta_nyct_paratransit_ridership_2024_present")

#----- RPA YR X: pre-2020 sources (vxuj-8kew re-checks its last 7 days each run: the dataset ended Jan 2025) -----

#run function for MTA Daily Ridership 2020-2025 (% of comparable pre-pandemic day -> 2019 baselines)
update_duckdb_database(nys_client, open_data_dict["mta_daily_ridership_2020_2025"], "mta_daily_ridership_2020_2025")

#(MTA NYCT Paratransit 2016-2023 is pulled above with the Report Card datasets)

#function to pull ONE year of daily totals from an hourly dataset, added up by Socrata (server-side GROUP BY):
    # one request, ~365 rows back, instead of tens of millions of hourly rows
    # the server-side sum takes 1-2+ minutes, so it uses its own client with a longer timeout than nys_client's 60s
    # static datasets: skip once the table holds every day of the year
    # NOT in backfill_settings (no 100-day re-check): each re-check would re-run the 1-2+ minute
    # server-side sum for the whole year on every run, and both hourly datasets ended in 2019
def pull_daily_totals_from_hourly(dataset, duckdb_database, year, extra_where=""):

    days_in_year = 366 if (year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)) else 365
    have = duck_report_card_connect.execute(f"SELECT COUNT(*) FROM {duckdb_database}").fetchone()[0]
    if have >= days_in_year:
        return

    slow_client = Socrata("data.ny.gov", token, user, password, timeout=300)

    max_retries = 5
    for attempt in range(max_retries):
        try:
            rows = slow_client.get(
                dataset,
                select="date_trunc_ymd(transit_timestamp) AS day, sum(ridership) AS ridership, sum(transfers) AS transfers",
                where=f"transit_timestamp >= '{year}-01-01T00:00:00' AND transit_timestamp < '{year + 1}-01-01T00:00:00'{extra_where}",
                group="day",
                order="day",
                limit=1000
            )
            break
        except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ReadTimeout) as e:
            print(f"{type(e).__name__}, retrying {attempt+1}/{max_retries}...")
            time.sleep(2 ** attempt)
    else:
        raise RuntimeError("Failed after multiple request retries")

    if len(rows) != days_in_year:
        print(f"WARNING: {duckdb_database}: expected {days_in_year} days for {year}, got {len(rows)}")

    #put into a pandas df, same column order as the table
    df_rows = pd.DataFrame.from_records(rows)
    table_columns = [row[0] for row in duck_report_card_connect.execute(f"DESCRIBE {duckdb_database}").fetchall()]
    df_rows = df_rows.reindex(columns=table_columns)

    duck_report_card_connect.register("df_rows_view", df_rows)
    duck_report_card_connect.execute(f"""
        INSERT INTO {duckdb_database}
        SELECT *
        FROM df_rows_view
        ON CONFLICT DO NOTHING
    """)

    return

#run function for 2019 MTA Subway daily totals (subway rows only, no Staten Island Railway / tram)
pull_daily_totals_from_hourly(open_data_dict["mta_subway_daily_ridership_2019"], "mta_subway_daily_ridership_2019", 2019, " AND transit_mode = 'subway'")

#run function for 2019 MTA Bus daily totals
pull_daily_totals_from_hourly(open_data_dict["mta_bus_daily_ridership_2019"], "mta_bus_daily_ridership_2019", 2019)



for metric in ["cbd_entries", "mta_bridge_traffic", "mta_overall_ridership_traffic", "mta_subway_ridership", "mta_subway_otp", "mta_overall_ridership_traffic_old", "mta_bus_speeds", "mta_bus_otp"]:

    output_path = f"/home/doke30/urban_blogs/UrbanBlogs/src/{metric}.parquet"

    traffic_row_count = duck_report_card_connect.execute(f"""
        SELECT COUNT(*) FROM {metric} AS traffic_row_count
    """).fetchone()[0]

    first_thousand = duck_report_card_connect.execute(f"""
        SELECT * FROM {metric}
        ORDER BY {get_timestamp_name(metric)} DESC
        LIMIT 3
        """).fetchall()
    
    #copy to parquet, much faster reads in web load
    duck_report_card_connect.execute(f"""
    COPY {metric}
    TO '{output_path}'
    (FORMAT PARQUET, OVERWRITE TRUE);
    """)

    print(traffic_row_count)
    print(first_thousand)




duck_report_card_connect.close()