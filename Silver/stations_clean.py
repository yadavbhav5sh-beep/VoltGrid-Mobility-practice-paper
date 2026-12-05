# Stations: bronze -> silver cleaning + CDC (station changes)
#
# 1. silver.stations_clean  : cleaned, typed copy of vg_practice.bronze.stations
#                            (trim, case normalization, datatypes).
# 2. bronze.station_changes : every CDC event (INSERT/UPDATE/DELETE) captured from
#                            /Volumes/vg_practice/raw/landing/cdc/, with source file.
# 3. silver.stations        : current station state after applying the CDC events
#                            (SCD type 1): latest event per station_id by cdc_seq wins,
#                            DELETE removes, UPDATEs for stations that do not exist
#                            are ignored.
#
# Plain PySpark - no declarative pipeline. Re-run the script any time the bronze
# stations or the cdc folder change; every step overwrites its target table.

from pyspark.sql import Window
from pyspark.sql import functions as F

CDC_PATH = "/Volumes/vg_practice/raw/landing/cdc/"

STATION_COLUMNS = [
    "station_id", "station_name", "operator_region", "city",
    "site_type", "charger_type", "connectors", "commissioned_date", "status",
]


def _clean_station_cols(df):
    """Trim strings, normalize case, and enforce datatypes on station columns."""
    return (
        df.withColumn("station_id", F.upper(F.trim(F.col("station_id"))))
        .withColumn("station_name", F.trim(F.col("station_name")))
        .withColumn("operator_region", F.initcap(F.trim(F.col("operator_region"))))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("site_type", F.initcap(F.trim(F.col("site_type"))))
        .withColumn("charger_type", F.upper(F.trim(F.col("charger_type"))))
        .withColumn("connectors", F.col("connectors").cast("INT"))
        .withColumn("commissioned_date", F.to_date(F.col("commissioned_date")))
        .withColumn("status", F.initcap(F.trim(F.col("status"))))
    )


# --- 1. Cleaned silver copy of the bronze stations ---------------------------

bronze_stations = spark.read.table("vg_practice.bronze.stations")
stations_clean = _clean_station_cols(bronze_stations).select(*STATION_COLUMNS)

invalid = stations_clean.where(
    (F.col("station_id").isNull() | (F.col("station_id") == ""))
    | ~F.col("charger_type").isin("AC22", "DC60", "DC120")
    | (F.col("connectors") <= 0)
)
print(f"stations_clean: {stations_clean.count()} rows ({invalid.count()} invalid)")

stations_clean.write.mode("overwrite").saveAsTable("vg_practice.silver.stations_clean")


# --- 2. Capture all CDC change events from the cdc folder --------------------

cdc_schema = (
    "cdc_seq BIGINT, op STRING, source_ts TIMESTAMP, "
    "station_id STRING, station_name STRING, operator_region STRING, "
    "city STRING, site_type STRING, charger_type STRING, "
    "connectors INT, commissioned_date DATE, status STRING"
)

station_changes = spark.read.csv(CDC_PATH, header=True, schema=cdc_schema).withColumn(
    "source_file", F.col("_metadata.file_name")
)
station_changes.write.mode("overwrite").saveAsTable("vg_practice.bronze.station_changes")
print(f"station_changes: {station_changes.count()} events captured")
station_changes.groupBy("op").count().show()


# --- 3. Apply the CDC events -> current state (silver.stations) ---------------
# Latest event per station_id (by cdc_seq) wins:
#   - INSERT / UPDATE set the current row
#   - DELETE removes the station
#   - an UPDATE for a station that neither exists in bronze nor was ever
#     INSERTed by the CDC feed is ignored (strict CDC semantics)

clean = spark.read.table("vg_practice.silver.stations_clean")
changes = spark.read.table("vg_practice.bronze.station_changes")

seed = clean.select(
    F.lit(0).cast("BIGINT").alias("cdc_seq"),
    F.lit("INSERT").alias("op"),
    *STATION_COLUMNS,
)

events = changes.select("cdc_seq", "op", *STATION_COLUMNS).unionByName(seed)

latest = events.withColumn(
    "rn",
    F.row_number().over(
        Window.partitionBy("station_id").orderBy(F.col("cdc_seq").desc())
    ),
).where(F.col("rn") == 1)

# stations that legitimately exist: base stations + CDC inserts
known = (
    clean.select("station_id")
    .union(changes.where(F.col("op") == "INSERT").select("station_id"))
    .distinct()
)

joined = latest.join(known.withColumn("known", F.lit(True)), "station_id", "left")

current = joined.where((F.col("op") != "DELETE") & F.col("known")).select(
    *STATION_COLUMNS
)
current.write.mode("overwrite").saveAsTable("vg_practice.silver.stations")

print(f"silver.stations: {current.count()} rows (current state)")

print("Deleted stations (latest event = DELETE):")
joined.where(F.col("op") == "DELETE").select("station_id").show(truncate=False)

print("UPDATEs ignored for stations that never existed:")
joined.where((F.col("op") != "DELETE") & F.col("known").isNull()).select(
    "station_id", "station_name"
).show(truncate=False)
