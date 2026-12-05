# Charger Telemetry Ingestion Pipeline (Q27)
#
# Ingests the three telemetry deliveries from /Volumes/vg_practice/raw/landing/telemetry/
# incrementally with Auto Loader, quarantines unreadable records with their original
# content and source file, and maintains per-station 15-minute energy/fault windows
# with a two-hour late-event watermark.

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/vg_practice/raw/landing/telemetry/"

# (a) Incremental raw ingestion with Auto Loader.
# Auto Loader's managed checkpoint tracks every file it has already processed,
# so each delivery is ingested exactly once and never reprocessed on later
# updates. All fields are landed as STRING (raw layer) so the delivered content
# is preserved verbatim, and the source file name is captured for lineage.
# PERMISSIVE mode + _corrupt_record keeps unparseable lines from failing the
# pipeline, and _rescued_data captures any value that does not fit the schema.

RAW_SCHEMA = (
    "station_id STRING, connector_no STRING, session_ref STRING, "
    "event_type STRING, event_time STRING, power_kw STRING, "
    "energy_kwh STRING, firmware_version STRING, event_id STRING, "
    "_rescued_data STRING, _corrupt_record STRING"
)

@dp.table(
    name="vg_practice.bronze.telemetry_raw",
    comment="Raw charger telemetry, ingested incrementally with Auto Loader (one row per delivered record).",
)
def telemetry_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(RAW_SCHEMA)
        .load(SOURCE_PATH)
        .select("*", F.col("_metadata.file_name").alias("source_file"))
    )

# (b) Classify every record as readable or unreadable. A record is unreadable if
# the JSON line could not be parsed at all (_corrupt_record), a required field
# is missing, or power/energy/event_time cannot be converted to their types.
# Unreadable records are retained in a separate quarantine table together with
# their original content and the file they came from; they never stop the pipeline.

def _telemetry_classified():
    return spark.readStream.table("vg_practice.bronze.telemetry_raw").select(
        "*",
        F.to_timestamp("event_time").alias("event_ts"),
        F.col("power_kw").cast("DOUBLE").alias("power_kw_num"),
        F.col("energy_kwh").cast("DOUBLE").alias("energy_kwh_num"),
    )

_IS_UNREADABLE = (
    F.col("_corrupt_record").isNotNull()
    | F.col("event_id").isNull()
    | F.col("station_id").isNull()
    | F.col("event_type").isNull()
    | F.col("event_time").isNull()
    | F.col("event_ts").isNull()
    | F.col("power_kw_num").isNull()
    | F.col("energy_kwh_num").isNull()
)

@dp.table(
    name="vg_practice.quarantine.quarantine_telemetry",
    comment="Records that could not be read, retained with their original content and source file.",
)
def quarantine_telemetry():
    return (
        _telemetry_classified()
        .where(_IS_UNREADABLE)
        .select(
            F.col("event_id"),
            F.coalesce(
                F.col("_corrupt_record"),
                F.to_json(
                    F.struct(
                        "station_id", "connector_no", "session_ref", "event_type",
                        "event_time", "power_kw", "energy_kwh", "firmware_version", "event_id",
                    )
                ),
            ).alias("original_record"),
            F.col("_rescued_data"),
            F.col("source_file"),
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("unparseable_json"))
            .when(F.col("event_time").isNull() | F.col("event_ts").isNull(), F.lit("invalid_event_time"))
            .when(F.col("power_kw_num").isNull() & F.col("power_kw").isNotNull(), F.lit("invalid_power_kw"))
            .when(F.col("energy_kwh_num").isNull() & F.col("energy_kwh").isNotNull(), F.lit("invalid_energy_kwh"))
            .when(F.col("event_id").isNull(), F.lit("missing_event_id"))
            .when(F.col("station_id").isNull(), F.lit("missing_station_id"))
            .when(F.col("event_type").isNull(), F.lit("missing_event_type"))
            .otherwise(F.lit("unreadable_record"))
            .alias("reject_reason"),
            F.current_timestamp().alias("quarantined_at"),
        )
    )

@dp.table(
    name="vg_practice.bronze.telemetry_valid",
    comment="Readable telemetry events with typed fields (timestamps, power, energy).",
)
def telemetry_valid():
    return (
        _telemetry_classified()
        .where(~_IS_UNREADABLE)
        .select(
            "event_id", "station_id", "connector_no", "session_ref", "event_type",
            "event_ts",
            F.col("power_kw_num").alias("power_kw"),
            F.col("energy_kwh_num").alias("energy_kwh"),
            "firmware_version", "source_file",
        )
    )

# (d) Late-event watermark.
# Deliveries are processed one at a time in order (batch_01 -> batch_02 ->
# batch_03, i.e. file order). The watermark for a delivery is the latest event
# time already seen at the end of the PREVIOUS delivery minus two hours:
#   - events older than their delivery's watermark never reach the window table
#   - events that are behind but within two hours are still included
#   - every event is counted once only (global dedup on event_id)
# Because all three delivery files were already present in the landing folder,
# they can land in a single micro-batch, where Spark's engine-level watermark
# could not retroactively filter them. The watermark is therefore enforced per
# delivery explicitly, which reproduces sequential-delivery semantics exactly,
# regardless of how the files were grouped into micro-batches.

def _with_delivery_watermark(valid_df):
    """Attach to each event the latest event time seen before its delivery."""
    delivery_max = valid_df.groupBy("source_file").agg(
        F.max("event_ts").alias("delivery_max_ts")
    )
    before = Window.orderBy("source_file").rowsBetween(Window.unboundedPreceding, -1)
    prior = delivery_max.withColumn(
        "prior_max_ts", F.max("delivery_max_ts").over(before)
    )
    return valid_df.join(
        prior.select("source_file", "prior_max_ts"), "source_file", "left"
    )


def _events_once_within_watermark(valid_df):
    """Deduplicate on event_id and keep only events at/after their delivery's watermark."""
    enriched = _with_delivery_watermark(valid_df)
    return (
        enriched.withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("event_id").orderBy("event_ts", "source_file")
            ),
        )
        .where(
            (F.col("rn") == F.lit(1))
            & (
                F.col("prior_max_ts").isNull()
                | (F.col("event_ts") >= F.col("prior_max_ts") - F.expr("INTERVAL 2 HOURS"))
            )
        )
    )


@dp.materialized_view(
    name="vg_practice.gold.telemetry_late_events",
    comment="Events excluded from the window table: more than two hours behind the latest event time already seen when their delivery was processed.",
)
def telemetry_late_events():
    valid = spark.read.table("vg_practice.bronze.telemetry_valid")
    return (
        _with_delivery_watermark(valid)
        .withColumn("watermark_ts", F.col("prior_max_ts") - F.expr("INTERVAL 2 HOURS"))
        .where(
            F.col("prior_max_ts").isNotNull()
            & (F.col("event_ts") < F.col("watermark_ts"))
        )
        .select(
            "event_id", "station_id", "event_type", "event_ts",
            "energy_kwh", "source_file", "watermark_ts",
        )
    )

# (c) Energy delivered per station in 15-minute windows (tumbling, aligned to
# the quarter hour), with the number of fault events in each window. Only
# events that pass the (d) watermark and are counted once are aggregated.

@dp.materialized_view(
    name="vg_practice.gold.telemetry_station_windows",
    comment="Energy delivered (kWh) and fault events per station per 15-minute window.",
)
def telemetry_station_windows():
    valid = spark.read.table("vg_practice.bronze.telemetry_valid")
    included = _events_once_within_watermark(valid)
    return (
        included.groupBy(
            F.col("station_id"),
            F.window(F.col("event_ts"), "15 minutes").alias("win"),
        )
        .agg(
            F.round(F.sum("energy_kwh"), 3).alias("energy_delivered_kwh"),
            F.sum(
                F.when(F.col("event_type") == "fault", F.lit(1)).otherwise(F.lit(0))
            ).alias("fault_events"),
            F.count(F.lit(1)).alias("event_count"),
        )
        .select(
            F.col("station_id"),
            F.col("win.start").alias("window_start"),
            F.col("win.end").alias("window_end"),
            "energy_delivered_kwh", "fault_events", "event_count",
        )
    )


# Submission summary: the cumulative state of every table after each delivery,
# plus window/energy/fault totals, in one row per delivery.

def _cumulative_rows(df, label):
    running = Window.orderBy("source_file").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    return (
        df.groupBy("source_file")
        .agg(F.count(F.lit(1)).alias("n"))
        .withColumn(label, F.sum("n").over(running))
        .select("source_file", label)
    )


@dp.materialized_view(
    name="vg_practice.gold.telemetry_delivery_summary",
    comment="Cumulative row counts and window totals after each delivery (Q27 submission evidence).",
)
def telemetry_delivery_summary():
    raw = spark.read.table("vg_practice.bronze.telemetry_raw")
    valid = spark.read.table("vg_practice.bronze.telemetry_valid")
    bad = spark.read.table("vg_practice.quarantine.quarantine_telemetry")
    late = spark.read.table("vg_practice.gold.telemetry_late_events")

    included = _events_once_within_watermark(valid)
    windowed = included.select(
        "source_file", "station_id", "event_type", "energy_kwh",
        F.window(F.col("event_ts"), "15 minutes").alias("win"),
    )
    deliveries = raw.select(F.col("source_file").alias("delivery")).distinct()

    # state of the window table as of the end of each delivery
    gold_state = (
        windowed.alias("e")
        .join(deliveries.alias("d"), F.col("e.source_file") <= F.col("d.delivery"))
        .groupBy(F.col("d.delivery"), F.col("e.station_id"), F.col("e.win"))
        .agg(
            F.sum(F.col("e.energy_kwh")).alias("energy"),
            F.sum(
                F.when(F.col("e.event_type") == "fault", F.lit(1)).otherwise(F.lit(0))
            ).alias("faults"),
        )
        .groupBy("delivery")
        .agg(
            F.count(F.lit(1)).alias("window_rows"),
            F.round(F.sum("energy"), 3).alias("total_energy_kwh"),
            F.sum("faults").alias("total_fault_events"),
        )
        .select(
            F.col("delivery").alias("source_file"),
            "window_rows", "total_energy_kwh", "total_fault_events",
        )
    )

    return (
        _cumulative_rows(raw, "raw_rows")
        .join(_cumulative_rows(valid, "valid_rows"), "source_file", "left")
        .join(_cumulative_rows(bad, "bad_rows"), "source_file", "left")
        .join(_cumulative_rows(late, "late_rows"), "source_file", "left")
        .join(gold_state, "source_file", "left")
        .select(
            "source_file", "raw_rows", "valid_rows", "late_rows",
            F.coalesce(F.col("bad_rows"), F.lit(0)).alias("bad_rows"),
            "window_rows", "total_energy_kwh", "total_fault_events",
        )
        .orderBy("source_file")
    )
