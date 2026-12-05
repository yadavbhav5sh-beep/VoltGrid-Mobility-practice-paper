# Charging sessions: bronze -> silver cleaning (plain PySpark)
#
# 1. silver.charging_sessions_clean: cleaned, typed copy of
#    vg_practice.bronze.charging_sessions with:
#      - trim strings, lowercase emails, upper-case ids
#      - derived columns: session_date, duration_minutes, chargeable_idle_minutes,
#        expected_amount_inr
#      - validation flags: timing_ok, connector_ok, refs_ok, amount_ok
# 2. Billing rule (verified on the data): amount = energy * tariff price
#    + max(idle_minutes - 10, 0) * idle fee - the first 10 idle minutes are free.
#    Failed sessions are not billed (amount = 0, payment N/A), so they are exempt
#    from the amount check.
# 3. All rows are kept - Failed/Aborted sessions are valid business records, not
#    data errors. Re-run any time bronze.charging_sessions changes (overwrite).

from pyspark.sql import functions as F

IDLE_GRACE_MINUTES = 10  # business rule verified on the data

raw = spark.read.table("vg_practice.bronze.charging_sessions")
tariffs = spark.table("vg_practice.bronze.tariffs").select(
    "tariff_id", "price_per_kwh_inr", "idle_fee_per_min_inr"
)
stations = spark.table("vg_practice.silver.stations_clean").select(
    F.col("station_id").alias("ref_station_id"),
    F.col("connectors").alias("ref_connectors"),
)


def _clean_cols(df):
    """Trim strings, normalize case of id/email/categorical columns."""
    return (
        df.withColumn("station_id", F.upper(F.trim(F.col("station_id"))))
        .withColumn("driver_id", F.upper(F.trim(F.col("driver_id"))))
        .withColumn("driver_email", F.lower(F.trim(F.col("driver_email"))))
        .withColumn("tariff_id", F.upper(F.trim(F.col("tariff_id"))))
        .withColumn("outcome", F.trim(F.col("outcome")))
        .withColumn("failure_reason", F.trim(F.col("failure_reason")))
        .withColumn("payment_method", F.trim(F.col("payment_method")))
        .withColumn("payment_status", F.trim(F.col("payment_status")))
    )


enriched = (
    _clean_cols(raw)
    .join(tariffs, "tariff_id", "left")
    .join(stations, raw.station_id == stations.ref_station_id, "left")
    # --- derived columns ---
    .withColumn("session_date", F.to_date("plug_in_ts"))
    .withColumn(
        "duration_minutes",
        F.round(
            (F.unix_timestamp("plug_out_ts") - F.unix_timestamp("plug_in_ts")) / 60.0, 2
        ),
    )
    .withColumn(
        "chargeable_idle_minutes",
        F.greatest(F.col("idle_minutes") - F.lit(IDLE_GRACE_MINUTES), F.lit(0)),
    )
    .withColumn(
        "expected_amount_inr",
        F.round(
            F.col("energy_kwh") * F.col("price_per_kwh_inr")
            + F.col("chargeable_idle_minutes") * F.col("idle_fee_per_min_inr"),
            2,
        ),
    )
    # --- validation flags ---
    .withColumn("timing_ok", F.col("plug_out_ts") > F.col("plug_in_ts"))
    .withColumn("connector_ok", F.col("connector_no").between(1, F.col("ref_connectors")))
    .withColumn(
        "refs_ok",
        F.col("price_per_kwh_inr").isNotNull() & F.col("ref_connectors").isNotNull(),
    )
    .withColumn(
        "amount_ok",
        (F.abs(F.col("amount_inr") - F.col("expected_amount_inr")) <= 0.01)
        | ((F.col("outcome") == "Failed") & (F.col("amount_inr") == 0)),
    )
    .drop("ref_station_id", "ref_connectors", "price_per_kwh_inr", "idle_fee_per_min_inr")
)

enriched.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "vg_practice.silver.charging_sessions_clean"
)

print(f"charging_sessions_clean: {enriched.count()} rows -> vg_practice.silver.charging_sessions_clean")

print("validation summary (violations):")
enriched.select(
    F.sum((~F.col("timing_ok")).cast("int")).alias("timing_violations"),
    F.sum(F.when(~F.col("connector_ok"), 1).otherwise(0)).alias("connector_violations"),
    F.sum((~F.col("refs_ok")).cast("int")).alias("referential_violations"),
    F.sum((~F.col("amount_ok")).cast("int")).alias("amount_violations"),
).show()

print("per outcome summary:")
enriched.groupBy("outcome").agg(
    F.count("*").alias("rows"),
    F.round(F.sum("energy_kwh"), 2).alias("total_energy_kwh"),
    F.round(F.sum("amount_inr"), 2).alias("total_amount_inr"),
).show()
