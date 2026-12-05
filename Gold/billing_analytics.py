# Gold billing analytics (plain PySpark)
#
# Sources:
#   - vg_practice.silver.charging_sessions_clean (cleaned billing sessions)
#   - vg_practice.silver.stations (current station state after CDC)
# Targets (vg_practice.gold, overwrite - re-run any time silver changes):
#   1. billing_monthly_summary : per-month billing totals across the network
#   2. billing_region_monthly  : region x month revenue / energy / sessions
#   3. billing_station_summary : per-station performance and failure rate
#
# Billing semantics (verified during silver cleaning):
#   - amount_inr = billed amount; Failed sessions are not billed (amount = 0)
#   - first 10 idle minutes are free (chargeable_idle_minutes)

from pyspark.sql import functions as F

sessions = spark.table("vg_practice.silver.charging_sessions_clean")

# Station dimension: current state (post-CDC) plus historical stations that CDC
# deleted but which still have charging sessions (e.g. ST007 was deleted on
# 2026-11-03 but has 204 sessions) - their attributes come from the cleaned
# bronze snapshot (silver.stations_clean), so no session loses its station.
STATION_COLS = [
    "station_id", "station_name", "operator_region", "city", "site_type", "charger_type"
]
current_stations = spark.table("vg_practice.silver.stations").select(*STATION_COLS)
historical_stations = (
    spark.table("vg_practice.silver.stations_clean")
    .select(*STATION_COLS)
    .join(current_stations.select("station_id"), "station_id", "left_anti")
)
stations = current_stations.unionByName(historical_stations)

with_st = sessions.join(stations, "station_id", "left")

month = F.date_format("plug_in_ts", "yyyy-MM")

# --- 1. Monthly billing summary -------------------------------------------------

billing_monthly_summary = (
    with_st.groupBy(month.alias("month"))
    .agg(
        F.count("*").alias("sessions"),
        F.sum(F.when(F.col("outcome") == "Completed", 1).otherwise(0)).alias("completed_sessions"),
        F.sum(F.when(F.col("outcome") == "Failed", 1).otherwise(0)).alias("failed_sessions"),
        F.sum(F.when(F.col("outcome") == "Aborted", 1).otherwise(0)).alias("aborted_sessions"),
        F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
        F.round(F.sum("amount_inr"), 2).alias("amount_billed_inr"),
        F.round(
            F.sum(F.when(F.col("payment_status") == "Captured", F.col("amount_inr")).otherwise(0)), 2
        ).alias("amount_captured_inr"),
        F.round(
            F.sum(F.when(F.col("payment_status") == "Refunded", F.col("amount_inr")).otherwise(0)), 2
        ).alias("amount_refunded_inr"),
        F.round(
            F.sum(F.when(F.col("payment_status") == "Disputed", F.col("amount_inr")).otherwise(0)), 2
        ).alias("amount_disputed_inr"),
    )
    .orderBy("month")
)


# --- 2. Region x month billing --------------------------------------------------

billing_region_monthly = (
    with_st.groupBy(F.col("operator_region"), month.alias("month"))
    .agg(
        F.count("*").alias("sessions"),
        F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
        F.round(F.sum("amount_inr"), 2).alias("amount_billed_inr"),
    )
    .orderBy("operator_region", "month")
)


# --- 3. Station billing performance ---------------------------------------------

billing_station_summary = (
    with_st.groupBy(
        "station_id", "station_name", "operator_region", "site_type", "charger_type"
    )
    .agg(
        F.count("*").alias("sessions"),
        F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
        F.round(F.sum("amount_inr"), 2).alias("amount_billed_inr"),
        F.countDistinct("driver_id").alias("unique_drivers"),
        F.round(F.avg("duration_minutes"), 2).alias("avg_duration_minutes"),
        F.round(F.avg("amount_inr"), 2).alias("avg_amount_inr"),
        F.round(
            F.sum(F.when(F.col("outcome") == "Failed", 1).otherwise(0)) / F.count("*") * 100,
            2,
        ).alias("failure_rate_pct"),
    )
    .orderBy(F.col("amount_billed_inr").desc())
)


for table_name, df in [
    ("billing_monthly_summary", billing_monthly_summary),
    ("billing_region_monthly", billing_region_monthly),
    ("billing_station_summary", billing_station_summary),
]:
    (
        df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"vg_practice.gold.{table_name}")
    )
    print(f"gold.{table_name}: {df.count()} rows")

print("\nmonthly summary:")
billing_monthly_summary.show()
print("\nregion x month:")
billing_region_monthly.show()
print("\ntop 10 stations by billed amount:")
billing_station_summary.show(10, truncate=False)
